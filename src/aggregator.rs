use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::Arc;

use crate::alignment::TimeAlignment;
use crate::bar::{Bar, BarBuilder, BarComputation, BarSeries, BarType, DefaultComputation};
use crate::filter::TickFilter;
use crate::tick::Tick;
use std::collections::HashMap;
use std::time::Duration;

/// Configuration for batch processing.
#[derive(Clone)]
pub struct AggregatorConfig {
    /// Bar interval in nanoseconds (for time-based bars).
    pub interval_nanos: i64,
    /// Time alignment strategy (for time-based bars).
    pub alignment: TimeAlignment,
    /// Whether to generate empty bars for gaps.
    pub fill_gaps: bool,
    /// Whether to forward-fill close prices for empty bars.
    pub forward_fill: bool,
    /// Number of decimal places for prices.
    pub price_decimals: u8,
    /// Number of decimal places for volumes.
    pub volume_decimals: u8,
}

/// Core aggregation state machine.
pub struct BarAggregator {
    current_bar: BarBuilder,
    completed_bars: Vec<Bar>,
    pub(crate) interval_nanos: i64,
    bar_type: BarType,
    _alignment: TimeAlignment,
    _price_scale: u8,
    _volume_scale: u8,
    fill_gaps: bool,
    _forward_fill: bool,
    last_timestamp: Option<i64>,
    last_price: Option<i64>,
    has_seen_tick: bool,
    last_session: Option<(i64, i64)>,
    filter: Option<TickFilter>,
    computation: Arc<dyn BarComputation>,
    calendar: Option<TradingCalendar>,
}

impl BarAggregator {
    /// Create a new `BarAggregator`.
    pub fn new(
        interval_nanos: i64,
        alignment: TimeAlignment,
        price_scale: u8,
        volume_scale: u8,
        fill_gaps: bool,
        forward_fill: bool,
        first_tick_ts: i64,
    ) -> Self {
        Self::with_bar_type(
            BarType::Time {
                interval: Duration::from_nanos(interval_nanos.max(0) as u64),
            },
            alignment,
            price_scale,
            volume_scale,
            fill_gaps,
            forward_fill,
            first_tick_ts,
        )
    }

    /// Create a new `BarAggregator` with an explicit bar type.
    pub fn with_bar_type(
        bar_type: BarType,
        alignment: TimeAlignment,
        price_scale: u8,
        volume_scale: u8,
        fill_gaps: bool,
        forward_fill: bool,
        first_tick_ts: i64,
    ) -> Self {
        let interval_nanos = match &bar_type {
            BarType::Time { interval } => {
                let nanos = interval.as_nanos().min(i64::MAX as u128) as i64;
                let aligned_start = alignment.align_to_interval(first_tick_ts, nanos);
                let end = aligned_start.saturating_add(nanos);
                return BarAggregator {
                    current_bar: BarBuilder::new(aligned_start, end),
                    completed_bars: Vec::new(),
                    interval_nanos: nanos,
                    bar_type,
                    _alignment: alignment,
                    _price_scale: price_scale,
                    _volume_scale: volume_scale,
                    fill_gaps,
                    _forward_fill: forward_fill,
                    last_timestamp: None,
                    last_price: None,
                    has_seen_tick: false,
                    last_session: None,
                    filter: None,
                    computation: Arc::new(DefaultComputation),
                    calendar: None,
                };
            }
            _ => 0,
        };
        BarAggregator {
            current_bar: BarBuilder::new(first_tick_ts, first_tick_ts + interval_nanos),
            completed_bars: Vec::new(),
            interval_nanos,
            bar_type,
            _alignment: alignment,
            _price_scale: price_scale,
            _volume_scale: volume_scale,
            fill_gaps,
            _forward_fill: forward_fill,
            last_timestamp: None,
            last_price: None,
            has_seen_tick: false,
            last_session: None,
            filter: None,
            computation: Arc::new(DefaultComputation),
            calendar: None,
        }
    }

    fn validate_bar_type(bar_type: &BarType) -> crate::Result<()> {
        let valid = match bar_type {
            BarType::Time { interval } => {
                let nanos = interval.as_nanos();
                nanos > 0 && nanos <= i64::MAX as u128
            }
            BarType::Volume { threshold } | BarType::Dollar { threshold } => *threshold > 0,
            BarType::TickCount { threshold } => *threshold > 0,
        };
        if valid {
            Ok(())
        } else {
            Err(crate::Error::InvalidConfiguration(
                "bar intervals and thresholds must be positive and representable".into(),
            ))
        }
    }

    /// Set the tick filter for this aggregator.
    pub fn with_filter(mut self, filter: TickFilter) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Set or replace the tick filter on an already-built aggregator.
    pub fn set_filter(&mut self, filter: TickFilter) {
        self.filter = Some(filter);
    }

    /// Set a custom bar computation strategy.
    pub fn with_computation(mut self, computation: Arc<dyn BarComputation>) -> Self {
        self.computation = computation;
        self
    }

    /// Set a trading calendar for session-aware aggregation.
    ///
    /// Ticks outside trading hours are silently skipped.  When a tick
    /// crosses a session boundary, the current bar is finalized.
    pub fn with_calendar(mut self, calendar: TradingCalendar) -> Self {
        self.calendar = Some(calendar);
        self
    }

    /// Set or replace the trading calendar on an already-built aggregator.
    pub fn set_calendar(&mut self, calendar: TradingCalendar) {
        self.calendar = Some(calendar);
    }

    /// Ingest a pre-sorted slice of ticks, skipping ordering validation.
    ///
    /// Caller guarantees ticks are monotonically increasing by timestamp.
    pub fn ingest_ticks_unchecked(&mut self, ticks: &[Tick]) {
        for tick in ticks {
            if !self.check_calendar(tick.timestamp_nanos) {
                continue;
            }
            self.check_time_completion(tick.timestamp_nanos);
            self.computation.update(
                &mut self.current_bar,
                tick.effective_price(),
                tick.effective_volume(),
            );
            self.has_seen_tick = true;
            self.check_cumulative_completion();
        }
    }

    /// Ingest a slice of ticks with ordering validation.
    ///
    /// Returns `OutOfOrderTick` if a tick arrives out of sequence.
    pub fn ingest_ticks(&mut self, ticks: &[Tick]) -> Result<(), crate::Error> {
        for tick in ticks {
            if let Some(last) = self.last_timestamp
                && tick.timestamp_nanos < last
            {
                return Err(crate::Error::OutOfOrderTick {
                    current: tick.timestamp_nanos,
                    previous: last,
                });
            }
            self.last_timestamp = Some(tick.timestamp_nanos);

            if !self.check_calendar(tick.timestamp_nanos) {
                continue;
            }

            if let Some(ref filter) = self.filter
                && let Err(e) = filter.check(tick, self.last_price)
            {
                if filter.reject {
                    return Err(crate::Error::InvalidConfiguration(e.to_string()));
                }
                continue;
            }

            let price = tick.effective_price();
            let volume = tick.effective_volume();
            self.last_price = Some(price);

            self.check_time_completion(tick.timestamp_nanos);
            self.computation
                .update(&mut self.current_bar, price, volume);
            self.has_seen_tick = true;
            self.check_cumulative_completion();
        }
        Ok(())
    }

    /// Ingest a pre-sorted slice of ticks, skipping ordering validation,
    /// but still applying any configured tick filter.
    ///
    /// Caller guarantees ticks are monotonically increasing by timestamp.
    pub fn ingest_ticks_filtered(&mut self, ticks: &[Tick]) -> Result<(), crate::Error> {
        for tick in ticks {
            if !self.check_calendar(tick.timestamp_nanos) {
                continue;
            }

            if let Some(ref filter) = self.filter
                && let Err(e) = filter.check(tick, self.last_price)
            {
                if filter.reject {
                    return Err(crate::Error::InvalidConfiguration(e.to_string()));
                }
                continue;
            }

            let price = tick.effective_price();
            let volume = tick.effective_volume();
            self.last_price = Some(price);

            self.check_time_completion(tick.timestamp_nanos);
            self.computation
                .update(&mut self.current_bar, price, volume);
            self.has_seen_tick = true;
            self.check_cumulative_completion();
        }
        Ok(())
    }

    /// Ingest pre-sorted data from parallel arrays, avoiding `Tick` construction.
    pub fn ingest_from_arrays(&mut self, timestamps: &[i64], prices: &[i64], volumes: &[i64]) {
        let n = timestamps.len().min(prices.len()).min(volumes.len());
        for i in 0..n {
            let ts = timestamps[i];
            if !self.check_calendar(ts) {
                continue;
            }
            self.check_time_completion(ts);
            self.computation
                .update(&mut self.current_bar, prices[i], volumes[i]);
            self.has_seen_tick = true;
            self.check_cumulative_completion();
        }
    }

    /// Check time-based bar completion (before tick update).
    fn check_time_completion(&mut self, ts: i64) {
        if matches!(&self.bar_type, BarType::Time { .. }) && !self.has_seen_tick {
            let nanos = self.interval_nanos;
            let bar_start = self._alignment.align_to_interval(ts, nanos);
            self.current_bar = BarBuilder::new(bar_start, bar_start.saturating_add(nanos));
            return;
        }
        if let BarType::Time { .. } = &self.bar_type
            && ts >= self.current_bar.end_time
        {
            self.finalize_current_bar();
            self.start_new_bar(ts);
        }
    }

    /// Check non-time bar completion (after tick update).
    fn check_cumulative_completion(&mut self) {
        if !matches!(&self.bar_type, BarType::Time { .. })
            && self.current_bar.is_complete(&self.bar_type)
        {
            self.finalize_current_bar();
            self.start_new_bar(self.current_bar.start_time);
        }
    }

    /// Check if a tick is within trading hours (if a calendar is set).
    /// Returns `Ok(true)` to keep the tick, `Ok(false)` to skip it silently.
    fn check_calendar(&mut self, ts: i64) -> bool {
        let Some(ref calendar) = self.calendar else {
            return true;
        };

        if !calendar.is_trading_time(ts) {
            return false;
        }

        // Check if tick crosses into a new session
        let current_session = calendar.session_at(ts);
        if let Some(ref last) = self.last_session
            && *last != current_session
        {
            self.finalize_current_bar();
            self.current_bar = match &self.bar_type {
                BarType::Time { interval } => {
                    let nanos = interval.as_nanos().min(i64::MAX as u128) as i64;
                    let start = self._alignment.align_to_interval(ts, nanos);
                    BarBuilder::new(start, start.saturating_add(nanos))
                }
                _ => BarBuilder::new(ts, ts),
            };
        }
        self.last_session = Some(current_session);
        true
    }

    fn start_new_bar(&mut self, ts: i64) {
        match &self.bar_type {
            BarType::Time { interval } => {
                let nanos = interval.as_nanos().min(i64::MAX as u128) as i64;
                if nanos <= 0 {
                    self.current_bar = BarBuilder::new(ts, ts);
                    return;
                }
                if !self.fill_gaps {
                    let bar_start = self._alignment.align_to_interval(ts, nanos);
                    self.current_bar = BarBuilder::new(bar_start, bar_start.saturating_add(nanos));
                    return;
                }
                // Advance past the just-finalized bar
                let mut bar_start = self.current_bar.end_time;
                let mut bar_end = bar_start.saturating_add(nanos);

                if bar_end <= bar_start {
                    self.current_bar = BarBuilder::new(bar_start, bar_end);
                    return;
                }

                // Emit empty bars for any gaps between the last bar and ts
                while ts >= bar_end {
                    if self.fill_gaps {
                        let close = self.completed_bars.last().map(|b| b.close).unwrap_or(0);
                        self.completed_bars.push(Bar {
                            timestamp_nanos: bar_start,
                            open: close,
                            high: close,
                            low: close,
                            close,
                            volume: 0,
                            tick_count: 0,
                            vwap: close,
                        });
                    }
                    bar_start = bar_end;
                    bar_end = bar_start.saturating_add(nanos);
                    if bar_end <= bar_start {
                        self.current_bar = BarBuilder::new(bar_start, bar_end);
                        return;
                    }
                }
                self.current_bar = BarBuilder::new(bar_start, bar_end);
            }
            _ => {
                // Non-time bars: start a new bar at the current tick's timestamp
                self.current_bar = BarBuilder::new(ts, ts);
            }
        }
    }

    fn finalize_current_bar(&mut self) {
        if !self.current_bar.is_empty() {
            let bar = self.current_bar.build();
            self.completed_bars.push(bar);
        }
    }

    /// Drain all completed bars.
    pub fn drain_completed(&mut self) -> Vec<Bar> {
        std::mem::take(&mut self.completed_bars)
    }

    /// Peek at completed bars.
    pub fn peek_completed(&self) -> &[Bar] {
        &self.completed_bars
    }

    /// Build and return the in-progress (current) bar, if it has ticks.
    pub fn current_bar(&self) -> Option<Bar> {
        if self.current_bar.is_empty() {
            None
        } else {
            Some(self.current_bar.build())
        }
    }

    /// Finalize and return a `BarSeries` containing all bars
    /// including the in-progress (current) bar.
    pub fn finalize(self) -> BarSeries {
        let nanos = self.interval_nanos;
        let mut series = BarSeries::new("", nanos);
        for bar in self.completed_bars {
            series.push(bar);
        }
        if !self.current_bar.is_empty() {
            series.push(self.current_bar.build());
        }
        series
    }
}

/// Public-facing aggregator with a builder pattern.
pub struct TickAggregator {
    pub(crate) aggregator: BarAggregator,
    symbol: String,
}

impl TickAggregator {
    /// Create a new builder.
    pub fn builder() -> TickAggregatorBuilder {
        TickAggregatorBuilder::default()
    }

    /// Push a single tick.
    pub fn push_tick(&mut self, tick: Tick) -> Result<(), crate::Error> {
        self.aggregator.ingest_ticks(std::slice::from_ref(&tick))
    }

    /// Push a batch of ticks.
    pub fn push_ticks(&mut self, ticks: &[Tick]) -> Result<(), crate::Error> {
        self.aggregator.ingest_ticks(ticks)
    }

    /// Drain completed bars.
    pub fn drain_completed(&mut self) -> Vec<Bar> {
        self.aggregator.drain_completed()
    }

    /// Peek at completed bars.
    pub fn peek_completed(&self) -> &[Bar] {
        self.aggregator.peek_completed()
    }

    /// Set or replace the tick filter on the underlying aggregator.
    pub fn set_filter(&mut self, filter: TickFilter) {
        self.aggregator.set_filter(filter);
    }

    /// Set or replace the trading calendar on the underlying aggregator.
    pub fn set_calendar(&mut self, calendar: TradingCalendar) {
        self.aggregator.set_calendar(calendar);
    }

    /// Returns the in-progress (current) bar, if the aggregator has
    /// received at least one tick.
    pub fn current_bar(&self) -> Option<Bar> {
        self.aggregator.current_bar()
    }

    /// Finalize and return all bars as a `BarSeries`.
    pub fn finalize(self) -> BarSeries {
        let interval = self.aggregator.interval_nanos;
        let bars = self.aggregator.finalize().into_inner();
        let mut series = BarSeries::new(&self.symbol, interval);
        for bar in bars {
            series.push(bar);
        }
        series
    }

    /// Process a batch of ticks with the given config and return bars.
    ///
    /// Always uses time-based bars with the interval from `config.interval_nanos`.
    /// For other bar types, use [`BarAggregator::with_bar_type`] or
    /// [`TickAggregatorBuilder`].
    pub fn process_batch(
        ticks: &[Tick],
        config: AggregatorConfig,
        symbol: &str,
    ) -> crate::Result<BarSeries> {
        if config.interval_nanos <= 0 {
            return Err(crate::Error::InvalidConfiguration(
                "bar interval must be positive".into(),
            ));
        }
        let first_ts = ticks.first().map_or(0, |t| t.timestamp_nanos);
        let bar_type = BarType::Time {
            interval: Duration::from_nanos(config.interval_nanos as u64),
        };
        let mut agg = BarAggregator::with_bar_type(
            bar_type,
            config.alignment,
            config.price_decimals,
            config.volume_decimals,
            config.fill_gaps,
            config.forward_fill,
            first_ts,
        );
        agg.ingest_ticks(ticks)?;

        // Finalize any in-progress bar
        if !agg.current_bar.is_empty() {
            agg.completed_bars.push(agg.current_bar.build());
        }

        let mut series = BarSeries::new(symbol, config.interval_nanos);
        for bar in agg.completed_bars {
            series.push(bar);
        }
        Ok(series)
    }
}

/// Builder for `TickAggregator`.
pub struct TickAggregatorBuilder {
    interval: Option<Duration>,
    bar_type: Option<BarType>,
    alignment: TimeAlignment,
    fill_gaps: bool,
    forward_fill: bool,
    price_decimals: u8,
    volume_decimals: u8,
    symbol: String,
    filter: Option<TickFilter>,
    computation: Option<Arc<dyn BarComputation>>,
    calendar: Option<TradingCalendar>,
}

impl Default for TickAggregatorBuilder {
    fn default() -> Self {
        TickAggregatorBuilder {
            interval: None,
            bar_type: None,
            alignment: TimeAlignment::UTC,
            fill_gaps: false,
            forward_fill: false,
            price_decimals: 8,
            volume_decimals: 0,
            symbol: String::new(),
            filter: None,
            computation: None,
            calendar: None,
        }
    }
}

impl TickAggregatorBuilder {
    /// Set the bar interval (time-based bars).
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = Some(interval);
        self
    }

    /// Set the bar type and completion strategy.
    ///
    /// Overrides any interval set via [`interval`](Self::interval).
    /// Defaults to `BarType::Time { interval: 60s }`.
    pub fn bar_type(mut self, bar_type: BarType) -> Self {
        self.bar_type = Some(bar_type);
        self
    }

    /// Set exchange-aligned time with a timezone offset in seconds.
    pub fn align_to_exchange(mut self, tz_offset: i32) -> Self {
        self.alignment = TimeAlignment::Custom(tz_offset as i64 * 1_000_000_000);
        self
    }

    /// Enable or disable gap filling.
    pub fn fill_gaps(mut self, enable: bool) -> Self {
        self.fill_gaps = enable;
        self
    }

    /// Enable or disable forward-filling for generated gap bars.
    pub fn forward_fill(mut self, enable: bool) -> Self {
        self.forward_fill = enable;
        self
    }

    /// Set the symbol.
    pub fn symbol(mut self, symbol: impl Into<String>) -> Self {
        self.symbol = symbol.into();
        self
    }

    /// Set a tick filter for outlier detection and rejection.
    pub fn with_filter(mut self, filter: TickFilter) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Set a custom bar computation strategy.
    pub fn with_computation(mut self, computation: Arc<dyn BarComputation>) -> Self {
        self.computation = Some(computation);
        self
    }

    /// Set a trading calendar for session-aware aggregation.
    pub fn with_calendar(mut self, calendar: TradingCalendar) -> Self {
        self.calendar = Some(calendar);
        self
    }

    /// Build the `TickAggregator`.
    pub fn build(self) -> crate::Result<TickAggregator> {
        let bar_type = self
            .bar_type
            .or_else(|| self.interval.map(|interval| BarType::Time { interval }))
            .ok_or_else(|| {
                crate::Error::InvalidConfiguration("interval or bar_type is required".into())
            })?;
        BarAggregator::validate_bar_type(&bar_type)?;

        let mut aggregator = BarAggregator::with_bar_type(
            bar_type,
            self.alignment,
            self.price_decimals,
            self.volume_decimals,
            self.fill_gaps,
            self.forward_fill,
            0,
        );
        if let Some(filter) = self.filter {
            aggregator = aggregator.with_filter(filter);
        }
        if let Some(computation) = self.computation {
            aggregator = aggregator.with_computation(computation);
        }
        if let Some(calendar) = self.calendar {
            aggregator = aggregator.with_calendar(calendar);
        }

        Ok(TickAggregator {
            aggregator,
            symbol: self.symbol,
        })
    }
}

/// Aggregate ticks for multiple symbols in parallel.
///
/// Each symbol's ticks are processed independently on separate rayon threads.
/// Returns a map from symbol name to its `BarSeries`.
///
/// Always uses time-based bars with the interval from `config.interval_nanos`.
/// For other bar types, use [`BarAggregator::with_bar_type`] or
/// [`TickAggregatorBuilder`].
pub fn aggregate_parallel(
    ticks_by_symbol: HashMap<String, Vec<Tick>>,
    config: AggregatorConfig,
) -> HashMap<String, crate::Result<BarSeries>> {
    use rayon::prelude::*;

    ticks_by_symbol
        .into_par_iter()
        .map(|(symbol, ticks)| {
            let result = TickAggregator::process_batch(&ticks, config.clone(), &symbol);
            (symbol, result)
        })
        .collect()
}

// SAFETY: all fields are unwind-safe: plain integers, Vec, Option, and Arc<dyn BarComputation>
// which only calls `bar.update(price, volume)` and holds no UnsafeCell.
impl UnwindSafe for BarAggregator {}
impl RefUnwindSafe for BarAggregator {}
impl UnwindSafe for TickAggregator {}
impl RefUnwindSafe for TickAggregator {}
impl UnwindSafe for TickAggregatorBuilder {}
impl RefUnwindSafe for TickAggregatorBuilder {}

/// A simple trading calendar that defines valid trading sessions.
#[derive(Clone, Debug)]
pub struct TradingCalendar {
    /// Ordered list of (start_nanos, end_nanos) trading sessions.
    sessions: Vec<(i64, i64)>,
}

impl TradingCalendar {
    /// Create a calendar, sorting sessions and merging overlaps.
    pub fn new(sessions: Vec<(i64, i64)>) -> Self {
        let mut sessions: Vec<_> = sessions
            .into_iter()
            .filter(|(start, end)| start < end)
            .collect();
        sessions.sort_unstable_by_key(|&(start, _)| start);

        let mut normalized: Vec<(i64, i64)> = Vec::with_capacity(sessions.len());
        for (start, end) in sessions {
            if let Some((_, previous_end)) = normalized.last_mut()
                && start <= *previous_end
            {
                *previous_end = (*previous_end).max(end);
            } else {
                normalized.push((start, end));
            }
        }

        TradingCalendar {
            sessions: normalized,
        }
    }

    /// Returns `true` if the given timestamp falls within a trading session.
    pub fn is_trading_time(&self, timestamp_nanos: i64) -> bool {
        self.sessions
            .binary_search_by(|&(start, end)| {
                if timestamp_nanos < start {
                    std::cmp::Ordering::Greater
                } else if timestamp_nanos >= end {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .is_ok()
    }

    /// Find the session that contains the given timestamp.
    ///
    /// Returns `(start, end)` for the matching session, or `(0, 0)` if
    /// the timestamp falls outside all sessions.
    pub fn session_at(&self, timestamp_nanos: i64) -> (i64, i64) {
        let idx = self.sessions.binary_search_by(|&(start, end)| {
            if timestamp_nanos < start {
                std::cmp::Ordering::Greater
            } else if timestamp_nanos >= end {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Equal
            }
        });
        idx.ok().map(|i| self.sessions[i]).unwrap_or((0, 0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bar_aggregator_simple() {
        let ticks = vec![
            Tick {
                timestamp_nanos: 0,
                price: 100,
                volume: 1000,
                flags: 0,
            },
            Tick {
                timestamp_nanos: 30_000_000_000,
                price: 110,
                volume: 500,
                flags: 0,
            },
        ];
        let mut agg = BarAggregator::new(60_000_000_000, TimeAlignment::UTC, 8, 0, false, false, 0);
        agg.ingest_ticks(&ticks).unwrap();
        let series = agg.finalize();
        assert_eq!(series.as_slice().len(), 1);
        let bar = series.as_slice()[0];
        assert_eq!(bar.open, 100);
        assert_eq!(bar.close, 110);
        assert_eq!(bar.high, 110);
        assert_eq!(bar.low, 100);
        assert_eq!(bar.volume, 1500);
    }

    #[test]
    fn test_builder_anchors_first_epoch_tick_without_filling_from_zero() {
        let timestamp = 1_700_000_000_000_000_000;
        let mut agg = TickAggregator::builder()
            .interval(Duration::from_secs(60))
            .build()
            .unwrap();

        agg.push_tick(Tick {
            timestamp_nanos: timestamp,
            price: 100,
            volume: 1,
            flags: 0,
        })
        .unwrap();

        let bars = agg.finalize();
        assert_eq!(bars.as_slice().len(), 1);
        assert_eq!(
            bars.as_slice()[0].timestamp_nanos,
            timestamp - timestamp.rem_euclid(60_000_000_000)
        );
    }

    #[test]
    fn test_bar_aggregator_multiple_bars() {
        let ticks = vec![
            Tick {
                timestamp_nanos: 0,
                price: 100,
                volume: 1000,
                flags: 0,
            },
            Tick {
                timestamp_nanos: 61_000_000_000,
                price: 200,
                volume: 500,
                flags: 0,
            },
        ];
        let mut agg = BarAggregator::new(60_000_000_000, TimeAlignment::UTC, 8, 0, false, false, 0);
        agg.ingest_ticks(&ticks).unwrap();
        let series = agg.finalize();
        assert_eq!(series.as_slice().len(), 2);
        assert_eq!(series.as_slice()[0].close, 100);
        assert_eq!(series.as_slice()[1].close, 200);
    }

    #[test]
    fn test_gap_filling() {
        let ticks = vec![
            Tick {
                timestamp_nanos: 0,
                price: 100,
                volume: 1000,
                flags: 0,
            },
            Tick {
                timestamp_nanos: 180_000_000_000,
                price: 200,
                volume: 500,
                flags: 0,
            },
        ];
        let mut agg = BarAggregator::new(60_000_000_000, TimeAlignment::UTC, 8, 0, true, false, 0);
        agg.ingest_ticks(&ticks).unwrap();
        let series = agg.finalize();
        let bars = series.as_slice();
        assert_eq!(bars.len(), 4);
        assert_eq!(bars[0].timestamp_nanos, 0);
        assert_eq!(bars[0].close, 100);
        assert_eq!(bars[1].close, 100);
        assert_eq!(bars[2].close, 100);
        assert_eq!(bars[3].close, 200);
    }

    #[test]
    fn test_tick_aggregator_builder() {
        let mut agg = TickAggregator::builder()
            .interval(Duration::from_secs(60))
            .symbol("AAPL")
            .build()
            .unwrap();
        agg.push_tick(Tick {
            timestamp_nanos: 0,
            price: 100,
            volume: 1000,
            flags: 0,
        })
        .unwrap();
        let series = agg.finalize();
        assert_eq!(series.symbol(), "AAPL");
        assert_eq!(series.as_slice().len(), 1);
    }

    #[test]
    fn test_process_batch() {
        let ticks = vec![Tick {
            timestamp_nanos: 0,
            price: 100,
            volume: 1000,
            flags: 0,
        }];
        let config = AggregatorConfig {
            interval_nanos: 60_000_000_000,
            alignment: TimeAlignment::UTC,
            fill_gaps: false,
            forward_fill: false,
            price_decimals: 8,
            volume_decimals: 0,
        };
        let series = TickAggregator::process_batch(&ticks, config, "AAPL").unwrap();
        assert_eq!(series.symbol(), "AAPL");
        assert_eq!(series.as_slice().len(), 1);
    }

    #[test]
    fn test_aggregate_parallel() {
        let mut map = HashMap::new();
        map.insert(
            "AAPL".to_string(),
            vec![Tick {
                timestamp_nanos: 0,
                price: 100,
                volume: 1000,
                flags: 0,
            }],
        );
        map.insert(
            "GOOG".to_string(),
            vec![Tick {
                timestamp_nanos: 0,
                price: 200,
                volume: 2000,
                flags: 0,
            }],
        );
        let config = AggregatorConfig {
            interval_nanos: 60_000_000_000,
            alignment: TimeAlignment::UTC,
            fill_gaps: false,
            forward_fill: false,
            price_decimals: 8,
            volume_decimals: 0,
        };
        let results = aggregate_parallel(map, config);
        assert_eq!(results.len(), 2);
        assert!(results.get("AAPL").unwrap().is_ok());
        assert!(results.get("GOOG").unwrap().is_ok());
    }

    #[test]
    fn test_calendar_integration() {
        let sessions = vec![(0, 60_000_000_000)];
        let cal = TradingCalendar::new(sessions);
        let tick_inside = Tick {
            timestamp_nanos: 30_000_000_000,
            price: 100,
            volume: 1000,
            flags: 0,
        };
        let tick_outside = Tick {
            timestamp_nanos: 90_000_000_000,
            price: 200,
            volume: 500,
            flags: 0,
        };

        let mut agg = BarAggregator::new(60_000_000_000, TimeAlignment::UTC, 8, 0, false, false, 0);
        agg = agg.with_calendar(cal);
        agg.ingest_ticks(&[tick_inside, tick_outside]).unwrap();
        let bars = agg.finalize();
        // Only one tick should have been processed (the outside one is skipped)
        assert_eq!(bars.as_slice().len(), 1);
        assert_eq!(bars.as_slice()[0].close, 100);
    }

    #[test]
    fn test_trading_calendar() {
        let sessions = vec![(0, 86_400_000_000_000)];
        let cal = TradingCalendar::new(sessions);
        assert!(cal.is_trading_time(0));
        assert!(cal.is_trading_time(43_200_000_000_000));
        assert!(!cal.is_trading_time(86_400_000_000_000));
        assert!(!cal.is_trading_time(100_000_000_000_000));
    }

    #[test]
    fn test_calendar_sorts_and_merges_sessions() {
        let calendar = TradingCalendar::new(vec![(20, 30), (0, 10), (8, 22), (40, 40)]);

        assert_eq!(calendar.session_at(5), (0, 30));
        assert_eq!(calendar.session_at(35), (0, 0));
        assert_eq!(calendar.session_at(40), (0, 0));
    }

    #[test]
    fn test_builder_missing_interval() {
        let result = TickAggregator::builder().build();
        assert!(result.is_err());
    }

    #[test]
    fn test_volume_bars() {
        let ticks = vec![
            Tick {
                timestamp_nanos: 0,
                price: 100,
                volume: 1000,
                flags: 0,
            },
            Tick {
                timestamp_nanos: 1,
                price: 110,
                volume: 2000,
                flags: 0,
            },
            Tick {
                timestamp_nanos: 2,
                price: 105,
                volume: 1500,
                flags: 0,
            },
        ];
        // threshold = 2500 → first bar after ticks 0+1 (3000 >= 2500)
        let mut agg = BarAggregator::with_bar_type(
            BarType::Volume { threshold: 2500 },
            TimeAlignment::UTC,
            8,
            0,
            false,
            false,
            0,
        );
        agg.ingest_ticks(&ticks).unwrap();
        let bars = agg.finalize();
        assert_eq!(bars.as_slice().len(), 2);
        // First bar: ticks 0+1 (volume 3000)
        assert_eq!(bars.as_slice()[0].open, 100);
        assert_eq!(bars.as_slice()[0].close, 110);
        assert_eq!(bars.as_slice()[0].volume, 3000);
        // Second bar (in-progress, finalized): tick 2 (volume 1500)
        assert_eq!(bars.as_slice()[1].open, 105);
        assert_eq!(bars.as_slice()[1].volume, 1500);
    }

    #[test]
    fn test_tick_bars() {
        let ticks = vec![
            Tick {
                timestamp_nanos: 0,
                price: 100,
                volume: 1000,
                flags: 0,
            },
            Tick {
                timestamp_nanos: 1,
                price: 101,
                volume: 500,
                flags: 0,
            },
            Tick {
                timestamp_nanos: 2,
                price: 102,
                volume: 700,
                flags: 0,
            },
            Tick {
                timestamp_nanos: 3,
                price: 103,
                volume: 900,
                flags: 0,
            },
        ];
        // threshold = 3 ticks per bar
        let mut agg = BarAggregator::with_bar_type(
            BarType::TickCount { threshold: 3 },
            TimeAlignment::UTC,
            8,
            0,
            false,
            false,
            0,
        );
        agg.ingest_ticks(&ticks).unwrap();
        let bars = agg.finalize();
        assert_eq!(bars.as_slice().len(), 2);
        // First bar: 3 ticks
        assert_eq!(bars.as_slice()[0].tick_count, 3);
        assert_eq!(bars.as_slice()[0].close, 102);
        // Second bar: 1 tick (in-progress)
        assert_eq!(bars.as_slice()[1].tick_count, 1);
    }

    #[test]
    fn test_dollar_bars() {
        let ticks = vec![
            Tick {
                timestamp_nanos: 0,
                price: 100,
                volume: 1000,
                flags: 0,
            }, // $100K
            Tick {
                timestamp_nanos: 1,
                price: 110,
                volume: 500,
                flags: 0,
            }, // $55K → $155K
        ];
        // threshold = $120K → first bar completes after both ticks (155K >= 120K)
        let mut agg = BarAggregator::with_bar_type(
            BarType::Dollar { threshold: 120_000 },
            TimeAlignment::UTC,
            8,
            0,
            false,
            false,
            0,
        );
        agg.ingest_ticks(&ticks).unwrap();
        assert_eq!(agg.completed_bars.len(), 1);
        assert_eq!(agg.completed_bars[0].tick_count, 2);
        assert_eq!(agg.completed_bars[0].vwap, (100 * 1000 + 110 * 500) / 1500);
    }
}
