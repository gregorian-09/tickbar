#![deny(missing_docs)]
#![doc(html_root_url = "https://docs.rs/tickbar")]

//! # tickbar
//!
//! High-performance tick-to-bar aggregator for financial market data.
//!
//! Converts raw trade/quote ticks into OHLCV bars with configurable
//! time alignment, gap filling, VWAP, and corporate action adjustments.
//! Processes up to **119M ticks/second** from native Rust.
//!
//! # Architecture
//!
//! tickbar processes market data through five stages:
//!
//! ```text
//!      ┌─────────────────────┐
//!      │    Tick ingestion    │  Tick / TickBuffer / MmapTickReader
//!      └──────────┬──────────┘
//!                 ▼
//!      ┌─────────────────────┐
//!      │   Pre-processing     │  TickFilter / TradeClassifier / TradingCalendar
//!      └──────────┬──────────┘
//!                 ▼
//!      ┌─────────────────────┐
//!      │  Bar aggregation     │  TickAggregator / BarAggregator / BarComputation
//!      └──────────┬──────────┘
//!                 ▼
//!      ┌─────────────────────┐
//!      │       Output         │  BarSeries (CSV / Arrow / Polars / resample)
//!      └──────────┬──────────┘
//!                 ▼
//!      ┌─────────────────────┐
//!      │  Adjustments         │  Split / dividend backward adjustment
//!      └─────────────────────┘
//! ```
//!
//! # Install
//!
//! ```toml
//! [dependencies]
//! tickbar = "0.2"
//! ```
//!
//! Optional feature flags:
//!
//! ```toml
//! [dependencies]
//! tickbar = { version = "0.2", default-features = false }   # no Python bindings
//! tickbar = { version = "0.2", features = ["arrow-export"] }  # + Arrow IPC
//! tickbar = { version = "0.2", features = ["polars-export"] } # + Polars DataFrame
//! ```
//!
//! # Long-form documentation
//!
//! The crate README is the package overview. The repository also includes an
//! Orderflow-style handbook:
//!
//! - `docs/handbook/01-core-model.md` — tick layout, fixed-point values,
//!   bar semantics, filtering, sessions, and adjustments.
//! - `docs/handbook/02-rust-api-reference.md` — public Rust APIs,
//!   feature gates, ingestion contracts, and error behavior.
//! - `docs/handbook/03-python-binding-reference.md` — Python classes,
//!   zero-copy paths, lifecycle rules, and exceptions.
//! - `docs/handbook/04-orderflow-integration.md` — intended `of_core`
//!   integration boundary.
//! - `docs/handbook/05-operational-guide.md` — replay, mmap, validation,
//!   performance, and release checks.
//!
//! # Core concepts
//!
//! ## Tick data model
//!
//! [`Tick`] is a 32-byte `repr(C)` struct with four fields:
//!
//! | Field | Type | Trade tick | Quote tick |
//! |-------|------|------------|------------|
//! | `timestamp_nanos` | `i64` | UTC nanosecond epoch | same |
//! | `price` | `i64` | Execution price | Bid price |
//! | `volume` | `i64` | Shares traded | Ask price |
//! | `flags` | `u64` | `0` | `1` |
//!
//! Quote ticks store bid/ask directly in price/volume, saving 8 bytes vs
//! a separate struct. Access via [`Tick::bid()`], [`Tick::ask()`],
//! [`Tick::spread()`], [`Tick::mid_price()`].
//!
//! ## Bar types
//!
//! | Bar type | Trigger condition | Use case |
//! |----------|------------------|----------|
//! | [`BarType::Time`] | Fixed time interval elapses | Standard charting |
//! | [`BarType::Volume`] | Cumulative volume ≥ threshold | Volume-sampled analysis |
//! | [`BarType::TickCount`] | Tick count ≥ threshold | High-frequency activity |
//! | [`BarType::Dollar`] | Σ(price×volume) ≥ threshold | Capital-risk-normalized |
//!
//! ## VWAP calculation
//!
//! VWAP = Σ(price × volume) / Σ(volume)
//!
//! Computed incrementally per bar using [`BarBuilder::vwap_numerator`]
//! and [`BarBuilder::volume_sum`]. Available on every [`Bar`] via
//! [`Bar::vwap`].
//!
//! ## Trade classification
//!
//! [`TradeClassifier`] implements the **Lee-Ready (1991)** algorithm:
//!
//! 1. **Quote rule**: If trade price > mid price → **Buy**.
//!    If trade price < mid price → **Sell**.
//! 2. **Tick rule** (when price ≈ mid): If price rose from last trade → **Buy**.
//!    If price fell → **Sell**.
//! 3. If no quote or prior trade available → **Neutral**.
//!
//! ## Tick filtering
//!
//! [`TickFilter`] validates each tick against configurable bounds:
//!
//! - `min_price` / `max_price` — absolute price range
//! - `max_volume` — maximum trade size
//! - `max_price_change` — maximum jump from previous tick
//! - `reject` — if `true`, violations return [`Error::InvalidConfiguration`];
//!   if `false`, violations are silently skipped
//!
//! ## Trading calendar
//!
//! [`TradingCalendar`] defines a set of `(start_nanos, end_nanos)` sessions.
//! Ticks outside all sessions are silently skipped. When a tick crosses a
//! session boundary, the current bar is finalized and a new one starts.
//!
//! ## Time alignment
//!
//! [`TimeAlignment`] controls where bar boundaries fall:
//!
//! - [`TimeAlignment::UTC`] — truncates to the interval boundary in UTC
//!   (produces `:00`, `:15`, `:30`, `:45` bars for a 15-min interval)
//! - [`TimeAlignment::Custom`] — applies a nanosecond offset
//!   (e.g., for exchange-local time alignment)
//!
//! ## Custom bar computation
//!
//! Implement [`BarComputation`] to define non-standard OHLCV logic.
//! The default `DefaultComputation` delegates to [`BarBuilder::update()`].
//!
//! # Feature flags
//!
//! | Feature | Description | Default |
//! |---------|-------------|---------|
//! | `python` | PyO3 bindings for maturin | yes |
//! | `arrow-export` | Arrow IPC export via [`BarSeries::to_arrow`] | no |
//! | `polars-export` | Polars DataFrame export + arrow | no |
//!
//! # Quick start
//!
//! ## Basic time bars
//!
//! ```rust
//! use tickbar::{TickAggregator, Tick};
//! use std::time::Duration;
//!
//! let mut agg = TickAggregator::builder()
//!     .interval(Duration::from_secs(60))
//!     .symbol("AAPL")
//!     .build()?;
//!
//! agg.push_tick(Tick::from_trade(0, 100.0, 1000.0))?;
//! agg.push_tick(Tick::from_trade(1_000_000_000, 100.5, 500.0))?;
//! agg.push_tick(Tick::from_trade(2_000_000_000, 101.0, 750.0))?;
//!
//! let bars = agg.finalize();
//! assert_eq!(bars.as_slice().len(), 1);
//! assert_eq!(bars.as_slice()[0].tick_count, 3);
//! # Ok::<_, tickbar::Error>(())
//! ```
//!
//! ## Volume bars
//!
//! ```rust
//! use tickbar::{BarAggregator, BarType, TimeAlignment, Tick};
//!
//! // Bar completes every 2500 units of volume
//! let mut agg = BarAggregator::with_bar_type(
//!     BarType::Volume { threshold: 2500 },
//!     TimeAlignment::UTC, 8, 0, false, false, 0,
//! );
//!
//! agg.ingest_ticks(&[
//!     Tick::from_trade(0, 100.0, 1000.0),
//!     Tick::from_trade(1, 110.0, 2000.0),  // cumulative = 3000 ≥ 2500 → bar closes
//!     Tick::from_trade(2, 105.0, 1500.0),
//! ]).unwrap();
//!
//! let bars = agg.finalize();
//! assert_eq!(bars.as_slice().len(), 2);
//! assert_eq!(bars.as_slice()[0].volume, 3000);
//! assert_eq!(bars.as_slice()[0].close, 110);
//! # Ok::<_, tickbar::Error>(())
//! ```
//!
//! ## Dollar bars
//!
//! ```rust
//! use tickbar::{BarAggregator, BarType, TimeAlignment, Tick};
//!
//! let mut agg = BarAggregator::with_bar_type(
//!     BarType::Dollar { threshold: 200_000 },
//!     TimeAlignment::UTC, 8, 0, false, false, 0,
//! );
//!
//! // tick 0: 100 × 1000 = $100K, tick 1: 110 × 1000 = $110K → total $210K ≥ $200K
//! agg.ingest_ticks(&[
//!     Tick::from_trade(0, 100.0, 1000.0),
//!     Tick::from_trade(1, 110.0, 1000.0),
//! ]).unwrap();
//!
//! assert_eq!(agg.peek_completed().len(), 1);
//! # Ok::<_, tickbar::Error>(())
//! ```
//!
//! ## Tick bars
//!
//! ```rust
//! use tickbar::{BarAggregator, BarType, TimeAlignment, Tick};
//!
//! let mut agg = BarAggregator::with_bar_type(
//!     BarType::TickCount { threshold: 3 },
//!     TimeAlignment::UTC, 8, 0, false, false, 0,
//! );
//!
//! agg.ingest_ticks(&[
//!     Tick::from_trade(0, 100.0, 1000.0),
//!     Tick::from_trade(1, 101.0, 500.0),
//!     Tick::from_trade(2, 102.0, 700.0),   // 3rd tick → bar closes
//!     Tick::from_trade(3, 103.0, 900.0),
//! ]).unwrap();
//!
//! let bars = agg.finalize();
//! assert_eq!(bars.as_slice().len(), 2);
//! assert_eq!(bars.as_slice()[0].tick_count, 3);
//! # Ok::<_, tickbar::Error>(())
//! ```
//!
//! ## With filter, calendar, and classification
//!
//! ```rust
//! use std::time::Duration;
//! use tickbar::{
//!     TickAggregator, Tick, TickFilter, TradingCalendar,
//!     TradeClassifier, TradeDirection,
//! };
//!
//! // Build aggregator with filter, calendar, and classification
//! let mut agg = TickAggregator::builder()
//!     .interval(Duration::from_secs(60))
//!     .symbol("SPY")
//!     .with_filter(TickFilter {
//!         max_price: 10_000_000,
//!         max_price_change: 50_000,
//!         ..Default::default()
//!     })
//!     .with_calendar(TradingCalendar::new(vec![
//!         (52200_000_000_000, 75600_000_000_000),
//!     ]))
//!     .build()?;
//!
//! // Classify trades
//! let mut clf = TradeClassifier::new();
//! clf.update_quote(Tick::from_quote(0, 99_000.0, 101_000.0, 1000.0, 500.0));
//!
//! let trade = Tick::from_trade(1, 101_000.0, 1000.0);
//! assert_eq!(clf.classify_trade(&trade), TradeDirection::Buy);
//! agg.push_tick(trade)?;
//!
//! // Peek at in-progress bar
//! if let Some(bar) = agg.current_bar() {
//!     println!("In progress: open={}, close={}", bar.open, bar.close);
//! }
//!
//! let bars = agg.finalize();
//! # Ok::<_, tickbar::Error>(())
//! ```
//!
//! # Batch processing
//!
//! ## From TickBuffer
//!
//! Use [`TickBuffer`] to collect ticks with configurable ordering
//! and duplicate policies, then ingest as a batch:
//!
//! ```rust
//! use tickbar::{TickAggregator, Tick, TickBuffer, DuplicatePolicy};
//! use std::time::Duration;
//!
//! let mut buf = TickBuffer::new("MSFT")
//!     .with_allow_unordered(false)
//!     .with_duplicate_policy(DuplicatePolicy::Last);
//!
//! buf.push(Tick::from_trade(0, 100.0, 1000.0))?;
//! buf.push(Tick::from_trade(1_000_000_000, 100.5, 500.0))?;
//! buf.push(Tick::from_trade(2_000_000_000, 101.0, 750.0))?;
//!
//! let mut agg = TickAggregator::builder()
//!     .interval(Duration::from_secs(60))
//!     .symbol("MSFT")
//!     .build()?;
//!
//! agg.push_ticks(buf.as_slice())?;
//! let bars = agg.finalize();
//! assert_eq!(bars.as_slice().len(), 1);
//! # Ok::<_, tickbar::Error>(())
//! ```
//!
//! ## From parallel arrays
//!
//! ```rust
//! use tickbar::{BarAggregator, TimeAlignment};
//!
//! let mut agg = BarAggregator::new(
//!     60_000_000_000, TimeAlignment::UTC, 8, 0, false, false, 0,
//! );
//!
//! let timestamps = vec![0i64, 30_000_000_000, 60_000_000_000];
//! let prices = vec![100_000_000i64, 100_500_000, 101_000_000];
//! let volumes = vec![1000i64, 500, 750];
//!
//! agg.ingest_from_arrays(&timestamps, &prices, &volumes);
//! let bars = agg.finalize();
//! assert_eq!(bars.as_slice().len(), 2);  // 1 completed + 1 in-progress
//! ```
//!
//! ## Single-shot process_batch
//!
//! ```rust
//! use std::time::Duration;
//! use tickbar::{TickAggregator, Tick, AggregatorConfig, TimeAlignment};
//!
//! let ticks = vec![
//!     Tick::from_trade(0, 100.0, 1000.0),
//!     Tick::from_trade(30_000_000_000, 100.5, 500.0),
//! ];
//!
//! let config = AggregatorConfig {
//!     interval_nanos: 60_000_000_000,
//!     alignment: TimeAlignment::UTC,
//!     fill_gaps: false,
//!     forward_fill: false,
//!     price_decimals: 8,
//!     volume_decimals: 0,
//! };
//!
//! let series = TickAggregator::process_batch(&ticks, config, "AAPL")?;
//! assert_eq!(series.as_slice().len(), 1);
//! # Ok::<_, tickbar::Error>(())
//! ```
//!
//! # Gap filling
//!
//! Enable gap filling to produce empty bars for inactive periods.
//! Generated gap bars carry the previous close through OHLC/VWAP:
//!
//! ```rust
//! use tickbar::{TickAggregator, Tick};
//! use std::time::Duration;
//!
//! let mut agg = TickAggregator::builder()
//!     .interval(Duration::from_secs(60))
//!     .fill_gaps(true)
//!     .symbol("GOOG")
//!     .build()?;
//!
//! // Tick at T=0s, next tick at T=300s — four 60s gaps in between
//! agg.push_tick(Tick::from_trade(0, 100.0, 1000.0))?;
//! agg.push_tick(Tick::from_trade(300_000_000_000, 101.0, 500.0))?;
//!
//! let bars = agg.finalize();
//! // 2 real bars + 4 gap-filled bars = 6 total
//! assert_eq!(bars.as_slice().len(), 6);
//! # Ok::<_, tickbar::Error>(())
//! ```
//!
//! # Parallel multi-symbol
//!
//! Distribute ticks by symbol, then aggregate in parallel via rayon:
//!
//! ```rust
//! use std::collections::HashMap;
//! use tickbar::{Tick, AggregatorConfig, TimeAlignment, aggregate_parallel};
//!
//! let mut ticks_by_symbol: HashMap<String, Vec<Tick>> = HashMap::new();
//! ticks_by_symbol.insert(
//!     "AAPL".into(),
//!     vec![Tick::from_trade(0, 100.0, 1000.0),
//!          Tick::from_trade(1_000_000_000, 100.5, 500.0)],
//! );
//! ticks_by_symbol.insert(
//!     "MSFT".into(),
//!     vec![Tick::from_trade(0, 200.0, 2000.0),
//!          Tick::from_trade(2_000_000_000, 201.0, 1000.0)],
//! );
//!
//! let config = AggregatorConfig {
//!     interval_nanos: 60_000_000_000,
//!     alignment: TimeAlignment::UTC,
//!     fill_gaps: false,
//!     forward_fill: false,
//!     price_decimals: 8,
//!     volume_decimals: 6,
//! };
//!
//! let results = aggregate_parallel(ticks_by_symbol, config);
//! for (symbol, result) in &results {
//!     let series = result.as_ref().unwrap();
//!     println!("{symbol}: {} bars", series.as_slice().len());
//! }
//! ```
//!
//! # Adjustments
//!
//! Apply stock splits and dividend adjustments to a completed bar series.
//! Bars with timestamps *before* an event's timestamp are adjusted backward:
//!
//! ```rust
//! use tickbar::{BarSeries, Bar, AdjustmentEvent, AdjustmentType};
//!
//! let mut series = BarSeries::new("AAPL", 60_000_000_000);
//! series.push(Bar {
//!     timestamp_nanos: 0,
//!     open: 10_000_000_000,
//!     high: 10_100_000_000,
//!     low: 9_900_000_000,
//!     close: 10_050_000_000,
//!     volume: 100_000,
//!     tick_count: 10,
//!     vwap: 10_020_000_000,
//! });
//!
//! // Event timestamp must be strictly after the bars it adjusts
//! let events = vec![AdjustmentEvent {
//!     timestamp: 60_000_000_000,
//!     adjustment_type: AdjustmentType::Split(4.0),
//! }];
//!
//! series.apply_adjustments(&events);
//! // Prices are divided by 4, volume multiplied by 4
//! assert_eq!(series.as_slice()[0].open, 2_500_000_000); // 10_000_000_000 / 4
//! assert_eq!(series.as_slice()[0].volume, 400_000);     // 100_000 * 4
//! ```
//!
//! # Memory-mapped file reader
//!
//! Read packed 32-byte `Tick` binary files via mmap:
//!
//! ```rust
//! use tickbar::{MmapTickReader, BarAggregator, TimeAlignment};
//!
//! // Assuming /tmp/ticks.bin exists with packed 32-byte Tick records
//! if let Ok(reader) = MmapTickReader::open("/tmp/ticks.bin") {
//!     let ticks: Vec<_> = reader.collect();
//!     let mut agg = BarAggregator::new(
//!         60_000_000_000, TimeAlignment::UTC, 8, 0,
//!         false, false,
//!         ticks.first().map(|t| t.timestamp_nanos).unwrap_or(0),
//!     );
//!     agg.ingest_ticks_unchecked(&ticks);
//!     let bars = agg.finalize();
//!     println!("{} bars from mmap", bars.as_slice().len());
//! }
//! ```
//!
//! # CSV export
//!
//! Write bars to CSV format:
//!
//! ```rust
//! use tickbar::{BarSeries, Bar};
//!
//! let mut series = BarSeries::new("AAPL", 60_000_000_000);
//! series.push(Bar {
//!     timestamp_nanos: 0, open: 10000, high: 10100, low: 9900,
//!     close: 10050, volume: 100000, tick_count: 10, vwap: 10020,
//! });
//!
//! let mut buf = Vec::new();
//! let mut wtr = csv::Writer::from_writer(&mut buf);
//! series.to_csv(&mut wtr)?;
//! drop(wtr);
//! let output = String::from_utf8(buf)?;
//! assert!(output.contains("10000"));  // open price in CSV
//! # Ok::<_, Box<dyn std::error::Error>>(())
//! ```
//!
//! # Resampling
//!
//! Resample a completed bar series to a wider interval (must be an integer
//! multiple of the original interval):
//!
//! ```rust
//! use tickbar::{BarSeries, Bar};
//!
//! let mut s = BarSeries::new("TEST", 60_000_000_000); // 1-min bars
//! for i in 0..4 {
//!     s.push(Bar {
//!         timestamp_nanos: i * 60_000_000_000,
//!         open: 100 + i, high: 110 + i, low: 90 + i,
//!         close: 105 + i, volume: 1000, tick_count: 5, vwap: 102 + i,
//!     });
//! }
//!
//! let resampled = s.resample(120_000_000_000).unwrap(); // → 2-min bars
//! assert_eq!(resampled.as_slice().len(), 2);
//! ```
//!
//! # Trading calendar
//!
//! Filter ticks outside of trading hours and finalize bars on session
//! boundaries:
//!
//! ```rust
//! use tickbar::{TradingCalendar, Tick};
//!
//! let cal = TradingCalendar::new(vec![
//!     (9 * 3_600_000_000_000, 16 * 3_600_000_000_000),  // 9:00-16:00 UTC
//! ]);
//!
//! let tick = Tick::from_trade(10 * 3_600_000_000_000, 100.0, 1000.0); // 10:00 UTC
//! assert!(cal.is_trading_time(tick.timestamp_nanos));
//!
//! let tick = Tick::from_trade(20 * 3_600_000_000_000, 100.0, 1000.0); // 20:00 UTC
//! assert!(!cal.is_trading_time(tick.timestamp_nanos));
//! ```
//!
//! # Python bindings
//!
//! Full Python API via maturin. All features are exposed:
//!
//! ```python
//! from tickbar import (
//!     TickAggregator, Tick, TickFilter, TickBuffer,
//!     TradingCalendar, TradeClassifier, TradeDirection,
//! )
//!
//! # Bar types
//! agg = TickAggregator(interval_secs=60)            # time bars
//! agg = TickAggregator.volume_bar(threshold=10000)   # volume bars
//! agg = TickAggregator.tick_bar(threshold=100)        # tick bars
//! agg = TickAggregator.dollar_bar(threshold=1_000_000) # dollar bars
//!
//! # Quote ticks
//! quote = Tick.from_quote(0, 99.0, 101.0)
//! print(quote.bid(), quote.ask(), quote.spread(), quote.mid_price())
//!
//! # Filter + calendar
//! flt = TickFilter()
//! flt.max_price = 1_000_000
//! agg.set_filter(flt)
//! cal = TradingCalendar([(52200_000_000_000, 75600_000_000_000)])
//! agg.set_calendar(cal)
//!
//! # Streaming iterator
//! agg.push_tick(Tick(0, 100.0, 1000.0))
//! for bar in agg:
//!     print(bar)
//!
//! # In-flight bar
//! partial = agg.current_bar()
//!
//! # Arrow export (requires arrow-export feature)
//! bars = agg.finalize()
//! bytes = bars.to_arrow_bytes()
//!
//! # Trade classification
//! clf = TradeClassifier()
//! clf.update_quote(Tick.from_quote(0, 99.0, 101.0))
//! direction = clf.classify_trade(Tick(1, 100.0, 100.0))
//! ```
//!
//! ## Zero-copy numpy ingestion
//!
//! ```python
//! import numpy as np
//! from tickbar import TickAggregator
//!
//! agg = TickAggregator(interval_secs=60)
//! ts = np.array([0, 30_000_000_000], dtype=np.int64)
//! price = np.array([100_000_000, 100_500_000], dtype=np.int64)
//! volume = np.array([1000, 500], dtype=np.int64)
//! agg.push_from_numpy(ts, price, volume)     # zero-copy
//! ```
//!
//! # Performance
//!
//! | Path | Throughput | vs pandas |
//! |------|-----------|-----------|
//! | Rust native | 119M ticks/s | 25× |
//! | Python buffer (PEP 3118) | 6.7M ticks/s | 1.4× |
//! | Python numpy | 6.5M ticks/s | 1.4× |
//! | pandas resample | 4.7M ticks/s | 1.0× |
//!
//! Benchmarked on 70K synthetic ticks from 9 S&P tickers via yfinance.
//!
//! ## Zero-copy data paths
//!
//! | Method | Copies | Best for |
//! |--------|--------|----------|
//! | `push_from_buffer()` / `push_from_numpy()` | 0 | Production Python pipelines |
//! | `push_from_bytes()` | 0 | Binary file replay |
//! | `ingest_ticks_unchecked()` | 0 | Rust hot path |
//! | `ingest_from_arrays()` | 0 | Rust slice input |
//! | `push_from_arrays()` | 1 (into Vec) | Ad-hoc Python scripts |
//!
//! # Error handling
//!
//! ```rust
//! pub enum Error {
//!     /// Ticks arrived out of chronological order.
//!     OutOfOrderTick { current: i64, previous: i64 },
//!
//!     /// Invalid configuration or tick filter violation.
//!     InvalidConfiguration(String),
//! }
//! ```
//!
//! All fallible aggregation methods return [`Result`]`<_, `[`enum@crate::Error`]`>`.
//! Use the `?` operator to propagate:
//!
//! ```rust
//! use tickbar::{TickAggregator, Tick};
//! use std::time::Duration;
//!
//! fn process(ticks: &[Tick]) -> tickbar::Result<()> {
//!     let mut agg = TickAggregator::builder()
//!         .interval(Duration::from_secs(60))
//!         .symbol("AAPL")
//!         .build()?;
//!     agg.push_ticks(ticks)?;  // propagates OutOfOrderTick
//!     Ok(())
//! }
//! ```
//!
//! # Quality and CI guarantees
//!
//! The repository CI enforces:
//!
//! - `cargo test --workspace` (46 unit + 9 integration + 18 doc tests)
//! - `cargo clippy --all-features` (zero warnings)
//! - `RUSTFLAGS="-D missing_docs" cargo doc --no-deps` (100% docs coverage)
//! - `cargo-semver-checks` on release candidates
//!
//! # Orderflow integration
//!
//! `tickbar` is designed to sit below the Orderflow `of_core` crate as the
//! optional tick-to-bar engine. `tickbar` owns aggregation mechanics and compact
//! binary layouts; `of_core` owns symbol identity, canonical market-data types,
//! data-quality flags, and strategy-facing snapshots. Keep that boundary
//! feature-gated and additive.
//!
//! # Migration guide
//!
//! ## 0.1.x → 0.2.0
//!
//! - **`process_batch` signature unchanged** — time bars only.
//!   Use [`BarAggregator::with_bar_type`] for volume/tick/dollar bars.
//! - **`BarBuilder` remains constructible** — the public field set is
//!   unchanged from `0.1.x`.
//! - **Filtered ticks** return [`Error::InvalidConfiguration`] when
//!   [`TickFilter::reject`] is enabled.
//! - **New types** — [`BarType`], [`BarComputation`], [`TradeClassifier`],
//!   [`TradeDirection`], [`TickFilter`], [`TickFilterError`],
//!   [`TradingCalendar`].
//! - **Python** — `Tick.from_quote()` classmethod, `TradeDirection`,
//!   `TradeClassifier`, `TickFilter`, `TradingCalendar`,
//!   `TickAggregator.volume_bar()/tick_bar()/dollar_bar()`,
//!   `set_filter()`, `set_calendar()`.
//!
//! # Support
//!
//! - Issues: <https://github.com/gregorian-09/tickbar/issues>
//! - Repository: <https://github.com/gregorian-09/tickbar>
//! - Crates.io: <https://crates.io/crates/tickbar>
//! - PyPI: <https://pypi.org/project/tickbar/>

mod adjustments;
mod aggregator;
mod alignment;
mod bar;
mod classification;
mod filter;
mod tick;

#[cfg(feature = "python")]
/// Foreign function interface bindings.
pub mod ffi;
/// Utility modules for fixed-point conversion and time handling.
pub mod utils;

pub use adjustments::{AdjustmentEvent, AdjustmentType};
pub use aggregator::{
    AggregatorConfig, BarAggregator, TickAggregator, TickAggregatorBuilder, TradingCalendar,
    aggregate_parallel,
};
pub use alignment::TimeAlignment;
pub use bar::{Bar, BarBuilder, BarComputation, BarSeries, BarType};
pub use classification::{TradeClassifier, TradeDirection};
pub use filter::{TickFilter, TickFilterError};
pub use tick::{DuplicatePolicy, MmapTickReader, Tick, TickBuffer, TickType};

use thiserror::Error;

/// Errors that can occur during tick aggregation.
#[derive(Error, Debug)]
pub enum Error {
    /// A tick arrived with a timestamp older than the previous tick.
    #[error("out-of-order tick: current={current}, previous={previous}")]
    OutOfOrderTick {
        /// Timestamp of the current tick.
        current: i64,
        /// Timestamp of the previous tick.
        previous: i64,
    },
    /// The provided configuration is invalid.
    #[error("invalid configuration: {0}")]
    InvalidConfiguration(String),
}

/// Alias for `Result<T, tickbar::Error>`.
pub type Result<T> = std::result::Result<T, Error>;
