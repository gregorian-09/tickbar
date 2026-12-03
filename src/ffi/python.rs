use std::panic::{RefUnwindSafe, UnwindSafe};

use crate::aggregator::{
    TickAggregator as RustTickAggregator, TradingCalendar as RustTradingCalendar,
};
use crate::bar::BarSeries as RustBarSeries;
use crate::classification::{
    TradeClassifier as RustTradeClassifier, TradeDirection as RustTradeDirection,
};
use crate::filter::TickFilter as RustTickFilter;
use crate::tick::Tick as RustTick;
use pyo3::buffer::PyBuffer;
use pyo3::prelude::*;

/// A single market data tick.
#[pyclass(name = "Tick", from_py_object)]
#[derive(Clone)]
pub struct PyTick {
    inner: RustTick,
}

#[pymethods]
impl PyTick {
    #[new]
    fn new(timestamp: i64, price: f64, volume: f64) -> Self {
        PyTick {
            inner: RustTick::from_trade(timestamp, price, volume),
        }
    }

    fn __repr__(&self) -> String {
        if self.inner.is_quote() {
            format!(
                "Tick(ts={}, bid={}, ask={}, spread={})",
                self.inner.timestamp_nanos,
                self.inner.bid(),
                self.inner.ask(),
                self.inner.spread(),
            )
        } else {
            format!(
                "Tick(ts={}, price={}, volume={})",
                self.inner.timestamp_nanos, self.inner.price, self.inner.volume
            )
        }
    }

    /// Returns `True` if this is a trade tick.
    fn is_trade(&self) -> bool {
        self.inner.is_trade()
    }

    /// Returns `True` if this is a quote tick.
    fn is_quote(&self) -> bool {
        self.inner.is_quote()
    }

    /// Bid price (valid for quote ticks).
    fn bid(&self) -> i64 {
        self.inner.bid()
    }

    /// Ask price (valid for quote ticks).
    fn ask(&self) -> i64 {
        self.inner.ask()
    }

    /// Spread = ask - bid (valid for quote ticks).
    fn spread(&self) -> i64 {
        self.inner.spread()
    }

    /// Mid price = (bid + ask) / 2 (valid for quote ticks).
    fn mid_price(&self) -> i64 {
        self.inner.mid_price()
    }

    /// Create a quote tick from bid/ask prices.
    #[staticmethod]
    fn from_quote(timestamp: i64, bid: f64, ask: f64) -> Self {
        PyTick {
            inner: RustTick::from_quote(timestamp, bid, ask, 0.0, 0.0),
        }
    }
}

/// Direction of a trade classified by the Lee-Ready algorithm.
#[pyclass(name = "TradeDirection", eq, eq_int, skip_from_py_object)]
#[derive(Clone, Copy, PartialEq)]
pub enum PyTradeDirection {
    /// Buyer-initiated trade.
    Buy,
    /// Seller-initiated trade.
    Sell,
    /// Unable to classify.
    Neutral,
}

impl From<RustTradeDirection> for PyTradeDirection {
    fn from(d: RustTradeDirection) -> Self {
        match d {
            RustTradeDirection::Buy => PyTradeDirection::Buy,
            RustTradeDirection::Sell => PyTradeDirection::Sell,
            RustTradeDirection::Neutral => PyTradeDirection::Neutral,
        }
    }
}

/// Lee-Ready trade classifier for classifying trades as buy/sell.
#[pyclass(name = "TradeClassifier")]
pub struct PyTradeClassifier {
    inner: RustTradeClassifier,
}

#[pymethods]
impl PyTradeClassifier {
    #[new]
    fn new() -> Self {
        PyTradeClassifier {
            inner: RustTradeClassifier::new(),
        }
    }

    /// Update the classifier with a quote tick.
    fn update_quote(&mut self, quote: &PyTick) {
        self.inner.update_quote(quote.inner);
    }

    /// Classify a trade tick using the Lee-Ready algorithm.
    fn classify_trade(&mut self, trade: &PyTick) -> PyTradeDirection {
        self.inner.classify_trade(&trade.inner).into()
    }

    /// Returns the last known mid price, or None.
    fn last_mid_price(&self) -> Option<i64> {
        self.inner.last_mid_price()
    }

    /// Resets all internal state.
    fn reset(&mut self) {
        self.inner.reset();
    }
}

/// Configuration for tick-level validation filters.
#[pyclass(name = "TickFilter", skip_from_py_object)]
#[derive(Clone)]
pub struct PyTickFilter {
    inner: RustTickFilter,
}

#[pymethods]
impl PyTickFilter {
    #[new]
    fn new() -> Self {
        PyTickFilter {
            inner: RustTickFilter::default(),
        }
    }

    /// Minimum allowed price (0 = disabled).
    #[getter]
    fn get_min_price(&self) -> i64 {
        self.inner.min_price
    }

    #[setter]
    fn set_min_price(&mut self, val: i64) {
        self.inner.min_price = val;
    }

    /// Maximum allowed price (0 = disabled).
    #[getter]
    fn get_max_price(&self) -> i64 {
        self.inner.max_price
    }

    #[setter]
    fn set_max_price(&mut self, val: i64) {
        self.inner.max_price = val;
    }

    /// Maximum allowed volume (0 = disabled).
    #[getter]
    fn get_max_volume(&self) -> i64 {
        self.inner.max_volume
    }

    #[setter]
    fn set_max_volume(&mut self, val: i64) {
        self.inner.max_volume = val;
    }

    /// Maximum absolute price change from previous tick (0 = disabled).
    #[getter]
    fn get_max_price_change(&self) -> i64 {
        self.inner.max_price_change
    }

    #[setter]
    fn set_max_price_change(&mut self, val: i64) {
        self.inner.max_price_change = val;
    }

    /// If True, reject violating ticks with error; if False, skip silently.
    #[getter]
    fn get_reject(&self) -> bool {
        self.inner.reject
    }

    #[setter]
    fn set_reject(&mut self, val: bool) {
        self.inner.reject = val;
    }
}

/// Trading calendar defining valid market sessions.
#[pyclass(name = "TradingCalendar")]
pub struct PyTradingCalendar {
    inner: RustTradingCalendar,
}

#[pymethods]
impl PyTradingCalendar {
    #[new]
    fn new(sessions: Vec<(i64, i64)>) -> Self {
        PyTradingCalendar {
            inner: RustTradingCalendar::new(sessions),
        }
    }

    /// Returns True if the timestamp falls within a trading session.
    fn is_trading_time(&self, timestamp_nanos: i64) -> bool {
        self.inner.is_trading_time(timestamp_nanos)
    }

    /// Returns (start, end) of the session containing the timestamp, or (0, 0).
    fn session_at(&self, timestamp_nanos: i64) -> (i64, i64) {
        self.inner.session_at(timestamp_nanos)
    }
}

/// A series of aggregated OHLCV bars.
#[pyclass(name = "BarSeries")]
pub struct PyBarSeries {
    inner: RustBarSeries,
}

#[pymethods]
impl PyBarSeries {
    fn __repr__(&self) -> String {
        format!("BarSeries({} bars)", self.inner.as_slice().len())
    }

    /// Return bars as a list of [timestamp_nanos, open, high, low, close, volume, tick_count, vwap].
    fn to_records(&self) -> Vec<[f64; 8]> {
        self.inner
            .as_slice()
            .iter()
            .map(|b| {
                [
                    b.timestamp_nanos as f64,
                    b.open as f64,
                    b.high as f64,
                    b.low as f64,
                    b.close as f64,
                    b.volume as f64,
                    b.tick_count as f64,
                    b.vwap as f64,
                ]
            })
            .collect()
    }

    fn __len__(&self) -> usize {
        self.inner.as_slice().len()
    }

    /// Serialize bars to Arrow IPC format bytes.
    ///
    /// Requires the `arrow-export` feature.  The returned bytes can
    /// be wrapped with PyArrow via
    /// `pyarrow.ipc.open_stream(io.BytesIO(bytes)).read_all()`.
    #[cfg(feature = "arrow-export")]
    fn to_arrow_bytes(&self) -> PyResult<Vec<u8>> {
        use pyo3::exceptions::PyRuntimeError;
        let batch = self
            .inner
            .to_arrow()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        let mut buf = Vec::new();
        {
            let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buf, &batch.schema())
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            writer
                .write(&batch)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            writer
                .finish()
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        }
        Ok(buf)
    }
}

// SAFETY: wraps RustTickAggregator which is manually UnwindSafe.
impl UnwindSafe for PyTickAggregator {}
impl RefUnwindSafe for PyTickAggregator {}

/// High-performance tick-to-bar aggregator.
///
/// Supports time, volume, tick-count, and dollar bars.
/// Configure filters, trading calendars, and iterate over completed bars.
#[pyclass(name = "TickAggregator")]
pub struct PyTickAggregator {
    inner: Option<RustTickAggregator>,
    bars_iter: Vec<[f64; 8]>,
    bars_idx: usize,
}

#[pymethods]
impl PyTickAggregator {
    /// Create a time-based aggregator with the given interval in seconds.
    #[new]
    fn new(interval_secs: u64) -> PyResult<Self> {
        let agg = RustTickAggregator::builder()
            .interval(std::time::Duration::from_secs(interval_secs))
            .build()
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        Ok(PyTickAggregator {
            inner: Some(agg),
            bars_iter: Vec::new(),
            bars_idx: 0,
        })
    }

    /// Create a volume-based aggregator (bar closes after threshold volume).
    #[staticmethod]
    fn volume_bar(threshold: i64) -> PyResult<Self> {
        let agg = RustTickAggregator::builder()
            .bar_type(crate::bar::BarType::Volume { threshold })
            .build()
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        Ok(PyTickAggregator {
            inner: Some(agg),
            bars_iter: Vec::new(),
            bars_idx: 0,
        })
    }

    /// Create a tick-count-based aggregator (bar closes after N ticks).
    #[staticmethod]
    fn tick_bar(threshold: u32) -> PyResult<Self> {
        let agg = RustTickAggregator::builder()
            .bar_type(crate::bar::BarType::TickCount { threshold })
            .build()
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        Ok(PyTickAggregator {
            inner: Some(agg),
            bars_iter: Vec::new(),
            bars_idx: 0,
        })
    }

    /// Create a dollar-based aggregator (bar closes after threshold dollar value).
    #[staticmethod]
    fn dollar_bar(threshold: i64) -> PyResult<Self> {
        let agg = RustTickAggregator::builder()
            .bar_type(crate::bar::BarType::Dollar { threshold })
            .build()
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        Ok(PyTickAggregator {
            inner: Some(agg),
            bars_iter: Vec::new(),
            bars_idx: 0,
        })
    }

    /// Set a tick filter on this aggregator.
    fn set_filter(&mut self, filter: &PyTickFilter) -> PyResult<()> {
        let agg = self.inner.as_mut().ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("aggregator already finalized")
        })?;
        agg.aggregator.set_filter(filter.inner.clone());
        Ok(())
    }

    /// Set a trading calendar on this aggregator.
    fn set_calendar(&mut self, calendar: &PyTradingCalendar) -> PyResult<()> {
        let agg = self.inner.as_mut().ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("aggregator already finalized")
        })?;
        agg.aggregator.set_calendar(calendar.inner.clone());
        Ok(())
    }

    fn __iter__(slf: PyRefMut<'_, Self>) -> PyRefMut<'_, Self> {
        slf
    }

    fn __next__(&mut self) -> PyResult<Option<[f64; 8]>> {
        // Drain any newly completed bars
        if let Some(ref mut agg) = self.inner {
            for bar in agg.drain_completed() {
                self.bars_iter.push([
                    bar.timestamp_nanos as f64,
                    bar.open as f64,
                    bar.high as f64,
                    bar.low as f64,
                    bar.close as f64,
                    bar.volume as f64,
                    bar.tick_count as f64,
                    bar.vwap as f64,
                ]);
            }
        }
        if self.bars_idx < self.bars_iter.len() {
            let bar = self.bars_iter[self.bars_idx];
            self.bars_idx += 1;
            Ok(Some(bar))
        } else {
            Ok(None)
        }
    }

    fn push_tick(&mut self, tick: &PyTick) -> PyResult<()> {
        self.inner
            .as_mut()
            .ok_or_else(|| pyo3::exceptions::PyValueError::new_err("aggregator already finalized"))?
            .push_tick(tick.inner)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
    }

    fn __repr__(&self) -> String {
        "TickAggregator".to_string()
    }

    /// Push a batch of ticks (Python Tick objects).
    fn push_ticks(&mut self, ticks: Vec<PyTick>) -> PyResult<()> {
        let rust_ticks: Vec<RustTick> = ticks.into_iter().map(|t| t.inner).collect();
        self.inner
            .as_mut()
            .ok_or_else(|| pyo3::exceptions::PyValueError::new_err("aggregator already finalized"))?
            .push_ticks(&rust_ticks)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
    }

    /// Push ticks from raw `bytes` containing packed Tick structs (32 bytes each).
    /// Uses the unchecked (no ordering validation) ingest for maximum speed.
    fn push_from_bytes(&mut self, data: &[u8]) -> PyResult<()> {
        let agg = self.inner.as_mut().ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("aggregator already finalized")
        })?;

        let tick_size = std::mem::size_of::<RustTick>();
        if data.len().checked_rem(tick_size) != Some(0) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "tick bytes length must be a multiple of the 32-byte Tick record size",
            ));
        }
        let ticks: Vec<RustTick> = data
            .chunks_exact(tick_size)
            .map(|record| {
                let read_i64 = |offset| {
                    let mut bytes = [0; 8];
                    bytes.copy_from_slice(&record[offset..offset + 8]);
                    i64::from_le_bytes(bytes)
                };
                let mut flag_bytes = [0; 8];
                flag_bytes.copy_from_slice(&record[24..32]);
                RustTick {
                    timestamp_nanos: read_i64(0),
                    price: read_i64(8),
                    volume: read_i64(16),
                    flags: u64::from_le_bytes(flag_bytes),
                }
            })
            .collect();
        agg.aggregator.ingest_ticks_unchecked(&ticks);
        Ok(())
    }

    /// Push ticks from three Python lists/copies of ints.
    fn push_from_arrays(
        &mut self,
        timestamps: Vec<i64>,
        prices: Vec<i64>,
        volumes: Vec<i64>,
    ) -> PyResult<()> {
        let agg = self.inner.as_mut().ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("aggregator already finalized")
        })?;
        agg.aggregator
            .ingest_from_arrays(&timestamps, &prices, &volumes);
        Ok(())
    }

    /// Push ticks from three numpy int64 arrays via __array_interface__ (zero-copy).
    fn push_from_numpy(
        &mut self,
        _py: Python<'_>,
        timestamps: Bound<'_, PyAny>,
        prices: Bound<'_, PyAny>,
        volumes: Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let agg = self.inner.as_mut().ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("aggregator already finalized")
        })?;

        fn array_ptr(obj: &Bound<'_, PyAny>) -> PyResult<*const i64> {
            let iface = obj.getattr("__array_interface__")?;
            let typestr: String = iface.get_item("typestr")?.extract()?;
            if !matches!(typestr.as_str(), "<i8" | ">i8" | "=i8") {
                return Err(pyo3::exceptions::PyTypeError::new_err(
                    "numpy inputs must use 64-bit integer arrays",
                ));
            }
            if typestr == ">i8" && cfg!(target_endian = "little")
                || typestr == "<i8" && cfg!(target_endian = "big")
            {
                return Err(pyo3::exceptions::PyTypeError::new_err(
                    "numpy inputs must use native-endian integers",
                ));
            }
            let strides = iface.get_item("strides")?;
            if !strides.is_none() {
                let strides: Vec<isize> = strides.extract()?;
                if strides.len() != 1 || strides[0] != std::mem::size_of::<i64>() as isize {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "numpy inputs must be contiguous one-dimensional arrays",
                    ));
                }
            }
            let data: (usize, bool) = iface.get_item("data")?.extract()?;
            Ok(data.0 as *const i64)
        }
        fn array_len(obj: &Bound<'_, PyAny>) -> PyResult<usize> {
            let iface = obj.getattr("__array_interface__")?;
            let shape: Vec<usize> = iface.get_item("shape")?.extract()?;
            if shape.len() != 1 {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "numpy inputs must be one-dimensional arrays",
                ));
            }
            Ok(shape[0])
        }

        let n = array_len(&timestamps)?
            .min(array_len(&prices)?)
            .min(array_len(&volumes)?);
        let ts_ptr = array_ptr(&timestamps)?;
        let pr_ptr = array_ptr(&prices)?;
        let vo_ptr = array_ptr(&volumes)?;

        if n == 0 {
            return Ok(());
        }
        if ts_ptr.is_null() || pr_ptr.is_null() || vo_ptr.is_null() {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "numpy array data pointer is null",
            ));
        }

        let timestamps = unsafe { std::slice::from_raw_parts(ts_ptr, n) };
        let prices = unsafe { std::slice::from_raw_parts(pr_ptr, n) };
        let volumes = unsafe { std::slice::from_raw_parts(vo_ptr, n) };

        agg.aggregator
            .ingest_from_arrays(timestamps, prices, volumes);
        Ok(())
    }

    /// Push ticks from three buffer-protocol arrays (numpy, memoryview, bytes, etc.).
    /// Zero-copy via the Python buffer protocol (PEP 3118).
    /// Faster than push_from_numpy because it avoids Python-level attribute access.
    fn push_from_buffer(
        &mut self,
        _py: Python<'_>,
        timestamps: PyBuffer<i64>,
        prices: PyBuffer<i64>,
        volumes: PyBuffer<i64>,
    ) -> PyResult<()> {
        let agg = self.inner.as_mut().ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("aggregator already finalized")
        })?;

        let n = timestamps
            .item_count()
            .min(prices.item_count())
            .min(volumes.item_count());

        if timestamps.dimensions() != 1
            || prices.dimensions() != 1
            || volumes.dimensions() != 1
            || !timestamps.is_c_contiguous()
            || !prices.is_c_contiguous()
            || !volumes.is_c_contiguous()
        {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "buffer inputs must be contiguous one-dimensional arrays",
            ));
        }
        if n == 0 {
            return Ok(());
        }

        // Safety: ReadOnlyCell<i64> is #[repr(transparent)] over UnsafeCell<i64>
        // which is #[repr(transparent)] over i64 – same layout & alignment.
        // We use buf_ptr() instead of as_slice() so we can truncate to min(n).
        let ts = unsafe { std::slice::from_raw_parts(timestamps.buf_ptr() as *const i64, n) };
        let pr = unsafe { std::slice::from_raw_parts(prices.buf_ptr() as *const i64, n) };
        let vo = unsafe { std::slice::from_raw_parts(volumes.buf_ptr() as *const i64, n) };

        agg.aggregator.ingest_from_arrays(ts, pr, vo);
        Ok(())
    }

    /// Returns the in-progress bar as a list [ts, o, h, l, c, v, tc, vwap], or None.
    fn current_bar(&self) -> Option<[f64; 8]> {
        self.inner
            .as_ref()
            .and_then(|agg| agg.current_bar())
            .map(|b| {
                [
                    b.timestamp_nanos as f64,
                    b.open as f64,
                    b.high as f64,
                    b.low as f64,
                    b.close as f64,
                    b.volume as f64,
                    b.tick_count as f64,
                    b.vwap as f64,
                ]
            })
    }

    /// Finalize aggregation and return the bar series.
    fn finalize(&mut self) -> PyResult<PyBarSeries> {
        let agg = self.inner.take().ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("aggregator already finalized")
        })?;
        let series = agg.finalize();
        Ok(PyBarSeries { inner: series })
    }
}

/// Register the tickbar native extension.
#[pymodule]
fn tickbar(_py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyTick>()?;
    m.add_class::<PyTradeDirection>()?;
    m.add_class::<PyTradeClassifier>()?;
    m.add_class::<PyTickFilter>()?;
    m.add_class::<PyTradingCalendar>()?;
    m.add_class::<PyBarSeries>()?;
    m.add_class::<PyTickAggregator>()?;
    Ok(())
}
