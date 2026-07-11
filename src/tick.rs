use memmap2::Mmap;
use smol_str::SmolStr;
use std::fs::File;
use std::path::Path;

/// Type of market data tick.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TickType {
    /// Trade (execution).
    Trade,
    /// Quote (bid/ask update).
    Quote,
}

/// Packed representation of a single market data tick — 32 bytes.
///
/// For trade ticks, `price` is the trade price and `volume` is the
/// trade volume.  For quote ticks, `price` is the bid price and
/// `volume` is the ask price (bid/ask sizes are not stored).
#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct Tick {
    /// Nanoseconds since epoch (UTC).
    pub timestamp_nanos: i64,
    /// Trade price or bid price (see [`tick_type`](Self::tick_type)).
    pub price: i64,
    /// Trade volume or ask price (see [`tick_type`](Self::tick_type)).
    pub volume: i64,
    /// Bit flags: bit 0 = 0 for trade, 1 for quote.
    pub flags: u64,
}

impl Tick {
    /// Create a `Tick` from trade data with f64 values.
    pub fn from_trade(timestamp: i64, price: f64, volume: f64) -> Self {
        Tick {
            timestamp_nanos: timestamp,
            price: price as i64,
            volume: volume as i64,
            flags: 0,
        }
    }

    /// Create a `Tick` from quote data.
    ///
    /// Stores the bid price in [`price`](Self::price) and the ask price
    /// in [`volume`](Self::volume).  Use [`bid`](Self::bid) and
    /// [`ask`](Self::ask) for type-safe access.
    pub fn from_quote(timestamp: i64, bid: f64, ask: f64, _bid_size: f64, _ask_size: f64) -> Self {
        Tick {
            timestamp_nanos: timestamp,
            price: bid as i64,
            volume: ask as i64,
            flags: 1,
        }
    }

    /// Returns the tick type.
    pub fn tick_type(&self) -> TickType {
        if self.flags & 1 == 0 {
            TickType::Trade
        } else {
            TickType::Quote
        }
    }

    /// Returns `true` if this is a trade tick.
    pub fn is_trade(&self) -> bool {
        self.flags & 1 == 0
    }

    /// Returns `true` if this is a quote tick.
    pub fn is_quote(&self) -> bool {
        self.flags & 1 != 0
    }

    /// Bid price (valid for quote ticks).
    pub fn bid(&self) -> i64 {
        self.price
    }

    /// Ask price (valid for quote ticks).
    pub fn ask(&self) -> i64 {
        self.volume
    }

    /// Spread (ask - bid), valid for quote ticks.
    pub fn spread(&self) -> i64 {
        self.volume - self.price
    }

    /// Mid price = (bid + ask) / 2, valid for quote ticks.
    pub fn mid_price(&self) -> i64 {
        (self.price + self.volume) / 2
    }

    /// Price to use for bar aggregation (mid price for quotes).
    pub fn effective_price(&self) -> i64 {
        if self.is_quote() {
            self.mid_price()
        } else {
            self.price
        }
    }

    /// Volume to use for bar aggregation (zero for quotes).
    pub fn effective_volume(&self) -> i64 {
        if self.is_quote() {
            0
        } else {
            self.volume
        }
    }
}

/// How to handle ticks with duplicate timestamps.
pub enum DuplicatePolicy {
    /// Keep the first tick, discard subsequent duplicates.
    First,
    /// Keep the last tick, overwriting earlier duplicates.
    Last,
    /// Keep all ticks (aggregate normally within the bar).
    All,
    /// Return an error on duplicate timestamps.
    Error,
}

/// Contiguous buffer of ticks for a single symbol.
pub struct TickBuffer {
    /// Sorted by timestamp.
    data: Vec<Tick>,
    /// Interned symbol string.
    symbol: SmolStr,
    /// Decimal places for price conversion.
    price_scale: u8,
    /// Decimal places for volume conversion.
    volume_scale: u8,
    /// Whether to allow out-of-order insertion.
    allow_unordered: bool,
    /// How to handle duplicate timestamps.
    duplicate_policy: DuplicatePolicy,
}

impl TickBuffer {
    /// Create a new `TickBuffer` for the given symbol.
    pub fn new(symbol: impl Into<SmolStr>) -> Self {
        TickBuffer {
            data: Vec::new(),
            symbol: symbol.into(),
            price_scale: 8,
            volume_scale: 0,
            allow_unordered: false,
            duplicate_policy: DuplicatePolicy::First,
        }
    }

    /// Push a tick into the buffer.
    ///
    /// Returns `OutOfOrderTick` if the tick's timestamp is earlier
    /// than the last tick and unordered mode is disabled.
    pub fn push(&mut self, tick: Tick) -> Result<(), super::Error> {
        if !self.allow_unordered {
            if let Some(last) = self.data.last()
                && tick.timestamp_nanos < last.timestamp_nanos
            {
                return Err(super::Error::OutOfOrderTick {
                    current: tick.timestamp_nanos,
                    previous: last.timestamp_nanos,
                });
            }
        } else {
            let pos = self
                .data
                .binary_search_by_key(&tick.timestamp_nanos, |t| t.timestamp_nanos)
                .unwrap_or_else(|e| e);
            self.data.insert(pos, tick);
            return Ok(());
        }
        self.data.push(tick);
        Ok(())
    }

    /// Return the symbol for this buffer.
    pub fn symbol(&self) -> &SmolStr {
        &self.symbol
    }

    /// Return a slice of all ticks.
    pub fn as_slice(&self) -> &[Tick] {
        &self.data
    }

    /// Consume the buffer and return the inner tick vector.
    pub fn into_inner(self) -> Vec<Tick> {
        self.data
    }

    /// Set the decimal scale for price conversion.
    pub fn with_price_scale(mut self, scale: u8) -> Self {
        self.price_scale = scale;
        self
    }

    /// Set the decimal scale for volume conversion.
    pub fn with_volume_scale(mut self, scale: u8) -> Self {
        self.volume_scale = scale;
        self
    }

    /// Enable or disable out-of-order insertion.
    pub fn with_allow_unordered(mut self, allow: bool) -> Self {
        self.allow_unordered = allow;
        self
    }

    /// Set the duplicate timestamp handling policy.
    pub fn with_duplicate_policy(mut self, policy: DuplicatePolicy) -> Self {
        self.duplicate_policy = policy;
        self
    }
}

/// Iterator over `Tick` values from a memory-mapped file.
///
/// Expects the file to contain consecutive 32-byte binary `Tick` records.
pub struct MmapTickReader {
    mmap: Mmap,
    cursor: usize,
}

impl MmapTickReader {
    /// Open and memory-map a file for tick reading.
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let file = File::open(path.as_ref())?;
        let mmap = unsafe { Mmap::map(&file)? };
        Ok(MmapTickReader { mmap, cursor: 0 })
    }

    /// Return the number of remaining ticks.
    pub fn remaining(&self) -> usize {
        let remaining_bytes = self.mmap.len().saturating_sub(self.cursor);
        remaining_bytes / 32
    }
}

impl Iterator for MmapTickReader {
    type Item = Tick;

    fn next(&mut self) -> Option<Self::Item> {
        if self.cursor + 32 > self.mmap.len() {
            return None;
        }
        let tick = unsafe { std::ptr::read(self.mmap[self.cursor..].as_ptr() as *const Tick) };
        self.cursor += 32;
        Some(tick)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tick_from_trade() {
        let t = Tick::from_trade(1_000_000, 100.5, 500.0);
        assert_eq!(t.timestamp_nanos, 1_000_000);
        assert_eq!(t.price, 100);
        assert_eq!(t.volume, 500);
    }

    #[test]
    fn test_tick_from_quote() {
        let t = Tick::from_quote(1_000_000, 100.0, 101.0, 1000.0, 500.0);
        assert_eq!(t.timestamp_nanos, 1_000_000);
        assert_eq!(t.price, 100); // bid
        assert_eq!(t.volume, 101); // ask
        assert_eq!(t.flags, 1);
        assert_eq!(t.bid(), 100);
        assert_eq!(t.ask(), 101);
        assert_eq!(t.spread(), 1);
        assert_eq!(t.mid_price(), 100);
        assert_eq!(t.effective_price(), 100);
        assert_eq!(t.effective_volume(), 0);
        assert!(t.is_quote());
        assert!(!t.is_trade());
    }

    #[test]
    fn test_tick_from_trade_type() {
        let t = Tick::from_trade(0, 150.5, 1000.0);
        assert_eq!(t.tick_type(), TickType::Trade);
        assert!(t.is_trade());
        assert!(!t.is_quote());
        assert_eq!(t.effective_price(), 150);
        assert_eq!(t.effective_volume(), 1000);
    }

    #[test]
    fn test_tick_quote_mid_price() {
        let t = Tick::from_quote(0, 99.5, 100.5, 1000.0, 500.0);
        // bid=99, ask=100 (truncated from f64)
        assert_eq!(t.mid_price(), 99);
    }

    #[test]
    fn test_tick_buffer_push_ordered() {
        let mut buf = TickBuffer::new("AAPL");
        buf.push(Tick::from_trade(0, 100.0, 1000.0)).unwrap();
        buf.push(Tick::from_trade(1_000_000_000, 101.0, 500.0))
            .unwrap();
        assert_eq!(buf.as_slice().len(), 2);
    }

    #[test]
    fn test_tick_buffer_out_of_order_rejected() {
        let mut buf = TickBuffer::new("AAPL");
        buf.push(Tick::from_trade(1_000_000_000, 100.0, 1000.0))
            .unwrap();
        let err = buf.push(Tick::from_trade(0, 101.0, 500.0));
        assert!(err.is_err());
    }

    #[test]
    fn test_tick_buffer_allow_unordered() {
        let mut buf = TickBuffer::new("AAPL").with_allow_unordered(true);
        buf.push(Tick::from_trade(1_000_000_000, 100.0, 1000.0))
            .unwrap();
        buf.push(Tick::from_trade(0, 101.0, 500.0)).unwrap();
        // Should now be sorted: [ts=0, ts=1_000_000_000]
        assert_eq!(buf.as_slice()[0].timestamp_nanos, 0);
        assert_eq!(buf.as_slice()[1].timestamp_nanos, 1_000_000_000);
    }
}
