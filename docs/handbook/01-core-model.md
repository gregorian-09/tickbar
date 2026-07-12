# Core Model

`tickbar` turns normalized trade and quote ticks into completed OHLCV bars. The
core model is intentionally compact: callers supply sorted ticks, the aggregator
updates one mutable bar at a time, and completed bars are drained or finalized
without a dataframe dependency.

## Tick Representation

`Tick` is the normalized market-data input record.

```rust
#[repr(C)]
pub struct Tick {
    pub timestamp_nanos: i64,
    pub price: i64,
    pub volume: i64,
    pub flags: u64,
}
```

The record is 32 bytes and is suitable for tightly packed binary replay files.

| Field | Meaning for trades | Meaning for quotes |
| --- | --- | --- |
| `timestamp_nanos` | UTC nanoseconds since epoch | UTC nanoseconds since epoch |
| `price` | execution price | bid price |
| `volume` | execution size | ask price |
| `flags` | bit 0 clear | bit 0 set |

Quote ticks deliberately reuse `price` and `volume` to avoid a separate larger
quote struct. This keeps mmap and Python buffer ingestion simple, but it means
quote size is not represented in the current tick layout.

## Fixed-Point Values

Rust hot paths use integer prices and sizes. The crate does not enforce a
single scale. Instead, caller systems choose a scale and keep it consistent for
the whole stream.

Common choices:

| Asset class | Typical price scale | Example |
| --- | ---: | --- |
| US equities | 1e4 to 1e8 | `100.25 -> 10_025_000_000` at 1e8 |
| Futures | tick-size dependent | `5050.25 -> 505_025` at 1e2 |
| Crypto | 1e8 or exchange-native | `0.00123 -> 123_000` at 1e8 |
| FX | 1e5 or 1e6 | `1.08345 -> 108_345` at 1e5 |

The `Tick::from_trade` and `Tick::from_quote` helpers cast `f64` values to
`i64`. They are convenient for examples and simple Python calls. Production Rust
pipelines should usually construct `Tick` directly from already-normalized
integer feed values.

## Trade and Quote Helpers

Use these helpers to interpret the compact `Tick` layout:

| Method | Contract |
| --- | --- |
| `tick_type()` | returns `TickType::Trade` or `TickType::Quote` |
| `is_trade()` | true when bit 0 of `flags` is clear |
| `is_quote()` | true when bit 0 of `flags` is set |
| `bid()` | returns `price`; meaningful for quote ticks |
| `ask()` | returns `volume`; meaningful for quote ticks |
| `spread()` | returns `ask - bid` |
| `mid_price()` | returns integer midpoint `(bid + ask) / 2` |
| `effective_price()` | trade price or quote midpoint |
| `effective_volume()` | trade volume or zero for quotes |

Quote ticks can update price context without adding volume to bars. This is
useful when a stream interleaves quotes and trades and downstream logic wants
mid-price based partial bars.

## Bar Representation

`Bar` is the normalized output record.

```rust
#[repr(C)]
pub struct Bar {
    pub timestamp_nanos: i64,
    pub open: i64,
    pub high: i64,
    pub low: i64,
    pub close: i64,
    pub volume: i64,
    pub tick_count: u32,
    pub vwap: i64,
}
```

The timestamp is the bar start timestamp. Time bars use `[start, end)` windows.
Volume, tick-count, and dollar bars use the timestamp of the active builder as
their bar timestamp.

VWAP is computed as:

```text
sum(price * volume) / sum(volume)
```

When volume is zero, `BarBuilder::build` uses the close price as the VWAP. Quote
ticks therefore do not create volume but can still move OHLC values through
their midpoint when ingested.

## Bar Types

`BarType` defines completion policy.

| Variant | Completion rule | Primary use |
| --- | --- | --- |
| `Time { interval }` | next tick reaches/exceeds the time window end | charting, candle analytics |
| `Volume { threshold }` | accumulated volume reaches threshold | volume-normalized sampling |
| `TickCount { threshold }` | tick count reaches threshold | activity-normalized sampling |
| `Dollar { threshold }` | accumulated `price * volume` reaches threshold | notional-normalized sampling |

Time bars are aligned through `TimeAlignment`. Non-time bars complete after the
tick that crosses the threshold.

## Time Alignment

`TimeAlignment::UTC` aligns bar starts to UTC interval boundaries.

`TimeAlignment::Custom(offset_ns)` shifts timestamps by `offset_ns` before
truncation and then shifts them back. This is useful for exchange-local
boundaries when the caller already knows the offset.

The crate does not include named exchange calendars or daylight-saving logic.
For production exchange sessions, callers should precompute `(start, end)`
session ranges and pass them through `TradingCalendar`.

## Trading Calendar

`TradingCalendar` stores ordered `(start_nanos, end_nanos)` sessions.

Behavior:

- ticks outside all sessions are skipped;
- ticks inside sessions are aggregated normally;
- when a tick enters a different session, the current bar is finalized and a
  new bar starts;
- `session_at` returns `(0, 0)` when no session contains the timestamp.

Callers are responsible for constructing non-overlapping, sorted sessions. The
implementation uses binary search and assumes the caller-provided ranges are
appropriate for that search model.

## Filtering

`TickFilter` validates ticks before aggregation.

| Field | Disabled value | Violation |
| --- | ---: | --- |
| `min_price` | `0` | effective price below minimum |
| `max_price` | `0` | effective price above maximum |
| `max_volume` | `0` | effective volume above maximum |
| `max_price_change` | `0` | absolute change from previous price too large |
| `reject` | n/a | error when true; skip when false |

When `reject` is true, the aggregator returns `Error::InvalidConfiguration`
with the filter error text. When `reject` is false, violating ticks are skipped.

## Gap Filling

When `fill_gaps` is enabled for time bars, empty bars are emitted for missing
time windows. The current implementation carries the previous completed close
into open, high, low, close, and VWAP, with zero volume and zero tick count.

`forward_fill` is present in configuration and builder surfaces for
compatibility with downstream APIs. In the current implementation, generated
gap bars use the previous close whenever `fill_gaps` is enabled.

## Corporate Actions

`AdjustmentEvent` applies split or dividend adjustments to an existing
`BarSeries`.

- `AdjustmentType::Split(ratio)` divides historical prices by `ratio` and
  multiplies historical volume by `ratio`.
- `AdjustmentType::Dividend(amount)` subtracts `amount` from historical prices.
- Bars strictly before the event timestamp are adjusted.
- Events are processed in reverse chronological order.

This is a backward-adjustment helper for completed bars. It does not mutate raw
ticks, and it does not fetch or validate corporate-action data.
