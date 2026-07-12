# Rust API Reference

This page is a practical reference for the Rust public API. The rustdoc remains
the canonical generated API documentation; this handbook explains how the pieces
fit together and what behavior callers can rely on.

## Feature Flags

| Feature | Default | Adds |
| --- | --- | --- |
| `python` | yes | PyO3 extension module support |
| `arrow-export` | no | `BarSeries::to_arrow` |
| `polars-export` | no | `BarSeries::to_polars`; also enables Arrow export |

Use `default-features = false` for a Rust-only core build without PyO3.

## Public Type Inventory

Core input and buffering:

- `Tick`
- `TickType`
- `TickBuffer`
- `DuplicatePolicy`
- `MmapTickReader`

Aggregation:

- `AggregatorConfig`
- `BarAggregator`
- `TickAggregator`
- `TickAggregatorBuilder`
- `BarType`
- `BarBuilder`
- `BarComputation`
- `DefaultComputation`
- `TimeAlignment`
- `TradingCalendar`

Output:

- `Bar`
- `BarSeries`
- `AdjustmentEvent`
- `AdjustmentType`

Preprocessing:

- `TickFilter`
- `TickFilterError`
- `TradeClassifier`
- `TradeDirection`

Errors:

- `Error`
- `Result<T>`

## High-Level Streaming API

Use `TickAggregator` for normal application code.

```rust
use std::time::Duration;
use tickbar::{Tick, TickAggregator};

let mut agg = TickAggregator::builder()
    .interval(Duration::from_secs(60))
    .symbol("ESM6")
    .build()?;

agg.push_tick(Tick {
    timestamp_nanos: 0,
    price: 505_000,
    volume: 10,
    flags: 0,
})?;

let bars = agg.finalize();
# Ok::<(), tickbar::Error>(())
```

Important lifecycle rules:

- `push_tick` and `push_ticks` validate timestamp ordering;
- `drain_completed` removes completed bars without finalizing the active bar;
- `peek_completed` borrows completed bars without draining them;
- `current_bar` returns a built copy of the active partial bar;
- `finalize` consumes the aggregator and returns all completed plus active bars.

## Builder Reference

`TickAggregator::builder()` returns `TickAggregatorBuilder`.

| Method | Behavior |
| --- | --- |
| `interval(Duration)` | selects time bars |
| `bar_type(BarType)` | selects explicit time, volume, tick-count, or dollar bars |
| `align_to_exchange(i32)` | sets custom offset in seconds |
| `fill_gaps(bool)` | enables empty time-window bars |
| `forward_fill(bool)` | retained config switch; current gap bars carry previous close |
| `symbol(impl Into<String>)` | sets output `BarSeries` symbol |
| `with_filter(TickFilter)` | applies validation during ingestion |
| `with_computation(Arc<dyn BarComputation>)` | overrides bar update logic |
| `with_calendar(TradingCalendar)` | skips out-of-session ticks |
| `build()` | validates configuration and returns `TickAggregator` |

`build` fails with `Error::InvalidConfiguration` if neither `interval` nor
`bar_type` is supplied.

## Low-Level Aggregator

Use `BarAggregator` when you need direct control over bar type, symbol handling,
batch ingestion, or custom wrappers.

```rust
use tickbar::{BarAggregator, BarType, Tick, TimeAlignment};

let mut agg = BarAggregator::with_bar_type(
    BarType::Volume { threshold: 10_000 },
    TimeAlignment::UTC,
    8,
    0,
    false,
    false,
    0,
);

agg.ingest_ticks(&[
    Tick::from_trade(0, 100.0, 7_500.0),
    Tick::from_trade(1, 101.0, 2_500.0),
])?;

assert_eq!(agg.peek_completed().len(), 1);
# Ok::<(), tickbar::Error>(())
```

Main ingestion methods:

| Method | Ordering check | Filter check | Best use |
| --- | --- | --- | --- |
| `ingest_ticks` | yes | yes, when configured | ordinary safe ingestion |
| `ingest_ticks_unchecked` | no | no | pre-sorted hot path |
| `ingest_ticks_filtered` | no | yes, when configured | pre-sorted but validated path |
| `ingest_from_arrays` | no | no | parallel `&[i64]` arrays |

Unchecked methods are intentionally fast. They assume the caller has already
validated sorting and shape.

## Batch Processing

`TickAggregator::process_batch` is a convenience for one-shot time bars.

```rust
use tickbar::{AggregatorConfig, Tick, TickAggregator, TimeAlignment};

let config = AggregatorConfig {
    interval_nanos: 60_000_000_000,
    alignment: TimeAlignment::UTC,
    fill_gaps: false,
    forward_fill: false,
    price_decimals: 8,
    volume_decimals: 0,
};

let ticks = vec![Tick::from_trade(0, 100.0, 1_000.0)];
let bars = TickAggregator::process_batch(&ticks, config, "AAPL")?;
assert_eq!(bars.symbol(), "AAPL");
# Ok::<(), tickbar::Error>(())
```

For volume, tick-count, or dollar bars, use `BarAggregator::with_bar_type` or
the `TickAggregatorBuilder::bar_type` path.

## Parallel Aggregation

`aggregate_parallel` accepts a `HashMap<String, Vec<Tick>>` and processes each
symbol independently with Rayon.

Contracts:

- each symbol vector must be sorted by timestamp;
- each symbol gets its own aggregation state;
- the result map preserves per-symbol success or error;
- current implementation uses time bars from `AggregatorConfig`.

## TickBuffer

`TickBuffer` is a single-symbol staging buffer.

| Method | Purpose |
| --- | --- |
| `new(symbol)` | creates an empty buffer |
| `push(Tick)` | inserts one tick |
| `symbol()` | returns symbol |
| `as_slice()` | borrows ticks |
| `into_inner()` | consumes the buffer |
| `with_price_scale(u8)` | records intended price scale |
| `with_volume_scale(u8)` | records intended volume scale |
| `with_allow_unordered(bool)` | inserts out-of-order ticks in timestamp position |
| `with_duplicate_policy(DuplicatePolicy)` | records duplicate policy |

The duplicate-policy field is part of the public configuration surface. Current
insertion behavior primarily enforces ordering or sorted insertion.

## MmapTickReader

`MmapTickReader::open(path)` memory maps a file of tightly packed `Tick`
records. The file length should be a multiple of `size_of::<Tick>()`.

Use this for deterministic binary replay:

```rust
use tickbar::MmapTickReader;

let reader = MmapTickReader::open("/tmp/ticks.bin")?;
let ticks: Vec<_> = reader.collect();
# Ok::<(), std::io::Error>(())
```

## BarSeries

`BarSeries` owns completed bars for one symbol.

| Method | Feature | Purpose |
| --- | --- | --- |
| `new(symbol, interval_nanos)` | core | create empty series |
| `as_slice()` | core | borrow bars |
| `bars_mut()` | core | mutate owned bars |
| `into_inner()` | core | consume into `Vec<Bar>` |
| `push(Bar)` | core | append bar |
| `symbol()` | core | return symbol |
| `interval_nanos()` | core | return interval |
| `with_timezone_offset(i32)` | core | store offset metadata |
| `to_csv(&mut csv::Writer<W>)` | core | write CSV rows |
| `resample(new_interval_nanos)` | core | aggregate to wider interval |
| `to_arrow()` | `arrow-export` | create Arrow `RecordBatch` |
| `to_polars()` | `polars-export` | create Polars `DataFrame` |
| `apply_adjustments(events)` | core | backward-adjust bars |

`resample` requires the new interval to be an integer multiple of the current
interval.

## Custom Computation

Implement `BarComputation` to customize how each tick updates a `BarBuilder`.

```rust
use tickbar::{BarBuilder, BarComputation};

#[derive(Debug)]
struct CloseOnly;

impl BarComputation for CloseOnly {
    fn update(&self, bar: &mut BarBuilder, price: i64, volume: i64) {
        if bar.open.is_none() {
            bar.open = Some(price);
        }
        bar.close = price;
        bar.high = bar.high.max(price);
        bar.low = bar.low.min(price);
        bar.volume_sum += volume;
        bar.vwap_numerator += price * volume;
        bar.tick_count += 1;
    }
}
```

Custom computations must preserve any invariants downstream consumers expect:
`high >= low`, `open` set after the first tick, and VWAP numerator/volume
updated consistently when VWAP matters.

## Error Model

`Error::OutOfOrderTick { current, previous }` means a checked ingestion path saw
a timestamp older than the previously accepted timestamp.

`Error::InvalidConfiguration(String)` is used for invalid builder/config values
and filter rejections.

Library methods return `tickbar::Result<T>` where practical. Use unchecked
paths only when upstream validation is already part of the pipeline.

## Semver Notes

`0.2.0` is expected to remain additive relative to `0.1.0`. Public structs with
public fields, especially `Tick`, `Bar`, and `BarBuilder`, should not gain
private fields without an explicit breaking-release decision.
