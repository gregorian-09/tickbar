# Operational Guide

This guide covers production and replay concerns around `tickbar`.

## Data Preconditions

For checked paths:

- ticks should be sorted by timestamp;
- out-of-order ticks return `Error::OutOfOrderTick`;
- filters can reject or skip invalid ticks;
- calendars skip out-of-session ticks.

For unchecked paths:

- sorting is caller responsibility;
- filter enforcement may be bypassed;
- malformed packed bytes can produce incorrect records;
- array shape and dtype must be validated upstream.

Use unchecked paths only after feed normalization, replay validation, or
dataframe preparation has already guaranteed the invariants.

## Binary Tick Files

Packed tick files should contain repeated 32-byte records:

| Offset | Type | Field |
| ---: | --- | --- |
| 0 | `i64` | `timestamp_nanos` |
| 8 | `i64` | `price` |
| 16 | `i64` | `volume` |
| 24 | `u64` | `flags` |

Operational recommendations:

- write little-endian records on common x86_64 systems;
- include a sidecar metadata file for symbol, scale, venue, and schema version;
- make file length a multiple of 32 bytes;
- sort by timestamp before writing;
- keep one symbol per file unless the consumer has an external symbol index.

## Replay Checklist

Before replaying into `tickbar`:

1. Confirm all timestamps are UTC nanoseconds.
2. Confirm prices and volumes use one fixed scale.
3. Confirm rows are sorted by timestamp.
4. Confirm duplicate timestamp policy upstream.
5. Confirm session ranges if using `TradingCalendar`.
6. Confirm filter thresholds use the same scale as prices and sizes.
7. Confirm quote ticks use bid in `price`, ask in `volume`, and `flags = 1`.

## Performance Paths

Rust:

- use `ingest_ticks_unchecked` for pre-sorted `&[Tick]` hot paths;
- use `ingest_from_arrays` when data is already split into parallel slices;
- use `TickAggregator` for safer application-level streaming;
- use `aggregate_parallel` when symbols are independent.

Python:

- prefer `push_from_buffer` with contiguous `int64` arrays;
- use `push_from_numpy` when arrays are already numpy-backed;
- use `push_from_bytes` for packed binary replay;
- avoid per-tick Python object calls in high-volume backtests.

## Memory and Ownership

`BarSeries` owns its bars. `as_slice` borrows them; `into_inner` consumes the
series. Python `BarSeries.to_records()` copies records into Python-managed
lists/arrays.

`current_bar()` returns a built copy of the active bar. Mutating that returned
value does not mutate the aggregator.

## CSV, Arrow, and Polars

CSV export is always available through `BarSeries::to_csv`.

Arrow export requires `arrow-export`. The Arrow schema is:

| Column | Type |
| --- | --- |
| `timestamp_nanos` | `Int64` |
| `open` | `Int64` |
| `high` | `Int64` |
| `low` | `Int64` |
| `close` | `Int64` |
| `volume` | `Int64` |
| `tick_count` | `UInt32` |
| `vwap` | `Int64` |

Polars export requires `polars-export` and creates the same logical columns.

## Release Gates

Before publishing a tickbar release:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo test --workspace --no-default-features
RUSTDOCFLAGS="-Dwarnings" cargo doc --workspace --all-features --no-deps
cargo semver-checks check-release --baseline-rev v0.1.0 --release-type minor
cargo package --allow-dirty
```

For future releases, update the baseline tag and release type deliberately.
Pre-1.0 does not mean downstream users can absorb accidental breaking changes.

## Troubleshooting

### Bars are empty

Check that ticks are inside the configured `TradingCalendar` sessions and that
filter thresholds are not skipping every tick.

### Volume is zero

Quote ticks have zero effective volume. Confirm `flags` is `0` for trades and
`1` for quotes.

### Python aggregation is slower than expected

Avoid `push_tick` in large loops. Convert columns to contiguous `int64` arrays
and use `push_from_buffer` or `push_from_numpy`.

### Out-of-order errors

Checked ingestion rejects a timestamp older than the last accepted timestamp.
Sort upstream or use a `TickBuffer` with unordered insertion if that fits the
workflow.

### Gap bars appear with previous close

That is the current `fill_gaps` behavior. Generated empty bars carry the
previous close through OHLC and VWAP with zero volume and zero tick count.
