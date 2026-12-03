# Python Binding Reference

The Python binding exposes the same core model as Rust through a PyO3 extension
module. It is optimized for numpy-style integer arrays and packed binary data.

## Installation

```bash
pip install tickbar
```

Python 3.11 or newer is required by the package metadata.

## Public Classes

| Class | Purpose |
| --- | --- |
| `Tick` | trade or quote tick |
| `TickAggregator` | streaming bar aggregator |
| `BarSeries` | finalized bar container |
| `TickFilter` | validation configuration |
| `TradingCalendar` | session ranges |
| `TradeClassifier` | Lee-Ready classifier |
| `TradeDirection` | `Buy`, `Sell`, or `Neutral` |

## Tick

`Tick(timestamp, price, volume)` creates a trade tick. The values are converted
to the Rust `Tick::from_trade` representation.

```python
from tickbar import Tick

trade = Tick(0, 100.0, 500.0)
quote = Tick.from_quote(1, 99.0, 101.0)

assert trade.is_trade()
assert quote.is_quote()
assert quote.bid() == 99
assert quote.ask() == 101
assert quote.mid_price() == 100
```

For production fixed-point data, prefer array ingestion with integer arrays.
Object-based `Tick` construction is convenient but slower and converts through
Python objects.

## TickAggregator

Time bars:

```python
from tickbar import TickAggregator

agg = TickAggregator(interval_secs=60)
```

Other bar types:

```python
volume = TickAggregator.volume_bar(threshold=10_000)
ticks = TickAggregator.tick_bar(threshold=100)
dollar = TickAggregator.dollar_bar(threshold=1_000_000)
```

Lifecycle:

| Method | Behavior |
| --- | --- |
| `push_tick(Tick)` | checked single-tick ingestion |
| `push_ticks(list[Tick])` | checked object-batch ingestion |
| `push_from_arrays(ts, price, volume)` | copied list ingestion |
| `push_from_numpy(ts, price, volume)` | zero-copy numpy array ingestion |
| `push_from_buffer(ts, price, volume)` | zero-copy PEP 3118 buffer ingestion |
| `push_from_bytes(data)` | packed little-endian `Tick` records, decoded into Rust |
| `set_filter(TickFilter)` | installs validation filter |
| `set_calendar(TradingCalendar)` | installs session filter |
| `current_bar()` | returns active bar record or `None` |
| `finalize()` | consumes the native aggregator and returns `BarSeries` |

After `finalize`, further ingestion raises `ValueError`.

## Bar Records

Python bars are represented as lists/arrays in this order: `timestamp_nanos`,
`open`, `high`, `low`, `close`, `volume`, `tick_count`, `vwap`.

`current_bar()` returns one record or `None`. `BarSeries.to_records()` returns a
list of records.

## Iterator Behavior

`TickAggregator` implements the iterator protocol. Iteration drains newly
completed bars but does not finalize the current partial bar.

```python
for record in agg:
    handle_completed_bar(record)
```

Use this for streaming loops that want to emit closed bars while continuing to
ingest ticks.

## Zero-Copy Ingestion Paths

The fastest Python paths bypass `Tick` objects.

### `push_from_buffer`

Accepts objects exposing the PEP 3118 buffer protocol with `i64` elements:
numpy arrays, memoryviews over compatible buffers, and some array-like objects.

Caller obligations:

- arrays must contain signed 64-bit integers;
- arrays must be one-dimensional and C-contiguous;
- timestamps, prices, and volumes should share the same logical length;
- data must remain alive for the duration of the call;
- ticks should already be sorted by timestamp.

The method ingests up to the minimum length among the three arrays.

### `push_from_numpy`

Uses numpy `__array_interface__` to get raw pointers. Inputs must be
one-dimensional, C-contiguous, native-endian signed 64-bit arrays. It is
primarily useful when numpy arrays are already the source representation.

### `push_from_bytes`

Accepts tightly packed 32-byte Rust `Tick` records:

| Offset | Type | Field |
| ---: | --- | --- |
| 0 | little-endian `i64` | timestamp nanoseconds |
| 8 | little-endian `i64` | price or bid |
| 16 | little-endian `i64` | volume or ask |
| 24 | little-endian `u64` | flags |

Records are decoded from little-endian bytes into Rust-owned values. The input
length must be a multiple of 32; a partial trailing record raises `ValueError`.

## Filtering

```python
from tickbar import TickFilter

flt = TickFilter()
flt.min_price = 1
flt.max_price = 10_000_000
flt.max_volume = 250_000
flt.max_price_change = 50_000
flt.reject = True

agg.set_filter(flt)
```

When `reject` is true, violations raise `ValueError` through the checked
ingestion path. When false, violating ticks are skipped.

Unchecked zero-copy paths are optimized for speed and do not all apply the same
validation path as checked object ingestion. Validate upstream when using them
for production replay.

## TradingCalendar

```python
from tickbar import TradingCalendar

cal = TradingCalendar([
    (52_200_000_000_000, 75_600_000_000_000),
])

assert cal.is_trading_time(60_000_000_000_000)
agg.set_calendar(cal)
```

Sessions are nanosecond ranges. The binding does not compute exchange
holidays, daylight saving transitions, or named venues.

## TradeClassifier

```python
from tickbar import Tick, TradeClassifier, TradeDirection

clf = TradeClassifier()
clf.update_quote(Tick.from_quote(0, 99.0, 101.0))
direction = clf.classify_trade(Tick(1, 101.0, 10.0))
assert direction == TradeDirection.Buy
```

The classifier maintains quote and previous-trade state. Call `reset()` before
reusing it for a different symbol or session.

## Arrow Bytes

When the extension is built with `arrow-export`, `BarSeries.to_arrow_bytes()`
returns Arrow IPC stream bytes.

```python
import io
import pyarrow.ipc as ipc

payload = bars.to_arrow_bytes()
table = ipc.open_stream(io.BytesIO(payload)).read_all()
```

## Exceptions

| Exception | Typical cause |
| --- | --- |
| `ValueError` | invalid config, out-of-order tick, finalized aggregator reuse |
| `RuntimeError` | Arrow serialization failure |

## Performance Guidance

Use this order when throughput matters:

1. `push_from_buffer` with contiguous `int64` arrays.
2. `push_from_numpy` with contiguous numpy `int64` arrays.
3. `push_from_bytes` for packed replay files.
4. `push_from_arrays` for ordinary Python lists.
5. `push_ticks` or `push_tick` for interactive or low-rate streams.

Keep price conversion out of the hot loop. Convert dataframe columns to `int64`
once, then ingest arrays.
