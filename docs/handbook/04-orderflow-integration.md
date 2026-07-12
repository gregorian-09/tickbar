# Orderflow Integration

`tickbar` is intended to serve the Orderflow Rust project as the reusable
tick-to-bar engine under `of_core`. The integration should keep responsibilities
separated: `tickbar` owns aggregation mechanics; `of_core` owns canonical
Orderflow schemas and strategy-facing analytics.

## Intended Boundary

`tickbar` should provide:

- normalized tick ingestion;
- time, volume, tick-count, and dollar bar construction;
- gap-bar generation for missing time windows;
- quote midpoint handling;
- optional filtering and session ranges;
- completed bar export through Rust and Python surfaces.

`of_core` should provide:

- `SymbolId` and project-wide market identity;
- `TradePrint`, `BookUpdate`, and other canonical event types;
- `AnalyticsAccumulator` session analytics;
- `CompletedBar` or equivalent Orderflow-facing bar snapshots;
- `DataQualityFlags` and runtime quality semantics;
- strategy-facing interpretation of bars and signals.

## Feature-Gated Usage

Orderflow should keep `tickbar` behind an additive Cargo feature. The current
`of_core` README documents tickbar-related methods such as:

- `AnalyticsAccumulator::with_tickbar`
- `AnalyticsAccumulator::bar_series`
- `AnalyticsAccumulator::reset_tickbar`

That is the right shape: base `of_core` users should not need PyO3, Arrow,
Polars, or tickbar-specific dependencies unless they opt in.

## Mapping TradePrint to Tick

A typical adapter from `of_core::TradePrint` to `tickbar::Tick` should preserve
integer-normalized values:

```rust
use tickbar::Tick;

fn trade_to_tick(ts_exchange_ns: i64, price: i64, size: i64) -> Tick {
    Tick {
        timestamp_nanos: ts_exchange_ns,
        price,
        volume: size,
        flags: 0,
    }
}
```

Recommended mapping:

| Orderflow field | tickbar field |
| --- | --- |
| `TradePrint::ts_exchange_ns` | `Tick::timestamp_nanos` |
| `TradePrint::price` | `Tick::price` |
| `TradePrint::size` | `Tick::volume` |
| trade event | `Tick::flags = 0` |

If a venue provides trade condition flags, correction flags, or off-exchange
tags, apply Orderflow quality and filtering logic before constructing `Tick`.

## Mapping Book Data to Quote Ticks

When `of_core` has top-of-book state, a quote tick can represent bid/ask:

```rust
use tickbar::Tick;

fn quote_to_tick(ts_exchange_ns: i64, bid: i64, ask: i64) -> Tick {
    Tick {
        timestamp_nanos: ts_exchange_ns,
        price: bid,
        volume: ask,
        flags: 1,
    }
}
```

Quote ticks update effective price through midpoint and contribute zero
effective volume. They are useful for current-bar context, but they are not a
replacement for full book analytics in Orderflow.

## Mapping Bar to CompletedBar

Orderflow-facing completed bars should copy the stable bar fields:

| tickbar `Bar` | Orderflow completed bar |
| --- | --- |
| `timestamp_nanos` | bar start timestamp |
| `open` | open |
| `high` | high |
| `low` | low |
| `close` | close |
| `volume` | total volume |
| `tick_count` | trade/update count |
| `vwap` | volume-weighted average price |

If Orderflow needs symbol identity, interval metadata, quality flags, session
ids, or source feed information, add those in the Orderflow wrapper type rather
than expanding `tickbar::Bar`.

## Quality Flags

`tickbar` has simple validation errors. Orderflow has richer
`DataQualityFlags`. Keep that layering:

- map out-of-order tick errors to `OUT_OF_ORDER`;
- map sequence gaps before tickbar ingestion to `SEQUENCE_GAP`;
- map stale feed decisions in runtime/adapters, not tickbar;
- use `TickFilter` for local bounds checks, then project the result into
  Orderflow quality state if needed.

## Session Handling

`TradingCalendar` accepts concrete nanosecond ranges. Orderflow runtime or
adapters should own named exchange calendar rules and convert them into ranges.

This keeps tickbar deterministic and easy to test. It also avoids hard-coding
venue holidays, daylight saving rules, or product-specific sessions in a small
aggregation crate.

## Recommended `of_core` Pattern

For `AnalyticsAccumulator`, the clean integration pattern is:

1. construct an optional `TickAggregator` when the `tickbar` feature is enabled;
2. convert accepted `TradePrint` records into `Tick`;
3. push ticks through checked ingestion in ordinary runtime paths;
4. expose completed bars through an Orderflow-owned `CompletedBar` type;
5. reset the tickbar state on session reset;
6. keep raw tickbar `BarSeries` access available for advanced users only if it
   does not leak unstable internals into the stable Orderflow contract.

## What Not To Couple

Avoid coupling Orderflow to:

- Python binding internals;
- Arrow or Polars types unless feature-gated at the Orderflow layer;
- tickbar's internal `BarBuilder`;
- exchange-calendar interpretation inside tickbar;
- undocumented assumptions about `forward_fill`;
- public mutable internals of `TickAggregator`.

The dependency direction should remain simple: Orderflow can depend on tickbar;
tickbar should not depend on Orderflow.
