# tickbar Handbook

This handbook is written for three audiences:

- Rust users building high-throughput aggregation pipelines.
- Python users loading tick data from numpy, pandas, parquet, or binary feeds.
- Orderflow contributors wiring `tickbar` into `of_core` analytics.

## Document Map

1. [Core Model](./01-core-model.md)  
   Tick representation, fixed-point values, bar semantics, quote handling,
   calendar behavior, filtering, and corporate actions.
2. [Rust API Reference](./02-rust-api-reference.md)  
   Public Rust types, constructors, methods, feature gates, error behavior, and
   compatibility notes.
3. [Python Binding Reference](./03-python-binding-reference.md)  
   Python classes, zero-copy ingestion paths, Arrow bytes export, lifecycle
   rules, exceptions, and practical workflows.
4. [Orderflow Integration](./04-orderflow-integration.md)  
   How `tickbar` fits under `of_core`, how `CompletedBar`-style snapshots should
   map, and what the integration boundary should not assume.
5. [Operational Guide](./05-operational-guide.md)  
   Data validation, performance paths, mmap layout, replay checks, packaging,
   release gates, and troubleshooting.

## Scope and Guardrails

- `tickbar` aggregates normalized ticks into OHLCV-style bars.
- It does not fetch market data, manage sessions by exchange calendar name, or
  certify data quality on its own.
- It assumes callers choose a fixed-point scale and use it consistently.
- It can skip invalid data when configured, but it is not a substitute for feed
  certification or replay reconciliation.
- Strategy examples are educational infrastructure examples, not trading advice.

## Public Contract Summary

The core public contract is:

- `Tick` is a 32-byte `repr(C)` record.
- `Bar` is a 48-byte `repr(C)` record.
- `TickAggregator` is the high-level streaming API.
- `BarAggregator` is the lower-level engine for specialized pipelines.
- `BarSeries` is the output container and export surface.
- `TickFilter`, `TradingCalendar`, and `TradeClassifier` are preprocessing
  helpers.
- Arrow and Polars exports are optional feature-gated integrations.
- Python bindings expose the same model but use list records for bars.

## Compatibility Policy

`tickbar` is still pre-1.0, but the crate is used by downstream systems such as
Orderflow. Treat public API stability seriously:

- prefer additive APIs over renames or removals;
- keep struct-literal compatibility for public structs that already expose
  fields;
- gate ecosystem integrations behind features;
- keep binary tick/bar layouts documented when they are used by Python, mmap, or
  FFI paths;
- run semver checks against the previous released tag for release candidates.
