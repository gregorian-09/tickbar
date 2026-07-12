# tickbar Documentation

This directory is the long-form documentation home for `tickbar`.

The crate README is optimized for package registries. The handbook pages here
are intentionally more exhaustive: they describe the data model, public API
contracts, Python binding behavior, integration with Orderflow `of_core`, and
operational rules for production ingestion and replay.

## Start Here

1. [Handbook Home](./handbook/README.md)
2. [Core Model](./handbook/01-core-model.md)
3. [Rust API Reference](./handbook/02-rust-api-reference.md)
4. [Python Binding Reference](./handbook/03-python-binding-reference.md)
5. [Orderflow Integration](./handbook/04-orderflow-integration.md)
6. [Operational Guide](./handbook/05-operational-guide.md)

## Documentation Shape

`tickbar` is deliberately small, but it sits on performance-sensitive market
data paths. Documentation is therefore treated as part of the public contract:

- the binary tick layout is documented for mmap and FFI producers;
- ordering, filtering, and calendar behavior are documented explicitly;
- feature-gated exports call out their Cargo features;
- Python zero-copy paths state caller obligations;
- Orderflow integration notes explain how `of_core` should use the crate.

## Version Line

The current documentation tracks the `0.2.x` crate line. `0.2.0` is intended as
an additive release over `0.1.0`; public APIs from `0.1.0` should continue to
compile unless a future release explicitly documents and approves a breaking
change.
