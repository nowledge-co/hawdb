---
title: Build & Runtime Contracts
description: Building HawDB with Cargo or Bazel, host-owned memory allocators, host-provided Zstd compression, and OpenTelemetry metrics.
---

# Build & Runtime Contracts

## Building with Cargo

```bash
# Default features (full-text-search, vector-search, graph-analytics,
# background-maintenance, tokio-runtime)
cargo build --locked -p hawdb

# Minimal build (graph, SQL, WAL recovery, transactions, parameterized Cypher)
cargo build --locked -p hawdb --no-default-features

# Explicit feature selection
cargo build --locked -p hawdb --no-default-features \
  --features full-text-search,vector-search
```

See the auto-generated [Cargo Feature Flags](/reference/feature-flags/) matrix for every flag and tier.

## Building with Bazel

```bash
bazel build //:hawdb
bazel test --//:compression_test_support=true --test_output=errors //...
```

`//:hawdb_graph_text` matches `cargo build -p hawdb --no-default-features --features full-text-search`.

## Host-provided compression

The production `hawdb` Rust crate bundles **no Zstd implementation**, even with default features enabled. Rust hosts call `hawdb::compression::install_compression_backend` once at process startup before compressed reads, writes, or dictionary loading. All `Database` instances in the process share that provider; replacement is refused.

- Language bindings automatically install their independent adapter from `bindings/compression-zstd`.
- Developer CLI invocations that need compression can use `cargo run --features test-zstd --bin hawdb` or `bazel run --//:compression_test_support=true //:hawdb_cli`.
- See [`docs/ALLOCATORS.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/ALLOCATORS.md#host-provided-compression) for the full provider contract.

## Host-owned memory allocator

HawDB does not install or bundle a custom allocator. The final host binary or WASM `cdylib` selects `#[global_allocator]` (for example `mimalloc`), and HawDB's Rust allocations use it automatically. Compression providers own their foreign allocation policy.

## Optional OpenTelemetry metrics

Enable the `opentelemetry` feature for nightly/monitoring builds only. Metrics are **host-injected** through a supplied meter. HawDB records only low-cardinality counters and never installs a global provider, opens an OTLP endpoint, or exports query text, parameters, document IDs, or database paths.
