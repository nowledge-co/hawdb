# Adaptive Hybrid Fusion Depth & Explicit Semantics (#2966)

Owner: `hawdb-search` (`adaptive_fusion::tests`) and `hawdb` (`api::tests::adaptive_fusion`)
Lane: unit (`cargo test --locked -p hawdb-search --lib adaptive_fusion`) and embedded API unit (`cargo test --locked -p hawdb --lib adaptive_fusion`)
Replay: `CARGO_INCREMENTAL=0 cargo test --locked -p hawdb-search --lib adaptive_fusion && CARGO_INCREMENTAL=0 cargo test --locked -p hawdb --lib adaptive_fusion`

- Purpose: Verify certified early termination for complete weighted RRF against an exhaustive two-list oracle across overlapping, disjoint, tied, zero-weight, empty, and deep cross-list winners; verify separation of truncated RRF, hard lexical match, and vector rerank; verify ordinary ANN frontiers never certify exact bounds and budget/cancellation stops never claim completeness.
- Manual release benchmark: `CARGO_INCREMENTAL=0 cargo test --locked --release -p hawdb-search --lib bench_2966_adaptive_fusion_depth_vs_fixed_window -- --ignored --nocapture`
- Feature scope: core `adaptive_fusion` is portable across all features including `wasm32-unknown-unknown`; embedded OOC snapshot tests require `vector-search`.
