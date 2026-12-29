# Hybrid Vector Cost Model & Direct Exact Prefilter (#2963)

Owner: `hawdb-vector-planning` (`hybrid_cost::tests`) and `hawdb` (`api::tests::hybrid_cost_model`)
Lane: unit (`cargo test --locked -p hawdb-vector-planning --lib`) and embedded API unit (`cargo test --locked -p hawdb --lib hybrid_cost_model`)
Replay: `CARGO_INCREMENTAL=0 cargo test --locked -p hawdb-vector-planning --lib && CARGO_INCREMENTAL=0 cargo test --locked -p hawdb --lib hybrid_cost_model`

- Purpose: Verify analytical cost-based plan selection across exact prefilter, filtered DiskANN, and vector-first batched membership probes; verify direct eligible-ordinal exact scan parity across empty, tiny, selective, medium, broad, skewed, offset, tie, and null-vector domains; verify fail-closed explicit exact guards, exclusion diagnostics, and typed resource-budget errors.
- Manual release benchmark: `CARGO_INCREMENTAL=0 cargo test --locked --release -p hawdb --lib bench_2963_hybrid_plan_regret_and_crossover -- --ignored --nocapture`
- Feature scope: `vector-search` for OOC DiskANN integration; analytical planner is portable across all features including `wasm32-unknown-unknown`.
