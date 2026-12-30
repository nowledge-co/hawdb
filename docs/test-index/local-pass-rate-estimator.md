# Local Filter Pass-Rate Estimation for Vector Neighborhoods (#2967)

Owner: `hawdb-vector-planning` (`local_pass_rate::tests`)
Lane: unit (`cargo test --locked -p hawdb-vector-planning --lib local_pass_rate`)
Replay: `CARGO_INCREMENTAL=0 cargo test --locked -p hawdb-vector-planning --lib local_pass_rate`

- Purpose: Verify Beta-Binomial neighborhood pass-rate estimation against global selectivity on independent, correlated, and anti-correlated neighborhoods with identical global selectivity (held-out queries), plus cold-start fallback, update invalidation, tenant isolation, and bounded memory enforcement.
- Manual release benchmark: `CARGO_INCREMENTAL=0 cargo test --locked --release -p hawdb-vector-planning --lib bench_2967_local_pass_rate_evaluation -- --ignored --nocapture`
- Feature scope: Portable across all targets and feature sets including `wasm32-unknown-unknown`.
