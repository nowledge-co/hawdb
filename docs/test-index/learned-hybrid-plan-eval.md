# Offline Learned Hybrid Plan Selection Evaluation (#2968)

Owner: `tools/perf-bench` (`learned_hybrid_eval`)
Lane: manual offline evaluation (`cargo test --locked --manifest-path tools/perf-bench/Cargo.toml --bin learned_hybrid_eval`)
Replay: `CARGO_INCREMENTAL=0 cargo test --locked --manifest-path tools/perf-bench/Cargo.toml --bin learned_hybrid_eval && CARGO_INCREMENTAL=0 cargo run --locked --release --manifest-path tools/perf-bench/Cargo.toml --bin learned_hybrid_eval`

- Purpose: Evaluate an offline ridge-regression learned hybrid plan selector on legal forced-plan traces separated by time, dataset, query family, missing features, and out-of-distribution scale against HawDB's analytical baseline (#2963 + #2967), and publish a reproducible adopt-or-defer decision without adding any production dependency, persisted model, or default change.
- Feature scope: Independent unpublished `tools/perf-bench` workspace only.
