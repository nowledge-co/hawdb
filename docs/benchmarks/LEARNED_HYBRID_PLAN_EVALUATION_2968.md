# Offline Evaluation: Learned Hybrid Plan Selection vs. Analytical Baseline (#2968)

Parent: [#2961](https://github.com/nowledge-co/hawdb/issues/2961) · Issue: [#2968](https://github.com/nowledge-co/hawdb/issues/2968)

## Decision

**DEFER — Keep the analytical hybrid cost baseline as the default.**

No production dependency, persisted model artifact, or runtime default change is introduced.

> **Scope note (`ref #2968`)**: All latencies, recall@k, and underfill metrics below are **real measured traces** executed directly on `main`'s out-of-core `SearchOutOfCoreReader` (`ExactPrefilter`, `FilteredDiskAnn`, and host-side `VectorFirstPostfilter` over unfiltered DiskANN). Because the in-engine planner changes from [#2963](https://github.com/nowledge-co/hawdb/pull/2979) (`plan_hybrid_vector_search` + in-engine `VectorFirstBatchedMembership` + direct eligible-ordinal exact scans) and [#2967](https://github.com/nowledge-co/hawdb/pull/2986) (`LocalPassRateEstimator`) live in separate non-stacked PRs not yet merged to `main`, this report compares the offline learned selector against a standalone analytical baseline over `main`'s real forced-plan executions and leaves `#2968` open (`ref #2968`) for a final re-run once `#2963` and `#2967` land.

## Experimental Protocol

- **Harness**: [`tools/perf-bench/src/bin/learned_hybrid_eval.rs`](../../tools/perf-bench/src/bin/learned_hybrid_eval.rs) (independent unpublished workspace; zero production crate dependencies).
- **Trace source**: `real_hawdb_ooc_forced_plans_exact_vs_filtered_diskann_vs_vector_first_postfilter` — every query executes all three legal plans against real HawDB out-of-core DiskANN + raw Float32 snapshots (`mem_corpus_a`: 800 docs / 64d, `mem_corpus_b_unseen`: 1,200 docs / 64d, `mem_corpus_c_ood`: 1,600 docs / 128d). `ExactPrefilter` also provides the independent exhaustive top-k reference used to compute recall@k and underfill for every plan.
- **Reproducible seed**: `0x2968_E7A1_0000_0001`.
- **Replay command** (`--release` profile):
  ```bash
  CARGO_INCREMENTAL=0 cargo test --locked --manifest-path tools/perf-bench/Cargo.toml --bin learned_hybrid_eval
  CARGO_INCREMENTAL=0 cargo run --release --locked --manifest-path tools/perf-bench/Cargo.toml --bin learned_hybrid_eval
  ```
- **Legality guard (zero ground-truth leakage)**: Legality filters plans strictly by planning-time capabilities (`exact_requested`, `raw_vectors_available`, `diskann_available`). Ground-truth local survival is never passed into legality checks or test-split features.
- **Model**: Per-plan L2-regularized (ridge) log-latency regression over 8 standardized planning-time features (`bias`, `ln(1+total_docs)`, `ln(1+eligible_docs)`, `global_pass_rate`, `local_pass_rate`, `ln(1+dim)`, `ln(1+top_k+offset)`, `global_pass_rate * ln(1+eligible_docs)`), where `local_pass_rate` comes solely from training-split SimHash buckets (falling back to global selectivity when a bucket is unseen, or `None` on missing-feature slices). Deterministic fallback to the analytical baseline triggers whenever features are missing (`None`) or any standardized feature exceeds `|z| > 3.5` (out-of-distribution).
- **Model footprint**: `328 bytes` (in-memory only, never persisted).
- **Strict train/eval separation** (verified by assertions in the harness):
  - Training: 96 real measured traces on `mem_corpus_a` (epochs `0..4`, families `vec_selective`, `vec_medium`, `vec_broad`, `vec_correlated`).
  - Evaluation: 5 disjoint splits covering future epochs (`time_split_in_dist`, 60 traces), unseen dataset (`dataset_drift_unseen`, 60 traces on 1,200-doc `mem_corpus_b_unseen`), unseen anti-correlated query family (`query_family_drift_anticorr`, 30 traces), 50% missing local features (`missing_features_50pct`, 60 traces), and higher-scale/128d OOD (`ood_scale_128d`, 40 traces on 1,600-doc 128d `mem_corpus_c_ood`, `k=25`).

## Explicit Adoption Thresholds (`--release` Measured)

| Criterion | Threshold | Observed (`--release`) | Pass? |
| --- | --- | --- | --- |
| Relative regret reduction (in-dist) | `>= 30%` | `100.0%` (`0.0084ms -> 0.0000ms`) | Pass |
| Absolute regret reduction (in-dist) | `>= 0.05 ms` | **`0.0084 ms`** (`< 0.0500 ms`) | **FAIL** |
| Max p99 latency regression (any drift split) | `<= 2%` (`1.02×`) | `<= 1.00×` across all splits | Pass |
| Max recall drop vs. analytical (any drift split) | `<= 0.005` | `0.0000` (`1.0000` across all splits) | Pass |
| Underfill increase (any split) | `<= 0.0` | `0.0` (`0.0%` across all splits) | Pass |
| Feature + inference latency | `<= 10 µs` | `0.08 µs` (`40.9 ns` feat + `38.2 ns` inf) | Pass |
| Model footprint | `<= 16 KiB` | `328 B` | Pass |

## Real Measured Results by Evaluation Split (`--release`)

| Split | Samples | Oracle p50 / p95 / p99 (ms) | Analytical p50 / p95 / p99 (ms) | Analytical Regret / Recall / Underfill | Learned p50 / p95 / p99 (ms) | Learned Regret / Recall / Underfill | Fallbacks (Missing / OOD) | Feat + Inf (ns) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `time_split_in_dist` | 60 | 0.3514 / 0.3838 / 0.3874 | 0.3636 / 0.3867 / 0.3904 | 0.0084ms / 1.0000 / 0.0% | 0.3514 / 0.3838 / 0.3874 | 0.0000ms / 1.0000 / 0.0% | 0 / 0 | 40.9 + 38.2 |
| `dataset_drift_unseen` | 60 | 0.4344 / 0.4776 / 0.4781 | 0.4351 / 0.4991 / 0.5061 | 0.0072ms / 1.0000 / 0.0% | 0.4351 / 0.4991 / 0.5061 | 0.0072ms / 1.0000 / 0.0% | 0 / 60 | 33.6 + 0.0 |
| `query_family_drift_anticorr` | 30 | 0.3568 / 0.3766 / 0.3784 | 0.3568 / 0.3766 / 0.3784 | 0.0000ms / 1.0000 / 0.0% | 0.3568 / 0.3766 / 0.3784 | 0.0000ms / 1.0000 / 0.0% | 0 / 0 | 40.4 + 38.1 |
| `missing_features_50pct` | 60 | 0.3514 / 0.3789 / 0.3800 | 0.3583 / 0.3798 / 0.3830 | 0.0065ms / 1.0000 / 0.0% | 0.3514 / 0.3789 / 0.3800 | 0.0001ms / 1.0000 / 0.0% | 29 / 0 | 30.7 + 20.2 |
| `ood_scale_128d` | 40 | 0.7160 / 0.7672 / 0.7832 | 0.7160 / 0.8599 / 0.9054 | 0.0246ms / 1.0000 / 0.0% | 0.7160 / 0.8599 / 0.9054 | 0.0246ms / 1.0000 / 0.0% | 0 / 40 | 34.3 + 0.0 |

## Key Findings & Rationale for Deferral

1. **Analytical regret is already negligible on real HawDB traces**: Across all five measured splits, the analytical baseline achieves `0.0000–0.0246 ms` mean regret, `1.0000` recall@k, and `0.0%` underfill. The learned selector saves only `0.0084 ms` in-distribution (far below the `0.0500 ms` absolute adoption gate).
2. **Unseen datasets and OOD scale trigger deterministic fallback**: On both `dataset_drift_unseen` (`60/60`) and `ood_scale_128d` (`40/40`), corpus-size / dimension z-scores exceed `|z| > 3.5` and fall back cleanly to the analytical baseline (`0` regressions), showing that a corpus-specific learned model provides zero out-of-dataset lift without continual retraining.
3. **Missing features handled safely**: On `missing_features_50pct`, `29/60` queries fell back deterministically to the analytical baseline with `1.0000` recall and `0.0%` underfill.
4. **Remaining work for `#2968`**: Once [#2963](https://github.com/nowledge-co/hawdb/pull/2979) (in-engine `plan_hybrid_vector_search` + direct eligible-ordinal exact scans + in-engine `VectorFirstBatchedMembership`) and [#2967](https://github.com/nowledge-co/hawdb/pull/2986) (`LocalPassRateEstimator`) merge to `main`, re-run this harness against the merged in-engine planner APIs to finalize `#2968`.
