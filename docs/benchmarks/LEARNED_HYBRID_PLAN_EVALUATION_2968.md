# Offline Evaluation: Learned Hybrid Plan Selection vs. Analytical Baseline (#2968)

Parent: [#2961](https://github.com/nowledge-co/hawdb/issues/2961) · Issue: [#2968](https://github.com/nowledge-co/hawdb/issues/2968)

## Decision

**DEFER — Keep the analytical hybrid cost baseline as the default.**

No production dependency, persisted model artifact, or runtime default change is introduced.

> **Scope note (`ref #2968`)**: All latencies, recall@k, underfill, and execution-path telemetry below are **real measured traces** executed directly on `main`'s out-of-core `SearchOutOfCoreReader` comparing three **request strategies** (`exact_prefilter_request`, `filtered_diskann_request`, and `vector_first_postfilter_request`). Because the in-engine planner changes from [#2963](https://github.com/nowledge-co/hawdb/pull/2979) (`plan_hybrid_vector_search` + in-engine `VectorFirstBatchedMembership` + direct eligible-ordinal exact scans) and [#2967](https://github.com/nowledge-co/hawdb/pull/2986) (`LocalPassRateEstimator`) live in separate non-stacked PRs, this report compares the offline learned selector against a standalone analytical baseline over `main`'s real request strategies and leaves `#2968` open (`ref #2968`) for a final re-run once `#2963` and `#2967` land.

## Experimental Protocol

- **Harness**: [`tools/perf-bench/src/bin/learned_hybrid_eval.rs`](../../tools/perf-bench/src/bin/learned_hybrid_eval.rs) (independent unpublished workspace; zero production crate dependencies).
- **Trace source**: `real_hawdb_ooc_request_strategies_with_execution_diagnostics_and_order_rotation` — every query executes all three legal **request strategies** against real HawDB out-of-core DiskANN + raw Float32 snapshots sized above DiskANN's small-domain adaptive-exact threshold (`beam * max_degree / 3 ≈ 2,730` for default `beam = 256, max_degree = 32`):
  - `mem_corpus_a`: 3,600 docs / 64d / 8 clusters
  - `mem_corpus_b_unseen`: 4,200 docs / 64d / 10 clusters
  - `mem_corpus_c_ood`: 4,800 docs / 128d / 12 clusters
- **Request strategies compared**:
  1. `exact_prefilter_request`: `SearchCandidateRequest::vector(...).with_exact_vector_search()` (executes `scalar_vector_segment_scan` / `exact_scalar_flat`; also provides the exhaustive top-k reference oracle for recall@k and underfill).
  2. `filtered_diskann_request`: ordinary `SearchCandidateRequest::vector(...)` with metadata filter pushdown. Every sample captures `executed_backend`, `classified_path`, `fallback_reasons`, and `candidate_scan_adaptive_exact_scan_count` via `SearchCandidateOutput::execution_diagnostics()` so pure DiskANN graph traversal (`filtered_diskann`, `adaptive_exact_scan_count == 0`) is separated from adaptive exact completion (`diskann_adaptive_exact`, `adaptive_exact_scan_count > 0`).
  3. `vector_first_postfilter_request`: ordinary unfiltered DiskANN top-window retrieval (`max(4*k, 32)`) followed by host-side eligible-ID membership filtering (also capturing per-sample backend, fallback reasons, and adaptive exact completion count).
- **Execution-order rotation**: To detect cache-order bias, every query rotates the three request strategies across a 3-way Latin square (`exact_first`: `exact -> filtered -> postfilter`, `filtered_first`: `filtered -> postfilter -> exact`, `postfilter_first`: `postfilter -> exact -> filtered`).
- **Reproducible seed**: `0x2968_E7A1_0000_0001`.
- **Replay commands** (`--release` profile):
  ```bash
  CARGO_INCREMENTAL=0 cargo test --locked --manifest-path tools/perf-bench/Cargo.toml --bin learned_hybrid_eval
  CARGO_INCREMENTAL=0 cargo clippy --locked --manifest-path tools/perf-bench/Cargo.toml --bin learned_hybrid_eval --all-targets -- -D warnings
  CARGO_INCREMENTAL=0 cargo run --release --locked --manifest-path tools/perf-bench/Cargo.toml --bin learned_hybrid_eval
  ```
- **Legality guard (zero ground-truth leakage)**: Legality filters strategies strictly by planning-time capabilities (`exact_requested`, `raw_vectors_available`, `diskann_available`). Ground-truth local survival is never passed into legality checks or test-split features.
- **Model**: Per-strategy L2-regularized (ridge) log-latency regression over 8 standardized planning-time features (`bias`, `ln(1+total_docs)`, `ln(1+eligible_docs)`, `global_pass_rate`, `local_pass_rate`, `ln(1+dim)`, `ln(1+top_k+offset)`, `global_pass_rate * ln(1+eligible_docs)`), where `local_pass_rate` comes solely from training-split SimHash buckets (falling back to global selectivity when a bucket is unseen, or `None` on missing-feature slices). Deterministic fallback to the analytical baseline triggers whenever features are missing (`None`) or any standardized feature exceeds `|z| > 3.5` (out-of-distribution).
- **Model footprint**: `328 bytes` (in-memory only, never persisted).
- **Strict train/eval separation** (verified by assertions in the harness):
  - Training: 96 real measured traces on `mem_corpus_a` (epochs `0..4`, families `vec_selective`, `vec_medium`, `vec_broad`, `vec_correlated`).
  - Evaluation: 5 disjoint splits covering future epochs (`time_split_in_dist`, 60 traces), unseen dataset (`dataset_drift_unseen`, 60 traces on 4,200-doc `mem_corpus_b_unseen`), unseen anti-correlated query family (`query_family_drift_anticorr`, 30 traces), 50% missing local features (`missing_features_50pct`, 60 traces), and higher-scale/128d OOD (`ood_scale_128d`, 40 traces on 4,800-doc 128d `mem_corpus_c_ood`, `k=25`).

## Small-Eligible-Domain Adaptive-Completion Control (`--release`)

On `mem_corpus_a` (`3,600` docs), `filtered_diskann_request` cleanly separates adaptive exact completion from pure DiskANN graph traversal:

| Control Slice | Filter | Eligible Docs | Samples | Executed Backend | Classified Path | Pure Graph / Adaptive Exact | Total `adaptive_exact_scan_count` | Fallbacks |
| --- | --- | ---: | ---: | --- | --- | --- | ---: | ---: |
| Small eligible domain | `f_small_adaptive` | 360 | 6 | `hawdb_diskann_out_of_core_candidate_graph` (6) | `diskann_adaptive_exact` (6) | `0 / 6` | 6 | 0 |
| Large eligible domain | `f_broad` | 3,240 | 6 | `hawdb_diskann_out_of_core_candidate_graph` (6) | `filtered_diskann` (6) | `6 / 0` | 0 | 0 |

## Execution-Order Rotation Cache-Bias Check (`--release`)

Aggregated across all 250 evaluation samples rotated across all 3 orders:

| Execution Order | Samples | `exact_prefilter_request` p50 / mean (ms) | `filtered_diskann_request` p50 / mean (ms) | `vector_first_postfilter_request` p50 / mean (ms) |
| --- | ---: | --- | --- | --- |
| `exact_first` | 84 | 2.0484 / 2.3117 | 1.0659 / 1.1088 | 0.8908 / 0.9733 |
| `filtered_first` | 83 | 2.0140 / 2.3449 | 1.0583 / 1.1097 | 0.8855 / 0.9566 |
| `postfilter_first` | 83 | 2.0169 / 2.3313 | 1.0650 / 1.1150 | 0.8834 / 0.9678 |

Strategy p50 and mean latencies vary by `< 1.7%` across execution orders, ruling out cache-order bias.

## Explicit Adoption Thresholds (`--release` Measured)

| Criterion | Threshold | Observed (`--release`) | Pass? |
| --- | --- | --- | --- |
| Relative regret reduction (in-dist) | `>= 30%` | `97.2%` (`0.0290ms -> 0.0008ms`) | Pass |
| Absolute regret reduction (in-dist) | `>= 0.05 ms` | **`0.0282 ms`** (`< 0.0500 ms`) | **FAIL** |
| Max p99 latency regression (any drift split) | `<= 2%` (`1.02×`) | `<= 1.00×` across all splits | Pass |
| Max recall drop vs. analytical (any drift split) | `<= 0.005` | **`0.0333` in-dist, `1.0000` anti-corr, `0.0217` missing** | **FAIL** |
| Underfill increase (any split) | `<= 0.0` | **`+13.3%` in-dist, `+100.0%` anti-corr, `+8.3%` missing** | **FAIL** |
| Feature + inference latency | `<= 10 µs` | `0.08 µs` (`42.8 ns` feat + `40.5 ns` inf) | Pass |
| Model footprint | `<= 16 KiB` | `328 B` | Pass |

## Real Measured Results by Evaluation Split (`--release`)

| Split | Samples | Oracle p50 / p95 / p99 (ms) | Analytical p50 / p95 / p99 (ms) | Analytical Regret / Recall / Underfill | Learned p50 / p95 / p99 (ms) | Learned Regret / Recall / Underfill | Fallbacks (Missing / OOD) | Feat + Inf (ns) |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- |
| `time_split_in_dist` | 60 | 0.8530 / 1.0896 / 1.1374 | 0.8583 / 1.1086 / 1.1425 | 0.0290ms / 1.0000 / 0.0% | 0.8476 / 0.9121 / 0.9203 | 0.0008ms / 0.9667 / 13.3% | 0 / 0 | 42.8 + 40.5 |
| `dataset_drift_unseen` | 60 | 0.8962 / 0.9458 / 0.9563 | 0.9852 / 1.1542 / 1.1676 | 0.1065ms / 1.0000 / 0.0% | 0.9852 / 1.1542 / 1.1676 | 0.1065ms / 1.0000 / 0.0% | 0 / 60 | 34.6 + 0.0 |
| `query_family_drift_anticorr` | 30 | 0.9816 / 1.0426 / 1.0429 | 0.9816 / 1.0426 / 1.0429 | 0.0000ms / 1.0000 / 0.0% | 0.8908 / 0.9533 / 1.0155 | 0.0000ms / 0.0000 / 100.0% | 0 / 0 | 41.9 + 40.0 |
| `missing_features_50pct` | 60 | 0.8616 / 1.0946 / 1.1349 | 0.8714 / 1.1067 / 1.1349 | 0.0218ms / 1.0000 / 0.0% | 0.8636 / 1.0974 / 1.1139 | 0.0174ms / 0.9783 / 8.3% | 30 / 0 | 31.2 + 20.0 |
| `ood_scale_128d` | 40 | 1.3750 / 1.6147 / 1.7203 | 1.5489 / 1.8116 / 1.8563 | 0.0873ms / 1.0000 / 0.0% | 1.5489 / 1.8116 / 1.8563 | 0.0873ms / 1.0000 / 0.0% | 0 / 40 | 36.4 + 0.0 |

## Executed Backend Breakdown & Pure-Graph vs. Adaptive-Exact Separation (`--release`)

Across all 250 evaluation samples:
- `exact_prefilter_request`: `250/250` `scalar_vector_segment_scan` (`exact_scalar_flat`), `0` fallbacks.
- `vector_first_postfilter_request`: `250/250` `hawdb_diskann_out_of_core_candidate_graph` (**100% pure DiskANN graph traversal**, `0` adaptive exact scans, `0` fallbacks).
- `filtered_diskann_request`: `250/250` `hawdb_diskann_out_of_core_candidate_graph` (`0` fallbacks), split between **pure DiskANN graph traversal** (`110/250`) and **adaptive exact completion** (`140/250`, `candidate_scan_adaptive_exact_scan_count == 1` each):

| Split | `filtered_diskann_request` Pure Graph / Adaptive Exact | Pure-Graph Subset (`n`): Analytical vs. Learned (Regret / Recall / Underfill) | Mixed/Adaptive Subset (`n`): Analytical vs. Learned (Regret / Recall / Underfill) |
| --- | --- | --- | --- |
| `time_split_in_dist` | `30 / 30` | `n=30`: `0.0000ms / 1.0000 / 0.0%` vs `0.0000ms / 1.0000 / 0.0%` | `n=30`: `0.0581ms / 1.0000 / 0.0%` vs `0.0015ms / 0.9333 / 26.7%` |
| `dataset_drift_unseen` | `30 / 30` | `n=30`: `0.0298ms / 1.0000 / 0.0%` vs `0.0298ms / 1.0000 / 0.0%` | `n=30`: `0.1831ms / 1.0000 / 0.0%` vs `0.1831ms / 1.0000 / 0.0%` |
| `query_family_drift_anticorr` | `0 / 30` | `n=0` | `n=30`: `0.0000ms / 1.0000 / 0.0%` vs `0.0000ms / 0.0000 / 100.0%` |
| `missing_features_50pct` | `30 / 30` | `n=30`: `0.0000ms / 1.0000 / 0.0%` vs `0.0000ms / 1.0000 / 0.0%` | `n=30`: `0.0435ms / 1.0000 / 0.0%` vs `0.0348ms / 0.9567 / 16.7%` |
| `ood_scale_128d` | `20 / 20` | `n=20`: `0.1746ms / 1.0000 / 0.0%` vs `0.1746ms / 1.0000 / 0.0%` | `n=20`: `0.0000ms / 1.0000 / 0.0%` vs `0.0000ms / 1.0000 / 0.0%` |

## Key Findings & Rationale for Deferral

1. **Latency-only learned selection sacrifices recall and causes severe underfill**: Because unfiltered pure-graph `vector_first_postfilter_request` (`~0.88 ms`) is faster than `filtered_diskann_request` (`~1.06 ms`), the latency-only learned regressor picks `vector_first_postfilter_request` on selective and anti-correlated queries where the bounded host window underfills — dropping recall from `1.0000 -> 0.9667` (`13.3%` underfill) in-distribution and collapsing recall from `1.0000 -> 0.0000` (`100.0%` underfill) on `query_family_drift_anticorr`. The analytical baseline keeps `1.0000` recall and `0.0%` underfill on every split.
2. **Zero pure-graph benefit in-distribution**: On the pure-graph subset of `time_split_in_dist` (`30/60` samples where both `filtered_diskann_request` and `vector_first_postfilter_request` executed pure DiskANN traversal), both the analytical baseline and the learned selector achieve `0.0000 ms` regret, `1.0000` recall, and `0.0%` underfill.
3. **Unseen datasets and OOD scale trigger deterministic fallback**: On both `dataset_drift_unseen` (`60/60`) and `ood_scale_128d` (`40/40`), corpus-size / dimension z-scores exceed `|z| > 3.5` and fall back cleanly to the analytical baseline (`0` regressions), showing that a corpus-specific learned model provides zero out-of-dataset lift without continual retraining.
4. **No execution-order cache bias**: Rotating `exact -> filtered -> postfilter` across all 3 Latin-square orders keeps per-strategy p50/mean latency within `< 1.7%`.
5. **Remaining work for `#2968`**: Once [#2963](https://github.com/nowledge-co/hawdb/pull/2979) (in-engine `plan_hybrid_vector_search` + direct eligible-ordinal exact scans + in-engine `VectorFirstBatchedMembership`) and [#2967](https://github.com/nowledge-co/hawdb/pull/2986) (`LocalPassRateEstimator`) merge to `main`, re-run this harness against the merged in-engine planner APIs to finalize `#2968`.
