# Offline Evaluation: Learned Hybrid Plan Selection vs. Analytical Baseline (#2968)

Parent: [#2961](https://github.com/nowledge-co/hawdb/issues/2961) · Issue: [#2968](https://github.com/nowledge-co/hawdb/issues/2968)

## Decision

**DEFER — Keep the analytical hybrid cost model ([#2963](https://github.com/nowledge-co/hawdb/issues/2963)) paired with local neighborhood pass-rate estimation ([#2967](https://github.com/nowledge-co/hawdb/issues/2967)) as the default.**

No production dependency, persisted model artifact, or runtime default change is introduced.

## Experimental Protocol

- **Harness**: [`tools/perf-bench/src/bin/learned_hybrid_eval.rs`](../../tools/perf-bench/src/bin/learned_hybrid_eval.rs) (independent unpublished workspace; zero production crate dependencies).
- **Reproducible seed**: `0x2968_E7A1_0000_0001`.
- **Replay command**:
  ```bash
  CARGO_INCREMENTAL=0 cargo test --locked --manifest-path tools/perf-bench/Cargo.toml --bin learned_hybrid_eval
  CARGO_INCREMENTAL=0 cargo run --locked --manifest-path tools/perf-bench/Cargo.toml --bin learned_hybrid_eval
  ```
- **Legality guard**: Correctness and resource constraints (`exact_requested`, `raw_vectors_available`, `diskann_available`, empty domain, candidate-source sufficiency) filter illegal plans **before** either selector runs. Neither selector can ever choose an illegal plan.
- **Model**: Per-plan L2-regularized (ridge) log-latency regression over 8 standardized features (`bias`, `ln(1+total_docs)`, `ln(1+eligible_docs)`, `global_pass_rate`, `local_pass_rate`, `ln(1+dim)`, `ln(1+top_k+offset)`, `cold_cache * ln(1+eligible_docs)`), with deterministic fallback to the analytical baseline whenever features are missing (`None`) or any standardized feature exceeds `|z| > 3.5` (out-of-distribution).
- **Model footprint**: `328 bytes` (in-memory only, never persisted).
- **Strict train/eval separation** (verified by assertions in the harness):
  - Training: epochs `0..4`, datasets `mem_a`/`mem_b`, query families `vec_selective`/`vec_medium`/`vec_broad` (400 traces).
  - Evaluation: 5 disjoint splits covering future time (`epochs 5..7`), unseen cold dataset (`dataset_drift_cold_c`, 12k docs, 384d), unseen skewed anti-correlated query family (`mem_skewed_anticorr`), 40% missing local features, and 50× OOD scale (`200k docs, 1024d`).

## Explicit Adoption Thresholds

| Criterion | Threshold | Observed | Pass? |
| --- | --- | --- | --- |
| Relative regret reduction (in-dist) | `>= 30%` | `100.0%` (`0.0875ms -> 0.0000ms`) | Pass |
| Absolute regret reduction (in-dist) | `>= 0.05 ms` | `0.0875 ms` | Pass |
| Max p99 latency regression (any drift split) | `<= 2%` (`1.02×`) | `<= 1.00×` across drift splits | Pass |
| Max recall drop vs. analytical (any drift split) | `<= 0.005` | **`-0.178` on `query_family_drift_anticorr`** (`0.947 -> 0.769`) | **FAIL** |
| Underfill increase (any split) | `<= 0.0` | `0.0` | Pass |
| Feature + inference latency | `<= 10 µs` | `0.13 µs` (`52 ns` feat + `82 ns` inf) | Pass |
| Model footprint | `<= 16 KiB` | `328 B` | Pass |

## Results by Evaluation Split

| Split | Samples | Oracle p50 / p95 / p99 (ms) | Analytical p50 / p95 / p99 (ms) | Analytical Regret / Recall / Underfill | Learned p50 / p95 / p99 (ms) | Learned Regret / Recall / Underfill | Fallbacks (Missing / OOD) | Feat + Inf (ns) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `time_split_in_dist` | 180 | 0.360 / 2.193 / 3.645 | 0.504 / 2.193 / 3.645 | 0.088ms / 0.997 / 0.0% | 0.360 / 2.193 / 3.645 | 0.000ms / 0.995 / 0.0% | 0 / 0 | 52 + 82 |
| `dataset_drift_cold` | 180 | 0.857 / 1.689 / 1.756 | 0.901 / 1.694 / 1.827 | 0.159ms / 0.993 / 0.0% | 0.857 / 1.689 / 1.756 | 0.000ms / 0.991 / 0.0% | 0 / 0 | 55 + 96 |
| `query_family_drift_anticorr` | 180 | 1.066 / 1.435 / 1.489 | 1.057 / 1.439 / 1.513 | **0.008ms / 0.947 / 0.0%** | 0.989 / 1.439 / 1.513 | **0.014ms / 0.769 / 0.0%** | 0 / 0 | 58 + 95 |
| `missing_features_40pct` | 180 | 0.360 / 2.193 / 3.645 | 0.463 / 2.193 / 3.645 | 0.077ms / 0.997 / 0.0% | 0.368 / 2.193 / 3.645 | 0.026ms / 0.996 / 0.0% | 61 / 0 | 40 + 48 |
| `ood_scale_1024d` | 100 | 1.572 / 2.879 / 3.063 | 1.572 / 2.879 / 3.063 | 0.000ms / 0.991 / 0.0% | 1.572 / 2.879 / 3.063 | 0.000ms / 0.991 / 0.0% | 0 / 100 | 59 + 0 |

## Key Findings & Rationale for Deferral

1. **Drift-induced quality failure**: Although the latency-trained ridge model reduced in-distribution latency regret with negligible overhead (`~134 ns`, `328 B`), on the unseen anti-correlated skewed query family (`query_family_drift_anticorr`) it extrapolated low latency for `vector_first_batched_membership` where recall collapsed to `0.769` (vs. `0.947` for the analytical baseline) and mean quality-qualified regret worsened (`0.014ms` vs. `0.008ms`).
2. **Fallbacks worked as designed**: Missing local features (`61/180`) and 50× OOD scale (`100/100`) cleanly fell back to the analytical model with zero quality or latency regressions.
3. **Analytical baseline is already strong and transparent**: With direct eligible-ordinal exact scans (#2963), shared eligibility (#2964), resumable cursors (#2965), and neighborhood local pass-rate estimation (#2967), the analytical baseline maintains high recall (`0.947–0.997`), zero underfill, and low regret across all five splits without training pipelines, model lifecycle management, or drift risk.
4. **Conditions to revisit**: Re-evaluate only if future multi-tenant production telemetry reveals persistent analytical regret `> 0.10 ms` after analytical calibration **and** a joint latency+recall-constrained selector passes all drift gates without recall drop `> 0.005`.
