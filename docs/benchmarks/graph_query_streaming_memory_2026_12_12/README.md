# Graph Query Streaming & Memory Paired Benchmark (PR #2342 / #2341)

Paired full-query Cypher measurements comparing merge-base `f834b84a829bd2668152b46b62c7ce6383bc0dfb` (`main`) against the final PR #2342 head on 11 full-query workloads covering wide-property `TopN` late materialization, variable-length traversals over wide edges, multi-match hash joins, spill-heavy `DISTINCT` + `ORDER BY`, high-duplication `COUNT`/`SUM(DISTINCT)`, ordered range-index `DISTINCT`/`GROUP BY`, and a 10-row small-input overhead control.

All measurements are full-query (`Database::query` and `Database::explain_analyze_query`), not component-only microbenchmarks. No new CI lane or workspace package is added.

## Host Environment

- OS / Arch: macOS `27.2.1` (`26B131`), Apple Silicon `arm64`
- Toolchain: `rustc 1.99.1 (58cf8f9c3 2026-10-13)`
- Profile: `cargo run --locked --release --example graph_streaming_bench` (`ulimit -n 4096`)
- Base revision: `f834b84a829bd2668152b46b62c7ce6383bc0dfb`
- Artifacts in this directory:
  - Harness source: [harness.rs](harness.rs)
  - Raw base output: [base_f834b84a8.txt](base_f834b84a8.txt)
  - Raw head output: [head.txt](head.txt)

## Reproducible Replay Commands

From the repository root (PR #2342 checkout):

```sh
set -euo pipefail
BENCH_DIR="docs/benchmarks/graph_query_streaming_memory_2026_12_12"
BASE_WT="/tmp/hawdb-pr2341-base-replay"
DUMP_BASE="/tmp/hawdb-pr2341-dump-base"
DUMP_HEAD="/tmp/hawdb-pr2341-dump-head"

rm -rf "$BASE_WT" "$DUMP_BASE" "$DUMP_HEAD"
git worktree add --detach "$BASE_WT" f834b84a829bd2668152b46b62c7ce6383bc0dfb

# 1. Run base
cp "$BENCH_DIR/harness.rs" "$BASE_WT/examples/graph_streaming_bench.rs"
(cd "$BASE_WT" && ulimit -n 4096 && cargo run --locked --release --example graph_streaming_bench -- base_f834b84a8 "$DUMP_BASE") > "$BENCH_DIR/base_f834b84a8.txt"
rm -f "$BASE_WT/examples/graph_streaming_bench.rs"
git worktree remove --force "$BASE_WT"

# 2. Run head
cp "$BENCH_DIR/harness.rs" examples/graph_streaming_bench.rs
ulimit -n 4096 && cargo run --locked --release --example graph_streaming_bench -- head_pr2342 "$DUMP_HEAD" > "$BENCH_DIR/head.txt"
rm -f examples/graph_streaming_bench.rs

# 3. Verify exact row-by-row parity across all 11 workloads
diff -ru "$DUMP_BASE" "$DUMP_HEAD"
rm -rf "$DUMP_BASE" "$DUMP_HEAD"
```

## Parity Verification

- **Exact row-by-row parity**: `diff -ru "$DUMP_BASE" "$DUMP_HEAD"` exited `0` with zero differences across all 11 workloads (preserving exact emitted row order on ordered queries `W1`, `W1b`, `W2`, `W3`, `W4`, `W5`, `W6a`, `W6b`, `W7`, and canonical row-sorted multiset equality on unordered queries `W6c`, `W6d`).
- **Hash parity**: All 11 workloads also matched on row count and 64-bit FNV-1a hash in [base_f834b84a8.txt](base_f834b84a8.txt) vs [head.txt](head.txt).

## Paired Full-Query Results (`--locked --release`)

| Workload | Exact Row Parity (rows / hash) | Query Peak (Base → Head) | Blocking Peak (Base → Head) | Spill Bytes & Runs (Base → Head) | Ledger Accounts (Base → Head) | Median / p95 Latency (Base → Head) | Median Speedup |
|---|---|---:|---:|---:|---:|---:|---:|
| `W1_wide_topn_2k_8kib_single_node` (`2k` `:Doc` × 8 KiB, single-node `ORDER BY score DESC LIMIT 10`, 256 KiB cap) | Identical (`10` / `91874497`) | 371,766 B → 371,766 B | 84,760 B → 84,760 B | 0 (0) → 0 (0) | 11 → 11 | 909.8 / 1,145.4 µs → 920.8 / 949.4 µs | 0.99× (-1.2%) |
| `W1b_wide_edge_topn_late_mat` (`300` `:Doc-[:REL]->:Doc`, 8 KiB node + 4 KiB edge, Top 10, 256 KiB cap) | Identical (`10` / `d3b640c2`) | 18,412,467 B → 16,833,520 B | **260,388 B → 9,450 B (-96.4%)** | **49,104,030 B (67) → 0 B (0, -100%)** | 33 → 23 | **42,831.7 / 49,840.1 µs → 276.0 / 350.6 µs** | **155.19×** |
| `W2_varlen_1_3_wide_edges` (`400` `:Chain`, `[:NEXT*1..3]` 4 KiB edges/nodes, 512 KiB cap) | Identical (`267` / `5ff0c7af`) | 17,853,563 B → 17,335,663 B | **519,696 B → 69,954 B (-86.5%)** | **4,083,282 B (6) → 0 B (0, -100%)** | 32 → 22 | **5,967.2 / 9,006.9 µs → 213.2 / 299.1 µs** | **27.99×** |
| `W3_hash_join_wide_400` (`400` `:Item` × 4 KiB, `a.grp = b.grp AND a.id < b.id`, 256 KiB cap) | Identical (`1080` / `0f60c266`) | 17,796,788 B → 17,189,039 B | 260,936 B → 262,000 B | **46,580,000 B (128) → 325,440 B (16, -99.3%)** | 66 → 31 | **76,481.3 / 84,108.0 µs → 6,415.6 / 6,947.7 µs** | **11.92×** |
| `W4_spill_distinct_sort_64kib` (`2k` `:Entry`, 200 distinct 512 B + 2 KiB unused body, 64 KiB cap) | Identical (`200` / `eecd0400`) | 136,908 B → 136,940 B | 65,505 B → 65,505 B | **5,049,408 B (102) → 3,843,840 B (54, -23.9%)** | 17 → 17 | **18,497.2 / 23,062.0 µs → 11,421.8 / 13,179.6 µs** | **1.62×** |
| `W5_count_sum_distinct_64kib` (`2k` `:Event`, 8 groups × 10 distinct 256 B tags, 64 KiB cap) | Identical (`8` / `7d210ec2`) | 119,148 B → 119,314 B | 65,313 B → 65,479 B | **3,130,816 B (22) → 729,342 B (10, -76.7%)** | 19 → 19 | **11,578.8 / 18,739.5 µs → 3,911.2 / 4,127.4 µs** | **2.96×** |
| `W6a_ordered_index_distinct` (`2k` `:Metric`, range index + `DISTINCT` + `ORDER BY`, 256 KiB cap) | Identical (`200` / `e1406295`) | 176,696 B → 176,696 B | **110,854 B → 58,454 B (-47.3%)** | 0 (0) → 0 (0) | 15 → 15 | 862.4 / 1,001.3 µs → 787.6 / 1,022.1 µs | 1.09× |
| `W6b_ordered_index_aggregate` (`2k` `:Metric`, range index + `GROUP BY` + `ORDER BY`, 256 KiB cap) | Identical (`200` / `028b3f00`) | 176,696 B → 176,696 B | 57,728 B → 57,728 B | 0 (0) → 0 (0) | 18 → 18 | 960.8 / 1,146.4 µs → 858.4 / 955.0 µs | 1.12× |
| `W6c_ordered_index_distinct_direct` (`2k` `:Metric`, range index + `DISTINCT`, no `ORDER BY`, 256 KiB cap) | Identical (`200` / `5a977027`) | 176,696 B → 176,696 B | **110,854 B → 58,454 B (-47.3%)** | 0 (0) → 0 (0) | 9 → 9 | 834.1 / 949.7 µs → 765.2 / 895.0 µs | 1.09× |
| `W6d_ordered_index_agg_direct` (`2k` `:Metric`, range index + `GROUP BY`, no `ORDER BY`, 256 KiB cap) | Identical (`200` / `1a12f7f1`) | 176,696 B → 176,696 B | 57,728 B → 57,728 B | 0 (0) → 0 (0) | 12 → 12 | 929.5 / 1,142.4 µs → 804.4 / 855.7 µs | 1.16× |
| `W7_small_input_10rows` (`10` `:Small` rows, filter + `ORDER BY` + `LIMIT 3`, 200 iters) | Identical (`3` / `94b86020`) | 3,866 B → 3,866 B | 1,375 B → 1,375 B | 0 (0) → 0 (0) | 13 → 13 | 12.7 / 14.2 µs → 12.2 / 17.8 µs | 1.04× |

## Notes on Regressions, Overhead, and Boundaries

- **Small-input overhead (`W7`)**: 10-row query median latency is `12.7 µs → 12.2 µs` (no median regression) with identical peak memory (`3,866 B → 3,866 B`) and a slight p95 tail increase (`14.2 µs → 17.8 µs`, +3.6 µs within single-core noise).
- **Single-node `NodeProjectionScanExec` control (`W1`)**: Already lowered to `NodeProjectionScanExec` on base; median latency moved `909.8 µs → 920.8 µs` (-1.2%, within noise) while p95 improved `1,145.4 µs → 949.4 µs`.
- **Tighter budget boundary on `W1b`**: At `blocking_operator_bytes = 128 KiB`, base fails with `TopNExec exceeded max_spill_runs 128` because wide node/edge bodies are materialized before `TopNExec`, while head succeeds with `9,450 B` blocking peak and `0` spill runs.
- **`W5` spill runs with conservative HashSet overlap reservation**: After reserving simultaneous old + new table overlap during `DistinctValueSet` `HashSet` growth, `W5` still cuts spill volume by `-76.7%` (`3.13 MB / 22 runs → 729 KB / 10 runs`) and runs `2.96×` faster.
