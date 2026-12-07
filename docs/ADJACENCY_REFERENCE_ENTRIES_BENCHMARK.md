# Adjacency reference entries: record-resolving callers benchmark (#2161, #2221)

Since #2221, checkpointed adjacency entries store only the relationship key and
callers that need the relationship record resolve it from the canonical
segment. This benchmark measures the production callers that resolve records,
before and after that change, on the final engine code.

- Before: `0a25e60c9` (merge base of #2221). After: `d8fca5cad` (final engine
  code of #2221; later commits add only this driver and this document).
- Data: LDBC SNB SF0.1
  (`social_network-sf0.1-CsvCompositeMergeForeign-LongDateFormatter`),
  imported separately by each build with `examples/graph_csv_import.rs`.
- Driver: `examples/adjacency_resolve_bench.rs` (workload descriptions in its
  header). Each round prints the median of its timed runs and a result
  identity hash; every round of every workload returned identical results
  before and after.
- Machine: shared 32 vCPU AMD EPYC 9B45 Linux host; out-of-core open; the
  page cache could not be dropped (no root), so cold-cache runs use a 16 MiB
  segment cache plus warm-up runs.
- Raw per-round results: `ADJACENCY_REFERENCE_ENTRIES_BENCHMARK.json`.

## Results

Paired rounds, order alternating per round (before/after, then after/before),
pinned to cores 0-3. Ratio = after/before; "paired" is the median of the
per-round ratios. Merge, merge-parallel and search: 2 warm-up + 7 timed runs per
round, 5 rounds. Statistics refresh: 1 run per round, capped at 250,000 path
expansions, 5 rounds warm and 3 rounds at 16 MiB.

| Workload | Cache | Before median (range), ms | After median (range), ms | Ratio of medians | Paired |
|---|---|---|---|---|---|
| Relationship MERGE, hub sources | warm | 20.4 (20-20) | 18.9 (18-19) | 0.93 | 0.92 |
| Relationship MERGE, hub sources | 16 MiB | 129.3 (115-143) | 132.2 (125-139) | 1.02 | 0.98 |
| Relationship MERGE, parallel edges | warm | 138.8 (138-144) | 144.4 (140-148) | 1.04 | 1.05 |
| Relationship MERGE, parallel edges | 16 MiB | 763.9 (725-803) | 830.6 (715-861) | 1.09 | 1.11 |
| Search projection labels | warm | 28.8 (28-29) | 27.0 (26-28) | 0.94 | 0.94 |
| Search projection labels | 16 MiB | 29.9 (29-31) | 26.9 (26-27) | 0.90 | 0.90 |
| Statistics refresh | warm | 15,683 (14,962-17,010) | 14,652 (14,610-15,669) | 0.93 | 0.93 |
| Statistics refresh | 16 MiB | 2,809,633 (2,676,952-2,903,363) | 2,809,037 (2,441,077-3,154,406) | 1.00 | 1.00 |

The parallel-edge MERGE at 16 MiB was outside 1.05 and its before rounds alone
spread 1.11x, so it was rerun pinned to one physical core (CPU 0 and its
sibling 16), with one unmeasured warm-up run of each binary before every round:
10 alternating before/after rounds, then 5 alternating rounds of the before
binary against a second copy of the same store (A/A, to measure noise).

| Run | Rounds (ms) | Median | Paired ratios |
|---|---|---|---|
| before | 767, 738, 813, 837, 827, 790, 884, 763, 798, 787 | 793.8 | |
| after | 823, 782, 751, 786, 752, 756, 820, 785, 847, 735 | 783.2 | median 0.948 (0.909-1.072); ratio of medians 0.987 |
| A/A copy 1 | 673, 838, 787, 747, 726 | 747 | |
| A/A copy 2 | 694, 706, 753, 715, 627 | 706 | median 0.957 (0.842-1.032) |

The before/after ratio is inside the A/A range, so the earlier 1.09-1.11 is
run-to-run noise. A `perf` profile of this workload attributes about 2.6% of
the after build's time to decoding the resolved relationship properties, which
parallel-edge MERGE has to do to compare properties.

## Reproduce

```sh
# For each build (before = 0a25e60c9 with these two examples copied in, after = this commit):
cargo build --release --example graph_csv_import --example adjacency_resolve_bench
graph_csv_import --database db --ldbc-snb-interactive-v1 <sf0.1 raw dir>
# Separate copies per workload family (prep workloads write):
cp -a db merge-db; cp -a db search-db; cp -a db par-db; cp -a db stats-db
adjacency_resolve_bench --database search-db --workload search-prep --warmup 0 --repeat 1
adjacency_resolve_bench --database par-db --workload parallel-prep --warmup 0 --repeat 1
# One round (add --segment-cache-bytes 16777216 for the 16 MiB rows):
adjacency_resolve_bench --database merge-db  --workload merge          --warmup 2 --repeat 7
adjacency_resolve_bench --database par-db    --workload merge-parallel --warmup 2 --repeat 7
adjacency_resolve_bench --database search-db --workload search         --warmup 2 --repeat 7
BENCH_MAX_PATH_EXPANSIONS=250000 \
adjacency_resolve_bench --database stats-db  --workload stats --warmup 0 --repeat 1 --spill spill-dir
```

Run before and after in alternating order per round, pinned with `taskset`,
and compare the `median_ms` and `identity` fields of the JSON output.
