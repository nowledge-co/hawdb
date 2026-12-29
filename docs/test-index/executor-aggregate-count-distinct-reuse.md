# Direct `DistinctValueSet` reuse for in-memory `COUNT(DISTINCT)` in `AggregateExec`

Owner: `blocking::aggregate::tests::count_distinct_direct_reuse_and_spill_hybrid_preserve_exact_counts` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests` (existing executor unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- blocking::aggregate::tests::count_distinct_direct_reuse`

In `stream_grouped_aggregate_batches` (`crates/executor/src/blocking/aggregate.rs`),
`agg_count_distinct` previously populated a per-group `DistinctValueSet` solely to mark
duplicate inputs as `AggregateInput::Missing`, discarded it once input ended, and then
rebuilt a second `HashSet<AggregateDistinctValue>` inside `GroupAccumulator::new`
(`reserve_rehash 24x / 5,136 B` + `GroupAccumulator::new 12x / 864 B`), while cloning each
distinct `Value` and growing `entry.rows` for admitted unique rows.

When every aggregate item is `COUNT(DISTINCT <expr|prop|var>)` (excluding
`AggregateTarget::All`), admitted distinct values now move directly into
`DistinctValueSet` via `insert_owned_admitted` (including moving row 1 out of
`entry.rows` on lazy initialization and releasing its capacity/payload bytes from the
`OperatorMemoryTracker`). Overflow rows exceeding `distinct_seen_budget` remain in
`entry.rows` while `GroupDistinctCache::Active` stays live. On in-memory finish:
1. If `entry.rows.is_empty()`, output bindings emit `set.len()` directly without
   constructing `GroupAccumulator` or a second `HashSet`.
2. If `entry.rows` is non-empty, `Active` sets and `entry.rows` both feed
   `GroupAccumulator` losslessly.
3. If `spill_group_run` runs (either mid-stream or on the post-spill final flush),
   `Active` sets remain live until `spill_group_run` drains them alongside remaining
   `entry.rows`, emitting a sentinel all-`Missing` row when an `Active` multi-row
   all-`NULL`/missing group has empty `sets` and empty `entry.rows` so its group key
   survives merge with count `0`.

The regression test verifies exact multi-column `COUNT(DISTINCT)` parity across
single-row groups, multi-row all-`NULL`/missing groups, duplicates, `-0.0`/`+0.0`,
`List`, and `Map` under four budgets: (1) generous in-memory direct reuse,
(2) `8192 B` in-memory hybrid overflow (`spill_run_count == 0`, `Active` + non-empty
`entry.rows`), (3) `8192 B` post-spill tail (`spill_run_count >= 2`, asserting fresh
tail-only `Active` distinct group survives with `(2, 2)` and tail-only multi-row
all-`NULL` group survives with `(0, 0)`), and (4) `2048 B` `Disabled` spill fallback,
asserting zero leaked bytes on `QueryMemoryLedger` in every case.

No lane, profile, or persistent format changes.
