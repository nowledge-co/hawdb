# Preserve projected node scan demand across dropped `GraphMatchExec` imports

Owner: `batch::tests::streaming_memory::dropped_gm_import_preserves_projected_scan_demand_and_sibling_needs` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests` (existing executor unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- batch::tests::streaming_memory::dropped_gm_import`

`#2918` skipped materializing `node_value` for same-name pass-through `WITH f`
projections directly feeding a hash-joined `GraphMatchExec`, but `analyze_demand`
still ran `expression_demand(&Variable("f"), &mut demand)` unconditionally,
promoting `demand["f"]` from `Need::Properties(...)` to `Need::Whole`. That forced
`SeqNodeScan` to bypass `stream_node_projection_scan_batches_filtered` and fall back
to `scan/owned.rs` `node.into_owned()` (`2,160x / 179,770 B` on `gm_hash_join_basic`
and `gm_hash_join_residual`, `hawdb#2341` / `hawdb#1615`).

`analyze_demand_inner` now tracks `under_opaque_values` and `skip_dropped_import`
in `DemandWalk`, sharing `dropped_import_project_column` with
`mark_skip_dropped_import_node_values` so demand narrowing and `node_value` skipping
cannot diverge. Only the single same-name pass-through `Variable(col)` item is
skipped; every sibling projection expression still records its full property or
`Need::Whole` demand. The regression verifies:
1. `WITH f MATCH (f)... RETURN f.id` retains `Some({"id"})`.
2. `WITH f, f AS m` (sibling whole-node expression) still promotes `f` to `None` (`Need::Whole`).
3. `WITH f, f.extra AS e` merges sibling demand to `Some({"extra", "id"})`.
4. Unseparated `DistinctExec` above `GraphMatchExec` disables skipping (`None`).
5. Zero-property `RETURN id(f)` retains `Some({})`.

No lane, profile, or persistent format changes.
