# Zero-Clone Shortest-Path Materialization & Memo Cache in `graph_match.rs`

Owner: `crates/executor/src/graph_match.rs`, `crates/executor/src/traversal/shortest_path_bfs/tests.rs`
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- graph_match::label_cache_tests:: traversal::shortest_path_bfs::tests::`

## Purpose & Failure Modes

Verifies that `MatchRuntime::visit_path` and `visit_shortest_paths` avoid
redundant `BTreeMap::clone`, storage reads, and `Value::Path` clones across
`shortestPath` and `allShortestPaths` while preserving path output, final
predicate evaluation, memory admission, and cleanup (`ref #2341`, `ref #1615`,
`ref #2163`):

- `graph_match::label_cache_tests::all_shortest_paths_reuses_path_value_cache_and_releases_ledger` (`//crates/executor:hawdb_executor_unit_tests`):
  - Two shortest paths over a 4-node diamond decode each unique node and copy each unique relationship only once (`node_with_allocation_decodes == 4`, `relationship_copies == 4`), preserve existing row columns (`seed`), restore `row.values` and `used`, and return `used_bytes` to `0`.
  - Tight budget headroom skips caching cleanly without refusing the query or leaking ledger bytes.
- `graph_match::label_cache_tests::visit_path_cow_emit_preserves_final_predicate_and_existing_values` (`//crates/executor:hawdb_executor_unit_tests`):
  - `EmitSlot::Cow` final-step move evaluates the final `length(p) = 2` predicate before removing and moving the path entry out of `row.values`, rejecting length-1 paths, keeping length-2 paths with pre-existing `seed` intact, leaving `row.values` and `used` clean, and releasing `used_bytes` back to `0`.

- `traversal::shortest_path_bfs::tests::final_hop_filter_skips_dead_end_frontier_inserts_while_preserving_all_meetings` (`//crates/executor:hawdb_executor_unit_tests`):
  - Verifies bounded final-hop and post-meeting opposite-frontier pre-filtering skips inserting dead-end neighbors into the BFS frontier under a tight memory budget while preserving all shortest paths and unbounded hop-cap failure semantics.

## Scope

- Default-feature unit tests in `hawdb-executor`.
