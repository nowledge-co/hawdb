# Graph Query Streaming and Memory Optimizations (#2341)

Owner: `crates/executor/src/batch/tests/streaming_memory.rs`, `src/api/tests/graph_query_streaming_memory.rs`
Lane: `//:hawdb_executor_unit_tests`, `//:hawdb_unit_general_tests`
Replay: `cargo test --locked -p hawdb-executor --lib batch::tests::streaming_memory && cargo test --locked -p hawdb --lib api::tests::graph_query_streaming_memory`

## Purpose & Failure Modes

Incoming anonymous one-hop expansion retains parallel message edges and residual filters without copying wide relationship records.

Verifies the Phase 1 graph query streaming and memory-footprint optimizations specified in [GRAPH_QUERY_STREAMING_MEMORY_SPEC.md](../specs/GRAPH_QUERY_STREAMING_MEMORY_SPEC.md) for `#2341`:

- **Dead graph-slot pruning**: `ProjectExec` drops `Binding.nodes` and `Binding.relationships` entries that are dead above the projection so downstream `DistinctExec`, `TopNExec`, `SortExec`, and `AggregateExec` do not retain or spill unreferenced wide entity records.
- **ID-only variable-length trails**: multi-hop `AdjacencyExpandExec` trails read 16-byte `(neighbor_id, relationship_id)` adjacency entries without decoding full relationship property maps while preserving exact edge-isomorphism semantics.
- **Shared `GraphSlots` join and lookup**: `GraphMatchExec` hash join shares `Arc<NodeRecord>` / `Arc<RelRecord>` across build and probe sides, caps the hash-join probe key set with graceful fallback to `node_exists` + spill probe, releases the duplicate in-memory probe key set after build completion, skips cloning an imported map column in `visit_candidate` when neither the join nor any ancestor demands it as a whole value (`graph_match_hash_join_drops_unreferenced_import_column_and_releases_keys`), preserves matching probes, unmatched optional rows, and missing-node errors across post-`finish_build` pressure spills (`graph_match_hash_join_post_finish_build_spill_handles_match_optional_and_missing_node`), and `NodeColumnLookupExec` binds shared `Arc<NodeRecord>` with projected node reads.
- **Extended property pruning**: `SeqNodeScan`, `IndexNode*`, `AdjacencyExpandExec` (target nodes and 1-hop relationships), `NodeColumnLookupExec`, `HashJoinExec`, and `ShortestPathExec` decode only properties required by upstream predicates, sort keys, and projections.
- **Operator-scoped ledger account reuse**: streaming many batches through `ProjectExec`, `LimitExec`, `AdjacencyExistsExec`, and `ScoringRerankExec` keeps `QueryMemoryLedger` account count constant ($O(\text{operators})$) instead of growing linearly with batch count.
- **Blocking and procedure memory reductions**: compact `DistinctEntry` without per-entry `BTreeMap` or duplicate output `Vec`; incremental per-group `COUNT`/`SUM`/`AVG(DISTINCT ...)` deduplication in `AggregateExec`; lazy DFS streaming `ShortestPathExec` honoring `LIMIT` early stop; streaming `ThreadRepairStatsExec`; and incremental `HostScoringExec` cohort reservation.
- **Run-level spill key dictionary**: `SpillWriter` / `SpillReader` / `SpillBindingRecord` dictionary-encodes repeated column, variable, and property key strings across spill runs, sort-key extraction, and encoded merge compaction (both prefix-compatible zero-copy and cross-dictionary remapping).
- **Late materialization above `TopNExec` and finite `LimitExec`**: defers wide `RETURN`-only properties (and whole-entity records) until surviving rows leave `TopNExec`/`LimitExec`, hydrating from the same immutable read snapshot while preserving `OPTIONAL MATCH` `NULL` bindings.
- **Order-aware streaming `DistinctExec` and `AggregateExec`**: executes in $O(1)$-row / $O(1)$-group memory with zero spill when upstream input is guaranteed ordered on the output columns / group keys.
- **Opt-in incremental streaming delivery API**: `DatabaseReadTransaction::query_with_params_streaming_incremental`, `query_with_params_streaming_ref_incremental`, and `EmbeddedStoreHandle::read_query_with_params_streaming_incremental` / `_context` stream rows incrementally (`fully_streamed == true`) while strictly enforcing `max_rows` and `max_payload_bytes` caps, leaving existing `StreamDelivery::Validated` defaults unchanged.

## Scope

- Default-feature unit tests in `hawdb-executor` (`batch::tests::streaming_memory`) and end-to-end Cypher / embedded API integration tests in `hawdb` (`api::tests::graph_query_streaming_memory`).
- No new CI lane, profile, timeout, or Cargo feature required.

The seed Top-N fixture also checks same-entity COALESCE fallback properties, offset and winner-only hydration.
