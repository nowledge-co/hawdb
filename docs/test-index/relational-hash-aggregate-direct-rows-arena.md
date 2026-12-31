# Direct QueryRowsBuilder output and chunked arena in hash aggregate (#2341/#1615/#2163)

Owner: `query::aggregate::direct_rows_arena_tests::flat_chunk_arena_schedule_has_exact_small_group_capacity_and_bounded_chunks`, `query::aggregate::direct_rows_arena_tests::direct_query_rows_writer_enforces_order_duplicates_and_budgets`, `query::aggregate::direct_rows_arena_tests::having_visible_prefix_hits_identity_plan_with_empty_alias`, `query::aggregate::hash_aggregate_tests::wide_composite_key_33rd_group_charges_new_slab_and_spills_under_tight_budget` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- query::aggregate::`

Protects `DirectQueryRowsWriter`, `OutputColumnPlan`, and `FlatChunkArena` in
`crates/relational/src/query/aggregate.rs`:
- writes grouped aggregate rows directly into `QueryRowsBuilder::with_schema`
  (eliminating per-group `Row` `BTreeMap`, column-name `String` clones, and
  `try_from_named_rows` copies) while preserving column reordering, lazy
  duplicate-column `Semantic` errors, `max_output_rows`, and
  `max_output_payload_bytes` accounting;
- stores `InMemoryHashAggregate` keys and projection states in progressive capped
  chunked arenas (`[1, 1, 2, 4, 8, 16, 32, 32, ...]`), giving zero slab waste on
  1..=64 groups and `O(G / 32)` allocations on high-cardinality `GROUP BY` while
  charging newly allocated chunk backing storage upfront before growing either
  arena (without double-charging slots as they fill) and spilling cleanly to
  `SortExec` when a 33-group wide-key slab exceeds `blocking_operator_bytes`.

No lane, profile, or persistent format changes.
