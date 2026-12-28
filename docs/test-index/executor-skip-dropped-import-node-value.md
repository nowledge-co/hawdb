# Skip node_value materialization for dropped GraphMatchExec node-slot imports (#2341/#1615)

Owner: `batch::tests::streaming_memory::skip_dropped_import_node_value_preserves_semantics_and_skips_materialization` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- batch::tests::streaming_memory::skip_dropped_import_node_value_preserves_semantics_and_skips_materialization`

Protects `PlanMemoryAnnotations::project_skip_slot_values` and
`ProjectionSlotPolicy::skip_slot_values` in `transform.rs` when a `ProjectExec`
directly feeds a `GraphMatchExec` whose hash join drops the imported node map
column (`graph_match_drop_import_columns`).

Verifies all four semantic boundaries:
- same-name pass-through (`WITH f`) skips `node_value` materialization into
  `Binding.values`, retains `Binding.nodes["f"]`, evaluates `GraphMatchExec`
  predicates cleanly, and settles `QueryMemoryLedger` to zero;
- renamed pass-through (`WITH f AS g`) is not marked skippable and preserves
  the output column;
- `OPTIONAL MATCH` NULL rows (where `Binding.nodes["f"]` is absent) are never
  skipped and emit `Value::Null` so downstream `GraphMatchExec` does not fail
  with a missing graph column error;
- scalar/map shadowing (`WITH {..} AS f` and rows that already contain
  `Binding.values["f"]`) is not skipped and matches the unskipped evaluator
  verbatim alongside `Binding.nodes["f"]`.

No lane, profile, or persistent format changes.
