# HashJoinExec filter fusion and pure pair-predicate evaluation (#2341)

Owner: `blocking::join::tests::graph_hash_join_pair_filter_matches_oracle_in_memory_and_spill` (hawdb-executor); `blocking::join::tests::graph_hash_join_pair_filter_honors_limit_and_error_with_clean_release` (hawdb-executor); `expression::predicate::tests::pair_predicate_matches_merged_binding_with_shadowing_and_in_sets` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests` (existing required crate unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib blocking::join::tests`; `cargo test --locked -p hawdb-executor --lib expression::predicate::tests::pair_predicate_matches_merged_binding_with_shadowing_and_in_sets`

Protects fusing pure, infallible `FilterExec` predicates directly into
`HashJoinExec` (`stream_hash_join_batches_filtered`) so rejected candidates
skip `CartesianOutput::push`, `merge_cartesian_bindings`, and `GraphSlots`
`PairInline` allocations, while single-variable conjuncts over disjoint
`SeqNodeScan` inputs push down to their respective scans without altering
physical plans, `GraphSlots` layout (`size_of::<GraphSlots<()>>() == size_of::<usize>()`),
or memory accounting:

- `blocking::join::tests::graph_hash_join_pair_filter_matches_oracle_in_memory_and_spill`
  checks both `128 KiB` (spill) and `8 MiB` (in-memory) budgets against the
  filtered product oracle, verifying `candidate_rows` matches the key-equal
  candidate count and memory reports remain balanced.
- `blocking::join::tests::graph_hash_join_pair_filter_honors_limit_and_error_with_clean_release`
  verifies `ExecutionLimit` counts only post-filter emitted rows and
  `pair_filter` errors release all reservations in both in-memory and spill
  modes.
- `expression::predicate::tests::pair_predicate_matches_merged_binding_with_shadowing_and_in_sets`
  checks `can_evaluate_pair_predicate` and `evaluate_pair_conjuncts_with_context`
  parity against `evaluate_with_context` on merged bindings, including
  right-wins shadowing, node-over-relationship precedence, `ExpressionCompare`,
  `ExpressionContains`, missing properties, compiled `IN` hash sets, and
  rejection of store-reading predicates (`RelationshipExists`,
  `BoundRelationshipExists`).
