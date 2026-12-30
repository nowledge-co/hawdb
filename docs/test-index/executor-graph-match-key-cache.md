# Executor Graph Match Variable Key Cache and Hash Join Split Borrow Tests

Owner: `crates/executor/src/graph_match.rs` (`graph_match::label_cache_tests`), `crates/executor/src/graph_match/hash_join.rs` (`graph_match::hash_join::tests`)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- graph_match::`

- `graph_match::label_cache_tests::cached_variable_key_reuses_arc_str_across_visit_bound_slots`
  Verifies `MatchRuntime::cached_variable_key` stays bounded to unique program variable names, reuses identical `Arc<str>` pointers (`Arc::ptr_eq`) across repeated `visit_bound` slot insertions on multi-node bindings, and leaves ledger live bytes at 0.
- `graph_match::hash_join::tests::split_borrows_predicates_and_preserves_residual_order_and_validation`
  Verifies `hash_join::split` borrows `all` and `residual` `&Predicate` slices without cloning (`std::ptr::eq`), builds the build-side `GraphMatchProgram` directly for `prefix == 0`/`1`/`2` (clearing `imports`/`hash_join`/`id_set_conjuncts`/`seeded_union`/`optional` and filtering `predicate_steps`/`edge_predicates`), preserves reordered residual evaluation order, handles empty residual/predicate programs, and fails closed on duplicate residual indices.
