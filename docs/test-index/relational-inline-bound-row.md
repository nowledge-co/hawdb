# Relational Inline BoundRow Regression Tests

Owner: `crates/relational/src/query.rs` (`query::tests`, `query::vector_index::tests`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- inline_bound_row composed_ranked_select_resolves_source_table_qualified_hydration_predicate`

- `query::tests::inline_bound_row_bindings_preserve_overflow_order_accounting_and_three_way_joins`
  Covers 0..=5 binding inline-to-heap overflow boundaries (`INLINE_BOUND_ROW_BINDINGS = 2`, `INLINE_BINDING_METAS = 4`, `size_of::<BindingMeta<'_>>() <= 32`, `size_of::<Binding<'_>>() <= 48`, `size_of::<BoundRowBindings<'_>>() <= 120`, zero heap spill for 0..=2), `ExactSizeIterator` and `into_iter` ordering, `reverse`/`pop`, `bound_row_resident_bytes` symmetry (no double-counting inline slots, charging `extra_capacity()` on heap spill), `null_extended_tree_row` over a 3-relation `BindingMetaTable`, and 3-table `INNER JOIN` / `LEFT JOIN` binding order and null extension.
- `query::vector_index::tests::composed_ranked_select_resolves_source_table_qualified_hydration_predicate`
  Covers `execute_composed_ranked_select` deriving `Binding::table()` from the temporarily swapped `ephemeral_schema.name` for source-table-qualified hydration predicates (`docs.tag = 'keep'`), restoring the ephemeral name before attaching the overlay table, and leaving the caller snapshot untouched on early hydration `Err`.
