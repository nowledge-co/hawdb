# Reuse unique logical key and skip dead key allocation in `insert_secondary_index_posting`

Owner: `relational::tests::insert_secondary_index_posting_reuses_unique_key_and_skips_non_unique_logical_key` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::tests::insert_secondary_index_posting_reuses_unique_key`

`insert_secondary_index_posting` (`crates/storage/src/relational.rs`) previously called
`row_key_with_allocations` unconditionally to build `logical_key`, even when
`!(target.enforce_unique && target.role.is_unique())`, and then unconditionally called
`index_storage_key_with_allocations` to allocate a second `index_key` (identical when
`target.included_positions.is_empty()`), discarding `logical_key` immediately. On
`tpcc_new_order_12stmts` (`hawdb#2163`), `INSERT INTO orders` updates the single-column
non-unique index `idx_orders_cust (o_c_id)`, so skipping the dead `logical_key`
eliminates `1 alloc / 56 B` in statement staging and `1 alloc / 56 B` in commit
(`-2.0 a / -112 B/tx`); unique non-covering secondary indexes also avoid the duplicate
`index_storage_key_with_allocations` allocation.

Now `logical_key` is computed only when `target.enforce_unique && target.role.is_unique()`,
and reused directly as `index_key` whenever `target.included_positions.is_empty()`
(`validate_covering_index_value_size_preflight` is a no-op when `included_positions` is
empty, so error behavior and `CheckpointDecodeContext` accounting remain exact).

The regression test covers:
1. Non-unique secondary index without included columns (duplicates allowed).
2. Non-unique covering secondary index with included columns.
3. Unique secondary index without included columns (reuses `logical_key`, same-PK allowed,
   conflicting PK rejected with `RelationalError::Constraint`).
4. Unique covering secondary index with included columns (checks logical key prefix even
   when included payload differs).
5. Unique role with `enforce_unique = false` (recovery/replay skips uniqueness check).

No lane, profile, or persistent format changes.
