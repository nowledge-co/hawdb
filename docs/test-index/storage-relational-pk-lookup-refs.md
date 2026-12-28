# Zero-allocation borrowed PK lookups in `RelationalRowPages` and pre-sized PK change capture

Owner: `relational::tests::relational_pk_lookup_refs_match_owned_across_pages_widths_and_mutations` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::tests::relational_pk_lookup_refs`

`mutation_candidate_rows` previously heap-allocated a `RelationalKey(Vec<RelationalValue>)`
via `mutation_primary_key` purely to probe `RelationalRowPages::get_key_value`, then dropped
it immediately (`6x / 1,344 B` stmts + `6x / 1,344 B` commit on `tpcc_new_order_12stmts`,
`hawdb#2163`). Likewise, `capture_relational_primary_key_changes_small` grew `tables` and
per-table `primary_keys` vectors from `0`.

`RelationalRowPages::get_key_value_by_refs` now performs zero-allocation binary search over
compact `live_pages` using `&[&RelationalValue]`, returning `RowRefLookup::NeedsOwnedKey` on
checkpoint-materialized `BTreeMap` pages so the owned fallback remains exact.
`mutation_candidate_rows` uses stack `[&RelationalValue; 4]` refs when
`allocations.is_none() && 1 <= pk_cols <= 4`, and `capture_relational_primary_key_changes_small`
pre-sizes `tables` and `primary_keys` bounded by `limits.max_entries`. The regression covers:
1. Single-column and composite (`4`-column) primary keys spanning multiple CoW subpages.
2. Exact parity with `get_key_value` for hits, misses, updates, and deletes (including CoW
   snapshot isolation).
3. `RowRefLookup::NeedsOwnedKey` fallback after `materialize_checkpoint_pages`.
4. Wide (`6`-column) primary-key `UPDATE` / `DELETE` equivalence.
5. `entry_bytes() == recomputed_entry_bytes()` after all mutations.

No lane, profile, or persistent format changes.
