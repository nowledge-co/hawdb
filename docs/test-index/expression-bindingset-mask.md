# Expression `BindingSet` inline `u64` bitmask with normalized spill (#2341, #1615, #2163)

Owner: `crates/expression/src/null_rejection.rs::tests::binding_set_bitmask_spill_normalization_ord_hash_and_debug_match_btree`
Lane: `//crates/expression:hawdb_expression_tests`
Replay: `cargo test --locked -p hawdb-expression --lib -- null_rejection::tests::binding_set_bitmask_spill_normalization_ord_hash_and_debug_match_btree`

Protects canonical 16-byte `BindingSet` representation (`Mask(u64)` for
`BindingId(0..64)` with `Set(Box<OverflowBindings>)` overflow above 63):

- Verifies exact `BTreeSet<BindingId>` parity for lexicographic `Ord` (including
  `{0, 2} < {1}` and `{0, 64} < {1}` plus all 4,096 6-bit mask pairs), `Eq`,
  `Hash`, `Debug`, `len`, `is_empty`, `is_subset`, `intersects`, and ascending
  iteration.
- Verifies spill at `BindingId(64)` and normalization back to `Mask(u64)` on
  `without(BindingId(64))` as well as mixed `extend`.
- Together with `hawdb-optimizer-relational`'s
  `sixty_four_relation_chain_is_not_limited_by_a_subset_bitmask`, ensures 64+
  table join graphs remain unrestricted.
