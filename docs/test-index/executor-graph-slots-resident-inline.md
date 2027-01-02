# Executor `OneResidentPlusInline` Slot Fast Path & Filtered HashJoin Key Stripping (#2341)

Owner: `crates/executor/src/binding/graph_slots.rs` (`binding::graph_slots::tests`); `crates/executor/src/batch/transforms.rs` (`batch::transforms::tests`)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- one_resident_plus_inline_preserves_order_overwrite_cow_remove_retain_and_pool_reclaim`; `cargo test --locked -p hawdb-executor --lib -- filtered_hash_join_strips_redundant_join_key_with_filter_child_and_matches_oracle`

- `binding::graph_slots::tests::one_resident_plus_inline_preserves_order_overwrite_cow_remove_retain_and_pool_reclaim`
  Covers `(OneResident, OneInline)` and `(OneInline, OneResident)` merges (both key orders and right-wins same-key overwrite), `shared_record_at` zero-clone preservation, CoW overwrites and 3-slot promotion, `remove` and `retain_keys`, `GraphSlotPairPool` reuse and immediate payload drop (verified via `Weak`), downstream retention disabling, and `SlotStorage<NodeRecord>/<RelRecord> == 80 B` size invariants.
- `batch::transforms::tests::filtered_hash_join_strips_redundant_join_key_with_filter_child_and_matches_oracle`
  Covers stripping redundant `matches_hash_join_key` predicates (both operand orders) when a `HashJoinExec` child is wrapped in `FilterExec`, preserving residual and same-variable predicates, and end-to-end equivalence against `evaluate_with_context` across `NULL`, missing properties, `Int` vs `Float`, and `NaN` bit patterns.
