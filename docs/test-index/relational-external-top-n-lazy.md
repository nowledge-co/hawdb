# Lazy `ExternalTopN::push_lazy` and borrowed relational sort comparison

Owner: `external_order::tests::push_lazy_skips_build_for_discarded_and_tied_rows` (`hawdb-executor`), `locator::tests::borrowed_compare_and_memory_estimate_match_owned_sort_record` (`hawdb-relational`), `query::projection::tests::order_by_limit_lazy_spills_multi_run_with_exact_results` (`hawdb-relational`)
Lane: `//crates/executor:hawdb_executor_unit_tests`, `//crates/relational:hawdb_relational_tests` (existing unit lanes)
Replay: `cargo test --locked -p hawdb-executor --lib -- external_order && cargo test --locked -p hawdb-relational --lib -- locator::tests query::projection::tests`

Additional owners:
- `external_order::tests::push_lazy_respects_zero_retained_and_oversized_item_refusal` (`hawdb-executor`)
- `external_order::tests::push_lazy_spills_preserves_stability_and_releases_query_memory` (`hawdb-executor`)
- `query::projection::tests::order_by_limit_offset_preserves_nulls_direction_and_tie_stability` (`hawdb-relational`)
- `query::projection::tests::order_by_limit_rejects_unhydrated_overflow_even_for_discarded_rows` (`hawdb-relational`)

`execute_blocking_projection` previously resolved `ORDER BY` targets per row and
eagerly cloned every sort value plus full `RelationalRowSetLocator` primary-key
vectors before `ExternalTopN::push` discarded rows beaten by the heap top.

This change adds:
1. `ExternalTopN::push_lazy` (`crates/executor/src/external_order.rs`), which
   preserves `retained == 0`, checkpointing, `input_rows`, and
   `ensure_operator_item_fits` while invoking `build()` only when a row enters
   or displaces the TopN heap (asserting exact `memory_bytes()` parity in debug
   and test builds).
2. `RelationalSortRecord::compare_borrowed` and
   `RelationalSortRecord::estimated_memory_bytes_borrowed`
   (`crates/relational/src/locator.rs`), sharing `compare_sort_values` with
   `RelationalSortKey::compare` and matching `RelationalSortRecord::memory_bytes()`
   byte-for-byte for cloned sort keys and primary keys.
3. Hoisted `order_columns`/`order_specs`, `ensure_order_value_hydrated`, and
   stack-inline borrowed slices (`INLINE_ORDER_KEYS = 8`,
   `INLINE_LOCATOR_BINDINGS = 8`) in `execute_blocking_projection`
   (`crates/relational/src/query/projection.rs`), validating `Overflow` and
   `u32` table IDs before calling `push_lazy`.

No lane, profile, or persistent format changes.
