# Zero-clone `PartialEq` and `locators_equal` for `RelationalSortRecord` (#2341, #1615)

Owner: `locator::tests::sort_record_eq_and_locators_equal_borrowed_across_all_reprs` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- locator::tests::`

Protects zero-allocation equality and cross-representation locator comparison in
`crates/relational/src/locator.rs`:
- `RelationalSortRecord::PartialEq` uses `with_sort_key` instead of cloning
  `RelationalSortKey` via `sort_key_at` (which was removed).
- `RelationalSortRecord::locators_equal` uses `locator_slot_count` +
  `with_locator_slot` + `PkSliceView` instead of cloning both records through
  `self.clone().into_locator() == other.clone().into_locator()`.

Verifies:
- Full pairwise equality/inequality parity against a clone-based oracle across all
  five `SortRecordRepr` variants (`InlineScalar`, `TwoTableScalar`, `SingleTableFlat`,
  `TwoTableFlat`, `MultiTable`) and their `MultiTable` equivalents.
- Coverage of `Null`, `Boolean`, `BigInt`, `DoublePrecision` (`-0.0`/`+0.0`/`NaN`),
  `Decimal`, `Text`, `Bytea`, `Vector`, empty/single/two/three-table locators,
  aliased PKs, mismatched `sort_key_len`, mismatched `table_id`, and `None` slot order.
No lane, profile, or persistent format changes.
