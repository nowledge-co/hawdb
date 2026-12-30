# Kleene `NULL` precedence in `storage-contracts` `leaf_truth`

Owner: `predicate::tests::leaf_truth_returns_null_for_null_operands_before_matching` (hawdb-storage-contracts)
Lane: `//crates/storage-contracts:hawdb_storage_contracts_tests`
Replay: `cargo test --locked -p hawdb-storage-contracts --lib -- leaf_truth_returns_null`

## Covered invariants

- `leaf_truth` checks `null_operand` before `matches`, returning Kleene `None` whenever either operand is `Value::Null` (or missing) rather than `Some(true)`.
- Fixes `PropertyFilter::Eq` (`NULL == NULL`), `PropertyFilter::NotEq` (stored `NULL != non-null`), `PropertyFilter::IdEq` (`id == NULL`), `PropertyFilter::IdNotEq` (`id != NULL`), and `PropertyFilter::DefaultIfNullOrEq` (null after defaulting or null comparison target), while keeping non-null defaults and comparisons exact.
- Verifies `Not`, `And`, and `Or` Kleene propagation over the fixed leaf evaluations and `property_filter_matches` exclusion of `None`.
