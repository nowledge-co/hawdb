# Zero-allocation filtered `VectorIndexScan` domain build (#2341, #1615, #2163)

Owner: `batch::vector_index::eligibility_tests::format_node_identity_matches_hex_string`, `batch::vector_index::eligibility_tests::filtered_vector_domain_build_same_and_cross_variable_with_prepared_predicate` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- batch::vector_index::eligibility_tests::`

Protects the filtered vector eligible-domain collection and candidate output
optimizations in `crates/executor/src/batch/vector_index.rs`:
- Stack-allocated 18-byte hex formatting (`format_node_identity`) replaces
  `format!("n:{:016x}", node.id.0)` while preserving `_identity_memory` admission.
- `PreparedPredicate::with_memory_account` is compiled once per loop (eligibility
  collection under `eligibility_account` and candidate filtering under `account`)
  and dropped before the next phase executes.
- Pre-interned `Arc<str>` key (`scan_var_key`) is reused across cross-variable
  re-binding (`remove` + `insert_inline_shared`, avoiding `insert_shared_record`'s
  `OneInline` key-alias `NodeRecord` clone and skipped entirely when
  `eligible_variable == scan.variable`) and candidate output construction
  (`GraphSlots::insert_inline_shared`).

Verifies:
- Byte-for-byte parity between `format_node_identity` and `format!("n:{id:016x}")`
  across boundary values (`0`, `1`, `0xf`, `0x10`, `0x0123_4567_89ab_cdef`,
  `0xdead_beef_cafe_babe`, `u64::MAX`).
- Same-variable and cross-variable `FilteredAnn` domain collection with
  `Predicate::PropertyIn` (10 constants, triggering `PreparedPredicate` hash-set
  compilation) and without a predicate: label filtering, missing/null vector
  skipping, removal of the source variable on cross-variable rebind, exact
  candidate distance parity, and zero residual ledger bytes.
No lane, profile, or persistent format changes.
