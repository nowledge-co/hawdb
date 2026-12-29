# In-place resident bound DML staging with snapshot isolation and single-statement atomicity (#2163)

Owner: `relational::bound_write::tests::in_place_bound_staging_keeps_snapshot_isolation_and_single_statement_atomicity`, `relational::bound_write::tests::in_place_bound_staging_handles_unique_null_exclusion_and_overflow_fallback` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::bound_write::tests`

Protects `RelationalState::try_stage_pending_write_in_place` for single-row
`BoundWritePlan::Insert` and non-PK `BoundWritePlan::UpdateWhere` statements
inside multi-statement transactions.

Verifies:
- External snapshot isolation (`Arc::make_mut` CoW-detaches on first touch and
  leaves a cloned `RelationalState` snapshot completely unchanged).
- Strict single-statement atomicity across primary rows and unique secondary
  indexes: statement 1 succeeds, statement 2 fails (duplicate primary key,
  duplicate unique secondary index on both `INSERT` and `UPDATE`, not-null
  constraint error, `max_rows` admission refusal, `max_affected_rows` `Ok(None)`
  fallback, and cancelled `RuntimeTaskContext`), and statement 3 / reads see only
  statement 1 and statement 3 with consistent primary and secondary index
  postings.
- SQL `NULL` exclusion parity for `unique_constraints` and unique secondary
  indexes (multiple `NULL` inserts, `NULL <-> non-NULL` updates, included-column
  updates while the unique key is `NULL`, zero `[Null]` postings in unique
  indexes while non-unique indexes retain `NULL`).
- Consecutive read-your-own-writes `INSERT`/`UPDATE` reuse uniquely owned
  `segments` and table segment `Arc`s (`Arc::strong_count == 1`), plus clean
  `Ok(None)` fallback for existing `overflow_segments` (preserving incremental
  overflow pruning parity), new overflow payloads, and PK-updating `UPDATE`s.
No lane, profile, or persistent format changes.
