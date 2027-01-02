# Table-scoped application retention rules (`hawdb#1243`)

Owner: `api::retention::tests` (hawdb root crate)
Lane: `//:hawdb_unit_general_tests` (in `//:hawdb_unit_tests`)
Replay: `cargo test --locked -p hawdb --lib api::retention::tests`

Covers application-defined, table-scoped retention rules with zero on-disk
format changes:

- Strictly one active rule per table with monotonic non-reused
  `rule_generation` values.
- Identity binding across database instance, durable database UUID, branch ID,
  table name, schema digest, and schema epoch (failing closed on schema
  alteration, intervening DDL, missing table, or reopen).
- Bounded dry-run and transactional MVCC/WAL apply with pre-commit row-version,
  dependency, and rule-generation revalidation outside global commit locks.
- Explicit cooperative `max_duration` time budgets, `RuntimeGovernor`
  background admission (including DB-configured governors and full permit
  release on success/error/cancel), and isolated fair round-robin multi-table
  scheduling (`run_all` / `run_tables`).
- Active reader snapshots, durable branches, checkpoint/recovery roots,
  failure/retry safety, and strict separation between logical deletions and
  `physical_reclaimed_bytes`.
