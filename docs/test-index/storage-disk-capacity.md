# Disk capacity admission and recovery (#2175)

Owner: `pressure::disk_capacity::tests`; `error::disk_capacity::tests`; `store::tests`; `store::durable::wal::tests`; `api::tests::storage_recovery::wal_tail`; `api::tests::concurrent_transactions::serializable`
Lane: `//crates/storage:hawdb_storage_tests`; `//crates/core:hawdb_core_tests`; `//:hawdb_unit_recovery_tests`; `//:hawdb_unit_concurrent_tests`
Replay: `cargo test --locked -p hawdb-storage --lib disk_capacity`; `cargo test --locked -p hawdb-core --lib disk_capacity`; `cargo test --locked -p hawdb --lib group_sync_failure`

Disk capacity policy uses `pressure::disk_capacity::tests` and
`store::tests::disk_capacity_policy_refuses_without_mutation_and_recovers_without_reopen`
in the existing `//crates/storage:hawdb_storage_tests` lane. Injected volume
capacity covers threshold bounds, zero-space refusal under tiny rounded caps,
capped hysteresis, unknown observations,
pre-WAL refusal, unchanged data, same-handle retry and reopen. Existing
`user_snapshot_observes_fatal_single_and_batch_wal_errors_but_allows_recoverable_append`
and root `api::tests::storage_recovery::wal_tail` cases retain rollback, poison,
damaged-byte retention and recovery assertions with typed capacity errors.
`error::disk_capacity::tests` runs in the existing core unit lane and verifies
native full/quota classification through wrapped causes without prose matching.
`store::durable::wal::tests::disk_capacity_refusal_refreshes_cached_probe_before_retry`
ensures an unchanged WAL watermark cannot retain a stale full-disk refusal.
Replay with `cargo test --locked -p hawdb-storage --lib disk_capacity` and
`cargo test --locked -p hawdb-core --lib disk_capacity`. No real disk is filled;
these deterministic failures do not independently establish power-loss safety.
The shared error-code inventory also covers `disk_capacity` through the existing core and binding error-contract tests. Capacity recovery requires an external space change, so `is_retryable()` remains false; this is distinct from the typed post-recovery permission.
No test profile, fixture, timeout, isolation or CI selection is removed.

`api::tests::concurrent_transactions::serializable::disk_capacity_group_sync_failure_preserves_each_members_cause_and_recovery`
injects native ENOSPC/EDQUOT at a two-member group synchronization barrier on
Unix. Each caller must retain the capacity kind, OS code, SQLSTATE `53100`,
`ReopenRequired` and close/reopen diagnostic. The shared helper also retains
the non-capacity `StorageIntegrity` control, poisoned-access checks, failed-group
metrics and complete-transaction recovery assertions. Owner:
`api::tests::concurrent_transactions::serializable`; lane:
`//:hawdb_unit_concurrent_tests`. Replay:
`cargo test --locked -p hawdb --lib group_sync_failure`.

The core capacity family also checks SQLSTATE independently of recovery:
`53000` admission, `53100` full/quota, `53400` configured storage limits and
`58030` probe failure, with negative controls for prose and unmapped errors.
