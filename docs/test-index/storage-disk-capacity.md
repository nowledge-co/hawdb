# Disk capacity admission and recovery (#2175)

Owner: `api::automatic_checkpoint::tests::preparation_resume`; `pressure::disk_capacity::tests`; `error::disk_capacity::tests`; `store::tests`; `store::durable::wal::tests`; `ownership::tests::read_only_lock_fallback_classifies_storage_full_quota_and_read_only_fs`; `ownership::tests::missing_lock_storage_full_refuses_ordinary_open_and_preserves_cross_process_exclusion`; `api::tests::storage_recovery::wal_tail`; `api::tests::concurrent_transactions::serializable`
Lane: `//:hawdb_unit_test_support_tests`; `//crates/storage:hawdb_storage_tests`; `//crates/core:hawdb_core_tests`; `//:hawdb_unit_recovery_tests`; `//:hawdb_unit_concurrent_tests`
Replay: `cargo test --locked -p hawdb --features test-support --lib staged_checkpoint_resumes_below_the_fresh_start_estimate`; `cargo test --locked -p hawdb-storage --lib disk_capacity`; `cargo test --locked -p hawdb-core --lib disk_capacity`; `cargo test --locked -p hawdb --lib group_sync_failure`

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

Additional full-disk wedge/power-loss hardening regressions in `hawdb-storage`:
- `store::durable::wal::tests::initial_manifest_enospc_cleans_temporary_and_allows_retry`
  verifies failed initial `manifest.hawdb.tmp` creation cleans up the temporary
  file so subsequent opens are not permanently blocked.
- `store::durable::wal::tests::initial_wal_header_enospc_cleans_temporary_and_keeps_handle_writable`
  and `store::durable::wal::tests::initial_wal_power_loss_never_leaves_missing_or_torn_header`
  verify atomic 28-byte `wal.0.hawdb` header publication under `StorageFull` and
  `PowerLossModel` cuts across both durability policies.
- `store::tests::checkpoint_disk_capacity_refusal_matches_free_space_and_policy`
  verifies `GraphStore::checkpoint_disk_capacity_refusal` matches
  `FreeSpaceReserve`, `DiskCapacityState::{Low,Stopped}`, and `ProbeUnavailable`.
- `ownership::tests::read_only_lock_fallback_classifies_storage_full_quota_and_read_only_fs`
  and `ownership::tests::missing_lock_storage_full_refuses_ordinary_open_and_preserves_cross_process_exclusion`
  verify existing-lock `ReadExisting` fallback recognizes `StorageFull`,
  `QuotaExceeded`, `ReadOnlyFilesystem`, and `PermissionDenied` while keeping
  cross-process mutual exclusion, and refusing ordinary opens when a missing
  lock sidecar cannot be created under `StorageFull`.

For #2440, pause automatic preparation after generation 1 has staged a
checkpoint file. Subtract its actual length from the injected initial
estimate. At that same reduced free-space sample a new frame must refuse
before planning, while the retained frame resumes, publishes generation 1
and reopens with all 32 nodes. The root test-support lane discovers the
case by inventory difference. Storage unit tests cover zero free space,
low and stopped policy states and a missing observation after a healthy
sample on both paths. No timeout or scheduling changes.
