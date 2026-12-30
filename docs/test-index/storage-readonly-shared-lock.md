# Storage Read-Only Shared Directory Locks (#3103)

Owner: `ownership::tests`, `store::durable::tests` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- ownership::tests && cargo test --locked -p hawdb-storage --lib -- store::durable::tests`

Protects concurrent shared read-only directory leases (`File::try_lock_shared()`
and in-process reader/writer tracking) introduced for Ducter F7 (`close #3103`),
while preserving writer exclusion, POSIX unlock-before-release ordering, and
missing-lock ENOSPC `StorageFull` refusal.

Verifies:
- `ownership::tests::allows_concurrent_in_process_read_only_leases_and_excludes_writer`: multiple in-process shared read-only leases (including path aliases) coexist while excluding writers until the last reader drops, and active writers reject shared readers.
- `ownership::tests::allows_concurrent_cross_process_read_only_leases_and_excludes_writer`: cross-process `try_lock_shared()` allows concurrent readers across processes while rejecting writers until every reader releases its lock.
- `ownership::tests::standard_read_only_store_opens_concurrently_without_directory_writes`: two concurrent `GraphStore::open_read_only_with_durability_and_replay_config` handles succeed, exclude writers until both close, and leave directory entries/metadata unchanged.
- `ownership::tests::missing_lock_storage_full_refuses_ordinary_open_and_preserves_cross_process_exclusion`: missing lock file + ENOSPC still fails closed with typed `StorageFull` (`53100`) and existing lock files are opened read-only without calling `ReadWriteCreate`.
- `store::durable::tests::derived_repair_keeps_exclusive_lease_and_excludes_read_only_open`: `DurableStore::open_for_derived_repair` retains an exclusive writable directory lease (`LOCK_EX`) and rejects concurrent ordinary read-only opens with `AlreadyOpen`.
