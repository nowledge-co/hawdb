# Pre-ready startup search storage format migration

Owner: `out_of_core::migration::tests` (hawdb-search); `embedded_store::tests::startup_search_migration_tests` (hawdb)
Lane: `//:hawdb_search_tests` (all feature profiles: default, minimal, background-only, vector-only, vector-background); `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb-search --all-features --lib -- out_of_core::migration::tests:: && cargo test --locked -p hawdb --all-features --lib -- embedded_store::tests::startup_search_migration_tests::`

Covers opt-in, explicitly authorized out-of-core search storage format upgrades (`SearchOutOfCoreStorageFormat::MetadataBlocks` = v5 `HDMBLK01`/`HDPOST03`, `CompactDeduplicated` = v6 deduplicated `HDCBLK01`/`HDVSEG03`) integrated into the pre-ready startup path (`SearchOutOfCoreReader::open_with_storage_migration` and `EmbeddedStoreOpenOptions::with_search_storage_format_migration` through `EmbeddedStore::open_with_options` / `EmbeddedStoreHandle::open_with_options`):

- Default startup without `with_search_storage_format_migration` keeps `Compatible` (`<= v4`) behavior unchanged with zero disk writes.
- Authorized startup upgrades acquire exclusive graph ownership, suspend automatic background checkpointing before branch admission (`commit_epoch()`), acquire and retain `SearchProjectionPublishLease` across format detection, downgrade/authorization validation, streamed `BuildMemory`-admitted rewrite, atomic selector swap, and verified reopen, exposing the serving handle only after verification succeeds.
- Subsequent restarts with the same upgrade option are idempotent no-ops (`migrated: false`) with zero selector modification; ordinary post-startup writes, compactions, replacements, and epoch advances inherit and preserve the upgraded v5/v6 profile.
- Missing authorization (`authorize_one_way_upgrade: false`), format-profile downgrades (`v6 -> v5/v4`, `v5 -> v4`), incompatible/newer selector versions (`min_reader_version = 99`), and invalid open modes (`ShadowReadOnly`, `FullResidencyMaintenance`, `QualifiedOutOfCore`, graph-only) fail startup closed before creating stages or mutating disk.
- Mid-migration failure (tight `working_memory_bytes` budget or `test-support` injected failure before atomic swap) fails startup closed, cleans up private staging, leaves the original generation intact on disk, and succeeds on retry.
- `test-support` exclusion coverage pauses startup migration before swap and proves concurrent writable opens, external search publishers (`ProjectionBusy`), and background automatic checkpointing cannot run before migration completes.
