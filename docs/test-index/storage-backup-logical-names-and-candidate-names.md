# Backup entry names are logical and candidate names skip Windows access-denied entries (#2169)

Owner: backup::tests::object_backup_names_are_logical_on_every_platform; backup::tests::backup_names_reject_backslash_separators; store::block_checkpoint_tests::block_checkpoint_scrubs_backs_up_and_restores; store::block_checkpoint_tests::block_checkpoint_backup_persists_nested_directories_and_parent_across_power_loss; durability::tests::candidate_name_taken_classifies_permission_denied_by_existence; durability::tests::candidate_creation_skips_and_keeps_names_it_does_not_own; durability::tests::candidate_creation_is_bounded_and_returns_the_last_filesystem_error
Lane: `//crates/storage:hawdb_storage_tests` (all six are `hawdb-storage` library unit tests); Weekly Platform CI "Storage Platform (windows-latest)"
Replay: `cargo test --locked -p hawdb-storage --lib -- backup::tests::object_backup_names_are_logical_on_every_platform --exact`; `cargo test --locked -p hawdb-storage --lib -- backup::tests::backup_names_reject_backslash_separators --exact`; `cargo test --locked -p hawdb-storage --lib -- store::block_checkpoint_tests::block_checkpoint_scrubs_backs_up_and_restores --exact`; `cargo test --locked -p hawdb-storage --lib -- durability::tests::candidate_name_taken_classifies_permission_denied_by_existence --exact`; `cargo test --locked -p hawdb-storage --lib -- durability::tests::candidate_creation_skips_and_keeps_names_it_does_not_own --exact`; `cargo test --locked -p hawdb-storage --lib -- durability::tests::candidate_creation_is_bounded_and_returns_the_last_filesystem_error --exact`

Backup manifest entry names are logical, `/`-separated names on every
platform. The backup writer derives an object's name from its relative path's
components (`hawdb_storage::backup::logical_backup_name`), never from the
host path's text, and backup verification, restore and the writer map a
logical name to a host path component by component
(`hawdb_storage::backup::backup_entry_path`). A `\` in an entry name is
rejected when a manifest is loaded or a name is validated. No backup with
`\`-separated names can exist: before this fix the Windows writer verified its
own output and failed before publishing a manifest, so old backups need no
normalization. The name test builds a Windows-shaped path from components so it
runs on every OS and fails if the writer uses the host path text (on Unix a
`\`-joined path must be refused). The block-checkpoint backup and restore test
is an ordinary unit test and runs on the Windows lane.

`create_candidate_file` treats `PermissionDenied` as "name taken" when the
candidate path exists, because Windows `CREATE_NEW` reports
`ERROR_ACCESS_DENIED` for a directory or a delete-pending file at that name. A
`PermissionDenied` for a name that does not exist is still reported. The
classification test covers both cases on every OS; the directory case of the
creation test exercises the Windows path on the Windows lane.

`candidate_creation_is_bounded_and_returns_the_last_filesystem_error`: when
every candidate name reports a taken name (here one existing directory), the
loop stops after `MAX_CANDIDATE_NAME_ATTEMPTS` (1024) attempts and returns the
last filesystem error itself, never skipping forever or reporting a misleading
"names exhausted" error. Removing the bound makes the test hang.

`store::block_checkpoint_tests::block_checkpoint_backup_persists_nested_directories_and_parent_across_power_loss`:
records `DurableStore::backup_to` on a block-checkpoint store under
`PowerLossModel` and drops every unsynchronized operation (`CrashPlan::default()`)
after acknowledgment, verifying that both `backup/` in its parent directory and
nested `objects/checkpoint-block/` subdirectories survive and restore cleanly.
