# Default `SKRPGM06` and Automatic Background Migration (#3081)

Owner: `relational::row_page::publication::tests::chunked_dir` (hawdb-storage); `api::tests::row_dir_auto_migrate` (hawdb); `api::automatic_checkpoint::row_dir_migration::tests` (hawdb); `api::automatic_checkpoint::tests::row_dir_relock` (hawdb)
Lane: `hawdb-storage` lib tests; `hawdb` lib tests; `hawdb` power-loss `checkpoint_leftovers`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::row_page::publication::tests::chunked_dir`; `cargo test --locked -p hawdb --lib -- api::tests::row_dir_auto_migrate`; `cargo test --locked -p hawdb --lib -- api::automatic_checkpoint::row_dir_migration::tests`; `cargo test --locked -p hawdb --lib -- api::automatic_checkpoint::tests::row_dir_relock`; `cargo test --locked -p hawdb --features test-support --lib -- api::tests::power_loss::checkpoint_leftovers`

## Coverage

Protects B1 Phase 3B (`hawdb#3081`):

- **Default `SKRPGM06` for new databases**:
  `api::tests::row_dir_auto_migrate::new_database_writes_skrpgm06_chunked_directory_by_default`
  verifies that a newly created `Database` writes `SKRPGM06` + `SKRPDB01`
  (`relational-row-dir-<gen>.blocks.hawdb`) on its first checkpoint and reopens
  read-only with `RecoveryMode::Strict` and zero mutation.
- **Persistent migration failure backoff and pin release**:
  `api::automatic_checkpoint::row_dir_migration::tests::persistent_migration_failure_backs_off_abandons_and_releases_pin`
  places a regular file at `.row-dir-migrate` on a legacy `SKRPGM02..=05` root,
  verifies typed errors are separated from cooperative `Yield`, retries back off
  and stop after 3 consecutive failures, the reader pin is released on failure
  and abandonment, and the legacy root remains intact and readable.
- **Crash-resumable bounded migration**:
  `chunked_dir_migrator_resumes_after_truncation_and_publishes_atomically`
  advances `RowPageDirMigrator` one leaf at a time, appends partial crash bytes
  beyond `dir_valid_bytes`, verifies truncation on resume, atomically publishes
  `SKRPGM06` reusing all 70 physical pages with `dir_generations == [1]`, scrubs
  all pages, and verifies the pinned base legacy snapshot remains readable.
- **Concurrent commit retargeting**:
  `chunked_dir_migrator_retargets_on_concurrent_commit_and_reuses_unchanged_tables`
  advances the legacy root from gen 1 to gen 2 modifying only `alpha`, verifies
  `beta`'s staged `RowPageDirTableRoot` is reused verbatim without rewriting its
  blocks, and applies an in-flight delta on `alpha` during cutover to gen 3.
- **Corrupt staging and empty tables**:
  `chunked_dir_migrator_recovers_from_corrupt_state_and_handles_empty_tables`
  verifies corrupt `state.bin` in a pre-existing directory is refused and
  preserved (never truncated or deleted), and empty tables from a clean
  staging directory publish `SKRPGM06` with no 0-byte directory-block file.
- **Staging ownership and symlink safety**:
  `chunked_dir_migrator_preserves_unowned_replaced_linked_and_sibling_files`
  and
  `api::automatic_checkpoint::row_dir_migration::tests::legacy_open_preserves_preexisting_replaced_and_sibling_migrate_files`
  verify pre-existing sentinel `blocks.dir` (no state), equal-length replaced
  `blocks.dir` (`NativeIdentity`: Unix `dev`/`ino`, Windows `FILE_ID_INFO`;
  non-Unix/non-Windows fails closed), regular single-link `state.tmp`
  sentinels inside the staging directory, symlinked
  `blocks.dir` / `.row-dir-migrate`, and unrelated sibling files are refused
  and keep exact bytes through both migration and `discard` cleanup.
- **Interrupted staging**:
  `chunked_dir_migrator_completes_after_interrupted_staging_steps` plants the
  on-disk shapes left by a process stopped during staging creation, between the
  `state` temporary sync and rename, and part-way through `discard`, then
  reopens and completes migration. Scratch entries live beside
  `.row-dir-migrate/` under fresh names and leftovers keep exact bytes.
- **Progress under a spent quantum**:
  `chunked_dir_migrator_progresses_when_the_quantum_is_already_spent` reopens
  per step with `should_yield` always true, as when opening the staging area on
  disk outlasts the scheduler quantum, and requires the migration to finish.
- **Cutover with slow barriers** (`--features test-support`):
  `api::tests::row_dir_auto_migrate::legacy_database_cuts_over_when_directory_syncs_outlast_the_quantum`
  delays every directory sync past the scheduler quantum and requires an opened
  legacy store to reach `SKRPGM06`, independent of the filesystem under test.
- **Discard ordering**:
  `chunked_dir_discard_syncs_before_removing_the_ownership_record` fails the
  staging-directory sync and requires `state.bin` to survive.
- **Close during a migration probe**:
  `api::automatic_checkpoint::tests::row_dir_relock::stop_while_the_owner_is_unlocked_after_a_migration_probe_returns`
  pauses the owner while its lock is released after a probe, calls `stop`, and
  requires it to return.
- **Deferred cutover does not probe**:
  `api::automatic_checkpoint::tests::row_dir_relock::deferred_cutover_waits_instead_of_probing_the_migration_again`
  defers the cutover of a staged legacy store with a memory backoff and requires
  the probe count to stay unchanged across a wake.
- **Deferred cutover is retried**:
  `api::automatic_checkpoint::tests::row_dir_relock::deferred_cutover_runs_when_the_backoff_expires_without_a_wake`
  delivers no write and no wake and requires the cutover checkpoint after the
  backoff, not before it.
- **Checkpoints during migration** (`hawdb#3213`,
  `chunked_dir_resume`): page splits, merges and deletions on both sides of
  the staged boundary; migration finishes with a checkpoint after every step;
  unreachable staged blocks stay bounded; rebasing is cancellable, needs no
  previous generation, and stages only a table with a corrupt block again.
  A compaction or discard stopped after any of its steps resumes, keeping any
  file it cannot account for, and a table
  dropped and recreated with the same name, key range and row count reuses no
  staged block. Each case compares the chunked directory with the legacy root it replaces.
- **Rows under a moving base**:
  `api::tests::row_dir_auto_migrate::legacy_database_keeps_every_row_while_checkpoints_move_the_migration_base`
  updates, inserts, checkpoints and reopens until cutover, then compares every
  row, before and after another reopen.
- **Transition benchmark** (`#[ignore]`):
  `chunked_dir::bench_row_page_dir_migration_transition` measures cold open,
  first read, first checkpoint (no sync rebuild), per-step latency (`p50`/`p99`/`max`),
  foreground latency during migration, total migration time, cutover time, and
  directory bytes on a 4,000-page legacy store.
- **Reclamation oracle**:
  `api::tests::read_transactions::read_transaction_retains_carried_graph_base_until_release`
  checks reclamation of the unrelated row-page manifest while allowing `SKRPGM06`
  COW directory blocks to be reused across checkpoints.
- **Power-loss family inventory**:
  `api::tests::power_loss::checkpoint_leftovers` tracks
  `relational-row-dir-.blocks.hawdb` in `EXPECTED_FAMILIES`.
