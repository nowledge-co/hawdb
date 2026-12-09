# Legacy root-layout bootstrap generation is reclaimed (#2162)

Owner: `api::tests::object_reclamation::legacy_admission_*`; `api::tests::object_reclamation::legacy_bootstrap_generation_is_reclaimed_after_main_moves_on`; `api::tests::object_reclamation::interrupted_legacy_retirement_is_completed_by_the_next_open`; `api::tests::object_reclamation::fresh_empty_bootstrap_root_is_released_after_first_checkpoint`; `api::tests::object_reclamation::child_forked_at_bootstrap_root_keeps_it_until_deleted`; `api::tests::object_reclamation::read_only_open_never_retires_legacy_files`; `api::tests::object_reclamation::undeletable_legacy_files_are_reported_and_keep_the_bootstrap_root` (Unix); `api::tests::object_reclamation::legacy_file_held_without_share_delete_is_reported_in_use` (Windows); `api::tests::power_loss::legacy_root_retirement_cuts_reopen_and_finish_cleanup`; `store::immutable_root::tests::object_reclamation` (hawdb-storage)
Lane: `//:hawdb_unit_general_tests` (root `api::tests::object_reclamation` cases); `//crates/storage:hawdb_storage_tests` (storage cases); the `api::tests::power_loss` case belongs to the existing weekly/Windows power-loss owners (docs/BRANCH_POWER_LOSS_QUALIFICATION.md), not to `//:hawdb_unit_test_support_tests`
Replay: `cargo test --locked -p hawdb --lib api::tests::object_reclamation`; `cargo test --locked -p hawdb --features test-support --lib api::tests::power_loss::legacy_root_retirement_cuts_reopen_and_finish_cleanup -- --test-threads=1`; `cargo test --locked -p hawdb-storage --lib object_reclamation`

A database whose root already holds a legacy root-layout generation is
adopted into `main`'s bootstrap sealed root by hard link. Before #2162 the
legacy root files were never unlinked and `main`'s `base_root_digest` kept the
bootstrap closure as a reclamation root forever (an LDBC SF0.1 import kept
2 x 453 MB).

- `legacy_bootstrap_generation_is_reclaimed_after_main_moves_on` (Unix):
  400 legacy nodes written through `GraphStore` and checkpointed; the
  bootstrap open leaves no adopted root file; `CREATE INDEX`, two writes and
  two checkpoints, then explicit reclamation: the bootstrap sealed root is
  gone while the catalog binding is unchanged, the object store equals the
  retained heads' closures, no link anywhere in the project keeps a bootstrap
  inode no retained head carried, and an open handle to each such original
  inode reports zero links. The handles prevent inode-number reuse during the
  audit and are dropped before measuring remaining bytes. Total unique bytes stay below two head
  closures (current plus the predecessor `CurrentAndPrevious` keeps in the
  branch data directory), and data, a new child branch from `main` and a
  further sweep work after reopen.
- `interrupted_legacy_retirement_is_completed_by_the_next_open`: restores all
  and then half of the adopted files from their bound objects (crash before
  and during the unlinks); each reopen reads all data and removes them. A file
  that reappears while open keeps the bootstrap root through checkpoints and
  reclamation until the next open retires it.
- `fresh_empty_bootstrap_root_is_released_after_first_checkpoint`: a fresh
  `Database::open` keeps its (empty) bootstrap root while `main` selects it,
  releases it after checkpoints, then reopens and forks normally.
- `child_forked_at_bootstrap_root_keeps_it_until_deleted`: a child forked
  before `main` checkpoints records the bootstrap root as its baseline; it
  survives `main`'s checkpoints and sweeps with a complete closure and is
  reclaimed after the child is deleted.
- `read_only_open_never_retires_legacy_files`: with all adopted files restored
  (crash before the unlinks), a read-only open plus a query leaves every file
  in the project byte-identical with unchanged length and mtime and keeps all
  legacy files; the next writable open removes them. Moving the retirement
  ahead of the read-only check makes this test fail.
- `undeletable_legacy_files_are_reported_and_keep_the_bootstrap_root` (Unix,
  #2170; returns early when run as root, which ignores permission bits): with
  every adopted file restored after `main` moved on and the project root made
  read-only (`0o555`, restored by a drop guard), the writable open and main admission succeed
  and `Database::legacy_bootstrap_retirement_report()` shows nothing removed,
  every file pending and failed (the pass keeps trying after the first
  failure), and `last_error` `storage_permission_denied` with native `EACCES`;
  explicit reclamation reports `legacy_bootstrap_files_pending` equal to the
  file count and keeps the bootstrap root. With the mode restored the next
  open removes them all (`pending_files` 0, no error) and reclamation reports
  0 pending and releases the root.
- `legacy_file_held_without_share_delete_is_reported_in_use` (Windows, #2170):
  one adopted file held open without `FILE_SHARE_DELETE` during the writable
  main admission; admission succeeds, removes the others and reports one pending/failed
  file with `storage_file_in_use` (native 32 or 33); the file stays until the
  handle is dropped and a reopen retires it.
- The interrupted and read-only cases also assert the report: removed counts
  equal the restored files, and a read-only open reports `None`. The
  reappearing-file case asserts `legacy_bootstrap_files_pending` 1 while the
  root is kept and 0 once it is released.
- `legacy_root_retirement_cuts_reopen_and_finish_cleanup` (power-loss
  recorder): cuts before the first adopted-file unlink and before/after one in
  the middle, with lost and fully persisted unsynchronized operations
  (persisted partial deletion is asserted); every image reopens as the branch
  project with all legacy rows, the open removes the survivors, and two
  checkpoints plus reclamation free the bootstrap root.
- Storage `store::immutable_root::tests::object_reclamation` cases now expect
  `main`'s base root to be reclaimed once `main` advanced (the fixture keeps
  no legacy root files); the damaged-live-root case damages a child's
  creation baseline instead.
- `api::automatic_checkpoint::tests::headroom::{active_cleanup,admitted_transaction,foreground}`
  used the project root's dead bootstrap file `checkpoint.1.hawdb` as their
  "retirement leaves it intact" sentinel; it is now retired at open, so they
  watch the main branch's newest data-root checkpoint instead.

The `legacy_admission_*` regressions for
https://github.com/nowledge-co/hawdb/issues/2227 cover:

- metadata-only open/close preserves the complete file/byte/mtime map;
- default main admission and explicit `USE BRANCH main` retire only after success;
- a damaged main head refuses both entry points without changing any files;
- a real unsupported relational checkpoint layout preserves all durable files,
  including every restored adopted artifact (disposable `runtime/` mounts are
  excluded for this existing layout-refusal contract);
- selecting a valid child while main is damaged keeps main's adopted files.

The read-only snapshot assertion remains unchanged. Existing successful cleanup
and power-loss guards explicitly force data admission before checking retirement;
none of their deletion, row, retained-root, or crash-image assertions is removed.

No new lane, profile or timeout.

The captured-project replacement guard also checks that failed main retirement
retains its diagnostic without unlinking, while child selection produces no new
retirement report even when the namespace has been replaced. Report publication
precedes runtime visibility; concurrent pause-injection coverage is not verified.
