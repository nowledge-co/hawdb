# Non-branch checkpoint failure after the manifest write requires a reopen

Owner: `store::tests::non_branch_checkpoint_failure_after_manifest_write_refuses_writes_until_reopen`; `store_facade_tests::checkpoint_publication_tests::legacy_bootstrap_checkpoint_failure_after_manifest_write_fails_open_and_reopen_recovers` (`test-support`); `store_facade_tests::derived_repair_tests::local_manifest_sync_failure_after_rename_keeps_the_original_head_and_resumes_rebuild` (`test-support`)
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane); `//:hawdb_unit_test_support_tests` (existing test-support lane)
Replay: `cargo test --locked -p hawdb-storage --lib non_branch_checkpoint_failure_after_manifest_write`; `cargo test --locked -p hawdb --features test-support --lib -- legacy_bootstrap_checkpoint_failure local_manifest_sync_failure_after_rename`

Once a checkpoint starts writing the durable manifest, the published manifest
may already select the next WAL generation while the handle still appends to
the old one. A branch store already refuses writes after such a failure (its
local WAL generation no longer matches the branch head). A store without a
branch returned the plain error and stayed writable: a commit acknowledged
afterwards went to a WAL the manifest no longer selects and was lost on
reopen (reproduced with both injections below before the fix). Any failure
from the manifest write through adoption now becomes `StorageIntegrity` on
such a store, which poisons the handle. Production `Database` handles always
run on a branch store; the non-branch store is used to bootstrap a missing or
legacy project during `open`, and by offline derived-artifact repair.

`non_branch_checkpoint_failure_after_manifest_write_refuses_writes_until_reopen`
fails a non-branch checkpoint three ways: the `ManifestPublished` failpoint,
the manifest's directory sync failing after its rename
(`durable_manifest::fail_next_manifest_sync_after_rename`, test-support), and
the manifest replace failing before its rename. Each returns
`StorageIntegrity`, poisons the handle and refuses the next write; a reopen
recovers every acknowledged write, then writes and checkpoints normally.

`legacy_bootstrap_checkpoint_failure_after_manifest_write_fails_open_and_reopen_recovers`
writes rows to a legacy (non-branch) store and fails the bootstrap checkpoint
of `Database::open` with both post-rename injections: `open` fails with
`StorageIntegrity`, the next `open` reads every row, writes and checkpoints.
`local_manifest_sync_failure_after_rename_keeps_the_original_head_and_resumes_rebuild`
runs the existing interrupted derived-repair case with the directory sync
failing after the local manifest rename: the database refuses data access
until the repair is rerun, and the rerun resumes and completes.
