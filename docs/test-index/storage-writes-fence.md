# Write fence after an uncertain storage publication (#2217)

Owner: `store::tests::writes_fence`; `store::immutable_root::tests::writes_fence_branch`; `store::durable::checkpoint::tests::partial_sidecar_reopen`; `immutable_files::tests::alias_rename_*`; `store::immutable_root::tests::alias_mount_rename`; `api::tests::storage_recovery::writes_fence` (`test-support`)
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane); `//:hawdb_unit_test_support_tests` (existing test-support lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- writes_fence partial_sidecar_reopen alias_rename alias_mount_rename`; `cargo test --locked -p hawdb --features test-support --lib storage_recovery::writes_fence`

A handle fences its writes when a storage failure left the outcome of a
publication uncertain: later writes, commits, checkpoints and compactions
return `HawDBError::StorageWritesFenced` (`storage_writes_fenced`, not
retryable) with the reason of the first fencing failure; reads continue.
Only rebuilding the runtime from the published on-disk state clears the
fence: a reopen, or readmitting a branch from its published head
(`store::immutable_root::tests::writes_fence_branch::fenced_branch_is_cleared_only_by_readmission_from_its_published_head`:
the fenced runtime keeps refusing writes and publishes nothing; readmission
is unfenced, equals the acknowledged state and the unchanged head, then
writes, compacts, checkpoints and readmits consistently). The fence is
shared with snapshots and checkpoint sources and checked at
`Database::ensure_writable`, `commit_prepared_mutation_ops`, the durable WAL
appends, checkpoint and compaction entry and checkpoint publication.

Fencing failures:
- `publish_outcome_unknown`: any `PublishOutcomeUnknown` reaching
  `GraphStore::poison_on_storage_error` (relational row-page/overflow
  publication after its rename, and a checkpoint alias whose rename landed but
  was not bound, since new opens and unbound writes then reach the shared
  object). `row_page_compaction_publish_outcome_unknown_fences_writes_until_reopen`
  makes the next row-page publication rename and then fail
  (`relational::fail_next_row_page_publication_after_rename`, test-support):
  reads, counts and snapshots keep working; `create_node`, SQL insert,
  checkpoint and compaction return the fenced error; after reopen every
  acknowledged row is present and writes, checkpoint and compaction succeed.
  `publish_outcome_unknown_fences_writes_and_reopen_recovers` repeats it
  through `Database` (Cypher and SQL writes and `checkpoint` report code
  `storage_writes_fenced`, MATCH/SELECT still answer, reopen recovers).
  `alias_rename_reply_lost_after_rename_exposes_the_new_object_to_new_opens`
  and `alias_rename_reply_lost_on_an_unbound_path_reads_the_new_object_natively`
  show why that alias case is uncertain and require it to convert to
  `PublishOutcomeUnknown`.
- `sidecar_publish_failed`: replacing checkpoint cache files (projected
  graphs, source scan) failed part-way before the manifest was published.
  `partial_sidecar_publication_{descriptor,payload}_failure_*` fail the
  source-scan descriptor or payload replacement: the handle reads, refuses
  writes and checkpoints, and a reopen equals a control store that never
  failed, also after a write and a second reopen (the `_then_write_` cases
  fail if the epoch checks on projected graph artifacts are removed).

Not fenced (nothing published, a plain retry is safe):
`checkpoint_preparation_failure_keeps_handle_writable_and_retry_publishes`
(`CheckpointPersisted`, `WalPrepared`),
`checkpoint_preparation_permission_refusal_keeps_handle_writable`
(`StoragePermissionDenied` while preparing),
`checkpoint_preparation_storage_full_does_not_poison_live_handle`
(`StorageFull` during explicit or background checkpoint preparation downgrades
to `RetryAfterSpaceAvailable` without poisoning or fencing the live handle),
`backup_destination_failure_keeps_source_writable_and_retry_succeeds`,
`alias_rename_refused_before_rename_keeps_previous_alias_and_retries` (no
candidate left, previous alias and binding kept, retry binds the new object),
the existing `held_wal_rollback_keeps_empty_header_for_reopen_and_same_handle_retry`
and `partial_write_rolls_back_and_next_commit_succeeds` (WAL rollback), and
`failed_branch_wal_removal_is_retryable_reclamation_debt` (reclamation).
`branch_checkpoint_alias_rename_*_poisons_until_readmission` record that an
alias failure inside a branch checkpoint, after the local WAL rotation,
already poisons the handle (`StorageIntegrity`), with the branch head intact,
every object that existed before the failure byte-identical, a child branch
sharing those objects reading exactly what it read before (also after main is
readmitted, written and checkpointed), and a retry after readmission
succeeding. The `Database` test also requires SQL `CREATE TABLE`, SQL
`CREATE INDEX` and Cypher `CREATE RANGE INDEX` on a fenced handle to return
`storage_writes_fenced`.
