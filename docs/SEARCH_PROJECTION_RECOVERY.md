# Search projection open-time verification and fallback

Phase A of search-projection integrity. No on-disk format change and no change
to any fsync.

## Host contract

Call `recover_out_of_core_projection` BEFORE opening the projection. No handle
(reader or writer) to the root may be open while it runs: it renames and
replaces files the handle would still reference. It takes the root's
publication lease, so a concurrent publisher excludes it.

## What counts as damage

Only these are damage: a closure file that is missing, a file whose length
differs from the selector, a file whose sha256 differs, and a selector that
cannot be decoded (or exceeds its size bound). Every other I/O error (failing
to open or read a file: fd exhaustion, permissions, transient EIO; failing to
read the selector or the ownership records) is returned as `Err` and changes
NOTHING on disk: such an error says nothing about the content, and acting on
it could discard a good newer generation. Tests:
`unreadable_artifact_or_selector_is_an_error_and_changes_nothing`.

## Behaviour

`hawdb_search::projection_recovery::recover_out_of_core_projection(root, options)`
runs before a host opens the projection, under the root's publication lease:

1. Every artifact of the active selector's closure is checked for existence
   and exact length. Control files (descriptor, layout, lexical manifest,
   mutation runs) are always hashed against the selector's sha256. Payload
   files (segment, metadata, vector, lexical, RaBitQ) are hashed when their
   total size is within `verify_budget_bytes` (default 256 MiB) or
   `force_full_verify` is set. Above the budget they are length-checked only;
   their per-block, per-range and per-row checksums still run on every read.
2. A damaged active generation falls back to the previous complete
   generation, `search_projection.out_of_core.manifest.prev.hawdb`, which must
   verify the same way. The previous selector is reinstated with a durable
   replace; the damaged selector is kept as `<selector>.corrupt.<ms>`; closure
   files newer than the restored generation are renamed to the ordinary
   `.corrupt.<ms>` quarantine name so a later publication cannot collide with
   them, and cleanup deletes them once a verified closure is active.
3. If the projection records externally owned kinds, whose documents the
   graph change log cannot replay, the rows-required fence is raised so the
   host re-pushes them. The records are read and the fence is raised BEFORE the
   selector is switched back: an unreadable record or a fence that cannot be
   raised returns `Err` with nothing changed, so the older generation is never
   served unfenced. (Tests: `fallback_with_externally_owned_kinds_raises_the_rows_fence`,
   `unreadable_ownership_records_refuse_the_fallback_and_change_nothing`,
   `a_failing_fence_raise_refuses_the_fallback_before_switching_the_selector`.)
   If switching the selector fails after the fence was raised, recovery
   returns `Err` but the fence stays raised (the safe direction: the host
   re-pushes rows it may not have needed to; this case is not covered by a
   test). A fence raise that fails before the switch is covered by
   `a_failing_fence_raise_refuses_the_fallback_before_switching_the_selector`.
4. If the previous selector is absent, damaged or its closure was reclaimed,
   the result is `Unrecoverable` and nothing is changed. The host rebuilds
   from the graph (`rebuild_out_of_core_search_projection`).

After a fallback the projection is simply older than the graph: the host's
ordinary change-log catch-up replays the commits after its epoch, including
deletes.

A selector written by a newer HawDB is a typed refusal
(`UnsupportedStorageFormat`), never damage; nothing is changed.

## Previous selector

A publication whose closure differs from the active one hard-links the
selector it replaces to the previous-selector name before the new selector is
renamed into place. The link entry is made durable by the directory sync the
selector replace already performs. A metadata-only epoch advance reuses the
closure and leaves the previous selector alone. Generation cleanup retains the
previous selector's closure.

The closure that is verified (and later retained by cleanup) is computed from
the files the selector itself lists, per segment (`descriptor_file`,
`layout_file`, `lexical_manifest_file`, `payload_file`, `metadata_payload_file`,
`vector_payload_file`, the RaBitQ artifact when listed) and per mutation run,
never from name patterns, so a later layout change that renames or adds listed
files changes the closure with the selector. (The lexical artifact name is
derived from the segment's recorded lexical generation, as every reader does.)

The `.prev` selector is read with the same reader-version gate as the active
one (`min_reader_version`, checked before the body is decoded). A `.prev` that
needs a newer reader is explicitly rejected with `UnsupportedStorageFormat`: it
is never read as data, never treated as damage, nothing is rewritten and no
fallback happens. Test: `a_previous_selector_from_a_newer_writer_is_rejected_not_read_as_data`.

## Runtime read failures

Only a read-content verification failure (sha256, block/row/range/lexical-block
checksum, or a structurally invalid decode of stored bytes) is the typed `HawDBError::SearchProjectionIntegrity
{ detail, artifact }` (code `search_projection_integrity`, `is_retryable() ==
false`, does not poison the handle). `artifact` names the damaged artifact
(`kind`, and `path` when known; either may be empty). The host marks the
generation bad and falls back or rebuilds. `artifact` carries the kind and the
file name wherever the reading segment is known. Open-time length/checksum
refusals are unchanged.

Everything that is not corruption keeps its original error type and must not
trigger a fallback or rebuild: read-admission limits (an envelope or
uncompressed size above the configured limit, a byte budget; memory-budget
refusals keep their own retryable type), write-time encode failures (an id too
long to encode, a size overflow: our own bug), and routing misses such as a
candidate with no visible document route. Tests:
`admission_and_encode_failures_are_not_projection_integrity`,
`envelope_admission_limits_are_not_projection_integrity`,
`a_candidate_without_a_visible_route_is_not_projection_integrity`.

## Clean-shutdown marker

`mark_clean_shutdown` / `take_clean_shutdown_marker` write and read-and-clear
`search_projection.clean_shutdown.hawdb`. A host treats an absent marker as an
unclean shutdown and sets `force_full_verify`. The marker's absence never
prevents opening. Removing the marker does no directory fsync, which is safe:
the marker only decides whether the host sets `force_full_verify`. A removal
lost in a crash can at worst leave a stale "clean" marker, which skips only the
optional full hash of payloads above the budget; length checks, control-file
hashing and every per-block/row checksum on read still apply.

## Stage directories

`.search-generation.<pid>.<seq>.stage` directories of a dead writer process
are removed at open (Linux, via `/proc`) when no selector names them.

## Releasing the previous generation

The previous selector and the files only it owns (typically the segments a
compaction merged) are retained so a damaged current generation can fall back.
At most one extra generation is retained, and only until the current
generation passes verification. `verify_current_and_reclaim_previous(root)`
(`EmbeddedStoreHandle::verify_search_projection_and_reclaim_previous`, admitted
as `Background` maintenance, no store lock held):

1. fully sha256-verifies the current closure (never the budgeted lazy mode)
   WITHOUT the publication lease, so a long verification never makes a
   publisher wait. It checks its task for cancellation about every MiB and per
   file (cancelled or expired: typed `RuntimeTaskStopped`, nothing changed);
2. takes the publication lease only for the rest, and re-reads the selector,
   which must be byte-identical to the verified one. A publication or any
   replacement since makes the verification stale: `Kept(SelectorChanged)`.
   This comparison, not holding the lease while hashing, is what makes the
   reclaim correct. A defect seen while hashing is confirmed the same way: a
   publication's own cleanup may have deleted the files being hashed, so when
   the selector moved the result is `SelectorChanged`, never `CurrentDamaged`;
3. re-reads the previous selector, removes it first (so a crash leaves only
   unreferenced files that ordinary cleanup reclaims) and deletes the files
   only the previous closure names. Nothing in the current closure is touched.

The handle method is admitted as `Background` maintenance (the governor's
blocking-operator working memory plus the 64 KiB hash buffer, one I/O slot:
the closure is read through a single sequential stream; its byte volume is
bounded by the cancellation points, not by admission), with the store lock
released.

A defect in the current generation is `Kept(CurrentDamaged)` and every I/O
error is `Err`: nothing is reclaimed and the next open still falls back. The
removal of the previous selector does no directory fsync; if it is lost in a
crash, the previous selector reappears pointing at deleted files (recovery
reports it unrecoverable as a fallback) and a repeat call finishes the job.

`previous_generation_retention(root)` / `search_projection_previous_retention()`
report `awaiting_verification` (a previous selector exists) and
`retained_bytes`. The engine does not schedule the verification by itself. If the host never calls `verify_search_projection_and_reclaim_previous`, `.prev` is never reclaimed and is retained indefinitely. The host (e.g. Mem) should call it after a compaction or content publication.
Tests: `previous_generation_is_retained_until_the_current_one_is_verified_then_reclaimed`,
`failed_verification_reclaims_nothing_and_the_next_open_falls_back`,
`an_io_error_during_verification_keeps_the_previous_generation`,
`a_publication_during_verification_reclaims_nothing`,
`the_lease_is_free_during_hashing_and_held_during_reclaim`,
`a_real_publication_during_verification_is_not_blocked_and_reclaims_nothing`,
`files_deleted_by_a_racing_publication_are_not_reported_as_damage`,
`a_cancelled_verification_reclaims_nothing`,
`issue_2369_handle_verification_releases_the_retained_previous_generation`.

## Reclaiming the previous generation and live readers (hawdb#2380)

`verify_current_and_reclaim_previous` removes the files only the previous
selector names, one at a time, under the root's eviction-unlink lock and only
when no reader pins them (the check ordinary cleanup applies). A reader opened
before a compaction still serves the previous generation, and its bounded
descriptor pool reopens an evicted artifact by name, held on disk by a
per-artifact pin; a pinned file is skipped. It is then named by no selector, so
it is not lost track of: once the reader is gone (a crash and reopen look the
same), the next ordinary cleanup, run by a publication, deletes it. Every file
of a closure parses to an artifact key; a name that does not is left alone.

Scope: pins live in this process. A reader in another process on the same
root has no pin here, exactly as for ordinary cleanup, so hosts that open one
store from two processes (a CLI beside a server) must not rely on the reclaim
being invisible to the second process.

## After `SearchProjectionIntegrity`

The error is not retryable and does not poison the handle: the graph is intact.
A derived artifact the selector names that is unreadable or missing is this
error on the read path. Recovery is the host's, in this order: reopen with
`recover_out_of_core_projection`, which falls back to the previous generation
while its closure is still on disk (not after the reclaim above); otherwise
rebuild from the graph with `rebuild_out_of_core_search_projection`. HawDB does
not rebuild by itself; a host that maps this error to "degrade Search and
rebuild" (Mem) must schedule that rebuild, or Search stays unavailable until
the next successful rebuild.

## Projection syncs only at a checkpoint (hawdb#2392)

`IncrementalSearchMaintenanceOptions::projection_durability` selects when the
projection's files are made durable. The default, `PerPublish`, is unchanged:
every publication syncs its files and directories. With `AtCheckpoint` the
handle registers the projection root in a `DeferredSyncScope`
(`hawdb_storage::durability`): file syncs and directory syncs under the root are
skipped (and counted) while the scope lives; the graph write-ahead log keeps its
own setting. The scope belongs to the handle and deregisters when it drops, so
two stores in one process, or the same root after a close, never share state;
a second live scope on the same root is refused at open with the typed
`HawDBError::Semantic` (a precondition refusal, not store damage). A file opened
under the scope stops deferring when the scope drops. While any scope is live,
each `OpenOptions::open` and `sync_directory` in the process pays two path
canonicalizations to decide whether it is under a scope; nothing is paid when no
scope exists.

**Baseline.** Opening with `AtCheckpoint` first makes the opened generation
durable and records it as the synced selector, so a power loss before the first
checkpoint still has a durable fallback, and the synced selector forces full
verification from the start.

**Checkpoint.** `EmbeddedStoreHandle::checkpoint_search_projection()` takes the
publication lease, syncs every file and then every directory under the root
(`DeferredSyncScope::sync_tree`), then hard links the active selector as
`search_projection.out_of_core.manifest.synced.hawdb` (the *synced selector*,
replaced atomically, root synced) and records the graph commit epoch it covers.
It is also run by a clean close of the handle (best effort), and by the next
maintenance entry point of the handle, before it takes any lock (so the fsyncs
never run under the store's write lock), when `max_unsynced_publications` (256) or `max_unsynced_bytes`
(64 MiB) is reached, or when the graph commit epoch has advanced half of
`max_search_projection_change_log_entries` past the last durable epoch (below).
A checkpoint queues for Background admission for 200 ms; after
`CHECKPOINT_STARVATION_REFUSALS` (3) admission refusals in a row (see
`search_projection_checkpoint_admission_refusals()`) the next one is admitted in
the Foreground pool (only slot, task or queue saturation counts: `memory_pressure` neither counts nor resets, and a checkpoint is never admitted under Critical pressure), so another Background task holding the only Background
I/O slot of a slow device cannot keep the projection from ever becoming durable.
The checkpoint of `mark_search_projection_clean_shutdown` is admitted in the
Foreground pool from its first attempt, with the same Critical
memory-pressure refusal (refused at once, never waited on). A full Foreground
pool or any other slot saturation (`foreground_task_saturated`, `io_saturated`,
`cpu_saturated`, `blocking_task_saturated`, `background_task_saturated`,
`queued_ahead`; never `memory_pressure` or `memory_saturated`) is retried for up
to 5 seconds (`SHUTDOWN_CHECKPOINT_FOREGROUND_WAIT`): it lasts only while other
work holds the slot. The call blocks its thread for that long, so an async host
calls it from `spawn_blocking`. Any `Err` from it, a tree-sync failure included,
means "retire nothing". A refusal that remains is counted in the never-reset
`search_projection_shutdown_checkpoint_refusals()` and recorded as the `last
error` of `search_projection_unsynced()`; no marker is written, and a host must
then retire none of the repair entries that only the projection can replay. `queued_ahead` counts as starvation like a held slot;
`memory_saturated` does not (both pools share that budget). The escalated
attempt does not queue, because a queued Foreground waiter does not pass a
Background waiter selected ahead of it.
A failed checkpoint records nothing, is reported by
`search_projection_unsynced()` (`last error`) and is retried by the next
publication. The host should still call it periodically. **Clean shutdown:** a clean marker
makes the next open skip full verification, which is only sound when the tree is
durable, so `mark_clean_shutdown` refuses while a deferring projection has
unsynced publications, and `EmbeddedStoreHandle::mark_search_projection_clean_shutdown`
checkpoints and writes the marker only when that succeeded (a failed checkpoint
marks nothing: the next open verifies everything).

**What a host may retire.** After a power loss the projection can be older than
what the host was told. The graph change log catches it up for documents the
graph carries, but a document owned outside the graph (a repair entry the host
holds only until the publication returns) has no other source. Such an entry
must not be retired when its publication returns. Read
`EmbeddedStoreHandle::search_projection_generation()` after the publication
returned (a concurrent publication can only raise it, which only delays the
retirement) and retire the entry once
`search_projection_synced_generation()` is at or above it; recover entries still
waiting by replaying them. Generations are only comparable within one
process lifetime: after a power loss the projection falls back to the synced
generation and the next publications are numbered from there again, so a
generation lost with the unsynced tail is issued a second time. A host must
therefore treat every entry still waiting for a checkpoint when it opens the
store as unfinished and replay it, never compare it with the new run's
generations. With `PerPublish` the synced generation is the served one, so the
condition holds at once.

**Retention.** The synced selector's closure is protected like the previous
selector's: ordinary generation cleanup keeps it, and
`verify_current_and_reclaim_previous` never deletes a file the synced selector
names. It is released when a later checkpoint moves the synced selector forward.

**Recovery.** `recover_out_of_core_projection` tries, after the active
generation, the previous selector and then the synced selector, and restores the
first that verifies (reported as `FellBackToPrevious`, whose `restored_generation`
identifies it). With a synced selector present and no clean-shutdown marker,
every artifact is fully hashed (a power loss can leave a file with its name and
length but without its data). Only when none verifies is the result
`Unrecoverable` and the host rebuilds from the graph. After a restore the host
catches the projection up from the graph change log as for any lagging
projection; nothing is rebuilt.

**Change-log window.** The graph change log is a bounded window
(`max_search_projection_change_log_entries`, default 4096, and a byte bound),
trimmed oldest first regardless of projection consumers. Catching up from the
synced generation needs the window to still start at or before the synced
epoch. A checkpoint is therefore due when the durable epoch is no longer in the
newer half of the epochs the log retains (this follows the log's actual start,
so a trim by the byte bound is covered too), or, while nothing was trimmed yet,
when the graph has advanced half the entry window past it. A projection without
a source epoch cannot be caught up from the log anyway: it only uses the
publication and byte limits, and `search_projection_synced_epoch()` returns
`None` for it.

**LazyFS.** LazyFS rejects `renameat2(RENAME_NOREPLACE)` with `EINVAL`. HawDB
uses it only to create new files (`file_io::rename_new`); selector replacement
uses an ordinary rename. A power-loss experiment under LazyFS therefore needs a
test-only shim that treats `RENAME_NOREPLACE` as "rename when the destination
does not exist"; the automated tests here do not use LazyFS (see
`search_projection_checkpoint_sync_tests`, which drops unsynced files from a
copy of the directory).
