# Initial search-projection import: apply and checkpoint separately

Issue: `nowledge-co/hawdb#1707`.

A host that imports an existing search corpus, such as Mem migrating a legacy
LanceDB projection, sends it to the resident `SearchProjection` page by page.
Each resident checkpoint writes a complete new generation: the snapshot plus
the lexical index (`search_lexical.N.hawdb`), segment, metadata and vector
payload files. If the host checkpoints after every page, the bytes written grow
with pages × index size, which is quadratic in the corpus.

## API

`EmbeddedStore` and `EmbeddedStoreHandle` expose:

| Method | Effect |
| --- | --- |
| `apply_initial_import_projection_delta(delta, import_source_graph_commit_epoch)` | Validates the frozen legacy source epoch, stamps the local graph commit epoch, applies the page to the resident projection and records the import provenance. Writes nothing to disk. |
| `apply_initial_import_projection_delta_with_admission(delta, import_source_graph_commit_epoch, admission)` | Same as above under a caller-chosen `SearchMaintenanceAdmission` (`#1715`); queues in the governor without holding the store write lock when `with_wait` / `with_wait_policy` allows waiting. |
| `checkpoint_initial_import_projection()` | Publishes one new resident generation that contains every page applied so far, together with the recorded `import_source_graph_commit_epoch`. Returns `SearchCheckpointReport`. |
| `checkpoint_initial_import_projection_with_admission(admission)` | Same as above under a caller-chosen `SearchMaintenanceAdmission` (`#1715`). |
| `initial_import_projection_pending()` | Returns the number of applied but not yet checkpointed deltas and their estimated input bytes (`InitialImportProjectionPending`). `None` if no resident projection is open. |
| `apply_initial_import_projection_delta_and_checkpoint(delta, epoch)` | Unchanged behavior: apply followed by checkpoint. |
| `apply_initial_import_projection_delta_and_checkpoint_with_admission(delta, epoch, admission)` | Same as above under a caller-chosen `SearchMaintenanceAdmission` (`#1715`). |

The handle admits each call through the runtime governor's Background lane as
maintenance work (unless `admission` selects `Foreground`). Apply asks for the
delta's estimated input bytes plus the blocking-operator working memory;
checkpoint asks for the blocking-operator working memory.

- The plain methods do not wait (`RuntimeAdmissionWait::Refuse`): when the
  governor refuses (for example `background_task_saturated` because other
  Background work holds every Background slot, or `memory_pressure`), the call
  returns `Err` immediately and nothing changes.
- The `*_with_admission` variants (`#1715`) reuse `SearchMaintenanceAdmission`
  and the governor's FIFO admission queue (`admit_waiting`), holding no store
  lock while queued:
  - Pass `.with_wait(timeout)` so the call waits up to `timeout` for a slot on
    single-slot Background hosts (`< 8` CPUs) instead of failing fast.
  - If the wait expires before admission, the call returns a retryable
    `HawDBError::RuntimeAdmissionRefused` without touching the store.
  - If `deadline` or `cancellation` triggers while queued or while waiting for
    the store write lock, the call returns `HawDBError::RuntimeTaskStopped`
    without touching the store.
  - Once admitted, the call waits at most `MAINTENANCE_STORE_LOCK_WAIT` (capped
    by the task's wait deadline) for the store write lock and releases the
    permit if the lock is not granted so queued Background work (such as an
    automatic graph checkpoint) can proceed.
- Incremental delta and catch-up paths already provide matching
  `*_with_admission` variants:
  `apply_search_projection_delta_and_checkpoint_with_admission`,
  `catch_up_search_projection_with_batch_hydrator_and_admission`, and
  `catch_up_search_projection_with_guard_batch_hydrator_and_admission`.

In all error cases nothing changes:

- A refused or stopped apply returns before it touches the store, so the page
  is not applied and the pending counters are unchanged.
- A refused or stopped checkpoint writes nothing and keeps the pending counters.

Refusals (`RuntimeAdmissionRefused`) are retryable; retry the same call.

`runtime_capabilities.background_maintenance = false`:

- **Covers**: prevents the database from starting its automatic graph
  checkpoint owner and background maintenance loops that would otherwise
  compete for the same Background slots during an offline import.
- **Does not cover**: does not disable governor admission or bypass the
  governor for the initial-import methods, and does not stop other Background
  work sharing the same governor (for example explicit checkpoints, search
  compaction/delta/catch-up calls, or concurrent manual imports). A host doing
  an offline import should either pass a bounded `SearchMaintenanceAdmission`
  wait or retry on `RuntimeAdmissionRefused`.

## Crash and resume contract

The resident projection has no write-ahead log or durable overlay. Durable
state changes only when a checkpoint publishes a new generation.

1. After `apply_initial_import_projection_delta` returns `Ok`, the page is
   searchable in this process only. Nothing about it is durable, including
   the `import_source_graph_commit_epoch` it recorded.
2. After `checkpoint_initial_import_projection` returns `Ok`, every page applied
   before the call is durable, together with `import_source_graph_commit_epoch`,
   and the pending counters reset to zero. If the checkpoint returns `Err`,
   the host must not advance its cursor or its checkpointed byte count. The
   applied pages remain resident and the pending counters are kept, so the
   host may retry the checkpoint. If the process stops instead, see rule 6.
3. A crash, process exit or dropped store before the next checkpoint discards
   all un-checkpointed pages. Reopening yields exactly the last checkpointed
   generation: its documents, lexical and vector artifacts, and its
   `import_source_graph_commit_epoch`. If no checkpoint ever happened, the
   projection reopens empty and the epoch is `None`.
4. HawDB does not store the host's resume state. The host persists two values
   together, and only after `checkpoint_initial_import_projection` returns
   `Ok`:
   - its page cursor (for example, "pages `0..n` are durable");
   - `checkpointed_bytes`, the sum of
     `initial_import_projection_pending().uncheckpointed_input_bytes` read just
     before each successful checkpoint.

   After a crash it replays every page after its cursor, in the original
   order, and seeds the checkpoint schedule with the persisted
   `checkpointed_bytes`. If it restarts that count at 0, the doubling rule
   checkpoints again after 1, 2, 4, ... replayed pages. Each of those
   checkpoints is a full rewrite of the already-large projection, so a resume
   from durable size `S` costs about `log2(S / page)` extra full rewrites. In
   the 24-page test, a resume from the final doubling checkpoint takes 1
   checkpoint when seeded and 4 when restarted at 0.

   Cursor invariant: the host cursor may lag the durable projection but must
   never lead it. A lagging cursor only replays pages that are already durable
   (rule 5). A leading cursor would skip pages that were never made durable.
5. Replay is idempotent. Upserts and deletes are keyed by projection document
   id, so replaying a page that is already durable is harmless. This matters
   when the host crashes after the checkpoint but before it persists its cursor.
   Replaying from the durable cursor therefore skips no page and duplicates no
   document. The tests assert this, including a crash in the last and largest
   gap of a geometric schedule.
6. A crash *during* a checkpoint is atomic (#1711). The resident checkpoint
   writes every artifact, including the snapshot, under a generation name. Its
   single commit point is the rename of the generation manifest
   (`search_projection.out_of_core.manifest.hawdb`). Only after that rename
   does it re-link the current names (`search_projection.hawdb` and the
   descriptor, payload and lexical manifest). A crash before the rename reopens
   the previous checkpoint, so the host replays from its persisted cursor as in
   rule 4. A crash after it reopens the new checkpoint, and reopen finishes any
   interrupted re-link. Either way the reopened documents, epochs and search
   results equal one of the two checkpoints. The host never needs to delete the
   projection and re-import. A host that persisted its cursor only after `Ok`
   may replay pages that are already durable, which rule 5 makes harmless.
   `initial_import_1711_crash_inside_checkpoint_reopens_previous_or_new` and
   the recorder qualification `api::tests::power_loss::resident_search_checkpoint`
   ([SEARCH_SEGMENT_POWER_LOSS_QUALIFICATION](SEARCH_SEGMENT_POWER_LOSS_QUALIFICATION.md#resident-checkpoint))
   cover this for both `checkpoint_initial_import_projection` and
   `apply_initial_import_projection_delta_and_checkpoint`.

`import_source_graph_commit_epoch` is immutable provenance for the whole import,
not a per-page cursor. Every page of one import must pass the same value. A
different value is rejected before any state changes.

## Memory between checkpoints

In full-residency maintenance mode, the resident projection keeps every
document in memory whether or not it has been checkpointed. Deferring
checkpoints therefore does not add a second copy of the corpus. Un-checkpointed
pages add only the following state:

- The lexical mini-delta overlay. It is bounded by
  `LexicalProjectionConfig::mini_delta_bytes` (8 MiB by default). Past that
  bound the overlay is dropped and text queries fall back to resident BM25 over
  the same documents until the next checkpoint rebuilds the lexical index. The
  results are the same; text queries are slower until then.
- The vector projection's dirty-document tracking, proportional to the number
  of changed ids.

Neither this change nor the existing per-page path holds a long-lived runtime
admission for resident projection growth. The per-call admission covers only
the delta being applied. Hosts that need a bound on loss or memory between
checkpoints use `initial_import_projection_pending().uncheckpointed_input_bytes`
to schedule checkpoints.

## Recommended checkpoint schedule

Every checkpoint is still a full rewrite whose cost is proportional to the
corpus imported so far. The schedule alone decides the total cost:

- **Per page**: about `P / 2` full index writes in total for `P` pages. This is
  quadratic.
- **Geometric (doubling)**: checkpoint when the un-checkpointed input bytes
  reach the input bytes already checkpointed, and once after the last page.
  Both sides of the comparison are *input* bytes from
  `initial_import_projection_pending().uncheckpointed_input_bytes`.
  `checkpointed_bytes` is their running sum at successful checkpoints, persisted
  as in rule 4. Do not compare against `SearchCheckpointReport`'s written bytes.
  Those measure the rewritten index, so mixing the two scales changes the
  schedule. The
  checkpoint sizes form a geometric series, so the total written is at most
  about 2× the final index size (plus per-generation overhead), and there are
  `O(log P)` generations. This is linear.

The trade-off is the loss window. Under a doubling schedule, the gap between
the last two checkpoints covers about half the import. A crash just before the
end can therefore discard, and require replaying, up to about half the pages.
This is acceptable for an offline initial import, because replay costs the same
as the original apply. The loss window concerns un-checkpointed pages only; a
crash inside a checkpoint follows rule 6.

To bound that window, cap the gap: **double until the cap, then checkpoint
every `cap` bytes**:

```text
pending_bytes = initial_import_projection_pending().uncheckpointed_input_bytes
due = pending_bytes >= checkpointed_bytes          // persisted, input bytes
   || pending_bytes >= max_bytes_between_checkpoints
on checkpoint Ok: checkpointed_bytes += pending_bytes; persist(cursor, checkpointed_bytes)
```

With a cap `C` and a corpus of `N` bytes, the total stays about 2× the final
size until `N` exceeds `C`. Beyond that, each further `C` bytes cost one full
rewrite, so the total grows as `O(N² / C)`. Pick `C` from the replay time or
the uncheckpointed memory you can tolerate.

Hosts can also merge several pages into one larger delta. This reduces the
number of apply calls but does not change the checkpoint arithmetic above.

Do not checkpoint an empty page only to move the projection's source epoch past
graph commits that the projection does not index, such as import bookkeeping.
That is still a full rewrite. After a successful checkpoint, call
`EmbeddedStoreHandle::advance_search_projection_source_epoch` instead. It
writes one selector manifest after verifying the range against the search
change log, and refuses with a typed error when it cannot. See
[`SEARCH_PROJECTION_EPOCH_ADVANCE.md`](SEARCH_PROJECTION_EPOCH_ADVANCE.md).

A follow-up on `#1707` tracks a segment-append checkpoint for the resident
index. That checkpoint would write only the segments added since the previous
generation, which would make each checkpoint's cost proportional to the new
data.

## Tests

`src/embedded_store/tests/initial_import_checkpoint_tests.rs` (owned by
`//:hawdb_unit_general_tests`):

- `initial_import_1707_deferred_checkpoint_matches_per_page_checkpoint`: applies
  12 pages with one final checkpoint, and separately with a checkpoint per page.
  Document contents, text and hybrid hits (ids and exact score bits), delta
  reports and the reopened state are all identical. Pages after the first
  also update and delete earlier documents.
- `initial_import_1707_crash_resumes_from_last_checkpoint_without_skips_or_duplicates`:
  crashes before the first checkpoint, inside an early gap, and inside the
  last and largest gap of a doubling schedule (24 pages; the durable cursor is
  the final doubling checkpoint). Reopen returns exactly the last checkpointed
  state and import epoch. Replaying from the durable cursor, including one
  already-durable page, reaches the same final state as an uninterrupted run.
  The resume seeds the schedule from the persisted `checkpointed_bytes`. It
  takes at most one more checkpoint than the uninterrupted schedule had left,
  and in the last-gap case at least two fewer than a resume restarted at 0.
- `initial_import_1711_crash_inside_checkpoint_reopens_previous_or_new`:
  rebuilds the files of a crash on either side of the next checkpoint's
  selector (rule 6). Before the selector, the directory also contains the new
  snapshot that the pre-#1711 protocol replaced first. Reopen yields exactly
  the previous checkpoint, and replaying the page reaches the new state. After
  the selector, with stale current names, reopen yields exactly the new
  checkpoint.
- `initial_import_1707_geometric_schedule_bounds_write_amplification`: for 8 and
  32 pages, asserts that a doubling schedule writes at most 3× the final
  checkpoint's bytes in at most `log2(P) + 2` generations. Per-page
  checkpointing writes at least `P / 4` times the final size. A capped schedule
  bounds the un-checkpointed gap.

- `initial_import_1715_waiting_admission_succeeds_after_background_slot_releases`:
  with `background_task_limit = 1` and the sole Background slot held, verifies
  all three `*_with_admission` methods queue (`queued_admission_waiters == 1`)
  and succeed once the slot releases, updating pending counters and persisting
  exact `import_source_graph_commit_epoch` across reopen.
- `initial_import_1715_waiting_admission_timeout_leaves_no_partial_state`:
  verifies fail-fast defaults refuse immediately, all three `*_with_admission`
  methods return retryable `RuntimeAdmissionRefused` on `with_wait` timeout,
  queued cancellation returns `RuntimeTaskStopped`, and pending counters,
  on-disk manifest bytes, and searchable documents stay unchanged.
- `initial_import_1715_single_background_slot_contends_cleanly_with_automatic_checkpoint`:
  runs graph commits with `automatic_checkpoint_max_age = 20 ms` concurrently
  with bounded-wait initial-import applies and checkpoints on a
  `background_task_limit = 1` governor; both publish cleanly with
  `queued_admission_waiters == 0` and durable import state across reopen.

Replay with
`cargo test --locked -p hawdb --lib initial_import_1707 -- --test-threads=1`
and
`cargo test --locked -p hawdb --lib initial_import_1715 -- --test-threads=1`.
