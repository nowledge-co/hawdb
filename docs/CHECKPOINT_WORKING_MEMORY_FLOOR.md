# Checkpoint working-memory floor (#2081)

The default monolithic checkpoint charges a fixed amount of working memory to
the runtime governor, independent of store size, plus charges that grow with
the relational rows changed since the last checkpoint. The fixed part is
`hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`; the automatic checkpoint owner
admits it up front for every round.

## Derivation

The floor is the greater of 64 MiB and the derived configuration requirement.
The 64 MiB minimum is conservative and does not bound arbitrary host provider
allocations, which remain dynamically admitted. With the default
`CanonicalSegmentConfig` (4 MiB target segment, 16 MiB maximum record) and
`PropertySpillConfig` (1 MiB spill block) it is 67,108,864 bytes (about
64 MiB, including the derived 17,949,600-byte requirement):

| Term | Formula | Default bytes | Charged by |
|---|---|---|---|
| Segment record buffer | 3 x `target_segment_bytes` | 12,582,912 | `accumulator/record_push.rs` capacity copy (old + doubled new) and the encoded record payload (`record.rs`) |
| Key arrays | 2 arrays x 2 (doubling) x 8 B x ceil(target / 36 B) | 3,728,288 | endpoint keys (`record_push.rs` phases 4-5), node label/property bloom keys (`node_properties.rs`) |
| Descriptor-tree page | `DEFAULT_GRAPH_DESCRIPTOR_PAGE_BYTES` | 524,288 | descriptor tree builder |
| Spill block | `PropertySpillConfig::target_block_bytes` | 1,048,576 | `property_spill.rs` pending block |
| Owner charge | `OWNER_MEMORY_BYTES` | 65,536 | `try_admit_incremental_maintenance_with_floor` |

The canonical stage has two peak moments. During a record-buffer growth copy
the old buffer (below the target) and its doubled replacement (below twice the
target) are both live: 3 x target, the record payload included. At a segment
flush no growth copy is live: the full buffer (at most 2 x target) plus the
four Bloom filters (512 KiB at most) and the pending descriptor value
(448 KiB). The flush moment is therefore below the growth moment whenever the
target is at least 982,016 bytes, and the Bloom and descriptor-value terms add
nothing at the default target (`CanonicalCheckpointWriterFloor::total` takes
the larger moment). Key arrays, the open descriptor page and the pending spill
block persist through both moments. The 64 KiB planning admission ends before
the owner admission starts and is not added.

The canonical terms are `CanonicalCheckpointWriterFloor`
(`crates/storage/src/canonical/checkpoint_floor.rs`).

### Reachability and the gap to a typical checkpoint

A historical checkpoint measurement peaked at 6.49 MB. The canonical stage's
derived terms are conservative; a typical store reaches much less of each:

- Record buffer: the buffer doubles from the size of a segment's first
  record. It holds 3 x target only when a doubling lands just under the
  target and the segment then fills past it. With 4 KiB nodes the last copy
  is 2 MiB + 4 MiB plus the payload, 1.52 x target.
  `writer_record_term_is_reachable` reaches the bound: a first node record
  of about 32.7 KB (a 32,700-byte string) doubles seven times to just under
  the target, then 118,000 minimal nodes fill the segment; measured writer-record peak 12,582,187 B
  (3.000 x target), all fixed sources 14,452,965 B.
- Key arrays: sized for the smallest relationship record (36 B, two 8-byte
  endpoint keys each). Nodes carry one key per (label, property): 25,648 B with
  4 KiB nodes, 1,574,368 B with the 118,000 minimal nodes above.
- Descriptor page and spill block: at most one open page (512 KiB) and one
  pending spill block (1 MiB, only with values of 64 KiB or more).

All terms can be live in one segment (a crafted first record, then minimal
records, with spilled values pending and a full descriptor page), so the sum
is the canonical stage's real upper bound, not a margin.

### Records larger than one segment

A record larger than the target segment (up to `max_record_bytes`) is written
alone into an empty segment: its encoded payload and an exactly sized buffer,
at most `2 x max_record_bytes` (32 MiB by default). This allocation is not
included in the derived canonical term; the 64 MiB reservation may cover it.
Before encoding or buffering such a record the writer admits, through the
owner's memory controller (`RuntimeTaskContext::reserve_working_memory_ahead`),
the bytes it needs beyond the free part of the up-front floor. The admission
is refused retryably when the floor plus the extra memory fit the governor's
capacity (other work holds the memory) and not retryably when they exceed it.
On a refusal the owner releases everything, as for any memory refusal: 0 bytes
held. `AutomaticCheckpointReport::oversized_records` counts these records and
`last_oversized_record` names the latest (node or relationship id, record
bytes, needed bytes, admitted bytes, refusal); its `Display` is the
diagnostic text. HawDB has no logging facade; hosts read the report.

Also outside the floor: a spilled value larger than the spill block, and node
bloom keys of nodes averaging under 18 encoded bytes per (label, property).

### Opt-in canonical block layout

`CheckpointBlockMode::Block` keeps the same up-front floor; that floor is not
an upper bound or a sufficient capacity guarantee for this opt-in layout.
Its inline record encoder admits the exact payload before encoding. Retained
record/key arrays admit both old and replacement capacity before growth;
their leases survive preparation pauses and are released after a successful
block flush. Flush scratch covers the simultaneous segment and block
encodings plus the object-store hash buffer. Bloom words, descriptors and
block-table entries retain their leases until generation publication.

Unlike the default writer's paged descriptor pipeline, the block writer
retains generation metadata proportional to the number of blocks. Before
publication it also admits a conservative temporary bound: eight times the
sum of in-memory and wire entry sizes per block, two descriptor-value scratch
buffers, the largest block authentication read, and 64 KiB for hashing.
These reservations draw on the unused floor first, then request additional
governor memory. A refusal occurs before the corresponding allocation or
publication consumes the entry list; the automatic owner releases the round
as described below. Large inline records and a large block count may therefore
require capacity above the default floor. Records exceeding the inline codec
limit select the monolithic property-spill path during sizing preflight.

Candidate branch-root preparation separately authenticates metadata with a
retained cursor. It streams table bytes into a pre-admitted entry inventory,
then derives and authenticates one bounded descriptor page at a time. It does
not reconstruct a complete encoded table or descriptor tree in an uncancellable
step. Cold project-to-branch import authenticates and copies one data block at
a time; its admitted block buffer and optional table wire encoding survive
work refusal until publication completes. Their limits remain the existing
block/table codec limits. Full table/descriptor binding checks are preserved;
only a completed verifier can issue the receipt accepted by root construction.
That receipt retains the original counted native object-directory handle and
is checked again before root pinning. Descriptor capacity refusal remains typed
and retains the owned cursor. Catalog publication uses a nonblocking attempt,
so contention yields work while retaining completed verification and unpublished
custody. It never makes an incomplete candidate authoritative.

Automatic block reclamation streams tables through one 64 KiB buffer and a
116-byte wire frame, without retaining the whole wire encoding. Its retained
reference sets, reachable inventory and deletion inventory have deliberately
**unbounded per-job memory and I/O**. There is no mark-memory admission ledger,
per-reference charge, or per-pass byte quota. Codec validity limits still apply;
they are independent of this maintenance policy. One native project reclamation
lease serializes logical GC jobs across handles/processes, including yields.

Post-publication automatic object GC starts at `Priority::Low` in the existing
background MLFQ and returns `TaskProgress::Yield` at cooperative boundaries.
It retains the same task key, decoder state and logical job through dispatches,
so feedback and aging continue to apply. The scheduling quantum limits one
dispatch's time, not how much data a job may finish. Private-generation retention also keeps descriptor and directory cursors over
Yield. It discovers every retained row-page, overflow and append reference
before deleting data-root files; append IO/hashing uses 64 KiB steps. Reader-pin
changes restart discovery. WAL cleanup inventories candidates, verifies the
selecting head and synchronizes its directory before deletion, and rechecks the
head before each unlink after Yield. Cancellation releases native GC custody
and records retry debt. Native filesystem calls are not preemptible. Large retired mark/sweep collections are destroyed by the
owner outside the worker pool. The publication barrier and governor execution
slots are released before queueing or yielding; the GC lease excludes only
another collector, not root publication.

Urgent cleanup after a refused/discarded preparation runs the same typed
cursor directly on the owner, outside the preparation pool dispatch. It
releases publication locking between quanta and respects owner cancellation;
it must free unpublished garbage even if no later checkpoint can publish.
Explicit synchronous checkpoint/backup/compaction retains its direct library
path and does not queue behind this low-priority GC. Suspending the automatic
owner cancels a queued job without waiting for a worker; an active dispatch
observes cancellation at its next safe boundary. Existing caller admission,
exclusive storage ownership, durability and full-live-closure-before-unlink
checks still apply. A changed retained-root inventory restarts marking, and
cancellation before closure completion removes nothing. Physical failures
record retry debt without changing the selected generation or acknowledgement.
The older explicit bounded reclamation API retains its host-selected limits.

The measurements below describe the default monolithic layout, not block-mode
memory qualification.

## Charges by source (measured)

`api::automatic_checkpoint::tests::working_memory_floor` attributes every
permit of one automatic checkpoint to the stage that reserved it (peak live
bytes; 4 KiB nodes, 1 KiB rows; 1x = 6,686 nodes and 2,048 changed rows):

| Source | Scaling | 1x peak | 8x peak |
|---|---|---|---|
| Writer records | fixed | 6,329,682 | 6,329,682 |
| Writer keys | fixed | 26,104 | 26,104 |
| Writer metadata (flush, descriptor, bloom, manifest) | fixed | 2,968 | 2,968 |
| Other writer state (dictionary, spill) | fixed | 33,088 | 33,088 |
| Row publication (encoding scratch + output buffers) | fixed | 524,288 | 524,288 |
| Projection, artifacts, bootstrap | fixed | 3,696,289 | 3,696,289 |
| Row capture | proportional to rows | 786,432 | 4,227,172 |
| Row planner (includes retained deltas across publication) | proportional to rows | 2,228,886 | 17,830,298 |
| Governor-charged peak (owner + controller) | | 6,450,410 | 22,125,844 |

The row sources are bounded by the #2065 capture envelope instead of the
floor: each `CheckpointMemoryCharge` is capped at
`checkpoint_capture_limits(..).max_bytes` (128 MiB by default), so their sum
stays within twice it. The relational stage runs after the canonical writer
released its buffers, so the governor peak is the larger of the two stages.
Row publication holds `CheckpointMemoryCharge` permits for its per-page
encoding scratch and output buffers (`ChargedWork` / `encode_with_charge`),
which stay bounded by `max_page_bytes` (`524,288` B across 1x-8x).

## Uncharged heap (measured)

`measure_uncharged_checkpoint_heap` (ignored; run alone) counts the process
heap allocated during one automatic checkpoint against the live governor
charges at every allocation, per stage (re-measured on Linux x64 for #2092;
same-host baseline before #2092 in parentheses for the changed stages):

| Stage | Max uncharged at 1x | Max uncharged at 8x | Why it is not charged |
|---|---|---|---|
| Row publication (row pages, overflow) | 0 (was 293,918) | 0 (was 1,846,554) | charged via `ChargedWork` (`encode_with_charge`) + retained `RowPlanner` `dirty_memory` (#2092) |
| Artifacts (adjacency, property projection, append) | 356,935 | 2,440,712 | `canonical_adjacency` and `property_projection` builders are now charged (#2092); this 0-relationship, 0-property-index sweep still measures `prepare_relational_index_candidate` and `durable.write_checkpoint` running inside the `Artifacts` scope (follow-up) |
| Writer metadata | 178,820 | 1,520,532 | file write buffers and per-segment descriptor bookkeeping |
| Projection | 0 | 0 | no projection work in this sweep |
| Writer records/keys/other | 41,242–41,538 | 403,272–403,496 | per-segment descriptor list growing with segment count |
| Bootstrap (mount) | 120,228 | 120,042 | mount bookkeeping |
| Whole checkpoint | heap 6,420,207 vs charged 6,450,410 | heap 6,783,938 vs charged 22,125,844 | retained row-page deltas charge `page.encoded_len`, while values loaded prior to heap counting are Arc-shared |

## Admission

The automatic owner admits the floor up front with its owner charge
(`RuntimeGovernor::admit_incremental_maintenance_with_floor_queued`): it admits
the owner first, then the floor; a refused floor gives the owner's memory,
CPU, task and I/O slots back at once and reports the floor's refusal.
Allocations draw on the floor before charging the governor, so other work
cannot crowd out a started round's fixed memory. The unused floor returns
once the candidate is published or parked; every memory refusal releases the
whole round (owner, floor, leases).

The owner's Background-pool admissions (planning, the round owner, execution
resumes before a publication is requested) queue for up to
`CHECKPOINT_ADMISSION_WAIT` (5 s) at Background rank instead of refusing at
once (`RuntimeGovernor::admit_waiting_beside`). While queued, immediate
Background requests that compete with it (host maintenance that re-admits back
to back, such as a compaction loop) yield `queued_ahead`, so they can no
longer starve checkpoints; it is FIFO behind earlier waiters short of the same
capacity, and like an immediate request it still proceeds past a selected
waiter it does not compete with (#1947). A wait that ends refused is
accounted exactly like the former immediate refusal (deferral, backoff,
stall). No store or control lock is held while queued, and stop or
suspension cancels the owner task and ends the wait at once. Once a
publication has been requested (writers yield to it), the resume does not
wait, so writers are never stalled by the queue.

`AutomaticCheckpointStall` reports two flags:

- `capacity_below_checkpoint_floor`: governor memory capacity is below the
  floor. A configuration fact: correct right after open and after a governor
  is set or replaced, before any attempt (also before deferred branch
  admission starts the owner), and it changes only with capacity.
- `budget_below_checkpoint_floor`: the governor's current dynamic budget
  (capacity bounded by sensed availability) is below the floor, evaluated on
  every call. Rounds are refused retryably and back off (stalled after 8
  refusals or 60 s) until the budget recovers.

### What a host sees below the floor

- Every automatic round is refused before planning:
  `AutomaticCheckpointReport::preparation_admission_denial` is
  `MemorySaturated` with `requested` = the floor, `available` = capacity,
  `retryable: false`; the stall counter grows and `stalled` is set after 8
  refusals or 60 s. The owner retries at its 5 s backoff cap; each retry is
  a capacity check only. Nothing is held between retries.
- Ordinary commits are unaffected until a limit that only a checkpoint can
  free is reached:
  - a relational write that needs live-overlay headroom fails at once with
    `HawDBError::LiveOverlayLimitExceeded` (code
    `live_overlay_limit_exceeded`, not retryable) instead of waiting for a
    drain that cannot run (`can_drain_for_headroom` is false below the floor);
    the overlay stays within its limits (100,000 entries / 64 MiB default);
  - WAL growth is bounded by `max_wal_bytes` (1 GiB default): an append past
    it fails with `HawDBError::Storage` ("WAL append rejected by storage
    pressure ... checkpoint the database before retrying", not retryable).
- Explicit checkpoints, backups and compactions are refused too (#2070).
  `checkpoint`, `settle_pending_schema_checkpoints` and `backup_to` (and their
  `*_context` variants) on `Database`, `ConcurrentDatabase` and
  `EmbeddedStoreHandle`, and both relational compactions, reserve the same
  floor up front with their owner charge. When the owner charge plus the
  floor exceed governor capacity they return at once, before planning and
  without waiting, `HawDBError::RuntimeAdmissionRefused` with code
  `memory_saturated`, `requested` = owner charge + floor, `available` =
  capacity and `retryable: false`; nothing is admitted or held. For
  `checkpoint` and `settle_pending_schema_checkpoints` the owner charge is
  the same 64 KiB as the automatic owner's on all three handle types, so
  their requirement is exactly the floor and
  `capacity_below_checkpoint_floor` also means they are refused. Nothing
  drains the overlay or the WAL in this state, so hosts must not run below
  the floor (Mem turns its HawDB side off). Synchronous schema checkpoints
  inside commit, recovery and branch selection are exempt: they are only
  metered and still run.

### Explicit checkpoint, backup and compaction (#2070)

Explicit work admits the floor with the waiting form
(`RuntimeGovernor::admit_incremental_maintenance_with_floor_waiting`): the
owner charge and the floor are queued as one request under the caller's
admission wait (5 s by default, `Refuse` refuses at once), with no runtime
guard, store lock or `commits` lock held and the automatic owner not
suspended. Once admitted, the floor is handed to the owner's memory
controller, exactly like the automatic owner's. A capacity-fitting request
crowded out by other work is refused with `retryable: true` (after the wait,
`waited` is set). The unused floor is returned once the checkpoint is
published (for a backup, before the copy). A charge beyond the floor that is
refused partway through is `ResourceBudgetExceeded` with the governor's
`retryable` decision.

#### One requirement for automatic and explicit checkpoints

An explicit checkpoint or schema settle needs the same governor memory
capacity as an automatic round: `CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`
(67,108,864 bytes by default), reported by
`explicit_checkpoint_capacity_required_bytes()` on `Database`,
`ConcurrentDatabase` and `EmbeddedStoreHandle`. With capacity equal to it the
call is admitted; one byte less and it is refused at once as above. While an
automatic checkpoint is running, an explicit checkpoint needs a second floor
of free governor memory to run concurrently, otherwise it is refused
retryably; `explicit_checkpoint_capacity_required_bytes()` remains the
minimum capacity at which it can succeed.

| Path | Owner charge | Requirement (default) |
|---|---|---|
| Automatic round | 64 KiB | 67,108,864 |
| `Database` / `ConcurrentDatabase` checkpoint, settle | 64 KiB | 67,108,864 |
| `Database::compact_relational_row_pages_context` | 64 KiB (was `config.admission_bytes()` 212 MiB + `max_materialized_checkpoint_bytes * 2` 128 MiB + columnar shadow, #2099) | 67,108,864 (was ~404 MiB without shadow, plus shadow) |
| `Database::compact_relational_overflow_context` | 26 MiB (`reference_sort` 8 MiB + `overlay` 16 MiB + 2 row pages 2 MiB; was 154 MiB including unused `2 * DEFAULT_MAX_RELATIONAL_HYDRATION_BYTES`, #2099) | 94,306,304 (`26 MiB + 64 MiB - 64 KiB`, `<= 128 MiB`; was ~218 MiB) |
| `EmbeddedStoreHandle` checkpoint, settle | 64 KiB (was 64 MiB blocking-operator memory + columnar shadow reservation) | 67,108,864 (was 84,992,928 with the shadow off, plus at least 208 MiB with it on) |
| `EmbeddedStoreHandle::apply_schema_migration_registries_context` (writable) | 64 KiB (migration statements charged incrementally, #2101) | 67,108,864 (`schema_migration_apply_capacity_required_bytes()`) |

#### Schema migration apply on an open handle

`EmbeddedStoreHandle::apply_schema_migration_registries_context` (#2046, #2101)
writes its migrations under the store write access and may then run the
post-schema checkpoint that publishes a new graph index's persistent
projection. It admits once, before it takes the write access and before the
automatic owner is suspended, and that admission covers both: the 64 KiB
explicit checkpoint owner charge, the rest of the checkpoint working-memory
floor, and one task-scoped I/O slot. Pending migration statements run bound
to that admission's incremental memory controller (without the caller's
cancellation or deadline past the last stop point), drawing on the admitted
floor first before competing with the governor; the post-schema checkpoint
then runs under it (`CheckpointAdmission::Admitted`) and admits nothing again.
The apply therefore requires the same capacity as a plain explicit checkpoint:
`schema_migration_apply_capacity_required_bytes()` =
`CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES` (67,108,864 bytes by default). A
working-memory charge refused during the migration batch aborts before commit
with a typed `ResourceBudgetExceeded` (`memory_class:
"schema_migration_working_memory"`, retryable when the governor denial is
retryable), leaving the registry and schema unchanged and the handle
unpoisoned. Below this capacity the apply is refused at once, non-retryably,
before anything is written; at or above it a refusal because other work
holds memory, CPU or the I/O slot is retryable (an unset admission wait
refuses at once, as the apply always did); a running automatic checkpoint
needs its own floor on top. A charge beyond the floor refused partway through
the checkpoint (an oversized record) is a retryable `ResourceBudgetExceeded`
reported in `SchemaMigrationApplyReport::checkpoint_error` beside the
committed migrations; the next apply retries the checkpoint. A read-only
handle never checkpoints and reserves no checkpoint floor (one I/O slot only).
The `Database` facade's `apply_schema_migration_registries` holds no permit,
lock or transaction when its post-schema checkpoint admits itself like
`Database::checkpoint`.

The handle's former 64 MiB charge protected nothing: incremental checkpoint
allocations draw on the floor and then the governor, never on the fixed owner
charge (`crates/qos/src/runtime/working_memory/incremental.rs`), and the
handle runs the same `Database` checkpoint code as the 64 KiB paths. The
columnar shadow (off by default) is not part of any checkpoint or compaction
requirement (#2070, #2099): after publication its build makes one non-waiting
admission of its own builder reservation, on every path, and a refusal fails
only the shadow build, which the next checkpoint retries.

For row-page compaction, exceeding
`RelationalRowPageCompactionConfig::max_materialized_checkpoint_bytes` on a
materialized store is refused before checkpoint preparation with a
non-retryable `HawDBError::ResourceBudgetExceeded` (`scope = Operator`,
`budget_option = RelationalRowPageCompactionConfig.max_materialized_checkpoint_bytes`,
`requested` = estimated materialized bytes, `budget` = configured limit),
leaving the handle unpoisoned (#2099).

#### Cypher `CHECKPOINT` inside an admitted query

A Cypher `CHECKPOINT` inside an already admitted query (`Database` and
`ConcurrentDatabase` queries with a governed `RuntimeTaskContext`, and
`EmbeddedStoreHandle` queries) takes no admission of its own: it runs under
the caller's permit and charges the query's memory reservation, which bounds
it. The permit must therefore cover the floor itself. Rule: **a query that
runs `CHECKPOINT` needs a permit whose memory reservation
(`RuntimeTaskContext::memory_reservation`) is at least
`CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`**. A smaller permit is refused before
any checkpoint work starts (no planning, no writer, nothing written, the
handle stays usable) with a non-retryable `ResourceBudgetExceeded`
(`scope` = query, `requested` = the floor, `budget` = the reservation,
`budget_option` = `RuntimeTaskContext.memory_reservation.memory_bytes`) whose
message is "a query that runs CHECKPOINT needs a permit with at least
67108864 bytes of memory (has N) ...". A governed task context with no memory
reservation at all (only a memory target or I/O controller) counts as 0 bytes
and is refused too. A charge beyond the reservation during the checkpoint is
still a `ResourceBudgetExceeded` refusal of the query. A query without
resource controllers runs `CHECKPOINT` through the ordinary explicit
admission (`checkpoint_context`) instead.

Hosts that must not run without automatic checkpoints can compare
`capacity_below_checkpoint_floor` after open and refuse to start.

## The catch-up tail and resident delta (#2124)

Memory is accounted in two separate budgets:

- The runtime governor (`RuntimeGovernorConfig::memory_budget_bytes`) admits
  the working memory of running tasks: query and checkpoint working memory,
  the checkpoint floor, retained results.
- Resident out-of-core delta, the graph changes not yet folded into the
  canonical base, is bounded by `max_out_of_core_delta_bytes`, whether a
  foreground commit wrote it or a checkpoint catch-up replayed it. Mutation
  and replay admission refuse with `OutOfCoreDeltaLimitExceeded` before the
  delta would cross it.

A process therefore holds at most the runtime memory budget plus the delta
limit (plus caches under their own budgets, such as the segment cache).
`storage_pressure_snapshot().delta_bytes` (with `max_delta_bytes` and
`delta_defer_bytes`) reports the resident delta against its limit;
`StorageResidencyReport::estimated_delta_resident_bytes` is the same
estimate. The governor snapshot never includes it: since #2124 its
`admitted_memory_bytes` no longer includes a checkpoint's caught-up tail
once a store serves that data; the tail then shows only in
`StoragePressureSnapshot.delta_bytes`.

A round captures its source, builds the new base and then catches up the
commits made meanwhile, replaying them onto its private candidate. While the
candidate is private, that decoded tail duplicates records the serving store
still holds, so it is the owner's working memory and the governor charges
it: decoded values, rows copied out of shared pages and page growth, every
lease reserved through the catch-up's work context
(`CheckpointServedCharges`). The charge ends in the step that makes a store
serve the candidate's data:

| Path | Released when |
|---|---|
| Automatic round | the frontend adopts the selected store (`adopt_selected_checkpoint`) |
| Direct publication into the caller's store | `publish_checkpoint_candidate` swaps the store |
| Adoption refused (stale selection), or the handoff discarded on stop | at the refusal / discard |

From then on the tail is ordinary resident delta. A snapshot or retired store
that still shares those allocations keeps the values but not the charge;
dropping it later releases nothing a second time. Everything a running task
still uses as working memory stays charged: a round's own buffers, a
candidate that has not been published or adopted, a parked candidate
(`Pending`), and any lease reserved after the release.

What one release can free: only the catch-up work context records leases,
and a debug assertion refuses any reservation outside the `CatchUp` charge
stage, so the live leases at a release are the tail only (decoded values,
map pages copied or grown to hold them, and decode cells the allocation
inventory keeps admitted after their transient backing was replaced), never
a round's buffers or base-building memory. The release is not bounded by the
delta estimate: with 4 KiB values it was about 1.9x `delta_bytes`, and about
56x for 4,096 tiny nodes (19,064,656 B against 339,968 B), the page copies
and conservative cells dominating; that is the charge such a tail held
before #2124, when it never ended. Open-time WAL recovery replays without a
work context, so its decoded values were never charged and are not part of
any release.

Before #2124 the leases stayed with a store-wide inventory that every
snapshot and every later candidate inherited and that nothing trimmed: a
checkpoint folded the delta into the base, yet the charge stayed for the
life of the store. With writes overlapping a round, the charged tail alone
could leave less than a floor of the budget free with no task running, so
neither the automatic owner nor an explicit checkpoint could ever start
again (permanent stall, reproduced on the mixed soak at 2 floors + 24 MiB).

Publication refuses a candidate whose caught-up delta exceeds its
`max_out_of_core_delta_bytes` with the typed `OutOfCoreDeltaLimitExceeded`
(`fits_after_checkpoint = false`), before anything is published: the source
WAL still holds the whole tail. A direct `publish_checkpoint_candidate`
caller keeps its candidate and may catch it up again. The automatic owner
treats this refusal, at catch-up replay or at publication, like a memory
denial and not as an operation failure: it releases the round (holding
nothing while it waits), counts it in
`AutomaticCheckpointStall::consecutive_delta_limit_refusals` (8 refused
rounds, memory and delta together, or 60 s since the first set `stalled` and
`stalled_since`; a published checkpoint clears them), keeps the typed
refusal in `AutomaticCheckpointReport::last_delta_limit_refusal` and its code
in `last_operation_error_code`, and retries from scratch after the stall
backoff (100 ms doubling to 5 s). Adoption itself cannot grow the
delta (it requires the frontend to be exactly the captured source), and after
publication a refused adoption would fail closed, so the guard sits at the
last point a round can still be refused. Replay admission already refuses
each tail transaction that would cross the limit, so the guard only fires
when the candidate's limit is lower than what it already holds.
