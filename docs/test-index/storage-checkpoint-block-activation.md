# Checkpoint block activation (#2020)

Owner: `canonical::block_writer::tests`, `store::block_checkpoint_tests`, `checkpoint_block_publication::tests`, `store::graph_checkpoint::canonical_preparation::tests`, `store::durable::wal::tests`, `api::tests::block_checkpoint`
Lane: `//crates/storage:hawdb_storage_tests` and `//:hawdb_unit_tests` (existing storage/API unit lanes); mutation campaign is the manual `//crates/storage:hawdb_storage_checkpoint_block_mutation_fuzz_tests` target
Replay: `cargo test --locked -p hawdb-storage --lib automatic_metadata_mark`; `cargo test --locked -p hawdb --lib block_checkpoint`; `cargo test --locked -p hawdb-storage --lib block_preflight`; `cargo test --locked -p hawdb-storage --lib block_checkpoint`; `cargo test --locked -p hawdb-storage --lib block_writer`; `cargo test --locked -p hawdb-storage --lib block_publication_faults`; `cargo test --locked -p hawdb-storage --lib checkpoint_block_generation_mutation_campaign -- --ignored`

`CheckpointBlockMode::Block` selects the canonical block layout for new
generations; a generation bound to a block manifest keeps that layout on
reopen even when the default configuration selects the monolithic layout.
Records are grouped into stable 1024-key buckets, split by the block target
size, published as immutable checkpoint blocks, and described by the existing
paged canonical descriptor tree plus the block table/descriptor/manifest
objects. Point reads, scans, checkpoint cursors and deep scrub reconstruct the
canonical segment from each block. A one-record update reuses every unchanged
stable bucket: the store test counts exactly one new block object across two
generations.

Coverage:

- differential point/scan reads against the monolithic canonical reader;
- inline node/relationship codec agreement for nested typed values;
- memory refusal before inline encoding, flush and generation publication,
  preserving accepted records/table entries for retry and exact reopen reads;
  the block writer's retained metadata and publication scratch are admitted
  separately from the default working-memory floor (see
  `docs/CHECKPOINT_WORKING_MEMORY_FLOOR.md`);
- a Mem-shaped fixture (100,000 nodes, 1,300-byte bodies): a 1,000-node
  update publishes one new block (76,200 bytes) against 98 full-generation
  blocks / 133,710,976 bytes;
- reopen, second checkpoint, format-version admission and deep scrub;
- backup, restore and post-restore reopen with the block closure copied;
- branch create/write/checkpoint/reopen through the project and branch object
  namespaces, including the first-checkpoint copy into branch objects;
- candidate checkpoint publication seals a valid legacy artifact list and
  reaches blocks through the bound durable manifest rather than flattening
  block references into its 4,096-entry list;
- two admitted branches interleave foreign reclamation with a work-refused
  preparation after data-block or complete generation-manifest publication,
  before candidate pinning. Both durability modes cover resume/publication and
  abandonment, exact graph/relational read-write and read-only reopen through
  the supplied object namespace, and replacement of unpublished
  native custody by the completed candidate root pin. Owner:
  `store::immutable_root::tests::unpublished_block_publication`, existing storage
  unit lane; replay with
  `cargo test --locked -p hawdb-storage --lib foreign_reclamation_preserves_block_preparation_before_candidate_pin`;
- candidate-root block metadata authentication has a retained cursor: a
  600-entry table crosses a 64 KiB read boundary, and a 129-block cold project
  namespace imports all block/table/descriptor/manifest objects under two I/O
  admissions per attempt. Table inventory and bounded decode/copy scratch are
  admitted before allocation. Both modes preserve an older complete generation
  and the same completed receipt across retry. Additional cases reject a
  corrupt descriptor without repairing it, reject an incomplete but correctly
  encoded descriptor binding, refuse table allocation before opening it, reject
  native namespace replacement, and retain original custody through descriptor
  capacity refusal before/after capture and during descriptor authentication.
  Source fixture files use direct installation to isolate verification/import;
  this is not a source-publication power-loss qualification. Owner:
  `checkpoint_block_publication::verification::tests`, existing storage unit lane;
  replay: `cargo test --locked -p hawdb-storage --lib checkpoint_block_publication::verification::tests`;
- real candidate bootstrap retains decoded table progress across cancellation
  before root pinning, then retains its completed verification on catalog
  publication contention. A fresh context publishes and exact graph reads
  survive reopen under both durability modes. Owner:
  `store::graph_checkpoint::preparation_state_tests`, existing storage unit lane;
  replay: `cargo test --locked -p hawdb-storage --lib candidate_block_metadata_verification_resumes_before_root_pin_and_reopens`;
- failpoints after block, table, descriptor page and generation-manifest
  publication, each verified to leave the previous complete generation;
- explicit bounded-sweep primitive with a zero block-metadata budget: the complete
  block closure is retained, an unrelated orphan is reclaimed, and no
  descriptor or table read occurs;
- allocation-free table decoding agrees with the full codec at one-byte and
  header/entry/digest boundary cuts, and rejects every single-byte mutation of
  the small empty/ordered fixtures (`checkpoint_block_table::stream::tests`,
  existing storage unit lane; replay:
  `cargo test --locked -p hawdb-storage --lib checkpoint_block_table::`);
- one uncapped automatic logical job streams a 37,000-block generation whose
  shared table exceeds the former 4 MiB quota, with two retained roots and a
  zero caller memory reservation. Decoder state survives dispatch boundaries
  and object-store reopen; cancellation before closure completion retains all
  candidates. The full closure precedes the first unlink barrier, completion
  removes the orphan and obsolete generation, and same-length metadata damage
  fails closed. Files are installed without per-block sync to isolate GC,
  not to qualify publication/power-loss behavior. Owner:
  `checkpoint_block_publication::tests`; existing storage unit lane; replay:
  `cargo test --locked -p hawdb-storage --lib automatic_metadata_mark`;
- `automatic_sweep_` regressions add a root after the pre-unlink barrier
  (the formerly garbage generation must survive a rebuilt full closure) and
  replace a verified candidate between dispatches (retain the replacement and
  fail closed). Existing storage lane; replay:
  `cargo test --locked -p hawdb-storage --lib automatic_sweep_`;
- the old fixed memory ledger and per-reference accounting are intentionally
  removed: valid multi-root closures must not enter an endless resource-refusal
  loop. Per-job memory/I/O are unbounded; native project custody limits GC
  concurrency. `branch_catalog::tests::reclamation_job_excludes_other_collectors_without_holding_publication`
  proves collector exclusion and independent publication locking;
- retained progress releases the caller task context at every invocation exit,
  including errors and unwinding. It must not retain a maintenance floor or a
  full caller reservation after checkpoint/compaction. Owner:
  `immutable_object::block_mark::tests`, existing storage unit lane; replay:
  `cargo test --locked -p hawdb-storage --lib empty_mark_scope_releases_caller_context_on_return_error_and_unwind`.
  Automatic working-set destruction is transferred to the owner outside the
  worker pool and its task-slot lock. Urgent refused-preparation cleanup drives
  the same cursor directly on the owner, outside the preparation dispatch,
  with cancellation and a publication-lock release between quanta. Existing
  `api::automatic_checkpoint::tests::memory_denial_release` cases retain
  immediate garbage reclamation, no-head-publication and recovery assertions;
- real automatic GC uses the shared background MLFQ at Low priority, retains
  its task key through Yield, is promoted by aging under competing dispatches,
  and eventually completes. Queued cancellation and direct synchronous
  maintenance finish while the only background worker is occupied. Owner:
  `api::automatic_checkpoint::tests::reclamation_scheduler`, root general lane;
  replay: `cargo test --locked -p hawdb --lib reclamation_scheduler`;
- cancellation during a block flush: the accumulated records survive, the
  retry publishes them, and reopen returns every original record;
- every I/O cut during canonical/spill finish and publication retains the
  prepared builders and publication phases, including after spill data
  publication; a fresh context completes and reopens the original node;
- immutable-object publication and reuse keep 64 KiB progress through I/O
  stops, complete under one admitted I/O wave per attempt, and protect their
  original native staging files from an intervening bounded sweep
  (`immutable_object::preparation::tests`, same storage unit lane; replay:
  `cargo test --locked -p hawdb-storage --lib immutable_object::preparation::tests`);
- a 129-block generation spanning descriptor leaves resumes with two I/O
  admissions per attempt, including a stop partway through block authentication.
  Every refusal retains the previous complete generation and releases active
  I/O permits; completion passes full descriptor/table authentication and exact
  typed node reads (`checkpoint_block_publication::preparation::tests`, same
  storage unit lane; replay:
  `cargo test --locked -p hawdb-storage --lib many_block_generation_resumes_small_io_reservations_without_restarting`);
- first-record pruning after both a bucket and a size boundary, using distinct
  labels/property keys per boundary so earlier Bloom entries cannot mask loss,
  including reopen;
- resumable, allocation-free inline sizing preflight with caller cancellation
  and memory refusal during multi-segment out-of-core reads; accepted scan
  progress is retained for a fresh work context;
- metadata-budget refusal after the table and inside descriptor pages remains
  a budget outcome rather than a damaged-root error;
- oversized node/relationship properties that require property spill fall back
  to the monolithic layout and checkpoint successfully, including a
  relationship-only oversized fixture with small nodes so the node preflight
  cannot select fallback before the relationship sizing pass is exercised;
- a deterministic mutation campaign over the block, table, descriptor page,
  generation manifest and closure objects, including truncation/extension
  refusal for every decoder.

The block layout is opt-in during activation. The default remains the
monolithic canonical artifact until spill-artifact closure binding and the
Mem-shaped qualification fixture are complete. Development databases created
by the block layout require recreation; logical dump remains the
cross-version transfer path.

Formal safety coverage is owned by `//docs/tla:HawDBBlockReclamation_check`
and its existing manual `RemoveLiveBlock` / `DropPreviousGeneration` mutation
controls. The model permits reclamation with reader-pinned historical roots
and a durable prepared manifest; the latter protects its block closure without
selecting the candidate. See `docs/tla/BLOCK_RECLAMATION_PROOF.md` for the
implementation mapping and the explicit limits (including cooperative scheduling
liveness and physical power-loss ordering). Replay all three existing Bazel
targets together; no lane or timeout changes.

Automatic metadata progress belongs to the branch runtime and survives
individual object-store handles. One dispatch reads 64 KiB chunks and yields
at safe boundaries; a logical job has no total byte/memory quota. Codec bounds
(table at most 64 MiB) still apply. It follows every authenticated
manifest/descriptor/table edge conservatively; selection and scrub retain full
cross-binding verification. The job holds native project GC custody across
Yield, releases root-publication locking, and restarts marking if the root
snapshot changes. No candidate is unlinked before a complete live closure.
Dropping/cancelling a context releases custody safely. Arbitrary root churn,
non-preemptible native calls and unlimited live data do not have a fixed
latency/free-space guarantee. This policy deliberately replaces bounded mark
admission; the explicit bounded reclamation API remains separate.

The existing `store::durable::wal::tests::captured_wal_append_prepays_post_write_descriptor_checks`
fixture and the analogous
`store::read_dependencies::tests::internal_source_sync_progresses_at_strict_capacity`
and `store::search_projection_capture::closure_tests::cold_internal_capture_progresses_with_strict_foreground_capacity`
fixtures now run in isolated native subprocesses in their existing storage lane.
It reserves the complete remaining project capacity, which also consumes the
shared process FD allowance; running it alongside unrelated fixtures could
refuse its reservation or transiently exhaust their capacity. Each child keeps
all original assertions and the parent requires exactly one passing test.
Replay with `cargo test --locked -p hawdb-storage --lib captured_wal_append_prepays_post_write_descriptor_checks`.

Replay the analogous fixtures with filters `internal_source_sync_progresses_at_strict_capacity` and `cold_internal_capture_progresses_with_strict_foreground_capacity`.

Private-generation cooperative cleanup (#2113 review P2) is owned by
`store::durable::reclamation::cooperative::tests` in the existing storage checked
lane. It covers complete retained-root discovery before deletion, pinned and
unselected artifacts, corrupt retained metadata, both durability policies,
selected/pinned/future WAL retention, failed head/directory barriers, head
replacement across Yield and retry/reopen. Replay:
`cargo test --locked -p hawdb-storage --lib cooperative_`.
The row-page/overflow reuse tests also compare incremental retention iterators
with their known current and pinned physical references. Append manifest
retention uses bounded 64 KiB IO/hash steps and one schema/watermark/binding per
step; the 2,048-binding codec fixture compares the full decoder, observes typed
cancellation and rejects corrupt headers/payloads. It supplies no segment data
and is codec evidence only. Replay:
`cargo test --locked -p hawdb-storage --lib retention_cursor_checks_large`.
Large-directory urgency/cancellation uses the root general lane as documented
in [scheduler feedback](scheduler-feedback.md). No lanes, profiles, codec
limits, timeouts or feature matrices changed. Each native call remains
non-preemptible; the tests do not establish a hard dispatch latency bound.

Row-page manifest follow-up (review `4765324126`): retained reads/authentication,
table grammar/validation, canonical root-set hashing and physical-generation
validation are cooperative too. The full and retained codecs share header,
table and occupancy validators; current/previous schema layouts and exact
trailing-byte/coverage checks remain. Storage checked owners
`retained_row_manifest_matches_full_codec_and_rejects_authenticated_corruption`
and `retained_manifest_preserves_all_supported_schema_layouts` compare against
the ordinary full reader, including re-signed semantic corruption, truncated
payloads and supported row formats v2–v5. Replay:
`cargo test --locked -p hawdb-storage --lib retained_` (or either exact name).
The four real scheduler regressions and default-limit fixture are described
in [scheduler feedback](scheduler-feedback.md). Existing storage/root checked
lanes own these cases; feature scope, profiles, deadlines and isolation are
unchanged. Steps do not impose a total job quota or a hard latency guarantee.
