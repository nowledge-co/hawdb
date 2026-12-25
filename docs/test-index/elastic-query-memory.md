# Experimental elastic query memory

Owner: hawdb-qos, hawdb-runtime-tokio, hawdb-executor, hawdb-storage, public portable facade, query-lab
Lane: existing crate/public portable lanes; query-lab and measurement controls are manual only
Replay: `cargo test --locked -p hawdb-qos elastic_memory:: -- --test-threads=1`

The manual measurement receipt controls live in
`docs/benchmarks/elastic-query-memory/test_measure.py`. They check strict metric
identity and preservation of completed samples, exact commands and partial child
output after a timeout. They launch no performance workloads and are not in CI.
They also check paired bootstrap round correlation with an exact proportional
fixture and reject incomplete or invalid timing samples.
Replay: `python3 -B -m unittest discover -s docs/benchmarks/elastic-query-memory -p test_measure.py`.

Owner: `elastic_memory::{tests,governed_tests,benefit::tests}` (hawdb-qos),
`elastic_memory::tests` (hawdb-runtime-tokio), `memory::progress::tests` and `memory_ledger::elastic_tests`
(hawdb-executor), `cache::elastic::tests` (hawdb-storage), `experimental_elastic_*` (public portable facade)
Lane: existing `//crates/qos:hawdb_qos_tests`,
`//crates/runtime-tokio:hawdb_runtime_tokio_tests`, `//crates/storage:hawdb_storage_tests`, executor unit tests, and
`//:hawdb_in_memory_portable_default_tests` and
`//:hawdb_in_memory_portable_tests` native/browser contract lanes; no new large fixture lane
Replay: `cargo test --locked -p hawdb-qos elastic_memory:: -- --test-threads=1`

The native portable sort handoff control sets a 192 KiB pool, 96 KiB
blocking ceiling and an active peer with unmet demand. It verifies every
descending ordinal and payload length for full sort and TopN, a resident
small cutoff, spill cleanup and complete grant return. The executor sort
lane separately delivers one batch so a refused row transfer must recover
without a producer handoff. Tied keys and offsets expose dropped, duplicated
or reordered rows.

The native `experimental_elastic_small_run_carry` control uses 168 rows
with 4 KiB payloads, a 72 KiB pool, a 48 KiB blocking limit and the default
run quota. Check full and limited counts and checksums, a spill-free small
cutoff, zero live temporary bytes and return of all query grants.

The portable rollback control withdraws a queued request on first streamed
delivery and routes fresh work through fixed admission. With weighting both
on and off, the active grant survives, all 128 ordinals arrive in order, and
the old retained charge remains until the last result drops. The executor
`benefit_tests` compare 16- and 32-run shapes at the same head size, including
replay with two output records, insufficient output space and compaction
without direct output.

Additional focused replays:

The weighted allocation tests distinguish measured demand from temporary
benefit estimates. They cover replacement, stale guards, weak estimates,
expiration and disablement while a real allocation remains live. The
query-lab diagnostic control requires zero benefit counters in V1.
The projection control compares the ordinary idle-capacity hint with a fair
draw under competing demand. It checks the same draw before and after weighting,
unchanged published grants and targets, live leases, a pending floor, pressure
pause, idle recovery and a closed task binding.
The executor's wide-row merge control compares identical known-key runs under
unmet peer demand with V1 and V2-B. It requires fewer completed levels and
logical spill bytes with exact ordinal and payload preservation in both modes.

The QoS lane covers refusal-event classification, retained diagnostic custody,
successful donor recovery for draws and phase entry, and governor-phase refusal.
It distinguishes donated bytes from successful retries when an owner closes
and its slot is immediately reused. Repeated pressure samples must leave the
epoch stable. The manual CLI control checks settled domain counters after
worker joins and zero donated bytes without registered cache donors.
A deterministic phase-before-allocation-drop case protects delayed credit return;
the parallel phase/unwind case retains its exact final-floor assertion. Live
allocations must remain charged after their phase ends, then return their credit
when destroyed. Diagnostic tests assert counters and ownership, not elapsed-time
minimums or an inferred terminal query outcome.
The observation regression keeps cancelled and completed observations alive
through reuse of a one-slot pool, verifies retained charges while a result lease
survives, and requires complete credit return before dropping the observations.
The native portable facade's `experimental_elastic_observation_*` case covers
terminal success with retained results, one-shot reuse refusal, pre-execution
cancellation, and admission timeout with queue cleanup. The root general unit
lane owns `elastic_query::observation::tests`, which checks unwind classification
without swallowing the panic or relabeling it as memory exhaustion. With
`tokio-runtime`, it also protects caller abandonment while execution is running,
worker panic classification, pre-dispatch cancellation, typed refusal refinement
and frozen completion elapsed time. The prepared-query replay releases just
enough capacity for execution's floor, but less than the plan rebuild workspace,
and verifies the query stays queued without CPU until both fit. The coordinator
test independently checks queue age, complete floor admission and grant release.
Replay: `cargo test --locked -p hawdb --lib elastic_query::observation::tests -- --test-threads=1`.

- `cargo test --locked -p hawdb-runtime-tokio elastic_memory::tests -- --test-threads=1`
- `cargo test --locked -p hawdb-executor benefit_tests -- --test-threads=1`
- `cargo test --locked -p hawdb-executor shortest_path_bfs -- --test-threads=1`
- `cargo test --locked -p hawdb-storage random_spill_reader -- --test-threads=1`
- `cargo test --locked -p hawdb-executor elastic_encoded_merge_preserves_wide_rows_under_competing_grants -- --test-threads=1`
- `cargo test --locked -p hawdb-executor memory_ledger --lib`
- `cargo test --locked -p hawdb-executor --lib memory::progress -- --test-threads=1`
- `cargo test --locked -p hawdb --test in_memory_portable experimental_elastic -- --test-threads=1`

The pool tests cover credit growth, adaptive quantum-aligned geometric grant
stepping (`adaptive_geometric_growth_reduces_grant_changes_and_stays_quantum_aligned`,
verifying both power-of-two and non-power-of-two quanta plus immediate reversion
to `1 * quantum` under pending waiters), fair targets, confirmed reclaim,
bounded FIFO requests, cancellation by dropping a request, retained owners,
pressure pause, identity exhaustion, stale zero-byte handles, overflow and
concurrent ownership.
Native synchronous wait tests cover cancellation, immediate timeout and wakeup
after release. Tokio tests cover pending-future drop, cancellation both before
and after queuing, immediate timeout and admission after capacity returns.
The coordinator's async-wake regression checks single-waiter notification,
pause/resume, notification before waker registration, and forwarding after the
selected request is admitted or cancelled. Its waker checks that the pool lock
has already been released.
Governed tests cover exact-once process/governor charging, external-owner
contention, stale samples, partially observed RSS refund custody,
floor/exact-growth fallback, pressure reclaim,
foreign/static permit refusal and memory ownership after CPU admission ends.
CPU/I/O binding checks retain the tighter parent thread limit, cancellation,
wave admission and zero-slot refusal without creating a fixed memory target.
Replay: `cargo test --locked -p hawdb-qos --lib -- elastic_execution_keeps lazy_permit --test-threads=1`.
Bounded bypass tests exhaust the four-bypass allowance and protect the oldest
pending floor. Refused governor admissions return tentative bypass allowance.
A lock-isolation test holds the pool mutex across local draws/releases, so adding
per-draw global coordination deadlocks and is detected by the owning test timeout.
Small-state enumeration independently compares live leases with pool capacity.

The existing executor unit lane owns `traversal::shortest_path_bfs`, including
external visited/index and state-array tests. They cover exact membership across
multiple merge levels, budget-scaled compact SoA resident buffers, tight-budget
degradation, and dual-side `external_startup_bytes()` floor preservation
(`budget_scaled_soa_buffer_reduces_flushes_and_degrades_under_tight_budget`,
`external_bfs_preserves_both_sides_startup_floor_under_large_budget`),
resident-tail mutation, immutable-index refusal, disk
quota/cancellation cleanup, and ordered path equivalence with cycles and parallel
relationships. A 1,024-wide fixture compares a 64 KiB external search against a
larger fixed reference; the same fixed search refuses at 64 KiB. The native
portable facade owns `experimental_elastic_external_shortest_path_*`, comparing
full public rows and requiring actual spill and final cleanup. Storage's existing
unit lane owns `file_descriptors::tests::random_spill_reader_*`, exercising real
descriptor refusal, seeking, drop and reuse. These bounded fixtures do not
replace the final large-graph performance and snapshot matrix.
An independent round-robin model also checks max-min targets across
uncontended and contended demands. This is not a complete concurrent
model-checking proof.

Benefit-policy tests compare weighted water filling with an independent integer
model, preserve live leases across target changes, and cover epoch-scoped guard
replacement, stale observations, policy disablement and aging back to equal
weights. Synthetic timestamps avoid timing-based assertions. Sort estimation
tests require a genuinely additional pass reduction within the hard workspace
budget and reject overflow and zero input. Existing competing-grant wide-row
merge fixtures retain their original cases and add opt-in known-bound cases.

Executor tests cover shared roots/children, subaccount and transfer accounting,
exact retry after speculative quantum refusal, smaller contended batches with
preserved headroom, retained ledger ownership and
hard-limit/governor refusal. Executor sort tests also cover occupied and spare
slot accounting for Sort and TopN, old/new backing overlap, custody during output
callbacks, and exact spill results when slot growth reaches the blocking cap.
A uniform 17-row Sort and TopN case fits the exact resident budget and must
preserve tie order with zero spill staging, including replacement overlap.
The elastic encoded merge fixture checks a seven-run tail with enough
workspace for a single compaction pass, exact rows and cleanup on cancellation.
Final replay tests require zero rewrite with eight admitted readers, bounded
compaction with only three descriptors, exact SKIP/LIMIT and full release.
With nine descriptors and twelve tied runs, a single eight-way merge must
leave the other four inputs untouched. Check cumulative runs, logical writes,
all twelve ordinals and release of every reader and charge.
The spill codec controls cover admitted and operator-shared elastic spill key
dictionaries, graceful inline fallback under tight budgets, immediate lease
release and frozen inline fallback on partial shared-dictionary adoption failure,
and run-local dictionaries for fixed runs and fresh incompatible elastic writers
(`elastic_spill_admits_key_dictionary_and_falls_back_inline_under_tight_budget`,
`fixed_and_elastic_disjoint_runs_keep_run_local_dictionaries_without_exceeding_exact_spill_budget`,
`elastic_spill_partial_shared_dict_adopt_releases_lease_and_freezes_inline_fallback`),
while elastic ledger controls verify speculative adaptive credit trims back to
quantum alignment on retained-result handoff and post-close drops
(`adaptive_ledger_trims_speculative_credit_to_quantum_for_retained_results`).
Storage's cache control lane additionally covers the 64-entry stack-backed
eviction retirement buffer and overflow admission
(`inline_retirement_avoids_heap_allocation_for_small_caches_and_admits_overflow`).
Replay: `cargo test --locked -p hawdb-executor elastic_spill_admits_key_dictionary -- --test-threads=1`.
Replay: `cargo test --locked -p hawdb-executor fixed_and_elastic_disjoint_runs -- --test-threads=1`.
Replay: `cargo test --locked -p hawdb-executor elastic_spill_partial_shared_dict_adopt -- --test-threads=1`.
Replay: `cargo test --locked -p hawdb-executor adaptive_ledger_trims_speculative_credit -- --test-threads=1`.
Replay: `cargo test --locked -p hawdb-storage inline_retirement_avoids_heap_allocation -- --test-threads=1`.
Replay: `cargo test --locked -p hawdb-executor blocking::sort -- --test-threads=1`.

In-place permit growth preserves capacity and
retained ownership across refusal, shrink, re-growth and query close. Existing fixed-mode reference-model and unwind tests
remain unchanged. The portable tests compare actual Cypher sorting and cyclic graph expansion
output with fixed execution and verify task-context identity/cancellation.
A public governed-query regression checks exact-once charging and result memory
retention after the execution permit releases its CPU slot. Fixtures are at most
128 generated rows. No performance assertion is placed in a shared test lane.

See [the proposal](../specs/ELASTIC_QUERY_MEMORY_SPEC.md) for the staged adoption
boundary. The prototype does not establish end-to-end memory coverage, automatic
plan-derived floors or complete graph-state/performance qualification. Those remain requirements before production/default adoption.

Manual measurement (global release profile, sequential fresh processes):

- `cargo run --locked --release -p hawdb-executor --example spill_resource_probe -- in-memory`
- `cargo run --locked --release -p hawdb-executor --example spill_resource_probe -- in-memory --elastic`
- Repeat `small`, `wide`, `many`, and `concurrent` in both modes. The concurrent
  fixture uses four threads, not four simultaneous benchmark processes.

Compare stable row checksums, ledger peak and logical spill bytes/runs as well as
wall time, allocator traffic and live heap. Fixed-versus-elastic candidate runs
are a prototype diagnostic, not proof of old-revision performance parity.

See the [measurement receipt](../benchmarks/elastic-query-memory/README.md) for
old-revision comparisons, observed variation, limitations and the portable driver.

Plan-startup tests distinguish structural minima from configured work-area caps,
combine binary build/probe paths without summing disjoint phases, preserve fixed
external wave reservations, and refuse floors exceeding configured query limits.
The native prepared-read facade test compares sorted results through the same
prepared plan, checks result retention without CPU slots, refuses mutations
before effects, and verifies zero leaks after cancellation or too-small policy.
The governor policy test preserves the critical-pressure background gate.
Neither the startup tests nor the prepared-read test qualify dynamic spill-phase
floors or parallel operator progress. Those remain separate acceptance items.

After integrating main's query-cache reclaimer protocol, an elastic regression
fills query cache, admits a competing query, then requests mandatory memory that
fits the root hard limit but exceeds available pool capacity. It must evict the
optional cache outside ledger locks, retry once, preserve live charges and leave
zero domain bytes after final release. Main's fixed-mode reclaimer and unwind
coverage remain registered unchanged.

Diagnostic coverage distinguishes initial and peak confirmed grants, shared
capacity refusals and actual refunds. A retained lease observes owner closure
and final release without extending execution custody. Queue timing is captured
once on admission; tests do not assert wall-clock latency thresholds.

Phase guard cases cover nested and parallel additive floors, out-of-order drop,
hard-limit and protected-waiter refusal, governor rollback, exact-once process
charging, unwind, retained allocations and stale guards after entry reuse.
The bound-task safe-point test checks confirmed reclaim under contention and
pressure without revoking live allocations or phase minima. The existing
`kernel::tests::soft_target_sampling_bounds_feedback_cost_without_delaying_hard_limits`
case also verifies reclaim follows the bounded sampling cadence; hard refusals
continue to bypass cached feedback. These are coordinator/safe-point tests, not
qualification of automatic operator spill-floor transitions.

Encoded-sort phase integration is owned by
`blocking::sort::encoded::workspace::tests` and `blocking::sort::tests` in the
existing executor unit lane. Replay with
`cargo test --locked -p hawdb-executor --lib blocking::sort:: -- --test-threads=1`.
The workspace test proves throughput-buffer fallback under a competing grant,
mandatory-headroom refusal, preserved phase floor under pressure, and zero leaked
charges. Real two-run and 32-run fixtures compare every ordinal and wide payload,
check per-run ordering and exact multiplicity, and exercise cancellation without
publishing output or losing original runs. Existing fixed adaptive fan-in,
descriptor, pipeline payload, early-exit and TopN tests retain their assertions.
The phase coordinator also covers preexisting live state above its old floor:
entering a phase protects that state plus incoming workspace, rather than merely
raising a floor which was already below live use. This does not yet qualify the
remaining aggregate/distinct/join phase transitions or arbitrary query progress.

Generic merge I/O phase ownership is implemented in `spill::workspace` and used
by ordinary/partial aggregates, DISTINCT and external ordering. Parallel merge
admission completes on the parent thread before dispatch; child record/staging
reservations and shared parent I/O allocation leases remain separate owners.
`spill::compaction::tests::elastic_parallel_compaction_preowns_io_before_dispatch`
requires every worker to observe its preadmitted workspace and checks final
rows, disk cleanup and exact ledger settlement. An aggregate fixture compares
fixed and elastic grouped COUNT/COUNT DISTINCT through actual spill runs.
DISTINCT output compares 128 input rows / 64 unique rows with competing memory;
its explicit 512-run allowance accommodates the complete compaction tree (the
default 128-run refusal was observed in the fixed reference too). Existing
spill-run quota/refusal tests are unchanged.

Additional replays for this integration:

- `cargo test --locked -p hawdb-executor --lib spill::compaction::tests -- --test-threads=1`
- `cargo test --locked -p hawdb-executor --lib external_order:: -- --test-threads=1`
- `cargo test --locked -p hawdb-executor --lib blocking:: -- --test-threads=1`

All use the existing executor unit lane and ordinary repository test profile.
Initial-writer coverage retains admission through finish, quota failure and owner
closure, and requires failed run retries to leave the account count unchanged.
Run metadata stays charged after the writer buffer is released. The random-reader
custody regression closes the query owner, refuses a new reader, drops the run
handle, then seeks and reads through the existing reader. Only the final reader
drop may delete the file and return its metadata/reader grants. Encoded merge
fixtures retain metadata through cancellation and charge prepaid child outputs
to the original root. The 32 KiB DISTINCT fixture exercises tiered run compaction
under the original query cap. Replay:
`cargo test --locked -p hawdb-executor --lib spill::compaction -- --test-threads=1`.
Graph join build controls compare per-row admission with grouped debits under
different refill quanta, checking exact root and operator charges, filtered keys,
collisions, duplicate counts and final release. A two-thread ledger race spends
the final credit once and checks the account cap, refusal to refill and closure.
A competing admission between the join capacity check and insertion preserves
the shared-pool refusal, retryability and empty table. Retrying after release succeeds.
Replay: `cargo test --locked -p hawdb-executor --lib -- elastic_build_groups elastic_join_insert_preserves cached_debits --test-threads=1`.
Join replay compares fixed, scalar elastic and grouped elastic builds for partitioned and all-equal
keys (64 build/probe rows, 64/4096 matches) under a competing grant. This new
fixture explicitly allows 128 runs; existing run-quota assertions are unchanged.
Cartesian replay compares all 192 pairs and a three-row early LIMIT with fixed
and elastic execution, requires actual spill runs and checks complete cleanup.
Exhaustive operator fault/pressure coverage remains a separate gate.

Executor runtime admission covers the elastic single-slot request across both
priorities and all scheduling classes, including I/O wave scope, no duplicate
byte charge and mutation refusal.
Replay: `cargo test --locked -p hawdb-executor --lib runtime_admission:: -- --test-threads=1`.

Weighted planning admission uses the runtime Tokio elastic memory tests
(`cargo test --locked -p hawdb-runtime-tokio --lib elastic_memory:: -- --test-threads=1`).
They check the per-task scheduling threshold, whole-plan rounding, oversized
exclusive admission, cancellation, timeout and capacity return. The embedded
tests below hold the shared gate across engine clones and check that waiting
and abandonment consume no CPU, governor bytes or pool owner. Discarding
the plan on a pool wait releases its byte charge while preserving its slot.
Abandonment returns the slot. On successful execution the slot returns even
while the caller holds the exact ordered result.

Automatic Tokio prepared-read integration is owned by
`embedded_tokio::concurrency_tests::elastic_prepared_*` in the existing
`//:hawdb_unit_general_tests` partition (default `tokio-runtime` feature).
Replay: `cargo test --locked -p hawdb --lib --features tokio-runtime elastic_prepared -- --test-threads=1`.
The cases cover scheduler classification, exact rows, mutation refusal, retained
results without execution slots, waiting-plan discard, future drop, cancellation,
re-admitted rebuilding after capacity returns, and typed hard-limit refusal when
the discarded plan cannot be rebuilt within the query cap. Queue transitions are observed
by polling the actual future/pool, not by assuming a fixed sleep duration.
The Tokio batch scan exercises borrowed reads with private row and payload
limits, then retains results across a publication and verifies independent
values and release of the final charge. The publication tests also cover
the EXPLAIN and mutation boundary, cancellation and execution profiles.
The prepared cases also verify observed terminal success, retained-result
settlement and queued caller abandonment. The shared runtime scheduler keeps its
existing cancellation, panic and reusable-state regressions. Its
`scheduled_completion_observer_*` cases use channel gates to verify completion
after caller abort, post-operation cancellation, permit release before notification
and observer-panic isolation. These live in the existing runtime-tokio unit lane.
Replay: `cargo test --locked -p hawdb-runtime-tokio scheduled_ -- --test-threads=1`.

Nested prepaid children inherit the owner's monotonic close signal while keeping
zero elastic credit quantum and no second controller. The ledger regression
closes the owner with retained nested allocations, rejects fresh/growing child
charges, preserves existing bytes, and proves final exact settlement. Batch
policy propagation carries the signal even for prepaid fixed-size child batches.

Clean-cache cooperation is owned by `cache::elastic::tests` in the existing
storage crate unit lane and the QoS elastic tests. The cache fixtures verify
pending-query admission, growth and phase-entry donation, exact pin contents,
cloned pins after cache closure, duplicate insertion/proof preservation without
double charging, and refusal/activation at a quiescent pin boundary. Existing
CLOCK, collision, sharding, pin-transition and original-buffer rejection tests
remain intact. A no-op donor must not create available capacity. Callback scans
are bounded; the domain retries from actual ownership rather than donor estimates.
Read-buffer regressions exercise pre-admission, insertion at the exact hard cap
without a second charge, rejected insertion followed by an uncached cloned result,
and abandoned reads. Cached and uncached handles retain their grants after cache
closure and release on final drop. Stable-identity, relational index/row-page,
raw segment and canonical block reads use this same handoff. Canonical reconstruction
also admits the encoded input/output overlap. Existing corruption and cache-proof
tests remain owned by their storage families; no assertions or lanes are removed.
`scan::reader::tests::elastic_scan_reads_transfer_and_retain_buffer_admission`
uses a real file to cover cold/warm reads, uncached ranges without a digest,
hard-cap refusal, digest-failure cleanup and handles surviving cache closure.
Replay: `cargo test --locked -p hawdb-storage --lib scan::reader::tests -- --test-threads=1`.
The cache tests also distinguish the resident ceiling from transient domain
capacity: oversized reads retain admitted uncached bytes while residency stays
unchanged. Exact-hard-limit fixtures set the domain limit explicitly. Descriptor
tree demand tests scan real multi-level pages through a one-byte elastic cache,
verify complete ordered results and rejection counts, refuse paused growth
without poisoning the reader, and retry after pressure clears.
Replay: `cargo test --locked -p hawdb-storage --lib graph_descriptor_tree::demand -- --test-threads=1`.
`property_projection::ordered::tests::elastic_ordered_view_transfers_only_view_bytes_out_of_query_workspace`
compares fixed, elastic cold and elastic warm images. Its recorded admission
allowances must differ by exactly the view's extent, preserving key-decoding
scratch and final domain settlement. Existing deep-seek, early-stop, corruption
and uncached fallback tests remain unchanged.
Replay: `cargo test --locked -p hawdb-storage --lib property_projection::ordered -- --test-threads=1`.

The native-only portable facade case
`experimental_elastic_cache_attachment_preserves_persistent_query_results`
creates/checkpoints/reopens 128 nodes under forced out-of-core storage, attaches
the shared cache, compares ordered rows across cold/warm reads, checks actual
cache population/domain charges, and requires final domain release. Its existing
native default/minimal portable lanes own the test; it is excluded from browser
execution because it exercises the native filesystem.

Replays:

- `cargo test --locked -p hawdb-storage --lib cache:: -- --test-threads=1`
- `cargo test --locked -p hawdb-qos elastic_memory:: -- --test-threads=1`
- `cargo test --locked -p hawdb --test in_memory_portable experimental_elastic_cache_attachment -- --test-threads=1`

These bounded correctness cases do not establish cache refault amplification,
complete read-buffer transfer accounting or performance acceptance.

Cache control ownership is covered by `cache::control::tests` in the existing
storage unit lane. Empty payloads must hit domain admission, shard capacity growth
must remain covered by retained map/CLOCK grants, and stale preflight must refuse
before allocating. Existing pin/donation tests account separately for payload
controls and index capacity while retaining exact final settlement and pressure
refusal assertions. Reclamation retires empty shards outside cache locks with
bounded stack storage; it allocates no retirement vector. The public persistent
cache fixture additionally requires unchanged cold/warm retained domain grants.
Replay: `cargo test --locked -p hawdb-storage --lib cache:: -- --test-threads=1`.
Ordinary insertion eviction separately pre-admits its temporary retirement vector
outside locks. A stale or missing preflight must refuse before removing entries;
the regression compares the complete cache snapshot on refusal and then verifies
successful replacement, bounded residency and final grant settlement. Fixed-mode
eviction and all original return-buffer/pin tests remain in the same lane.

Spare-capacity custody regressions in `cache::elastic::tests` retain the incoming
allocation address through cached and uncached adoption, distinguish 32 useful
bytes from a 4096-byte allocation, and check exact retained charges after cache
closure and final clone destruction. Refusal returns the original pointer,
capacity and contents without inserting an entry. Failed uncached adoption
releases its prior lease. Existing fixed cache and exact-hard-limit transfer
cases remain in the same storage test lane.

External visited-index merge failure coverage lives in the existing executor
shortest-path unit family. It interrupts two distinct merge positions and
exhausts the spill-byte quota after the merge output is opened. Each case checks
that the original run and resident buffer remain readable, temporary output and
pending writes are released, and final destruction settles every run/byte. This
covers admitted spill-quota refusal, not a physical ENOSPC or power-loss model.
Replay: `cargo test --locked -p hawdb-executor --lib merge_cancellation_and_quota_refusal -- --test-threads=1`.

The same external-index family uses `spill::pool::fault_io`, a test-only backend
wrapping real temporary files with one-shot StorageFull write/flush errors and
open/read/seek/delete errors. Read failures must return an error, never an exact
membership miss; retry after the one-shot fault returns the original value.
Write/flush failure must leave no partially published index run. Every completed
operation returns all wrapper handles. Delete failure intentionally retains the
run/byte quota and increments cleanup failures while the orphan remains on disk;
the test fixture removes its own directory afterwards. This is fault injection,
not an actual full volume, descriptor-admission stress or power-loss evidence.
Replay: `cargo test --locked -p hawdb-executor --lib shortest_path_bfs -- --test-threads=1`.
The external parent-array companion applies the same write/flush/open/read/seek
faults. Failed append preserves published length and existing records; failed
reads expose an error and remain retryable after fault removal. Every parent,
relationship and next-link field is checked after recovery before final cleanup.
Multi-level cancellation tests stop the second visited merge and the array
publication checkpoint. Both verify every old record, pending writes, active
file and byte counts, successful retry and final release. Eight full array
tails require eight writes of whole runs and twenty tails of logical bytes.
The manual [batched fanout control](../benchmarks/elastic-query-memory/README.md#external-graph-fanout)
keeps large setups out of CI. The Python generator test checks both edge
directions, the last partial batch, a cycle and a duplicate edge.

Public native qualification additionally covers slow consumers and snapshot
isolation. The governed rollback control switches new admissions to the fixed
path while an earlier elastic execution permit is live. The elastic execution
can still grow and return the same ordered rows. Its result remains charged
after the execution ends and releases its charge on drop.
The shortest-path limit control checks that fixed execution keeps its legacy
error and elastic execution reports a typed operator refusal with the requested,
live and configured bytes before any allocation. The generated deep-cycle
probe stays within the supported hop bound even with extra fixture rows.
The stalled-flush control keeps the spill charge and descriptor live during
cancellation, then checks that the new graph run is unpublished and both
resources are released after I/O returns.
The transform-batch control covers power-of-two and non-power-of-two quanta
while asserting row order, admitted spare slots and the unchanged hard cap.
The slow-consumer case fills a two-owner domain with completed results,
requires explicit refusal without revoking either result, releases one result,
checks admission remains paused with no queued leak, then admits a replacement
after pressure clears. Old observations survive slot reuse; all exact rows and
final governor/pool settlement are checked. The 512-way graph fixture checks the exact
path with zero spill at an 8 MiB query cap before checking external execution
at 1 MiB. Executor controls cover unknown counts, overflow and limited headroom.
The external case pins an elastic read before committing a shorter direct path: the pinned
query must retain the old exact path while a new read sees the direct edge. This
uses overlapping transaction lifetimes rather than timing-dependent threads.
Both stay in native `in_memory_portable` lanes; no new large CI lane is introduced.
Replay: `cargo test --locked -p hawdb --test in_memory_portable experimental_elastic -- --test-threads=1`.
The Tokio prepared-wait fixture also advances data and schema while the query is
queued without its plan. After capacity returns, rebuilding must read the new
three-row view rather than reuse the earlier two-row preparation. Mutation and
index creation complete while memory admission remains queued. Existing drop,
cancel, release and hard-limit branches retain their checks.
An immediately admitted compatible plan reuses its validated requirements;
the rebuild path validates requirements again after charging planning memory.

Observed execution profiles reuse the existing per-operator reports and pipeline
ledger report, preserving planned blocking kinds separately from actual reports.
The public observation case checks in-memory sort counts, shared snapshot identity
and retained ownership. A native 512-row wide-sort fixture requires real spill,
exact fixed/elastic rows, zero active temporary files after execution, and stable
reported spill history after final result release. Tokio prepared reads also
require an execution profile. These remain in existing native portable/root unit
lanes. No physical IO, merge-pass or failed-query profile coverage is inferred.
Replay: `cargo test --locked -p hawdb --test in_memory_portable experimental_elastic_observation -- --test-threads=1`.

Final spill summaries are owned by the existing elastic ledger and portable
facade test lanes. The ledger fixture seeds shared counters, drops the parent,
and unwinds the last merge child: summary must remain absent until that last
child settles and then appear exactly once. The native facade forces a 32KiB
spill quota on a wide sort; it requires the original SpillBytes error, no completed
profile, positive partial logical counters, and zero retained grants/files/writes.
Replay: `cargo test --locked -p hawdb-executor --lib spill_summary -- --test-threads=1`.
Replay: `cargo test --locked -p hawdb --test in_memory_portable experimental_elastic_failed_spill -- --test-threads=1`.
The executor kernel's callback-isolation regression panics both the worker and
the optional diagnostic callback, requiring the original worker panic to survive
without a double-panic abort. It uses the same `spill_summary` replay filter.

Manual query latency driver: `tools/query-lab/src/bin/elastic-query-probe.rs`.
Owner: query-lab developer tooling.
Lane: manual only, excluded from CI and production library archives.
Replay: `cargo check --locked --manifest-path tools/query-lab/Cargo.toml --features elastic-memory --bin elastic-query-probe`.
See `tools/query-lab/README.md` for manifest and timing boundaries. This driver
preserves typed result digests, mismatch payloads and individual errors; it is
not a CPU/RSS/throughput qualification and does not replace the full matrix.
The binary's typed-receipt unit test preserves duplicates, NULLs, order and
scalar types. `check_query_probe.py` additionally checks all six candidate modes,
existing-path refusal, full mismatch payloads and per-query errors using the
independently computed three-row `smoke-manifest.json` digest.
Replay: `python3 -B docs/benchmarks/elastic-query-memory/check_query_probe.py /absolute/path/to/elastic-query-probe`.
The CLI contract also exercises four concurrent workers with labeled warmups and
observed execution, verifies result leases are released, checks monotonic POSIX
CPU counters and separate allocator instrumentation presence. The resource
interval excludes setup/warmup/worker teardown but includes typed normalization
and sample receipts. POSIX RSS is explicitly a lifetime peak. Run once with the
ordinary binary and once with `--features elastic-memory,bench-allocations`.
`test_measure_queries.py` covers the end-to-end controller's exact sample
inventory, typed-result identity, warmup exclusion, small p99 inventory, retained
partial timeout output and exclusion of allocation-instrumented timing runs.
Replay: `python3 -B -m unittest discover -s docs/benchmarks/elastic-query-memory -p 'test_measure*.py'`.
The directed generator now includes a mixed workload with exactly one large
query worker and the remaining workers dedicated to short queries. Per-query
summaries retain that assignment when evaluating tails. OS disk-byte samples
remain separate from spill counters and retain unavailable-counter errors.
Streaming probe checks compare canonical hashes for wide escaped strings, nested
values, signed/float values, reordered column names and empty results. Receipt
controls verify per-thread validation CPU subtraction without subtracting concurrent
query wall time; invalid CPU intervals are refused.
Directed probe manifests additionally cover a three-way equality join, skewed
groups/tied keys, nested list/NULL payloads and fanout graphs with cycles and
parallel relationships. Exact expectations are computed independently in Python;
small fixture checks are harness controls, not large-graph or performance evidence.

Compaction diagnostics distinguish completed intermediate levels from interrupted
levels and created runs. Executor kernel controls cover normal exit, early drop,
worker unwind and observer panic isolation; QoS controls cover separate counters
and saturation. These use existing executor/QoS unit lanes. Final output replay
and graph-index maintenance are explicitly outside these counters.
Replay: `cargo test --locked -p hawdb-executor spill_pass -- --test-threads=1`
Replay: `cargo test --locked -p hawdb-qos compaction_events -- --test-threads=1`

Spill attribution retains eight static operator labels and an explicit overflow
bucket, without label allocation. QoS tests cover more than eight labels,
legacy unlabelled callbacks, concurrent writers, saturation and exact reconciliation
with aggregate counters. Executor tests retain merge-child attribution through
unwind and distinguish settled summaries from live compaction progress. Existing
kernel panic tests also protect default forwarding for legacy controllers.
Replay: `cargo test --locked -p hawdb-qos spill_attribution -- --test-threads=1`
Replay: `cargo test --locked -p hawdb-executor spill_summary -- --test-threads=1`

Manual probe manifests accept `storage_residency` (`auto`, `materialized`, or
`out_of_core`) and a positive `segment_cache_capacity_bytes`. Omitted fields
preserve database defaults. Storage snapshots before warmup, before measurement,
and after measurement record actual residency, cache capacity/resident/pinned
bytes, hits, misses, evictions and admission/integrity failures. Snapshots run
while query workers are parked, outside the resource measurement interval.
A cache-labelled mode alone does not prove cache activity; require out-of-core
residency and counter deltas. CLI controls compare exact results in forced
materialized/out-of-core fixed/cache modes, including warmup boundaries.

The manual query probe retains typed resource refusals separately from query
errors. Its nonzero exit and `all_results_match: false` remain authoritative.
`measure_queries.py --allow-resource-refusals` explicitly permits recording
those outcomes and continuing other modes; it never accepts arbitrary errors,
semantic mismatches, cancellation, queue expiry or CPU/I/O admission failures.
An affected run records completed/refused attempts, including warmups, and has
no throughput/latency comparison. Unchanged manifests and independent result
digests still validate every completed query. The default remains fail-fast.
Classifier controls cover typed budget units/boundaries and misleading error
wording; controller controls cover explicit opt-in, mixed outcomes, configured
spill-run limits, warmup refusals and timing exclusion. These are manual-only
harness checks.
Replay: `cargo test --locked --manifest-path tools/query-lab/Cargo.toml --features elastic-memory --bin elastic-query-probe failure::tests`.
The CLI control also sets the query hard limit to 4096 bytes and requires genuine
typed query/result memory refusals from fixed and elastic three-way join entrypoints.
Fixture creation remains admitted; setup failures never count as query refusals.

Uncongested target publication bypasses water filling only when the checked sum
of active demands fits after retained grants, active floors and the oldest pending
floor. Existing independent equal/weighted round-robin models remain unchanged.
Additional QoS controls retain pending/retained targets, live grants across pause
and resume, benefit weights, and overflowing demand sums at maximum capacity.
Active growth reuses its locked target decision and publishes only the spare
capacity delta. Controls verify pending-floor protection, retained ownership,
refused growth, unused-credit return and governor-failure rollback.
Retained governor growth without a process policy updates the existing owner
directly. The runtime control covers transient and hard refusals, one charge
on successful growth, and exact refund after dropping both owners.
Replay: `cargo test --locked -p hawdb-qos elastic_memory:: -- --test-threads=1`.
The manual controller's explicit baseline-mode control verifies that both the
executed argument and raw report retain the selected policy. This supports
same-policy before/after optimization measurements without relabelling results.
Quantum controls verify the default, positive explicit settings, refusal of
invalid values before fixture creation, and detection of receipt mismatches.
The split-budget CLI control reopens a persisted fixture with a lower measured
governor budget. Both modes return exact reads when admitted; at the smaller
ceiling, fixed gives a typed memory admission refusal and elastic still
returns exact rows. Both complete with smaller explicit result and batch
allowances under that same governor budget. Invalid setup ceilings, result
and batch limits, and mismatched receipt budgets are rejected.

Manual source-receipt qualification uses `check_source_receipt.py BINARY WORKTREE`
after each build. Shared-target control/candidate builds must match their own
worktree and reject the other one. This guards cached build-script path reuse;
no source identity is inferred from a binary filename or matching Git revision.
Replay: `python3 -B -m unittest discover -s docs/benchmarks/elastic-query-memory -p test_source_receipt.py`.
Controls reject foreign roots at identical revisions, stale digests/revisions,
changed source during verification and missing inputs.

Unified V2 embedded activation and transparent routing are owned by
`elastic_query::tests::elastic_v2_slot_concurrent_install_and_clear_keeps_enabled_flag_consistent`,
`elastic_query::tests::elastic_v2_slot_binding_clear_holds_read_guard_across_replacement`,
`embedded::tests::unified_elastic_v2_routes_reads_and_mutations_transparently_and_rolls_back_cleanly`,
`embedded::tests::unified_elastic_v2_persistent_cache_cooperation_serves_cold_and_warm_out_of_core_reads`,
`embedded::tests::unified_elastic_v2_persistent_single_owner_rejects_cache_cooperation_and_preserves_prior_state`,
`embedded_tokio::tests::tokio_unified_elastic_v2_handles_mixed_reads_mutations_and_nonblocking_rollback`,
and `embedded_tokio::tests::tokio_unified_elastic_v2_persistent_single_owner_concurrent_toggle_and_replacement`
in the existing `//:hawdb_unit_general_tests` lane (native, `tokio-runtime`).
They cover explicit `ElasticV2Config` validation (including rejecting
`cache_floor >= pool_bytes`, clamping default cache floors below `pool_bytes`,
and fail-closed rejection of `max_owners < 2` before attaching persistent cache
cooperation while preserving single-owner operation without cache cooperation
and keeping prior routes/cache usable on rejection), single-call activation
(`open_with_elastic_v2`, `open_owned_with_elastic_v2`,
`open_borrowed_with_elastic_v2`, `enable_elastic_v2`), transparent read/mutation
routing without double planning, foreign memory-reservation bypass, cold/warm
out-of-core segment cache hits under V2, one-shot persistent cache re-attach
refusal vs `without_cache_cooperation()` re-enable, typed cancellation and
`TokioTaskError::Operation(HawDBError::ResourceBudgetExceeded)` parity, live
non-blocking rollback via `disable_elastic_v2`, concurrent `enable`/`disable`
slot flag serialization, `with_embedded_mut` handle-replacement slot isolation
in both directions (including overlapping concurrent `disable_elastic_v2` vs
replacement and immediate re-enable on the detached handle), and final
zero-byte settlement.
Replay: `cargo test --locked -p hawdb --features tokio-runtime --lib -- elastic_v2_slot unified_elastic_v2 tokio_unified_elastic_v2 --test-threads=1`.
