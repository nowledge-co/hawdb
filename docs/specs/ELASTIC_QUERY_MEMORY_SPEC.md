# Elastic query memory

Status: experimental. Production and performance qualification remain open.
Existing APIs, limits, result semantics and defaults remain authoritative.

## One budget policy

V1 and V2 name delivery milestones and benchmark controls. Hosts configure
one elastic pool and one set of query limits. No version selector is required.
The coordinator always protects progress floors, retained leases and hard
limits. It distributes discretionary capacity fairly and can weight useful
work when fresh evidence is available. Missing or stale estimates contribute
no benefit bonus. Age can still raise a query's weight to prevent starvation.
Disabling weighting restores equal weights in the same coordinator. No query
restarts or transfers its grants when the weighting changes.

Cache participation, benefit weighting and external graph state remain
independent experimental capabilities during qualification. Fixed admission
remains the default. The benchmark keeps the fair-only control to isolate the
incremental cost and benefit of each capability.

## Implementation status

The current change implements the pool ownership protocol, query-ledger credit
binding and a public Rust facade under `hawdb::experimental`. It does not claim
completion of the V1 delivery sequence below.

- Explicit byte or 1..=100-percent capacity from a host-provided allowance;
  no installed-RAM sampling or capacity preallocation.
- Bounded owner inventory, age-ordered requests with at most four small bypasses,
  synchronous and Tokio-native deadline-aware waiting,
  max-min targets above floors, quantum growth and exact-allocation fallback.
  Uncontended grants skip the water-level search. Credit refills grow an existing
  permit in place where supported, avoiding repeated permit allocations.
- Atomic capacity accounting, confirmed unused-credit return, pressure pause,
  cancellation cleanup and memory ownership after query execution closes.
- Query ledgers share a per-query controller, including child contexts and
  multiple statement roots. Subaccounts retain their existing parent backing.
- Existing cooperative operator targets receive the pool's hints. Idle pool
  capacity can be borrowed before a soft target requests spilling. Actual grants
  still require the fair capacity check; a hint grants no memory.
- Elastic graph hash joins charge up to 16 consecutive build rows together
  inside the current pressure sample, using only credit already held by
  the root ledger. A successful debit covers the exact payload in existing
  slots. It cannot refill, initiate reclamation or bypass a closed owner.
  Slot growth, insufficient credit, spill and replay retain row admission.
  No worker owns an independent budget across queries or scheduler yields.
- Known-size transform rows use bounded local credit instead of prepaying the
  full batch ceiling. Spare slots are admitted before allocation, with exact
  fallback and batch-boundary retry; unknown-size rows retain full preflight.
  Fixed-mode transforms preserve their existing upfront-admission behavior.
- Existing fixed hard limits stay effective. The elastic policy can tighten
  them, never silently widen them. Fixed mode remains the default.

- Optional governed pools charge grants through the existing governor and
  process-memory policy. Query-ledger credits and direct storage leases share
  one controller; unused grant refunds occur after releasing query/pool locks.
  Initial-target and quantum refusals retry the floor or exact live requirement.
- A zero-memory execution permit from the same governor supplies CPU/I/O admission;
  its lifetime is independent of retained query results. Foreign permits and
  existing static memory reservations are refused rather than replaced.
- Explicit safe-point reclamation observes existing pressure hysteresis and
  returns only unused credits above the admitted floor. Ordinary lease release
  does not add pressure probes. Tokio cancellation wakes queued waits immediately;
  capacity changes are observed within the next 5 ms timer interval.

The experimental native `query_elastic` facade prepares a read once, derives
known startup workspace from that physical plan, and admits memory separately
from execution slots. Governed preparation retains its existing control-memory
charge until the plan is consumed. The prepared-query identity/schema checks
remain authoritative. Mutation statements keep fixed admission and are refused
by this new read entrypoint before execution. The helper uses one execution lane;
call it on a synchronous worker. The experimental `query_elastic_tokio` entrypoint
uses the embedded runtime's existing scheduler, priority classification, source
identity checks and restrictive result limits. On a memory wait it drops the
prepared plan before yielding; CPU admission may also discard reusable plans.
Discarded or stale plans are rebuilt only after admitting a scoped planning
lease. That lease counts against the query hard limit. If a queued query drops
its plan, it adds the known rebuild workspace to its admission floor when the
hard limit accommodates both phases' overlapping state. It holds no memory or
CPU while waiting, retains its queue age, and draws the rebuild lease from the
same grant after dispatch. If the hard limit cannot accommodate the rebuild,
the existing bounded hard-limit refusal still applies. Returning grants and
advancing the queue wake the selected async waiter after coordinator locks
and governor refunds have settled. A bounded timer covers capacity changes
reported only by the governor.

Before parsing, elastic Tokio reads under planning pressure share a weighted
FIFO semaphore across clones of the same embedded engine. Concurrent retained
plans can otherwise absorb the execution budget even when each individual
statement fits. The scheduling share is approximately two thirds of the
initial governor capacity in 4 KiB units. The current pre-parse estimate is 1
MiB plus source length, rounded up for scheduling only. Skip the semaphore
when this estimate times the configured foreground task count fits the share.
This avoids shared queue traffic for small statements on uncongested
configurations. Concurrent mixes of queued and bypassed statements still
compete at the governor. An oversized queued plan may take all slots subject
to governor admission. This heuristic reserves no memory and does not
guarantee execution headroom. It does not change the query hard cap, the pool
ceiling or the dynamic governor checks. Non-elastic tasks and retained results
can also use capacity.

Waiting for a planning slot is part of the preparing phase and consumes the
memory admission timeout. No CPU slot, memory grant or pool queue entry is
held during that wait. A queued plan keeps its slot through preparation and
execution. The blocking worker boxes the plan under its original planning
charge, so the admission future and scheduler move only the pointer and
ownership guards. Discarding a plan before waiting on memory or CPU releases
its byte charge. The query keeps its scheduling slot through any rebuild until
execution ends or the work is abandoned. Otherwise new plans can crowd out
rebuilds. Reacquiring a slot while holding a grant would risk a circular wait.
Rebuilds still charge the query directly. This can delay other queued work
on the same engine, including work from another pool. A queued rebuild can still
exceed a small query cap even when the original preparation could fit.

After admission and compatibility checks, eligible Tokio batch plans borrow
the immutable published snapshot with request-local limits, controllers and
cancellation. The existing borrowed-read predicate excludes EXPLAIN and
non-batch plans. Other supported reads still fork a private transaction.
Memory waits use the explicit timeout; CPU
admission retains the runtime policy and caller deadline. Browser hosts retain the explicit request/context API. Full async
contention, stale-plan and failure qualification remains required.

Startup requirements count the overlapping pipeline and retained-state minimum,
plus fixed external-read contracts. Row/key/path contents are data dependent:
the startup floor alone is not a completion guarantee. Fixed-buffer spill
workspace is reported separately as a target so tiny in-memory queries need not
prepay spill I/O. The explicit `enter_phase` guard protects additive simultaneous phase minima
without charging allocations twice. Entry covers the larger of existing live
state and declared minima, plus the incoming workspace. Nested/parallel guards
retain the resulting increments, refusal preserves the previous floor, and
closing execution releases unused capacity even when guards outlive it.
Encoded sort merges now acquire this protection through the typed controller
before buffer admission. Serial merges include head/key/output headroom;
parallel compaction groups reuse their prepaid head accounts. Throughput I/O
buffers halve on elastic refusal down to one byte per stream, while mandatory
metadata and headroom remain unchanged. Phase guards survive through workspace
lifetime and leave live allocations charged on every failure/cleanup path.

Elastic Sort and TopN estimate the last resident allocation from observed
row width once a full buffer consumes at least a third of the operator
limit. The estimate never replaces admission for the incoming payload or
overlapping old and new buffers. TopN remains capped by its cutoff.

For encoded keys, an elastic final merge of up to eight known runs may
stream directly to output. The decision reserves reader descriptors and
workspace with head and output headroom before skipping a pass. Reservations
survive into replay. Between completed waves the same check covers flushed
outputs and untouched inputs together. This optional shortcut also caps
workspace at the projected grant less other live query charges, so it cannot
use the full query limit to bypass competing demand. Ordinals order ties across
the boundary. A partial level counts once when it reaches direct replay.
Missing bounds or a capacity refusal keep the normal
compaction path. Partial final groups can use their exact width under the
same checks, avoiding an extra level for a seven-run remainder. Expression
keys and the fixed path retain their existing merge strategy.

Generic aggregate (including partial states), DISTINCT and external-order
merges now share the same adaptive buffer admission. Their parallel compaction
scheduler admits the complete workspace before dispatch, keeps descriptor
custody on the admitting thread, and gives workers shared parent I/O accounts
alongside separately prepaid record/staging child accounts. Serial/output merges
own their workspace until all streams are destroyed. Fixed execution keeps its
existing allocation and descriptor paths; iterator-based discovery adds no
intermediate run-reference vector. Initial spill writers retain their admission
on the underlying file through flush/drop. Both fixed and elastic spill writers
use key interning; elastic dictionary builders opportunistically pre-admit
their growth on the spill metadata account (falling back cleanly to inline key
encoding without failing writes or triggering cache eviction when budget is
tight) and shrink their retained lease to the frozen `Arc<SpillKeyDict>`
representation whose custody stays charged until the last run, reader, or
`SpillBindingRecord` drops. A lazily cached shared I/O account avoids growing the account registry
on each run/retry. Join readers/writers protect buffer and decoded/staging
headroom with phase guards, and Cartesian replay uses the generic admitted reader
workspace. Complete allocator coverage and wider contention/fault matrices remain
required before full qualification.
These guards protect a declared minimum;
they do not bound arbitrary row/key sizes or guarantee completion on their own.
Operator soft-target sampling now returns unused grants at its existing bounded
safe-point cadence. Active allocations and scoped phase floors remain protected;
fixed targets keep their default no-op reclaim behavior.

Remaining V1 acceptance work: qualify phase-local progress floors and parallel
lane floors; qualify automatic Tokio prepared execution; phase/idle reclamation and full
diagnostics; qualify all blocking-operator progress paths under contention; audit allocations outside
the query ledger; and complete baseline/candidate performance qualification.
V2 clean-cache cooperation is in development: `attach_elastic_cache` connects a
persistent segment cache to the explicit domain at a host-controlled quiescent
pin boundary. Attachment refuses outstanding pins without mutation and discards
unpinned clean entries, without changing durable data or formats. Concurrent
insertions recheck attachment under cache admission before publishing payloads.
Each admitted payload owns its domain lease through final destruction, including
pins retained after cache closure. The configured capacity remains a hard
resident-payload ceiling. Temporary read/decode buffers can grow against available
domain capacity; a page larger than the cache can still be read without becoming
resident. The domain ceiling, process governor and growth pause remain effective.
A bounded weak callback per owner invokes storage CLOCK eviction outside query
and coordinator locks. Pending admissions, mandatory growth and phase entry retry
only against actual returned grants; callbacks cannot report hypothetical capacity.
Eviction preserves pins and the explicit cache floor, scans at most 64 entries
per shard per callback, and batches reclamation/refill headroom to reduce churn.
Stable-identity pages, relational index/row pages, raw segment scans and canonical
block reads reserve their cache-miss buffers before allocation. Insertion moves
the same lease into the cached payload; rejection leaves it with the caller and
uncached returned bytes retain it through their last clone. Canonical block reads
separately admit the immutable input and reconstructed output overlap. A failed
read drops its reservation without publishing a cache entry. These paths retain
their existing integrity verification and cache proof contracts.
Derived point directories, recovery delta pages, graph descriptor views and
ordered property views use the same handoff. Ordered views replace only their
query-owned view-byte allowance with shared-cache custody; key decoding retains
its query allowance. Descriptor views admit physical input, decoded entries and
offsets, and final image overlap before allocation. Entry counts are checked
before push so malformed pages cannot force vector growth beyond that allowance.
Payload admission includes its shared control allocation, including zero-length
payloads. Elastic payloads retain and charge the full incoming vector capacity,
including spare bytes, without shrinking reallocations. Already-admitted reads
increase their lease before adopting any uncovered capacity; refusal preserves
the caller's buffer and lease. Uncached fallback is fallible and keeps the same
capacity custody until final destruction. Public resident/pinned byte snapshots
still describe the useful payload extent. Fixed-mode construction still shrinks
to that extent; the private payload uses a vector (one additional machine word
versus the old boxed slice), which must be included in fixed-mode performance
qualification. Shard hash-table and CLOCK capacity have separate retained grants;
growth admits replacement storage while the old capacity remains charged.
Preflight runs outside cache locks and stale observations refuse before allocation.
Unused capacity remains charged until deallocated; reclamation retires empty
shards outside locks using bounded stack arrays.
Ordinary insertion eviction uses an uninitialized 64-entry stack retirement
buffer on its initial attempt (avoiding heap allocation, control admission, and
extra admission locks even on large caches during steady-state evictions),
retiring a full inline batch outside locks and pre-admitting overflow
retirement vector slots only when one eviction exceeds 64 entries, and never
allocates retirement storage under cache locks.
Cache-miss inserts probe the target shard under a read lock before taking
admission locks for duplicate-key reuse, and non-evicting inserts reuse the
held shard write lock directly. Public resident-byte snapshots
continue to describe payload extent rather than silently changing their meaning.
Full read-buffer transfer accounting, wider refault/race qualification and cache
performance measurements remain required. Benefit-aware scheduling has an opt-in
prototype with phase-scoped sort observations (see section 8); selected exact
external graph state now has a single-shortest-path prototype. The development sequence continues before the final
performance campaign; no default or adoption gate is relaxed.

The additive `ElasticQueryMemoryDiagnostics` report records initial/peak
confirmed grants, capacity/governor growth refusals, actual returned credits,
admission queue duration and owner closure. Retained leases can inspect that
owner after execution ends. Refusal counters exclude explicit query hard caps;
returned credits do not imply freed live allocations or observed RSS reduction.
These counters are partial diagnostics, not the complete acceptance report.

The separate `ElasticMemoryEvents` report records typed allocation refusal
history, hard/capacity/governor/closed counts, phase refusals, donor-discovery
attempts, requested bytes, callback passes, elapsed reclaim work and successful
retries. Each callback records the net grant decrease of its donor generation
over the callback window. A reused slot belongs to a new generation. Concurrent
work on the same donor can affect this delta. Donation can exceed the request
or be consumed before retry. Pool-wide net relief still governs when to stop
searching. The pool pressure epoch counts explicit pause/resume transitions,
excluding repeated samples and independent governor feedback. It is
available through the owner and retained lease; it does not change the existing
snapshot layouts. A recovered refusal stays in history and is never classified
as terminal query failure. Ordinary successful draws add no diagnostic lock.
Complete operator spill attribution remains separate qualification work.

`ElasticMemoryObservation` retains read-only diagnostic metadata without holding
execution permits, queue slots or grants. Its ownership report includes the
remaining protected floor, unused grant and charges retained after owner closure.
Pending request cancellation closes its report and records elapsed queue time;
slot reuse cannot overwrite the old observation. Hosts release observations after
their final sample. The query-local ownership fields share a lock, while the
advisory target can change independently; this is not a global atomic snapshot.

The additive synchronous `query_elastic_observed` entry point accepts a one-shot
`ElasticQueryObservation`. It preserves the existing result/error and options
contracts, records preparation/queue/execution phases, and classifies terminal
success, cancellation/deadline, admission, typed resource-budget refusal,
unsupported statement, query failure and unwind. A full original error still
returns to the caller. Observation reuse is refused before executing another
statement. Finished execution can retain charged results; destroying those
results updates the observed ownership without erasing its terminal outcome.
The additive `query_elastic_tokio_observed` entry point uses the same report.
Caller-future destruction records `caller_abandoned` separately from completion.
Dispatched work publishes its actual post-operation outcome only after scheduler
feedback and execution-permit release, even when its receiver has disappeared.
Worker unwind remains classified as panic when the scheduler returns its existing
operation error. A completion observer cannot replace the returned result if it
panics. Queued destruction settles the observation without claiming execution.
The existing unobserved APIs allocate no observation state or boxed callback.
On completed execution, observations retain the existing memory profile's planned
blocking kinds, actual per-operator reports and pipeline ledger report. Vectors
and strings move into a shared report without cloning; repeated snapshots clone
only the Arc. This adds one shared metadata allocation only for observed calls.
The reports expose logical spill bytes/runs, replay rows, repartitions and tracked
memory, not measured physical IO or merge passes. Missing profiles remain None;
failed execution does not synthesize zero usage. Completed reports can coexist
with a later post-operation cancellation outcome. Host-owned diagnostic history
retains this plan-bounded metadata independently of result grants. Partial execution lacks a completed profile, but a separate final spill summary
is recorded when the last shared tracker/merge child settles, including unwind.
It reports settled tracker count, logical writer-accepted bytes and cumulative
created runs. A failed flush can leave accepted bytes that never reached storage;
these counters are not physical-write or successful-run counts. Counters saturate
and do not infer terminal causes. The optional defaulted controller callback runs
outside allocation locks, once per shared tracker, with panic isolation. No
per-row callback or new per-tracker Arc allocation is introduced; optional summary
metadata lives inside the existing shared admission allocation. Bounded static
operator attribution retains partial summaries after failure; it does not identify
which operator caused the query's terminal error.
Focused ownership, queue and completion regressions cover these boundaries;
full contention and fault qualification remains required.

Native hosts can activate the unified V2 domain (`ElasticV2Config`) in one call
through `HawDBEmbedded::open_with_elastic_v2`,
`HawDBTokioEmbedded::open_owned_with_elastic_v2`,
`HawDBTokioEmbedded::open_borrowed_with_elastic_v2`, or `enable_elastic_v2`.
`ElasticV2Config::new(pool_bytes, initial_bytes, hard_bytes)` requires explicit
host byte ceilings (no installed-RAM sampling) and enables benefit-aware
scheduling (1 s freshness, 5 s aging, max weight 4), external shortest-path
graph state, and clean segment cache cooperation by default. Default cache
floors are clamped strictly below `pool_bytes` (`min(4 KiB, max(1, pool_bytes / 4))`,
disabled for 1-byte pools and in-memory databases) so cache residency cannot
starve queries; explicit `with_cache_cooperation` rejects `floor_bytes >= pool_bytes`.
Because attached persistent segment cache cooperation permanently reserves one
pool owner slot, activation rejects `max_owners < 2` before attaching the cache
or installing the domain when persistent cache cooperation would attach, while
preserving single-owner operation without cache cooperation (`without_cache_cooperation()`,
in-memory databases, or zero-capacity caches).
When active, standard `HawDBEmbedded::query_request_admitted` and
`HawDBTokioEmbedded::query_request` entry points transparently route eligible
read queries through the V2 domain and fall through on the already-prepared plan
to fixed admission for mutations, DDL, unsupported plans, or callers supplying
their own memory reservation or resource controllers. `disable_elastic_v2`
performs a non-blocking live rollback through a shared atomic slot (serializing
the enabled flag with domain updates under the slot write guard, and following
the replacement handle's distinct slot if `with_embedded_mut` replaces the
underlying handle so any retained outgoing handle stays isolated), routing new
queries back to fixed admission while letting in-flight reads and retained
results settle under their original grants. Persistent segment cache attachment
remains one-shot per `Database` lifetime; re-enabling on the same persistent
instance requires `without_cache_cooperation()`. Fixed admission remains the
default until full V2 performance, contention, fault, and cache qualification
completes.

Ending a phase lowers demand to the remaining protected floor even when its
allocations are still live. Those leases retain their grants until destruction;
the later release returns credit to the remaining floor instead of preserving
stale demand from an ended phase. Targets may be below live usage; grants may not.

The host explicitly owns this query-only domain and supplies pressure pauses;
it is not an automatic process-RSS controller. `used_bytes` in a pool query
snapshot counts leases issued to ledger credit caches as well as direct leases;
use the query-ledger snapshot for actual tracked query allocations. A retained
ledger may hold less than one quantum of unused credit until its next shrink or
final drop. Active/queued/result-retaining control entries are bounded by
`max_owners` but are outside the pool's payload limit. Host-retained observations
may outlive those entries and their reuse; each retains a fixed-size query record
and a shared pool reference. Hosts must bound their retained observation history
separately. Do not describe the payload limit as an all-allocation ceiling.

Example (experimental, byte values are explicit host choices, not defaults):

```rust
use hawdb::{Database, RuntimeTaskContext};
use hawdb::experimental::{ElasticMemoryPolicy, ElasticMemoryPool};
use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;

let nz = |bytes| NonZeroU64::new(bytes).unwrap();
let pool = ElasticMemoryPool::new(
    nz(64 << 20), nz(64 << 10), NonZeroUsize::new(8).unwrap(),
)?;
let policy = ElasticMemoryPolicy::new(nz(256 << 10), nz(1 << 20), nz(32 << 20))?;
let base = RuntimeTaskContext::with_timeout(Duration::from_secs(10));
let owner = pool.request(policy)?.admit_waiting(&base, Duration::from_secs(1))?;
let task = owner.bind_task_context(base)?;
let mut db = Database::new();
let output = db.query_with_context("UNWIND [3, 1, 2] AS n RETURN n ORDER BY n", &task)?;
drop(output);
drop(owner);
```

For browsers use nonblocking `try_admit`; synchronous waiting is native-only.
Keep the owner alive through execution. Caller-retained allocation leases remain
charged after it closes. A context cannot grow new allocations after closure.

Compatibility assessment for this slice: no persisted formats, C layouts,
existing configuration/report fields, exported error variants/codes or binding
signatures change. The existing memory-target trait carries a defaulted optional query binding
and no-op safe-point reclaim hook, without enlarging the task context; the memory-controller trait has a defaulted
optional ceiling, close-signal and scoped phase methods. The additive
`RuntimeMemoryPhase` trait separates capacity protection from live leases. The memory-permit trait has a
defaulted optional in-place growth method; unsupported backends retain the
reserve-and-merge path.
Python, Node, Bun, Go, Swift, MoonBit, FFI and compression-zstd retain fixed
behavior unless a later binding explicitly adds the experimental API. This is a
source-level assessment, not a claim that all binding/platform matrices ran.
Existing ledger unwind/reference-model tests remain intact.

Verification owners are in [the test family](../test-index/elastic-query-memory.md).
Local diagnostic results and replay are in the [measurement receipt](../benchmarks/elastic-query-memory/README.md).
The manual executor `spill_resource_probe` now accepts `--elastic` and the
`in-memory` scenario. Fixed versus elastic runs of that candidate measure
prototype overhead; they do not replace old-revision/default-mode comparisons or
the full matrix in section 9. No new default or dedicated CI benchmark lane is
introduced.

## 1. Objective and scope

Allow a query to use idle capacity without letting one large graph query exhaust
the embedded host. A normal query that fits in memory must retain its throughput
and latency. Under contention, preserve bounded memory, useful progress and
small-query responsiveness rather than maximizing one query's allocation.

This proposal covers the HawDB library kernel: runtime admission, executor
accounting, cooperative operators and, in V2, participating storage caches.
The host supplies resource policy through typed Rust APIs. No environment
variables, subprocesses or application route-specific execution paths are added.
It does not change persistent formats, query results, durability or approximate
search quality. It cannot promise an exact process RSS ceiling or completion of
every query in bounded memory.

## 2. Existing foundation and gaps

Source anchors, to be rechecked at implementation time:

| Component | Current contract | Required extension |
| --- | --- | --- |
| `crates/executor/src/memory.rs` | Ordinary execution uses configured query bytes; runtime-admitted execution uses its reservation; result limits are separately constrained | Explicit opt-in elastic policy, without reinterpreting existing hard limits |
| `crates/executor/src/memory_ledger.rs` | Shared hierarchical live-byte accounting, immutable root limit, owned charges and per-class snapshots | Safely change admitted capacity while retaining exact ownership |
| `crates/qos/src/runtime/working_memory.rs` and `working_memory/incremental.rs` | Runtime allocation controllers, retained leases and incremental maintenance accounting | Reuse ownership patterns; maintenance growth is not already elastic query admission |
| `crates/qos/src/runtime/memory_target.rs` | Pressure-dependent cooperative targets with recovery hysteresis | Connect pressure targets to grant/reclaim decisions |
| [Adaptive execution memory](ADAPTIVE_EXECUTION_MEMORY_SPEC.md) | Sort, aggregate, distinct and hash join cooperate at safe points; TopN has distinct behavior | Capability-specific reclamation and progress contracts |
| [Owned results](../OWNED_RESULT_MEMORY_ACCOUNTING.md) | Caller-retained allocations remain charged | Preserve ownership after execution ends |

Live resident allocations count against memory. Cumulative scan visits do not.
Work limits, output cardinality limits and spill quotas remain separate controls.
Existing pressure targets can reduce work areas; that alone does not implement
cross-query lending or confirmed reclamation.

## 3. Research basis and limits

1. [Saving Private Hash Join, VLDB 2025, section 6](https://www.vldb.org/pvldb/vol18/p2748-kuiper.pdf):
   a shared temporary memory manager assigns memory across active operators and
   connections, considering minimum assignments and spill cost. V1 borrows the
   coordination model; V2 considers cost-aware allocation. Its join model does
   not establish fairness or bounded graph traversal for HawDB.
2. [Robust External Hash Aggregation in the Solid State Age](https://ir.cwi.nl/pub/34106/34106.pdf):
   unified temporary/persistent memory management and spillable page layouts
   support graceful larger-than-memory execution. This motivates reclaimable
   representations, not a requirement to replace HawDB storage in V1.
3. [Cooperative Memory Management for Table and Temporary Data, SiMoD 2023](https://www.db-thueringen.de/servlets/MCRFileNodeServlet/dbt_derivate_00064480/979-8-4007-0783-4_2023_2.pdf):
   flexible cache/workspace allocation motivates V2 cache cooperation. Initial
   prototype evidence is not a HawDB performance guarantee.

## 4. Accounting model and invariants

One explicitly shared coordinator covers participating database handles in a
host. Separate coordinators have separate limits: they MUST NOT each assume
ownership of the same process allowance. Nonparticipating host memory is covered
only by host policy/pressure observations, not by the query ledger.

Definitions:

- `B`: configured hard ceiling of the managed domain.
- `N`: granted capacity for non-query owners in that domain, including retained
  results after query execution ends; V1 does not evict storage caches.
- `Gq`: capacity granted to query q, including unused local credits.
- `Uq`: actual live tracked allocations owned by q, including staging/metadata.
- `Fq`: admitted minimum capacity for the current execution phase to progress.
- `Tq`: desired work-area target; a scheduling preference, not permission.
- `Hq`: explicit query hard ceiling; elastic mode never exceeds it.

The coordinator MUST maintain `N + sum(Gq) <= B` and `Uq <= Gq <= Hq`.
An active phase MUST fit its progress floor within its grant. A target can be
below current usage while reclaim is pending; a grant cannot. Child/operator
charges partition their parent's capacity and are not charged twice globally.
Grant slack is unavailable to other queries until explicitly returned.

In elastic Sort and TopN, occupied and spare slots are charged with their
container backing. Growth admits the full replacement before the old backing
can be retired. Payload transfer releases row keys and binding payloads while
the backing remains charged until the consuming iterator is destroyed.
When resident growth cannot be admitted, the operator can spill its current
run before retrying the incoming row. This can move the spill point earlier
near the blocking limit. The fixed-mode retention model is preserved.

OS pressure checks constrain growth in addition to these equations. A fresh
sample is not a substitute for reservations. Reuse the existing process-memory
accounting to avoid adding observed RSS and already-observed reservations twice.
Unknown/stale samples preserve existing fail-closed admission rules.

The budget is capacity accounting, not preallocation of physical RAM. Do not
reserve a fixed fraction of machine memory per query. Progress floors consume
capacity only while admitted; allocate backing buffers on demand. Floor sizing
must include input/output overlap, spill buffers, descriptors and metadata, and
retain existing tiny-budget fallbacks where they work.

## 5. Configuration and compatibility

Introduce an opt-in typed policy through a builder/new method on the `hawdb`
facade, with private implementation fields. Conceptual parameters are:

| Parameter | Meaning |
| --- | --- |
| Managed memory ceiling | Explicit bytes; optional percentage of an explicit host-provided allowance |
| Query initial target | Initial desired grant, clamped by available capacity and progress requirements |
| Query hard ceiling | Maximum permitted elastic grant |
| Operator target and hard ceiling | Separate scheduling preference and safety limit |
| Growth quantum bound | Maximum cached credit increment, including an absolute cap |
| Reclaim deadline / queue deadline | Bounded waits, further bounded by the query deadline |
| Recovery headroom percent | Hysteresis within the managed domain, not additional physical preallocation |

Percentages use 0..100 with field-specific validation; a capacity percentage
must be positive. Resolve against an explicit allowance, never silently against
total installed RAM. Keep byte caps for deterministic hosts/tests. Decreasing a
ceiling below live grants enters draining: stop new growth and reclaim; do not
report the smaller ceiling as already enforced. Invalid combinations are refused.

Existing fixed mode remains the default and retains all current effective-limit
rules. Existing `query_memory_bytes` and `blocking_operator_bytes` MUST NOT silently
become soft targets. Elastic callers explicitly select their new target and hard
ceiling; result and graph work limits remain independent. An operator hard cap
cannot accidentally prevent growth promised by the new policy: distinguish the
two at construction and include integration tests through the public facade.

Do not add required fields to existing public struct literals or enum variants
without a compatibility review. Preserve C layouts/symbols and error envelopes.
Every implementation PR assesses Rust plus FFI, Python, Node, Bun, Go, Swift,
MoonBit and compression-zstd. Bindings that do not expose the opt-in policy keep
fixed behavior. New reports should use a separate versioned type/accessor rather
than breaking existing report constructors. No persisted migration is needed.

## 6. V1: elastic grants with simple fair scheduling

### Admission and growth

1. Determine phase-local minimum needs from physical operators. Reserve the
   combined simultaneous pipeline floor atomically, not one operator at a time.
   If it cannot fit, queue without execution capacity or return a typed refusal.
2. Register the query and admit an initial grant bounded by `Hq`, domain capacity
   and current pressure. Prefer a smaller viable grant to unnecessary queuing.
3. Charge allocations against the existing query ledger before allocating.
   Within a grant, do not contact the global coordinator for each row.
4. On grant exhaustion, request a bounded credit increment. If free capacity
   exists and no older eligible waiter is bypassed, atomically extend the global
   reservation before publishing the larger local limit. Failure leaves both
   limits unchanged. Local unused credit stays globally reserved.
5. With competing requests, distribute discretionary capacity by equal-query
   max-min fairness above admitted floors, capped by measured demand and `Hq`.
   Many operators or threads do not give one query more weight. Release unused
   credits at phase completion, idle/backpressure boundaries and reclaim requests.

V1 uses equal weights, an age-ordered bounded admission queue and no learned cost
model. Large floor requests cannot block all smaller viable requests indefinitely:
permit bounded bypass, then reserve returned credits for the oldest feasible
floor. Requests whose floor exceeds policy are refused, not queued forever.
Retained unrevocable data can still prevent admission until released or deadline.

### Reclamation protocol

States are `Queued -> Running -> ReclaimRequested -> Running`, with terminal
`Completed`, `Cancelled` and `Failed`. Execution completion can leave a separate
`RetainedOnly` memory owner; it must not retain a runnable task slot.

- Reclaim unused credits first. Then ask capable operators to lower their targets.
- Requests carry an owner identity and monotonic generation; stale callbacks
  cannot release a newer owner's grant or overwrite a newer pressure decision.
- Reclaim runs outside coordinator/ledger locks at mutation-safe boundaries.
  Never allocate or perform I/O while holding those global locks.
- Operators use already-admitted progress buffers to spill, then acknowledge
  released capacity. Publish a smaller grant only after usage fits it. Returning
  credits and making them available globally must be one ownership transition.
- A pending request is not free capacity. Bound spill tasks and I/O waves; never
  launch a reclaim storm proportional to every query's operator count.
- A running query MUST NOT wait indefinitely for more credit while holding the
  resources needed by its donors. Try growth, release slack, local spill or a
  smaller batch/fan-in; if no bounded progress path exists, return refusal.
- Cancellation wakes queued requests and cancels reclaim work. Join dispatched
  children before releasing their capacity; result buffers remain charged until
  their final owner drops. Cleanup is idempotent under error and cancellation.

Keep current safe-point sampling and recovery hysteresis as the starting point.
Add no per-row global mutex, allocation, clock call or RSS probe. Cached policy
epochs and batched credit changes are required. A safe-point count is not a
wall-clock reclaim bound: long loops and blocked I/O need cancellation/deadline
checks and separately measured response latency.

At an elastic sort input handoff, sample the projected fair share once per
resident run. Under competing demand, subtract other live query charges and
estimate the producer's next input and projection from two average resident
rows. A non-empty run can spill before returning control to the producer.
This estimate neither reserves bytes nor guarantees progress for wider rows.
A full TopN heap preserves its cutoff. On a retryable shared-memory refusal
during row transfer, the original key lease stays live. Sort and TopN may
spill the resident state and retry that transfer once. Empty state, hard
refusals, cancellation and spill failures propagate without another retry.

One- or two-row pressure flushes can consume the remaining grant through
run metadata alone. With at least eight live runs, encoded sort and partial
TopN inspect at most the last 64 slots and combine at most four runs from
the smallest eligible power-of-two byte class per handoff. The output keeps
original ordinals. Only a successful flush retires inputs. An unavailable
workspace defers this optional work before opening readers. Once started,
a failed merge fails the query. The extra write consumes the existing
cumulative spill quotas, so this does not guarantee completion at every limit.

### Operator capability boundary

| State | V1 behavior | V2 candidate |
| --- | --- | --- |
| Sort / spillable aggregate / distinct / hash join | Grow grant; cooperative spill without replaying emitted rows | Cost-aware grant assignment and improved spill layout |
| TopN | Preserve cutoff and existing hard-cap behavior; no forced soft-target reset | Only adopt reclaim if bounded-work and ordering equivalence are proven |
| Scan and pipeline batches | Bounded batches; phase/idle credit return | Coordinate prefetch with cache pressure |
| Graph frontier / visited / path state | Borrow within hard cap; refuse if no existing safe spill path | Exact spillable frontier/visited structures for selected traversal shapes |
| Caller-owned results / pinned pages | Nonrevocable until released; producer backpressure | Same ownership rule |

General variable-length path enumeration can have combinatorial output. Neither
version promises arbitrary completion, drops visited state, reduces search quality,
or silently changes path uniqueness, ordering, duplicate or snapshot semantics.

## 7. Errors, recovery and observability

| Condition | Required outcome |
| --- | --- |
| Target reached, capacity available | Grant growth; no query failure or unnecessary spill |
| Explicit hard cap reached | Typed configured-limit refusal after allowed bounded alternatives |
| Global pressure / unavailable capacity | Queue before execution or bounded reclaim; preserve causal refusal |
| Spill disk full, quota or corruption | Propagate original cause; cancel dependents and clean owned temporary files |
| Stale host sample | Deny new growth/admission under existing policy; retain valid existing ownership |
| Reclaim timeout | Do not manufacture a release; stop growth and refuse the waiting work as necessary |
| Cancellation / task panic | Release only after owners and children settle; retain diagnostic evidence |

Opt-in shortest-path searches report an operator memory refusal with the
requested, live and configured bytes when their blocking cap is reached.
Existing fixed-mode shortest-path errors retain their category and message.

Current SQLSTATE coverage in `crates/core/src/error.rs` is partial. Preserve
existing `53100` disk-full/quota mapping. Proposed new mappings distinguish
`53400` explicit configuration limits from `53200` memory exhaustion and `53000`
other insufficient resources; typed pressure/admission/deadline reasons remain
available. Mapping changes require their own binding/compatibility qualification;
do not claim these query mappings already exist or remap cancellation to OOM.
An allocation abort cannot be converted reliably into a recoverable SQL error:
preflight and fallible allocation paths remain essential.

No transparent statement restart. Streaming consumers may already hold rows;
they must receive terminal failure, never successful truncated output. Mutation
failure retains the existing transaction/publication outcome contract; retry
safety is not inferred from SQLSTATE. Spill cleanup failures remain observable
and preserve ownership rather than deleting unrelated paths.

Expose per-query initial/current/peak grants, live/peak charged bytes, unused
credit, floors, targets, hard ceilings, growth refusals, queue/reclaim duration,
spill bytes/passes, donor releases, retained bytes and terminal cause. Aggregate
domain usage and pressure epochs separately. Collect counters without per-row
global coordination; sampled diagnostics must not drive correctness.

## 8. V2: cache cooperation and benefit-aware allocation

V2 development follows the V1 correctness foundation. Performance qualification
runs after the development sequence, including separate V1 and V2 comparisons.
Each subfeature remains independently opt-in and independently qualified:

1. Register eligible clean cache capacity with the same domain. Evict through
   storage-owned interfaces; pinned/dirty/WAL/checkpoint state is not blindly
   reclaimable. Coordinate existing controllers to prevent double reservations.
   Establish cache floors and hysteresis to avoid read/spill/refault oscillation.
2. Use measured spill bytes avoided per extra byte, remaining build size and
   execution phase to prioritize discretionary grants. Retain V1 fairness floors,
   aging and hard caps. Sample at phase boundaries; bound optimizer iterations.
   Fall back to V1 when observations are stale or benefits unproven.
3. Add exact external graph state only for explicitly supported traversal plans.
   Partitioned visited sets/frontier storage must preserve exact membership,
   path semantics and pinned snapshots. Approximate membership cannot discard
   valid results. Unsupported shapes keep V1 refusal behavior.

A unified cache/workspace pool is not a requirement to rewrite persistent page
formats. Any future incompatible format change requires a separate migration
design and authorization. Automatic total-machine memory sizing is out of scope.

The current V2-B prototype exposes an independent `ElasticBenefitPolicy` opt-in.
Phase observations are epoch-scoped and expire; old guards cannot remove newer
observations. Weighted max-min allocation retains protected floors, limits weights
to four, and ages active query owners toward the maximum weight. Cache owners
retain weight one. When no useful fresh observation remains, allocation falls
back to age-based fairness. Live leases are never revoked by changing a
target or policy.

A useful estimate can raise demand temporarily. Its extra demand disappears
on replacement, guard drop, explicit demand reset, or policy disablement.
The next allocation decision after expiry ignores the estimate. Draws made
during the observation keep their own demand. The query report counts accepted
observations and immediate target increases separately. Neither count measures
bytes granted or spill passes saved.

At an eligible merge boundary V2-B projects the owner's maximum demand through
the same weighted max-min distribution used for real draws. This distinguishes
free bytes from bytes available after satisfying competing demands. Existing
grants remain usable. Free credits after protecting waiters and the host limit bound
any projected growth. This read-only pass publishes no targets or spare capacity,
wakes no waiters and records no demand. Actual draws still require admission.

Encoded sort compaction supplies an advisory observation only for power-of-two
run counts with known head bounds. It uses actual flushed input bytes and a
conservative workspace bound to estimate one avoided read/write pass when a
wider fan-in reduces passes relative to the currently affordable fan-in. The
observation lasts for that compaction level. Both estimates use the ordinary
fan-in for later levels. Direct output stops the estimate as soon as at most
eight runs fit the blocking budget with their heads, minimum buffers and two
output records. Unknown bounds suppress the hint. Actual replay still checks
live credit and descriptors. An estimated saving is not measured speedup, and
does not authorize allocation. Unsupported shapes retain V1. End-to-end fairness,
skew, stale-estimate and performance qualification remain pending.

The V2-C prototype becomes eligible with `set_external_graph_spill`.
For supported bound-endpoint single `shortestPath` plans with spill configured,
the snapshot node count guides a one-time choice before discovery. A known
nonzero count rounded up to a power of two (minimum eight slots) sizes the
visited index, entries and one parent per vertex on each side. Allow three
times that estimate for growth and overlapping buffers. Choose
`ShortestPathResidentState` only if this fits in half the smaller of remaining
account capacity and unused working target. This leaves room for adjacency
and output. Unknown counts and arithmetic overflow favor external discovery.
The estimate grants no credit. Actual allocations still require admission,
and a later refusal never restarts discovery or publishes a partial path.

When selected, the external bidirectional BFS uses an exact insert-only visited index and external entry/parent arrays. Fixed
256-record tails and 32 merge levels bound their resident state. Immutable sorted
visited runs use binary search; ordered array runs preserve discovery indexes.
Each full array tail creates one file. Its occupied lower levels hold
contiguous ranges, so one writer copies them oldest first with one reader
at a time and appends the resident tail. This avoids intermediate files on
a multi-level merge. The visited index still needs sorted pairwise merges.
Both structures retain every published input until the whole replacement
has flushed and passed its cancellation checkpoint. This can increase live
temporary usage during an index merge. Existing spill limits still apply.

Frontiers remain ranges over those indexes. The algorithm's first meeting,
adjacency order, relationship exclusions and path enumeration are unchanged.
All-shortest-path plans, expression-only contexts without spill configuration,
browser WASM and sequential-only spill backends retain the prior memory path.

Random access is an optional, default-unsupported spill backend capability.
Elastic participation additionally requires the backend to report its reader's
heap footprint. Run paths and shared lifetime controls retain query-root leases
after writer buffers are released; random readers retain both the run and their
own admitted heap until close. Prepaid merge children share the original root's
metadata account. Merge phases protect output metadata headroom before reserving
their workspaces. Diagnostic filename components are capped at 64 characters.
Elastic DISTINCT compacts equal-sized run levels incrementally, bounding live
run inventory without repeatedly rewriting one growing run.

Before allocating either external BFS side, a phase guard protects both fixed
discovery buffers. Subsequent file metadata, reader heaps and path enumeration
still require admission; this startup floor is not a completion guarantee.
Native reads retain `FileOpenContext` descriptor custody. Every run and write
uses existing operator/shared disk, free-space and run-count limits; changing
the policy does not raise those limits. These are disposable query files, not a
new persistent database format. Failures abort the query and ordinary run
custody cleans up. The `ShortestPathExternalState` report exposes actual spill
bytes/runs and discovery-state peak; its raw records are not binding-row spills.
Focused fault-injection cases cover external visited and parent-state
write/flush StorageFull, reader open/read/seek failures, and preserved input state
on refusal. A blocked flush retains its descriptor and spill charge until
the backend returns. A cancellation checkpoint then guards publication of
the flushed graph run. Failed file deletion retains run/byte quota and exposes
its cleanup failure counter while the orphan remains. These tests do not model
actual full volumes or power loss. The public 512-way graph fixture also pins an elastic
snapshot before a shorter path is committed: the old read keeps its original
path while a new read observes the direct edge. A separate public slow-consumer
case retains two completed results, refuses new owners without revoking them,
then verifies pressure-paused admission and recovery after one result is dropped.
Broader snapshot, contention, platform and performance qualification is still
required before adoption. In particular, cumulative run limits can refuse
large traversals, and path materialization remains memory bounded.

## 9. Performance contract and qualification

Performance is a release gate, not an assumed consequence of less spilling.
Use identical compiler, repository-wide release profile, fixtures, snapshots,
query results and concurrency. Compare fixed-mode baseline, candidate fixed mode,
candidate V1 and each V2 subfeature. Also compare against a manually tuned fixed
budget equal to the elastic query's available capacity, avoiding a straw baseline.

Proposed acceptance thresholds (not measurements):

- Fixed mode and uncongested in-memory workloads: throughput regression <= 3%,
  CPU/query regression <= 3%, p95/p99 latency regression <= 5%.
- Contended mixed workload: small-query p99 regression <= 5% and aggregate
  throughput regression <= 5% against the safe fixed baseline at the same global
  limit. Large queries must make progress or reach a bounded explicit refusal.
- Growth with idle capacity must avoid a refusal caused solely by the initial
  target. Reclaim must never violate the grant invariant or silently reduce
  result quality. Deadline/cancellation correctness has zero tolerance.
- Larger-than-memory scenarios must report latency, CPU and spill amplification
  together. Completion where baseline refuses is reported separately from speedup.
  Any reproducible threshold failure blocks default enablement; an explicit
  reviewed scope restriction is required, not a global average hiding regressions.

Thresholds apply per representative workload cell. Use fresh processes and at
least ten alternating baseline/candidate runs after warm-up; latency samples
must be sufficient for p99 and confidence intervals. If confidence intervals
cross a gate, gather more evidence rather than declaring success. Record raw
distributions, exact revisions/commands, hardware/OS, cache state and first-build
cost. Ledger bytes, allocator live bytes and RSS are distinct measurements.

Required matrix:

| Axis | Cases |
| --- | --- |
| Capacity | In-memory, near ceiling, larger-than-memory, tiny valid budget |
| Concurrency | One query; 4 and 16 queries; one large plus short interactive queries |
| Operators | Scan, sort, TopN, distinct, aggregation, multi-join, graph traversal |
| Data | Narrow/wide/nested rows, skew, high-degree vertices, cycles, deep paths |
| Pressure | Stable, burst, oscillation, stale sample, pinned results, slow consumer |
| Storage | Warm/cold cache, slow spill, disk full, spill quota, cleanup failure |

Record throughput, p50/p95/p99, CPU, coordinator contention, grant slack, peak
heap/RSS/ledger, queue/reclaim latency, physical and logical I/O, and spill passes.
Reclaim benchmarks report requested and actually returned bytes over time.
Run heavy cells sequentially on an isolated machine. Do not add large fixtures
to routine tests. Extend the existing manual `spill_resource_probe` only after
the implementation supplies real elastic execution; its current governed mode
is not evidence for this proposal. No performance improvement is claimed here.

## 10. Delivery sequence and acceptance

| Stage | Scope and tradeoff | Exit evidence |
| --- | --- | --- |
| V1-A | Private coordinator/ownership protocol, existing facade unchanged; simple fairness before optimization | Deterministic state-machine tests for concurrent growth/reclaim/cancel, stale generations, credit conservation and bounded queues |
| V1-B | Opt-in typed facade and query ledger integration; existing fixed behavior preserved | Public-path tests showing growth beyond initial target but never hard cap, result ownership and all binding compatibility assessments |
| V1-C | Cooperative operator wiring and diagnostics; unsupported graph states still bounded | Same-snapshot differential results, spill fault injection, tiny-budget and slow-consumer coverage |
| V1-D | Qualification and explicit adoption decision | Complete performance matrix, regression gates, reproducible evidence and rollback exercise |
| V2-A | Cache cooperation without persistent-format changes | Pin/evict races, cache/refault amplification and mixed read/query measurements |
| V2-B | Bounded cost-aware scheduling with V1 fallback | Fairness, stale estimates, skew and per-cell improvement over V1 |
| V2-C | Selected exact external graph state | Cycle/path/duplicate/order/snapshot equivalence and large-graph memory/I/O evidence |

Each stage enters only after its prerequisite passes. Implement sequentially in
one PR or separate PRs directly against `main`; do not stack feature-branch bases.
Update the owning family files in `docs/test-index/` when tests or execution lanes
are introduced. Small deterministic regressions belong in existing appropriate
CI owners; heavy performance campaigns stay explicit/manual and isolated.

Model-check or exhaustively explore the small grant/reclaim state machine before
public integration, especially shrink/charge races and cancellation after global
grant but before local publication. Include integer overflow and allocation-failure
paths. Property tests must assert independent conservation equations rather than
only reproducing the implementation's counters.

On rollback the host withdraws pending elastic requests and routes new work
through the fixed API. Pausing growth would also restrict already admitted
queries, so the old pool remains available to them. Existing elastic queries
drain under their original grants; never shrink live grants to fixed defaults.
Retained results remain accounted after drain. No data migration or query replay
is needed. Default enablement requires explicit review of the measured gates;
V2 adoption cannot be inferred from V1 acceptance.

## 11. Binding compatibility assessment

Source assessment for the implementation based on `f834b84a829bd2668152b46b62c7ce6383bc0dfb`:
the new entry points are in `hawdb::experimental`; no existing `DatabaseConfig`,
`QueryOutput`, binding signature, C symbol/layout or error-code definition is
changed. No binding currently calls the elastic entry points. This does not
qualify execution behavior: shared sort, spill, traversal and ledger changes also
run through ordinary queries and require the existing binding regression lanes.

| Consumer | Source boundary checked | Compatibility implication |
| --- | --- | --- |
| C ABI | `bindings/ffi/include/hawdb_ffi.h`, `bindings/ffi/src/lib.rs`, retained error mapping | Existing symbols, JSON envelopes and retained error codes remain unchanged; ordinary admitted queries still own the entry path. |
| Python | `bindings/python/src/database.rs` | Ordinary admitted, retained and transactional methods keep their signatures and result conversion. |
| Node | `bindings/node/src/lib.rs` | Direct result conversion and C ABI dispatch remain unchanged. |
| Bun | `bindings/bun/src/native.ts` and `index.ts` | Native symbol declarations and TypeScript surface remain unchanged. |
| Go | `bindings/go/hawdb.go` | The purego C ABI bridge and exported structures remain unchanged. |
| Swift | `bindings/swift/Sources/HawDB/Database.swift` | Existing C ABI query dispatch and Swift result surface remain unchanged. |
| MoonBit | `bindings/moonbit/native/src/lib.rs` and public `.mbt` definitions | Ordinary admitted query dispatch, exported structure fields and wire envelope remain unchanged. |
| Compression adapter | `bindings/compression-zstd/src/lib.rs` | The codec registration contract and encoded payload format remain unchanged. |

The added `RuntimeMemoryTarget`, `RuntimeMemoryController`, `RuntimeMemoryPermit`
and `SpillIoBackend` methods have default implementations. Existing custom
implementations need no new methods; sequential-only spill backends do not enter
the external-graph path. `RuntimeTaskContext` gains methods, not fields. The new
process-memory refund behavior is internal and retains conservative backing for
live allocations. Temporary graph spill files are disposable operator state,
not a new database persistence format.

This is source-level evidence only. Record final-revision native binding tests,
WASM checks and any unavailable platforms separately in the PR; do not turn
unchanged declarations into a claim that every binding has been exercised.

### Intermediate compaction diagnostics

Observed elastic execution now counts completed and interrupted intermediate
compaction levels for shared pairwise compaction, expression sort and encoded
sort. Each early four-way handoff merge counts as one pass.
Parallel waves within one level count once. Error, cancellation and unwind
settle entered scopes as interrupted; diagnostic callback panics never replace
the original failure. Fixed execution creates no diagnostic allocation. These
counters exclude final output replay and graph-index maintenance, and do not
represent physical I/O or total query passes. Complete I/O amplification
qualification remains outstanding.

### Bounded partial spill attribution

Each elastic query record keeps eight static operator labels and one overflow
counter bucket. Each bucket separates settled trackers, logical accepted bytes,
created runs, completed levels and interrupted levels. Matching labels aggregate
across plan nodes. After capacity is reached, previously retained labels still
update their own bucket; unseen labels and legacy unlabelled callbacks update
overflow. Aggregate counters and attribution update under one lock and saturate.
The fixed array is control metadata outside the payload budget, retained by any
host-owned observation; hosts must bound their observation history. No per-row
callback, unbounded map, dynamic label string or extra allocation is introduced.

The shared root tracker supplies its operator label after every merge child
settles, including unwind. Compaction progress can appear before the tracker byte
summary. A concurrent snapshot must not treat an unsettled tracker as zero work.
Attribution proves work performed by a category, not causal blame for an error:
the query terminal outcome remains separate. Existing controller implementations
receive the legacy aggregate callbacks through default forwarding. No binding
ABI, supported report layout, error code, persistent format or default changes.
