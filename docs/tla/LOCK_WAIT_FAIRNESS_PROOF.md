# Conflict-aware lock waiting: ordering and proof boundary

`LockWaitQueue` prevents a new conflicting lock request from overtaking an
older pending request. Compatible requests can still proceed. This closes the
case where a database-X waiter remains blocked while new compatible optimistic
commit holders continuously replace retiring holders.

## Admission relation

Let `H` be the granted locks and `Q` the ordered sequence of pending requests,
with at most one request per transaction. Define `conflict(a,b)` as overlapping
logical targets and incompatible modes. S/S and O/O are compatible; every other
mode pair conflicts on overlapping targets.

For a request `r` by transaction `t`, define:

- `Owners(t,r)`: other transactions with a conflicting granted lock;
- `Older(t,r)`: transactions with conflicting requests before `t` in `Q`;
  if `t` is not yet queued, every existing entry precedes it;
- `Blockers(t,r) = Owners(t,r) ∪ Older(t,r)`.

The manager grants a new lock exactly when this blocker set is empty. If
blocked, it admits one bounded queue entry and checks for a dependency cycle.
Repeated wakeups reuse the same queue position. Already-owned coverage is not
a new grant and can be reused without entering the queue. Normalized escalation
is checked as the actual broader request before queue admission.

All checks, queue changes and granted-lock changes use the same manager mutex.
Thus checking an older waiter and publishing a new grant cannot race. Grant
removes the pending entry and installs ownership within that critical section.
Timeout, budget rejection and deadlock rejection remove pending priority before
unlocking. The manager signals the affected per-transaction condition variables
under that same mutex. This prevents both
stale queue blockers and a second waiter selecting another victim from a cycle
that has already been rejected. Release and statement-lock restoration also
remove any pending entry and wake waiters.

## Holder exception (hawdb#2376)

The relation above is for a requester that holds nothing the older waiters
need. If `t` holds a lock that an older queued request `q` conflicts with, then
`q` waits for `t` directly (`t ∈ Owners(q)`); if `q` only waits for `t`
through other transactions, via granted locks or via older queue entries, it
waits for `t` indirectly. Queueing `t` behind such a `q` closes a cycle
(`t -> q -> t`, or `t -> v -> w -> t` for a third waiter `v` that queued behind
a maintenance exclusive `w` that waits for `t`). So `Older(t,r)` excludes every
`q` that reaches `t` along a path whose final edge is a conflicting granted
lock held by `t`. Earlier hops may include plain FIFO dependencies. The
path may not visit `t` before the final hop. A FIFO edge into a non-holder
cannot justify granting it priority, even when that edge closes a plain cycle. The indexed grant gate and
cycle detector implement the same rule as
`LockWaitQueue::blockers_for_holder`. The reachability is computed
over at most `MAX_INDIRECT_WAITERS` (64) queued entries; with a longer queue
only direct waiters are excepted and the rest queue by the ordinary rule and
are left to deadlock detection, never passed on a guess.

This does not weaken the no-bypass argument for arrivals: only transactions
that `q` (transitively) waits for are excepted, and a transaction that `q` does
not wait for is still blocked by `q`. An indirect predecessor can become a direct
owner. Progress assumes these predecessors eventually release their locks. The TLA+ model
(`HawDBLockWaitFairness`) gives each transaction one request and has no
holder that requests again, so `Older(t)` there is identical and the model and
its mutants are unaffected.

## Safety and progress argument

No-bypass follows by induction on grants. An initial queue is empty. Enqueue
appends a younger request, repeated waiting does not reorder it, and removals
preserve relative order. Before every grant, `Older(t,r)` must be empty.
Consequently a non-holder cannot jump an older conflicting request.
An existing holder may pass only under the exception above. A compatible
grant cannot directly block the queued request.

Conditional progress is narrower than unconditional transaction starvation
freedom. Assume a pending request keeps its target/mode, is not cancelled or
rejected, its existing owners eventually retire, earlier conflicting requests
eventually finish, and continuously enabled admission actions receive service.
The request has finitely many predecessors. New conflicting arrivals cannot
pass it. By induction over that finite prefix, predecessor obligations and
existing conflicting owners disappear; admission becomes continuously enabled
and weak fairness eventually grants it. No fixed wall-clock latency bound is
implied. An abandoned holder or unscheduled thread can still prevent progress.

The condition covers one lock request. A multi-statement transaction can later
request another lock, close a dependency cycle, time out, or fail the existing
snapshot/epoch check. It is not a proof of successful commit or starvation-free
retries for a large transaction under arbitrary concurrent writes. Governed
whole-transaction admission and representative sustained mixed-workload
qualification remain #232 acceptance work.

## Current dependency graph and cycle detection

The coordinator owns a `LockScheduler`. Its lock table and FIFO are the
authority. The index records two sets per queued transaction, conflicting
owners and older conflicting requests, **before** applying the holder exception.
Its reverse map contains a pair while either set contains the dependency.
A nonwaiting owner has no outgoing edges. No transitive result survives a
mutation. For up to 64 waiters, the grant gate traverses reverse edges and
the BFS builds hard and combined reverse masks lazily when it first needs
a FIFO decision. Only hard predecessors seed the bypass traversal. The
notification traversal still starts with both kinds of edge so a change in
queue priority cannot strand a sleeping waiter. Hard-only chains skip
mask construction.

- Enqueue derives the new row from the table and FIFO. A repeated request
  retains its row and position. A newly queued request can complete an
  indirect path that lets an existing holder proceed without a lock release.
- Grant removes the pending row and its incoming FIFO edges, then adds
  conflicts against the new grant. Locks subsumed by escalation were already
  covered by the broader grant. Cancellation removes only the queued request,
  preserving dependencies on locks the transaction still owns.
- Release removes the owner's incoming hard edges. Savepoint restoration
  rebuilds that owner's conflicts from the saved requests. Both operations
  run under the mutex, so no waiter can observe a partial transition.

A FIFO exception can change when a plain path changes. For a changed outgoing
row, any waiter whose FIFO decision changes must reach that row through an
older conflicting request. Wake those reverse-reachable FIFO waiters, including
direct successors. Above the indirect limit only direct notifications are
needed. Crossing the limit rechecks the entire queue. Owner retirement signals
its direct dependents. Signals are hints: every woken waiter rechecks admission
under the same mutex used to register its condition variable and sleep.

The indexed and scan paths share a breadth-first traversal. It visits each
reachable queued vertex once, in sorted blocker order, and reports a cycle
only on an edge back to the requester. The requester is the deterministic
victim. A nonwaiting owner cannot continue a path. Removing the rejected
request before unlocking prevents a stale pending edge. The scan path remains
the differential reference for dependency derivation. This argument covers a
single locked snapshot. It does not bound scheduling latency or claim that a
cycle elsewhere in the queue will be selected by this particular request.

## Resource scope

The queue independently uses the existing lock-metadata defaults: 65,536
entries and 16 MiB of estimated metadata. It checks the prospective count and
estimated bytes before cloning/inserting a new request. A repeated identical
entry does not consume another credit; changing a still-pending request fails.
Removal refunds its exact recorded estimate. Granted locks retain their own
separate admission limits.

The auxiliary index checks the combined hard and FIFO edge budget before
insertion, including the pending row and edges added by a grant. The budget
equals the queue entry limit (65,536 by default). If a blocked row would
overflow it, successful enqueue switches to scans and conservative notifications
until the queue drains. A rejected enqueue leaves the index intact.

In scan mode a queue of at most 64 entries can use two words per waiter
plus one mask for an external requester. Larger queues test direct conflicts
only. The grant gate references only the requester's locks. Cycle detection
groups granted lock references by queued owner and retains a sorted list
of undiscovered candidates plus the root. Once BFS discovers a blocker its
shortest parent is fixed, so only an edge back to the root can still matter
for a discovered vertex. This keeps auxiliary space linear in admitted
requests and grants even when every pair conflicts. Sparse searches can
still revisit undiscovered candidates. Index nodes, temporary storage and
one signal per pending transaction are outside the queue's byte estimate.

These are metadata admission bounds, not process RSS bounds. Allocator capacity,
caller-owned request arrays, transaction state and temporary graph traversal
are outside this queue's byte estimate. The queue does not replace
`RuntimeGovernor` admission or impose a bound on host thread count.

## Machine-checked abstraction

`HawDBLockWaitFairness.tla` models three reusable requesters, two keys, all
nonempty key spans and all three modes. Requesters can repeatedly acquire,
release and rejoin, so the temporal check includes indefinitely recurring new
arrivals rather than only a finite arrival trace. It checks:

- queue uniqueness/capacity, disjoint held/pending ownership and valid modes;
- no conflicting held locks and no conflicting grant past an older waiter;
- `EventualGrant` under weak fairness of grants and owner release.

The model intentionally covers one held request at a time, without upgrades,
partial multi-lock ownership, timeouts or cancellation. The source-level graph
argument and executable cycle tests cover a separate boundary; the temporal
result must not be generalized to all multi-statement Rust transactions.

```sh
bazel test //docs/tla:HawDBLockWaitFairness_check
scripts/check-storage-tla.sh --check-mutants
bash scripts/check-storage-tla.test.sh
```

The final positive model checks 48,810 distinct states (438,523 generated),
depth 16, with an empty queue and completed checks of all three temporal
branches over the full graph. Two registered mutants require `NoBypass` or
`NoConflictingHolders` to fail. A temporary cfg with `FairRelease = FALSE`
must produce a temporal counterexample, demonstrating why an eventual-owner-
release assumption is necessary. `NoCompatiblePassWitness` is a deliberately
false reachability probe recording an actual grant ahead of older compatible
waiters; append it as an invariant to a temporary cfg to exhibit that path.
The evidence verifier requires full-state-space temporal evidence for this
model, including TLC's multi-branch log form, and rejects missing/partial logs.

## Bounded holder and wait graph model

[HawDBLockWaitGraph](HawDBLockWaitGraph.tla) checks a separate finite system.
Each action is atomic at the coordinator mutex. Four transaction IDs share
two keys. A database-exclusive request spans both. Each actor can hold an
initial lock and issue at most one additional request. TLC interleaves
requests, notified retries, cancellation (including timeout), release and
restoration of the original grants after a successful request.

| Initial scenario | Behavior exercised |
| --- | --- |
| Reader | T1 holds X1, T2 holds S2, T3 requests database X, T4 requests S2 and T1 requests X2. A FIFO-only path must never promote T4. |
| ScanReader | Same workload with three edge credits to force scan fallback until drain. |
| Boundary | Same workload with the indirect limit reduced to two, so the third waiter changes the rule. |
| Cycle | T1 and T2 request each other's keys while maintenance can queue. |
| Bridge | T1 holds S1 and T2 holds X2. A new request by T1 for X2 can enable T2 to pass an older X1 waiter without a release. |

The index preserves edges between unchanged actors and updates incident
edges. Admission uses the queue length before appending. Cycle detection
uses the trial queue including the requester. The reverse traversal starts
from hard predecessors. An independent forward traversal derives blockers
from FIFO positions and grants, with a mandatory final ownership conflict.
It compares grant and requester-cycle decisions, including needless denial
of a valid holder exception. Three hops suffice between distinct vertices
and four for a simple cycle. The awake set records outstanding retry rights
and permits conservative signals. A newly eligible waiter cannot remain
asleep.

Under weak fairness of attempts and release, every queued request eventually
gets its requested grant or is explicitly withdrawn by cancellation or
requester deadlock rejection. Neither cancellation nor restoration is assumed
fair. This result is scoped to the five initial scenarios. It does not cover
unbounded transactions, arbitrary lock targets, exact BFS tie breaking,
thread scheduling latency, memory allocation or the Rust implementation
itself. The older recurring-arrivals model and executable tests remain
separate checks.

TLC 1.7.4 generated 4,452 states, found 1,296 distinct states at depth nine
and completed four temporal branches. Eight negative controls cover a
FIFO-only final hop, disabled indirect bypass, indirect bypass past the
limit, ignored grants, missed cycles, missed enqueue wakeups and stale
edges after cancellation or restoration. To check reachability, append
one of `NoScanWitness`, `NoCrossingWitness` or `NoBridgeWitness` as an
invariant to a temporary copy of the positive configuration. All three
deliberately fail. See the [test index](../test-index/api-lock-queue-holder-bypass.md)
for replay commands.

## Executable evidence

The storage tests check ordering, compatible passage, repeated wakeup position,
atomic count/byte rejection and refund, a cycle containing a queue edge, and
removal of stale dependencies. An independent two-bit target/literal-mode oracle
constructs complete dependency matrices for 4,096 generated three-transaction
states and compares transitive-closure cycle answers against the queue BFS.

Live-manager tests cover 32 rejected overtaking attempts followed by actual
service to the older waiter; reuse of already-owned coverage; timeout removal
waking a successor while an unrelated owner remains held; and requester-victim
selection for a cycle containing a queue dependency. Temporarily omitting
pending-request blockers from admission makes the overtaking regression fail
because a new optimistic holder is incorrectly granted.

The additive `begin_admitted_transaction` API now retains one host-admitted
RuntimeGovernor permit over the whole transaction. See the
[lease proof](TRANSACTION_ADMISSION_LEASE_PROOF.md). This supplies a governed
entrypoint; it does not strengthen this lock-request liveness theorem into
whole-transaction or retry fairness, nor govern callers of the plain entrypoint.


The [governed writer progress qualification](GOVERNED_WRITER_PROGRESS_PROOF.md)
now supplies a separate conditional whole-transaction result: one same-priority
writer requests the governor's full CPU capacity, earlier owners eventually
retire, and all competing writers use that governor. Its recurring-small-writer
model and memory/durable workload do not establish arbitrary-size or
ungoverned whole-transaction retry fairness.
