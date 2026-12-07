# HawDB Multi-Node Synchronization Specification

- **Status:** Proposed; not implemented or approved.
- **Scope:** Embedded HawDB instances synchronizing one canonical property graph.
- **Baseline:** HawDB `main` at `9895dcfe365b62a2b2d7c2d6cc9e3fce4fabbb8d`; the existing replication spec at that revision is unchanged from the locally inspected copy.
- **Prior design:** [HawDB CRDT Replication Specification](HAWDB_CRDT_REPLICATION_SPEC.md).

## 1. Decision and scope

Extend the existing confirmed-log design to **N replicas for every N >= 2**.
Two replicas (a coordinator and one peer) are supported; three or more use
the same contract, with peer gossip available when multiple peers exist.
Every replica may commit local graph transactions while offline. A single
designated coordinator durably confirms committed transactions and assigns
positions in one logical confirmation log. Peers use anti-entropy to exchange
**confirmed log entries only**. Applying the same entries, including
duplicates, must converge to the same graph.

This is an engineering proposal, not evidence that HawDB implements it or that
N-node correctness has been proven. No API or on-disk format in this document
is a compatibility commitment. Changes to the existing spec require explicit
design review.

The coordinator orders *dissemination*, not conflict resolution. Local writes
remain available while it is unreachable, but their pending effects do not
reach other replicas until confirmation. A network of peers cannot exchange
new pending work during a coordinator outage. Offline peer-to-peer
collaboration would need a different causal-context and dissemination design;
it is not achieved merely by increasing N.

HawDB is an embedded library. Replication state and CRDT application belong to
the database; authentication, peer discovery, transport, scheduling, and any
high-availability control plane belong to an embedding application or a
separate integration layer. This spec does not require a HawDB daemon or
mandate a particular network protocol.

### Goals

1. Support two or more configured replicas subject to explicit resource
   limits, without a topology or persistence format that assumes exactly two.
2. Preserve local transaction isolation, durability, atomicity, and read your
   writes; produce deterministic graph convergence under anti-entropy.
3. Recover from retries, duplication, reordering, crashes, offline periods,
   membership changes, and bounded history retention without silent loss.
4. State what is locally durable, coordinator-confirmed, or stable; expose
   failure instead of representing these as equivalent guarantees.

### Non-goals

- Consensus, built-in leader election, quorum durability, global
  serializability, or availability of confirmed writes during coordinator loss.
- Cross-replica unique constraints or cross-replica atomic transactions.
- Replicating indexes, search/vector state, caches, blobs, application tables,
  or arbitrary files. Synchronizing a graph alone is not complete Mem sync.
- Automatic schema migration or accepting incompatible schemas on the wire.
- Giving the same field conflicting resolution rules at the HawDB and
  application layers. Each replicated field has one authoritative merge rule.

## 2. Contract and assumptions

| State of a transaction | Meaning | What it does not imply |
| --- | --- | --- |
| Local | Its whole transaction, replication metadata, and pending envelope passed the local durability boundary. | Any other machine has it; loss of this disk can lose an unconfirmed write. |
| Confirmed | The coordinator durably appended the envelope and assigned its position in the current log lineage. | All peers received it, or a single coordinator disk can be lost without losing it. |
| Stable | Every member of the same active membership epoch durably acknowledged the contiguous confirmed prefix covering it. | A deleted or evicted member may safely resume from its old state. |

Within one replica, remote application must preserve the existing transaction
contract and must not expose an uncommitted or partially applied remote
transaction. A local commit remains visible on that replica in its ordinary
read snapshots. Across replicas, the contract is strong eventual consistency:
given identical admitted operations and fair continued delivery, their
canonical graph projections converge. Partitions can delay convergence
indefinitely. This is not a globally serialized database.

The existing design describes a causal context `(P, k)`: the contiguous
confirmed prefix `P` applied locally plus the prefix `k` of locally minted
operations. It works only if nonlocal pending operations are never delivered,
confirmation positions are unique and contiguous in a single log lineage,
and coordinator admission respects causal and origin dependencies. These are
protocol invariants, not consequences of using CRDTs. A new gossip topology
that permits arbitrary pending operations needs a new causal representation.

One unresolved documentation ambiguity in the prior design must be corrected
when adopting this proposal: the coordinator has seen every operation in the
**disseminated confirmed mesh**, not every locally committed pending operation.

## 3. Persistent identities and state

Each database replica persists a globally unique `ReplicaId`, an incarnation,
contiguous local dot counter, durable HLC, confirmed-prefix cursor, and the
replication state needed to reconstruct graph CRDT metadata. Copying a
database directory does not authorize two active writers with the same
identity. A clone must be explicitly re-identified before writing.

A dot remains `(ReplicaId, counter)`, as in the existing design. A new
incarnation receives a fresh `ReplicaId`; the prior identity cannot resume
writing as a new incarnation. Each committed graph mutation gets a dot; an
envelope groups all mutations of one local transaction. The
counter range for an envelope is contiguous and allocated atomically with its
commit. Replaying, retrying, or forwarding an envelope never mints new dots or
publishes it as a fresh local transaction. Aborted transactions do not leave
unfillable counter gaps.

Each confirmation record identifies a **log lineage**, its position, the
origin and counter range, the envelope contents and digest, the causal
prerequisites, and the membership/protocol context needed to validate it.
It is immutable after durable confirmation. Positions are contiguous within
one lineage; local WAL sequence numbers are not comparable across replicas.
The exact binary encoding, bounds, and public API are implementation work.

Membership is an explicit, durable, versioned set of replica incarnations.
The membership epoch controls authorization and stability; it is not a CRDT
operation and does not by itself establish coordinator exclusivity. Logical
log lineage, membership epoch, and replica incarnation must be distinct
identifiers.

## 4. Graph merge semantics

Preserve the existing replication spec's CRDT rules, rather than inventing a
second field-level conflict resolver:

| Concurrent operations | Resolution |
| --- | --- |
| Create and delete the same logical entity | Add-wins: delete removes observed occurrences only. |
| Property update and delete of the same occurrence | The removed occurrence stays removed. |
| Updates to one property | Greatest durable `(HLC, ReplicaId)` wins. |
| Detach-delete node and create incident edge | An edge whose endpoint occurrence is removed remains masked. |
| Duplicate delivery or duplicate delete | Idempotent. |

Creates use fresh occurrence dots. A later recreation must not reuse the
previous occurrence's identity. Property projection resolves across the live
occurrences of a logical entity as specified by the prior design. A normal
node delete retains the existing local visible-incident-edge check; detach
delete and all of its locally observed incident-edge removals form one atomic
transaction. The implementation must carry enough causal removal and endpoint
metadata to preserve these rules across snapshots and compaction.

HLC state is durable and merged on receipt. Enforce a configured maximum
physical clock offset before admitting a batch so a far-future clock cannot
permanently dominate LWW. Excessive skew is a typed, observable session error;
it must not destroy the local replica. HLC is a tie-breaking/ordering input,
not the source of causal coverage. Handling long stalls, clock rollback, and
logical-counter overflow must be specified and tested before implementation.

## 5. Synchronization protocol

### Local commit

1. Execute against the normal local transaction and validate local rules.
2. Atomically commit graph state, transaction envelope, dot allocation,
   causal prerequisites, and updated HLC through the local WAL/durability
   boundary. Only then report local success.
3. Retain the envelope in the durable pending outbox until confirmed. Restart
   recovers the same envelope and identifiers, even if the response was lost.

### Coordinator admission

1. Authenticate and authorize the sender for this graph and membership epoch;
   negotiate protocol and check schema fingerprint and bounded frame sizes.
2. Accept origin envelopes in contiguous counter order. Verify prerequisites:
   the coordinator's durable confirmed prefix covers the origin's referenced
   confirmed prefix, and all earlier origin envelopes are confirmed. Reject
   or request missing entries instead of assigning a position to a gap.
3. Append and durably sync the **whole** envelope and confirmation record
   before returning confirmed status. A duplicate origin/range and identical
   digest returns the original position; the same identity with different
   content is a fork and fails closed.
4. The origin marks the envelope confirmed only after durably recording the
   coordinator's confirmation. A lost response is repaired by retrying the
   same envelope; never create a second transaction or confirmation position.

Compaction must retain sufficient durable origin receipts or checkpoints to
recognize retries of already confirmed envelopes. If an old receipt can no
longer be verified, the coordinator must require reconciliation or rebootstrap
instead of assigning a second position to a potentially old envelope.

The above rules require a single authorized writer to the confirmation log.
They do not provide consensus or protect a confirmed envelope if its sole
durable copy is lost. A deployment that requires a stronger confirmed-durability
claim must supply and specify additional durable replication before advertising
that claim.

The local and confirmed durability claims in this proposal require a
power-loss-safe synchronization boundary before reporting success. HawDB's
relaxed `SyncOnCheckpoint` configuration permits recent acknowledged commits
to be lost after power failure and cannot provide those claims as written.
The proposed initial replication admission must therefore reject that
configuration with a typed error; it must not silently change the host's
configuration. Supporting a weaker explicitly named acknowledgment contract
would require a separate design and compatibility review.

### Pull and peer gossip

A replica advertises `(lineage, epoch, contiguous confirmed position)` and
requests the missing confirmed suffix from the coordinator or an authorized
peer. A responder returns a bounded, contiguous, authenticated sequence of
complete confirmation envelopes from that same lineage. Peers never forward
pending envelopes. Multiple sessions may overlap; a receiver validates
positions, identity, digest, dependencies, schema, and clock bounds, then
deduplicates by immutable position and origin identity.

Buffering or rejecting out-of-order arrivals is permitted, but the committed
cursor cannot skip a gap. The receiver applies a whole envelope and advances
its cursor in the same durable transaction. Its ACK covers only the highest
contiguous position actually made durable. Lost ACKs and reconnects cause
retransmission, not duplicate graph effects. Invalid remote input isolates the
offending session; corruption of already accepted local durable state fails
the local replica closed.

### Example: four replicas

Coordinator `C` has confirmed position 40. Peers `A`, `B`, and `D` have
applied positions 40, 39, and 38. While disconnected, `A` commits transaction
`a7` and `B` commits `b4`; each sees its own write, neither sees the other's.
Assuming those positions are retained, `D` can fetch position 39 from `B`,
and positions 39–40 from `C`. It cannot fetch `a7` or `b4` from either peer.
After reconnection, `C` durably admits both
subject to dependencies, assigning positions 41 and 42. The three peers can
then obtain the contiguous suffix from `C` or each other; the CRDT rules, not
arrival order, determine the common projection. Stable position reaches 42
only after all active members durably ACK at least 42.

## 6. Retention, membership, and recovery

### Stable prefix and compaction

The coordinator computes `stable(E) = min(durable contiguous ACK of every
active member in epoch E)`, including its own durable position. Gossip's
partial peer view cannot authorize reclamation. A lagging member therefore
pins retention until it catches up or is explicitly removed by the membership
authority. Epoch transitions must durably record the membership change and
the exact history or snapshot coverage on which the new stable computation
depends; they cannot retroactively claim old ACKs.

Reclaim a log prefix or a removed/masked occurrence only if the required
stable prefix is covered and a durable recoverable checkpoint preserves the
causal removal information needed to prevent resurrection. Reclaiming a
masked edge requires the prior spec's endpoint-removal safety condition too.
Compaction must be crash atomic. A finite retention limit is an operational
policy, not permission to delete an offline member's only recovery path.

### Join and rebootstrap

An authorized join obtains an integrity-checked **confirmed-only** checkpoint
at barrier `P`: its CRDT state is exactly the join of confirmed envelopes
through `P`, with no effect from any donor's pending writes. The checkpoint
includes occurrence identities, causal removal context, schema fingerprint,
log lineage, and membership metadata; the visible graph alone is insufficient.
A donor's ordinary local graph may include its own pending writes and is not a
valid checkpoint merely because its applied cursor is `P`. A donor must either
retrieve a verified confirmed-only checkpoint and replay the contiguous
confirmed log to `P`, or maintain a separately isolated confirmed-only state
with an atomic durable cursor and checkpoint at `P`. The latter is a proposed
implementation choice, not a claim that such a state exists today. If neither
route can produce the exact state, bootstrap must fail closed. The donor must
retain the suffix after `P` until catch-up completes or explicitly restart the
bootstrap.

The receiver installs the confirmed checkpoint and its cursor as one atomic
durable generation. Its own pending outbox remains independently durable and
must not be incorporated into the transferable checkpoint. The receiver
reapplies only its own eligible pending envelopes with their original dots to
its local visible state before publishing readiness; this operation must be
idempotent across crashes. First catch up the confirmed suffix through every
pending envelope's referenced confirmed prerequisite and validate its own
origin prefix. If that history is unavailable, keep the affected pending
envelopes quarantined and fail readiness rather than apply them against an
incomplete causal base. An invalid or unauthorized pending envelope is also
quarantined for explicit recovery, never silently lost or published to peers.
Publish readiness only after required local projections are consistent.
At every crash boundary recovery must select a complete old generation or the
complete new generation and retain the pending outbox; it must never expose a
partially installed checkpoint or ACK a prefix not durably installed.

If the requested suffix has been compacted, require rebootstrap rather than
silently skipping it. A removed replica must rejoin as a newly authorized
incarnation; stale traffic cannot contribute to an active epoch. Persist any
old unconfirmed local envelopes separately. Reapply original envelopes only
if their identity, dependencies, and authorization remain valid; otherwise
quarantine them for explicit recovery. Never silently discard, renumber, or
recreate old writes. The implementation must define safe interaction between
concurrent local writes and checkpoint installation; an initial implementation
may pause writes on that replica during an atomic swap and report that pause.

### Coordinator loss and replacement

Local pending writes remain available during coordinator loss; peers can
continue disseminating already confirmed entries. Automatic promotion is not
part of the CRDT algorithm. A host-provided strongly consistent authority must
grant an exclusive, fenced coordinator generation before any replacement can
confirm new entries or publish stability. All admission, confirmation, and
stability paths must reject a stale generation. If fencing cannot be ensured,
promotion must stop.

Fencing alone does not recover the old log. Before confirming further writes,
the replacement must establish and durably preserve the unique complete
confirmed prefix, including confirmations already reported to writers. If it
cannot establish that prefix, it must not silently reuse positions, declare
missing acknowledged transactions absent, or advertise continuity. Recovery
may require restoring a durable copy or an explicit operator decision with
documented data-loss consequences. The mechanism for proving complete prefix
and the availability guarantees of the external authority are deployment
design work, not assumed to exist in HawDB.

## 7. Integration and operational bounds

Replication APIs should expose local, confirmed, stable, pending count, last
confirmed position, membership epoch, and typed errors separately. They must
not conflate an accepted local write with remote durability. The host owns
peer authentication and authorization, tenant/graph isolation, key lifecycle,
transport encryption, and retry/backoff. HawDB validates all records even
when transport is authenticated. Log contents may contain customer graph
data; observability must avoid payloads and credentials.

Publish and enforce configured bounds for members, envelope/frame bytes,
buffered gaps, pending storage, inflight work, retry queues, checkpoint
transfer, and retention. Resource exhaustion returns a typed error or
backpressure; it must never drop a committed transaction or advance an ACK.
Version and schema compatibility are negotiated before data transfer; an
unknown encoding, unsafe clock, conflicting duplicate, or epoch/lineage
mismatch fails closed. Indexes and search projections are rebuilt or updated
locally, with their own progress cursor; a lagging derived projection must
not be presented as current.

## 8. Alternatives

1. **Confirmed-log coordinator and peer gossip (recommended baseline).**
   Reuses the current causal representation and existing design; simple
   duplicate suppression and stable-prefix tracking. It centralizes admission
   and cannot disseminate new pending writes during coordinator outage.
2. **True peer-to-peer operation/state CRDT.** Allows peers to exchange new
   offline writes without a coordinator, but needs a general causal context,
   membership/GC strategy, and a new proof and wire design. Use only if that
   availability property is required; it is not a small extension of `(P, k)`.
3. **Consensus-replicated log.** Can offer stronger ordered/durable commits
   with a quorum, at the cost of a control plane and unavailable confirmation
   without a quorum. Offline local writes still need a separate merge policy.

## 9. Verification and delivery gates

The existing merge model checks two replicas; the delivery model separately
checks a bounded three-node instance. Their composition, arbitrary N,
durability, real transport, clock bounds, and recovery are not proven by
either model. No numerical performance benefit is claimed without measurement.

Before implementation is considered ready:

1. **Model:** compose causal merge and confirmed-prefix delivery for at least
   three replicas and two independent origins, including overlapping delivery,
   duplicates, partitions, node/edge removal, and a joining replica receiving a
   confirmed-only checkpoint from a donor holding a pending local write. Bound
   the state explicitly;
   use mutation checks to establish that important invariants are exercised.
   A bounded three-node result is not a proof for arbitrary N. Separately model
   membership/fencing and GC or state their unverified assumptions as blockers.
2. **Behavioral tests:** a two-replica deployment and three or more writers;
   concurrent create/delete,
   property updates, and detach-delete/edge create; independent transaction
   envelopes; local read-your-writes; common final graph under multiple
   delivery orders; no partial transaction visibility.
3. **Fault injection:** crashes around WAL sync, append, confirmation response,
   receiver apply, ACK, checkpoint install, and compaction; missing and
   duplicated frames; origin counter gaps/forks; bad HLC; stale epoch; two
   would-be coordinators; lost coordinator log; offline peer beyond retention;
   join with an interrupted snapshot; pending writes across rebootstrap.
   In a three-replica scenario, the donor's offline pending create, property
   update, delete, and edge effects must remain absent from the joiner until
   confirmed, including after a crash during checkpoint installation. The
   joiner's eligible pending outbox must survive and be reapplied exactly once.
4. **Property/differential testing:** randomly generate operations and
   schedules across N = 2, 3, 8, and larger configured sizes; compare against a
   simple reference merge model, preserving reproducible seeds.
5. **Performance:** compare the same workload with local-only HawDB and sync
   enabled at N = 2, 3, 8, and 32. Record workload, data size, CPU, memory,
   write throughput, local commit latency, confirmed/stable latency,
   propagation P50/P95/P99, retained bytes, checkpoint recovery time, and
   offline catch-up cost. Report regressions and limits, not invented targets.

Suggested delivery order: (1) settle topology and externally supplied fencing;
(2) complete the composed model and invariants; (3) implement durable local
envelopes and deterministic merge behind an unexposed capability; (4) add
confirmation and N-node anti-entropy; (5) add membership, snapshot, compaction,
and crash recovery; (6) run behavioral, fault, and performance qualification
before making a supported public protocol or enabling a product integration.
Every stage must preserve existing local database behavior and leave a clear
rollback and on-disk compatibility story.

## References

- Almeida, Faria, and Pereira, [CRDTs and Databases](https://www.vldb.org/pvldb/vol19/p4922-pereira.pdf), PVLDB 19, 2026: tutorial and survey.
- [CRDV paper](https://repositorio.inesctec.pt/bitstreams/2fe68b69-5453-4943-bc3c-a42b9a78c8e3/download) and [project documentation](https://nuno-faria.github.io/crdv/): History / Present / Value decomposition and PostgreSQL prototype.
- [Existing HawDB CRDT design](HAWDB_CRDT_REPLICATION_SPEC.md) and its referenced TLA+ models.

The CRDV tutorial informs the separation between replicated history, live
versions, and projected values. Its PostgreSQL views/triggers/logical
replication are not an implementation recipe for HawDB; HawDB's supported SQL
surface and embedded storage contracts must be evaluated independently.
