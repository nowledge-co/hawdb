# Branch power-loss qualification

This records deterministic implementation evidence for #820, namespace fixes
for #834, and descriptor evidence for #819. It is a bounded qualification
matrix under stated synchronization assumptions, not a physical-device
certification or a Rust-to-TLA refinement proof.

## Shared checkpoint producer qualification

The internal sealed-producer publication path is covered by
`power_loss::tests::sealed_publication_syncs_unsynced_source_without_staging_payload_writes`
and
`api::tests::power_loss::object_reclamation::shared_checkpoint_publication_cuts_preserve_atomicity_and_child`.
The first starts with unsynchronized producer bytes, rejects any staging payload
write, and requires the acknowledged object to survive loss of every uncovered
operation. The facade case observes before/after the first producer
installation hardlink, object hardlinks and the final branch-head rename, then
checks default, complete, reversed and isolated pending persistence plans. On
Unix the installation is a direct producer link into `checkpoint-artifact`
(#1961), cut at every such link; elsewhere it is the `.staging` link. Baseline data must survive, a mixed
graph/schema/relational transaction must remain atomic, the child must retain
its original data, and reopening must preserve the recovered result. Completed
checkpoint acknowledgment must retain the whole transaction.

Reopen after inode sharing needs no alias mount: the producer already is the
published object. `api::tests::power_loss::shared_inode_admission_needs_no_alias_mount_and_every_reopen_cut_recovers`
requires that a shared-layout reopen makes no hardlink under `branches/<main>/data`
and that a cut at every IO event of that reopen keeps the committed
transaction under the same plans. The original alias-mount cut,
`api::tests::power_loss::interrupted_admission_alias_mount_keeps_authoritative_schema_and_data`,
now seeds the copied layout of the link fallback and of pre-#1928 databases
(test-support `set_sealed_inode_sharing_disabled`), where reopen still relinks
each producer to its object (#2011, #1941).

Local macOS arm64 execution on 2026-11-23 passed the facade case (600.49s)
and the storage regression selection (39 cases, extended to 40 with the
initial/handoff inode oracle in
`store::immutable_root::tests::graph_store_prepares_root_and_private_successor_wal`).
Four independent focused mutations also fail the intended assertions: restoring
copying at initial handoff, removing producer synchronization, holding one cold
validation wave for the whole object, and retrying unavailable links after
copy fallback. Restoring the candidate passes all 40 selected cases. Unix
native inode assertions cover fresh checkpoint sharing and managed COW. These are implementation
results for the candidate change, not Linux/Windows runtime qualification.
The existing Windows directory-flush assumption remains unqualified; no
storage bytes, reference domain, selector or persistent-format version changed.

## Reproduce and test discovery

Use the pinned Rust toolchain and locked dependencies:

```sh
cargo test --locked -p hawdb-storage --all-features
bash scripts/cargo-test-required.sh --locked -p hawdb --all-features --lib api::tests::power_loss:: -- --nocapture --test-threads=1
cargo test --locked -p hawdb --all-features --test branch_project_open
cargo test --locked -p hawdb --all-features --lib api::branch_lifecycle::tests::
```

The facade matrix is registered in the existing Cargo library test target and
requires `test-support` (included by `--all-features`). The recorder supports
Unix and Windows under the explicit synchronization assumptions below.
The existing Bazel storage unit target includes its recorder/image-engine tests
under `cfg(test)`. The ordinary Bazel facade target does not enable the storage
recorder; run the explicit Cargo matrix rather than claiming its filtered Bazel
invocation executes fault cases. `//:hawdb_unit_test_support_tests` runs the
`checkpoint_leftovers` and `checkpoint_temporaries` families only (#1965). Default/minimal project-open integration tests
have existing Bazel targets.

The weekly/manual [platform workflow](../.github/workflows/ci.yml) runs the
complete recorder and facade matrices on Linux, macOS and Windows with locked
dependencies and the pinned Rust toolchain. It retains the discovered cases, actual test output, source
revision, platform, toolchain and terminal status as artifacts. The existing
required-test wrapper rejects a zero-test or fully ignored selection; a
successful build or discovery step alone is not a qualification result. Cases
run serially, and each fault image is removed after its verification scope to
bound scratch occupancy. Artifacts include disk capacity before and after the
matrix so native I/O failures retain resource context. A workflow
definition does not establish a passing run: release evidence must identify a
successful artifact for the exact candidate revision on each required platform.
Windows artifacts identify their directory-flush assumption as unqualified and
record the OS build and workspace/temporary-volume filesystem context. Native
execution is conditional implementation evidence, not proof of that assumption.
The existing macOS/Windows storage jobs separately execute default and minimal
project-open integration tests and the branch lifecycle suite. These include
bounded pending-receipt recovery and the native file synchronization path;
passing cross-target Clippy alone does not establish those runtime results.

The Native Bindings workflow runs standalone Windows abandonment GC qualification
once daily at 18:17 UTC (02:17 Asia/Singapore) against the latest default-branch
revision. Pull-request and ordinary push runs retain the other Windows native
contracts but do not run this expensive fault matrix. This cadence is an explicit
coverage tradeoff: the daily result qualifies its recorded revision, not every
intervening pull-request head. The weekly full-platform matrix remains unchanged.

The daily job runs all eight abandonment GC groups (two durability policies
crossed with four cuts). Each group owns its
fixture and executes every generated fault plan plus the completed-sweep image;
parallelism does not select a subset. The job requires all eight tests to pass
without ignored cases and records per-group schedule counts and elapsed time.

By default, up to four groups run concurrently. Set the repository Actions
variable `HAWDB_WINDOWS_POWER_LOSS_TEST_THREADS` to `1`, `2`, `4`, or `8` to
adjust the standalone qualification. The manual workflow input
`windows_power_loss_test_threads` overrides that variable; selecting `repository`
retains the repository setting or default. One worker reproduces serial
execution. More workers increase concurrent scratch images, handles, and memory;
they do not change durability barriers or recovery assertions. The weekly/manual
full platform matrix above remains serial.

For immediate qualification of a selected ref, trigger the existing workflow:

```sh
gh workflow run native-bindings.yml --repo nowledge-co/hawdb --ref <ref> \
  -f windows_abandonment_qualification=true \
  -f windows_power_loss_test_threads=repository
```

Qualification-only dispatch runs only the standalone Windows job. Without that
option, the existing normal and benchmark dispatch modes retain their selection.
Daily, normal push, and qualification-only manual runs have separate concurrency
identities, so a main push cannot cancel daily qualification. The standalone job
always uploads `windows-abandonment-gc-<sha>` with source commit/tree/parents,
toolchain, worker configuration, schedule counts and test output. A cancelled or
failed run is not a passing qualification receipt.

The equivalent focused local command uses Rust's existing flag:

```sh
bash scripts/cargo-test-required.sh --locked -p hawdb --all-features --lib api::tests::power_loss::branch_abandonment:: -- --nocapture --test-threads=4
```

Routine local fuzz remains local-only:

```sh
bazel test //crates/fuzz:hawdb_fuzz_tests //crates/fuzz:hawdb_fuzz_cli_tests //:hawdb_linux_ci_fuzz_smoke_test
```

## What the recorder checks

Attach before database handles open in an empty, already durable anchor
on an existing mount. Descendant project installations inherit the recorder,
so a new project and its intermediate parents are captured within that anchor.
The anchor and mount themselves remain external synchronization assumptions.
Resource domains remain separate; this inheritance is test instrumentation only.

Successful native creates, opens, writes (including short/vectored writes),
truncations, shared inode identities, directory installation, hard links,
renames, removals, and file/directory synchronization drive the model. Capture
audits the actual visible tree and rejects uncaptured mutations. Memory and
operation limits reject before native mutation. Observation points retain one
image immediately before or after the named actual operation; later barriers
or handle closure cannot strengthen that image. No callback executes inside
storage locks. A final audited capture checks the complete fixture's IO coverage.
Acknowledgment capture requires the host to exclude concurrent operations.

The audit reads bytes, length and file identity from the same admitted native
handle. Empty files are verified by identity and exact length without probing
EOF: Windows exclusive byte-range locks also cover the nonexistent bytes in
empty lease files. Nonempty files still require a complete byte comparison;
an unreadable or length-mismatched file fails capture without releasing locks.
Unix uses device/inode; Windows uses `GetFileInformationByHandleEx(FileIdInfo)`
with the full volume serial and 128-bit file ID. Both directions of identity
agreement are required: copied equal-byte files cannot impersonate a hard link,
and an unrecorded hard link cannot merge independent model inodes. Unsupported
identity queries fail capture rather than falling back to byte equality. Windows
`FILE_FLAG_BACKUP_SEMANTICS` is admitted for the real directory open; unknown
native options, symlinks and reparse points remain rejected. A later known flag
cannot hide an earlier opaque access/share/attribute option.

Completed file barriers preserve bytes and length; completed directory barriers
preserve direct names. Synchronizing a child directory alone does not install
its name in its parent. Uncovered operations may disappear, persist in selected
order, or persist only a selected byte range. Images preserve hard-link identity
and are materialized in isolated directories. Recovery uses ordinary
`Database::open_with_config`, metadata SQL, and deferred branch admission.

## Executable matrix

| Path | Cuts and oracle |
| --- | --- |
| Initial project installation | Before/after actual new project directory creation within a durable anchor; lost/persisted unacknowledged installation remains uncommitted. Completed schema/data commits preserve both newly created parents and exact main UUID. |
| Legacy bootstrap | Before/after the final selector replacement; legacy committed graph data and durably reserved main/project identities survive both lost and retained uncovered changes. |
| Synchronous mixed transaction | SQL table schema, relational row, and graph data survive loss of every uncovered operation after acknowledgment. |
| Relaxed mixed transaction | Its successful checkpoint covers the complete schema/SQL/graph transaction. |
| Relaxed private WAL | Two acknowledged graph/schema transactions; whole loss, every eligible half-torn write, isolated writes, and reverse write order yield complete transaction prefixes or fail closed with WAL evidence retained. |
| Checkpoint/head | Both durability policies, before/after head replacement; completed prefix survives, with exact schema/data and allowed relaxed-tail loss before completion. |
| Source seal/private rotation | Both policies and before/after seven actual boundaries: successor creation/write/file sync, sealed-WAL installation, sealed-root installation, source-head rename, and its directory barrier. Each cut recovers lost/persisted changes; completed seal acknowledgment covers the whole prefix. |
| Create reservation/completion | Both policies, before/after each catalog replacement; durable receipts retain one UUID/outcome across retries. A reservation that never persisted has no acknowledged identity; a missing pre-publication head may produce the same UUID's terminal abort. |
| Pending-create recovery | Actual interrupted-create images must be reconciled by ordinary open before a matching CREATE retry. Separately, both policies and before/after the recovery catalog replacement model a second interruption: the same complete child reopens, repeat recovery preserves catalog bytes, and main remains deferred during the scan. |
| Logical deletion | Both policies, before/after Deleting and Deleted catalog replacement; repeat the original UUID/revision request, preserve one tombstone, and recover the unleased descendant. |
| GC | Both policies, acknowledged deletion plus actual orphan unlink, deleted-directory retirement before its name barrier, first retired child unlink, and final directory unlink through `Database::reclaim_branch_storage` while main remains admitted. Crash images resume cleanup through the same API, repeat it idempotently, and reopen the exact main/descendant schema, SQL rows and graph data; the deleted UUID remains tombstoned. |
| Registered-root GC | Both policies, a historical reader and pending job across head advancement; actual unrelated orphan unlink while pinned, historical root unlink only after both guards retire, and completed sweep. Lost/isolated/reordered uncovered operations preserve complete checkpointed schema/SQL/graph state; ordinary reopen and repeated maintenance validate each image. |
| Automatic object sweep ([#1736](https://github.com/nowledge-co/hawdb/issues/1736)) | Both policies, before/after the first superseded sealed-root unlink of a `Database::checkpoint` sweep, with a child created from an older parent root; every image recovers the checkpointed epoch, the next checkpoint reclaims a lost unlink with no debt, and the child admits from its base root and checkpoints. A process crash after the head rename but before its directory barrier restarts on the visible state (`PowerLossModel::resume_after_process_crash`), the restarted checkpoints sweep objects only the older head referenced, and every later image keeps the adopted head and its data (`api::tests::power_loss::object_reclamation`). |
| Admission | Before/after actual checkpoint hard-link alias installation; exact committed schema/data survive replay without copying a parent dataset. |
| Configurations | `Auto`, `Materialized`, and `OutOfCore` crossed with all four existing relational index modes; indexed queries, child DDL/DML/checkpoint, nested fork, parent deletion and reopen under a 32-FD domain. |

Checkpoint/head, create/recover/delete catalog and GC cuts additionally replay
uncovered operations in reverse order and each operation in isolation. The
oracle still retains every completed file/directory barrier; these schedules
never weaken an acknowledged prefix. The executed log records actual pending
operation and generated plan counts so a single-operation cut is not mislabeled
as a nontrivial reordering case.

`Authoritative` currently requires a canonical binding and rejects schema-changing
transactions. The configuration matrix checks that rejection leaves the epoch
unchanged, publishes DDL through the existing `Shadow` configuration/checkpoint
path, then reopens in `Authoritative` for indexed DML, forks and crash recovery.
This qualification does not add or imply new authoritative DDL support.

Storage regressions separately cover first immutable-store ancestors, failed
ancestor-barrier retry, reuse after uncertain final-name publication, and complete
but unsynchronized pending head/WAL recovery. Removing first-publication ancestor
barriers, reuse's final barrier, or either pending-recovery file/directory barrier
makes the corresponding real recovery regression fail. Negative controls use
isolated native targets to prevent executable replacement by another worktree.

## Descriptors, jobs and GC schedules

The project-open integration suite exercises 64 unopened branches, repeated
creation retries/listing and reopen: no retained runtime/cache/WAL FD per record,
zero leaked reservations, a finite 32-FD high-water cap, and unchanged native
process descriptor count in an isolated child. A 12-FD fixture proves typed
rejection before a create can change the catalog. Existing tests cover shared
immutable-cache identities, idle eviction, native-open failures, reader snapshots,
source-preserving failed selection, and repeated switching.

Consumer staging creation and explicit/destructor cleanup use the counted
storage traversal. A four-descriptor regression retains the entire stage when
its domain is full, then removes it with one slot available without leaking
permits. A source-backed initialization regression actually fills its 32-FD
domain, propagates the typed rejection, retries successfully, and reopens the
published consumer. Initialization releases its publication lease before
cleanup, allowing that returned slot to clean the stage. Search's optional
post-publication cleanup separately defers both a full-budget scan and an
unlink blocked by a still-open iterator, then retries without changing the
published generation.

Checkpoint sidecar publication now reserves its complete temporary IO wave
before replacing the first cache file: one slot on Unix and two on Windows.
Each replacement borrows that quota; a concurrent owner can fill all remaining
project capacity without interrupting the sidecar sequence. Live eight-FD
regressions verify pre-publication rejection with byte-identical selected and
staged files, successful same-generation retry, and a competing owner admitted
after the first replacement. Removing only the reservation reproduces typed FD
rejection with a new projected sidecar and the old source payload. Same-project
rename/link operations share one temporary permit; cross-project operations
admit both domains before mutation, verified at four FDs. These resource cases
supplement the earlier native IO fault matrix; filesystem/barrier failures can
still leave a partial derived-cache publication and must be recovered against
the selected checkpoint/head. They do not establish atomic multi-file cache
publication or Windows namespace power-loss semantics.

The combined production-path descriptor audit resolves Rust import aliases and
reviews native ingress and handle/permit lifetimes in the facade, storage,
search, and embedded vector-projection sources. Low-level opens and clones
acquire permits before native handles; handles close before permits return.
Iterator entries retain their shared permit, and immutable logical references
retain identity without requiring resident descriptors. External query spill
and export operations carry their source project context. Developer input,
test-support image materialization, host telemetry, and standalone projection
without `storage-io` are outside this branch-engine domain. This finite source
audit supplements small-budget regressions; it is not a compiler completeness
proof or an exact process-wide descriptor census. Derived projection completion
and error classification are delivered in #839; derived-recovery and pruned
range error preservation are delivered in #841. Each PR targets `main` directly.

Pending/running/failed host jobs still block `USE BRANCH`; registered jobs now
retain their immutable source root independently until successful completion.
Read snapshots and prepared handoffs also retain exact root guards and UUID
ownership. The production collector reads bounded, checksummed declarations
only from actively registered owners, including foreign processes. Unknown
owners still defer; invalid live declarations prevent deletion. Catalog metadata
serialization covers complete publication/pin admission and inspection/sweep.
Retirement atomically shrinks a declaration; failed IO conservatively retains
surplus roots until a successful update or owner retirement. These declarations
are ephemeral and do not replace durable catalog roots or authorize removing an
actively leased private directory.

The registered-root fault case in `src/api/tests/power_loss/runtime_roots.rs`
captures actual orphan/historical-root unlink and completed sweep under both
durability policies. Each generated image reopens through the ordinary facade,
verifies both complete checkpointed transactions, repeats GC and reopens again.
It also checks the historical reader's schema and job-only retention before
release under the unchanged 32-FD project cap. Separate kernel and public
regressions cover publication/GC lock exclusion, registry corruption, failed
retirement, real foreign-process GC progress and killed-owner retirement.
These finite schedules supplement restartable directory retirement, including
the barrier making the original UUID path durably absent before recursive
cleanup; they do not exhaust concurrent interleavings.

Publication-write observations can constrain the temporary filename prefix as
well as the project-relative path, event and before/after boundary. This keeps
later cleanup validation scratch from replacing the manifest cut. The ordinary
and partitioned mutation fixtures both retain manifest torn-write schedules,
alongside the exact before/after selector-rename cuts. Later barriers never
strengthen the retained snapshot; native coverage validation still compares the
complete observed tree after the operation.

Descriptor fixtures retain the model's native directory anchor in their baseline.
They fill only the remaining foreground capacity for refusal/retry checks. GC
keeps strict foreground capacity configured, while internal recovery/publication
and cleanup retain their documented capacity exception; complete runtime closure
must restore the original open/reserved counts. The global high-water metric is
recorded rather than treated as a hard bound on those internal operations.

## Default WAL recovery and synchronization fences (#995)

The storage `store::doctor::recovery_tests::recovery_995_*` cases exercise the
real IO recorder and reopen its materialized lost/torn/reordered relaxed WAL
images. The matrix includes a middle hole with a later complete transaction,
a full-length zero region, strict synchronous acknowledgement preservation,
source synchronization, policy changes and grouped sync. Separate corruption
injections verify protected-prefix and missing/invalid-fence refusal; these
are not presented as loss of bytes covered by a model-completed barrier.
Repair tests inject permission/sharing-like lost replies at each evidence,
audit and truncate persistence step and verify unchanged WAL before truncation,
identity-bound retry, and repeated reopen. Real recorder images cut before and
after every native write, file/directory sync, rename, truncate and removal in
repair, with both lost and fully surviving unsynchronized operations. Each
image must reopen with its original complete prefix and validated suffix audit.
The facade WAL-tail family covers
subprocess append/repair interruptions, branch publication boundaries, complete
schema/data transactions and typed open/readiness reporting.

The Windows native storage shard explicitly selects the `recovery_995` storage
family and the facade `storage_recovery::wal_tail` family. Its recorder now runs
on Windows as well as Unix. Test registration is a required execution gate,
not evidence of a successful Windows run; source-bound CI outcomes belong in
the PR evidence. These tests require no mapped WAL: repair opens ordinary
read/write file handles before any repaired generation is admitted.

Required behavior is a complete prefix after unsynchronized damage, with no
repair before either the durable synchronization fence or published branch
prefix. The fence is durably advanced *before* WAL sync. An interrupted barrier
may conservatively protect additional bytes and fail closed. Evidence-store
failure must not authorize truncation. The writer does not preallocate; zero
extension is still modeled because surviving file length need not imply that
all newly extended bytes survived. Detailed classification and the v2 bounded
suffix protocol are in [Storage](STORAGE.md#repair-evidence-and-retry).

On Windows, both Rust `sync_data` and `sync_all` use `FlushFileBuffers`; no
cheaper data-only primitive is assumed. Native rename alone has no namespace
persistence guarantee. Evidence create/rename, fence selection, WAL truncation
and audit retirement require their documented file/directory barriers. The
recorder credits them only under the existing conditional Windows directory
flush assumption. Passing native tests still does not qualify NTFS/device
power-cycle persistence or close the broader #820 qualification work.

## Model mapping and limits

The unchanged [lifecycle model](tla/BRANCH_LIFECYCLE_PROOF.md) represents complete
schema/data closures. Runtime file/name barriers provide implementation evidence
for its `SyncObject`, `ReadyHasDurableHead`, `SyncAcknowledgementsDurable`, and
`BranchStateAtomic` obligations. Create/delete receipts correspond to its durable
lifecycle states. The IO model separates inode contents from directory names;
abstract atomic closure publication alone cannot prove that distinction.

The model assumes reliable completed file and directory synchronization and
atomic same-directory replacement. Native execution validates the implementation
against those assumptions; it does not certify a filesystem, controller or drive
and does not power-cycle the host. Windows requests counted write-capable
directory-handle flushes and propagates failures. Its recorder observes these
actual calls, but credits their direct names only under a conditional assumption
that the filesystem honors such a namespace barrier. Neither
[FlushFileBuffers](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-flushfilebuffers)
documentation nor a passing model supplies a portable directory-fsync guarantee.
The Windows artifact explicitly records `windows-directory-flush-unqualified`
and `namespace_semantics_qualified: false`. A green conditional model must not
be promoted to complete Windows namespace qualification or close #820.
See the [namespace assumptions](BRANCH_NAMESPACE_DURABILITY.md). IO outside the recorder must
be added before claiming coverage of a new path. The finite named matrix is not
exhaustive IO-interleaving exploration; physical devices, Windows namespace
persistence and exhaustive concurrent GC interleavings remain explicit
gaps. Do not close the umbrella issues solely on this matrix's passing result.
