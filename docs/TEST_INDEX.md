# Test ownership and known slow paths

New or changed test-family entries live in one file per family under
[`docs/test-index/`](test-index/README.md) so concurrent changes do not edit the
same lines here; `scripts/check-test-index.py` (run by `prek`) checks their
`Owner:`, `Lane:` and `Replay:` fields. This file keeps lanes, shared owners and
slow-path evidence.

All hosted macOS lanes below run on manual dispatch. For affected changes, run
the owning checks on a development Mac and record the evidence in the PR as
described in [CONTRIBUTING.md](../CONTRIBUTING.md#local-macos-verification).

All Windows native `rust_case` selections except `consumers-recovery-*`
(which validate structured stdout via `vector_recovery_cases.py --validate-log`)
run with libtest `--quiet` and captured output (#2060, #2406, #2496, #2545).
The runner controls check `--quiet` on non-recovery selections (including
`retained-ffi`, `retained-node`, `retained-arrow`, and
`consumer-publication-refusal`), `--nocapture` on all seven recovery selections,
default bindings concurrency, and rejection of partial progress lines without a
summary. Missing-summary failures (#1404, #2060) on any positive or exact-count
`rust_case` retain the original failed gate and trigger two bounded
direct-process diagnostic replays of the already built binary with the same
selector/filter flags, in default and single-thread test execution. Each replay
records raw stdout/stderr and a native decimal/hex exit code, timeout or launch
error under `<selection>-diagnostic`; it never qualifies the shard.
The existing Windows native Clippy job runs
`scripts/run-windows-native-bazel.test.sh`, including an incomplete zero-exit
negative control and `diagnose-retained-ffi.test.py` controls for Windows crash
codes, timeouts and launch failures. Local replay uses the same shell command.
These diagnostics do not establish the root cause or repair the intermittent
termination; ordinary selection, concurrency and completion guards are unchanged.

Rust test output completeness ([#2060](https://github.com/nowledge-co/hawdb/issues/2060))
is checked in every GitHub workflow step that runs Rust tests, because a libtest
process can stop printing and still exit 0 (Bazel then reports `PASSED`).
`scripts/check-rust-test-summaries.py` requires every top-level
`running N tests` block to end in `test result: ok.` with 0 failed and
passed + ignored + measured = N, and fails a Rust log with no such block.
Child blocks from tests that re-run their own binary (`--exact ... --nocapture`)
may interleave, be garbled or never finish without failing the run.
Cargo steps use `scripts/cargo-test-checked.sh` or, for selections that must
execute a passing test, `scripts/cargo-test-required.sh`; GitHub Bazel steps
use `scripts/run-bazel-test-checked.sh`, which checks the `test.log` of each
`rust_test` result in the step's build event file plus the `sh_test`
wrappers of Rust binaries listed in `scripts/rust-test-sh-wrappers.txt` (each
shard separately; cached results are still checked, and a cached result
without a local `test.log` fails). `scripts/check-rust-test-sh-wrappers.sh`
keeps that list equal to `bazel query` in the Native Bindings Linux job. The Windows
native shards check the preserved `test.log` with the same checker, keeping
their positive and exact-count selections and the retained FFI diagnostics.
`python3 scripts/check-rust-test-summaries.py dir <testlogs>` checks existing
logs offline. Controls run in `//:rust_test_summaries_script_test`,
`//:cargo_test_required_script_test` and the Windows native Clippy job. See the
[GitHub Actions selection and replay guide](test-index/linux-ci.md).

Core Bazel tests require the explicit `--//:compression_test_support=true` flag.
Apply it to replay commands below, including older command examples. Ordinary
library builds and binding-only tests omit it; bindings install their own codec.
The flag is not set in `.bazelrc`.

Checkpoint crash temporaries ([#1974](https://github.com/nowledge-co/hawdb/issues/1974))
are covered by `artifact_files::checkpoint_cleanup_tests` in the existing
`//crates/storage:hawdb_storage_tests` crates presubmit. These cases preserve
published bytes, read-only admission, unknown names, directories and Unix
symlinks while reclaiming known temporary files from older, selected and future
generations. A legacy store reopens, checkpoints and reads the recovered nodes.
Replay with `cargo test --locked -p hawdb-storage --lib checkpoint_cleanup_tests`.
The existing `api::tests::power_loss::checkpoint_temporaries` recorder family
captures real create/write/file-sync boundaries for checkpoint, append,
property and canonical manifests, before the first checkpoint and after an
earlier checkpoint. Its 48 process-crash images are each reopened through the
same producer API (`Database` or `EmbeddedStoreHandle`) with manual and automatic
checkpointing (96 recovery cases with `background-maintenance`), then written,
checkpointed, read and reopened again. It runs in the required
`//:hawdb_unit_test_support_tests` lane (#1965) and in the weekly power-loss
qualification lane (`remaining` on Windows). Replay with `cargo test --locked
-p hawdb --features test-support --lib api::tests::power_loss::checkpoint_temporaries
-- --test-threads=1`. Persist-all snapshots model process death with surviving
page cache; they do not establish lost-write or device power-loss behavior. No
test profile, timeout, or CI selection changes.

PostgreSQL partial indexes ([#1872](https://github.com/nowledge-co/hawdb/issues/1872))
use the existing SQL, relational, storage, row-page checkpoint, and index-shadow
unit owners. SQL compatibility tests own `WHERE` preservation and explicit
refusal of unsupported CREATE INDEX tails. Relational statement/access tests
own deterministic predicate lowering and the conservative implication proof.
Storage tests own `TRUE`/`FALSE`/`UNKNOWN` membership, partial-unique conflicts,
update transitions, shared schema/WAL/checkpoint encoding, rebuild, and captured
index changes. Root `api::tests::partial_indexes` owns WAL-only reopen,
checkpoint/reopen, predicate transitions and covered payload updates in a combined `INCLUDE ... WHERE` index, planner fallback and `pg_indexes`; the logical-dump
round-trip fixture preserves a structured partial predicate. Existing recovery
and checkpoint suites exercise the extended schema codec. Replay the focused
cases with `cargo test --locked -p hawdb-sql
create_index`, `cargo test --locked -p hawdb-relational partial_index`, and
`cargo test --locked -p hawdb-storage partial_unique_index`, plus
`cargo test --locked -p hawdb --lib partial_index_survives_wal_checkpoint_and_reopen`.
Prepared-read and pessimistic-lock regressions prove that a query lacking a
membership proof retains the whole table domain when an excluded row is
deleted or moved; secondary-range validation also ignores a same-column
partial index declared before the usable full index. Constraint qualification
samples only included rows and does
not advertise unsupported upsert use; foreign-key binding ignores partial
unique indexes. The source-bound
`frontend_main_1872_partial_index_peg_baseline_v1.jsonl` transition layer owns
the 15 accepted `CREATE INDEX` Debug-AST changes plus the new `WHERE`
acceptance without rewriting earlier frozen baselines. The checked-in
`row_root_shadow_named_index_v2.bundle.zst`, written by main `17499379f`,
proves a v2 row root with a named secondary index and bound index generation
opens read-only and writable, checkpoints, and reopens. The historical partial-index fixture covers codec v4 and row-page v3.
The covering-index fixture from main `ebc2c9c4a` covers codec v5 and row-page v4.
New writers use relational codec v6, row-page v5, and persistent-format version 6.
The existing root checkpoint-layout tests own these reopen checks.

`OCTET_LENGTH` scalar compatibility (https://github.com/nowledge-co/hawdb/issues/1835)
uses the existing SQL crate, relational crate and root general unit CI owners.
`sql::tests::parses_octet_length_in_predicate_scalar_positions` protects lowering
without admitting aggregates into WHERE. Root
`api::tests::relational_octet_length` checks TEXT/BYTEA byte counts, NULL/empty
values, parameters, Boolean predicates, ordinary/ordered/joined projection,
aggregate composition, COALESCE fallback and invalid inputs on empty tables
across scans, point reads and joins. Relational
`query::tests::octet_length` keeps 96 KiB overflow payloads metadata-only through
scans, sorts and predicates; mixed raw-value comparisons still hydrate and
compare the full value, including a same-length negative control. No new lane,
profile, timeout or feature is added.
Focused local entry points are `cargo test --locked -p hawdb --lib sql_octet_length`,
`cargo test --locked -p hawdb-relational octet_length` and
`cargo test --locked -p hawdb-sql parses_octet_length_in_predicate_scalar_positions`.

Use this index to select an existing regression owner and understand what a
slow target is checking. Target definitions and CI job configuration remain
authoritative; this is a map of test families, not an exhaustive list of every
Rust test function. Update it when changing a family's scope, build profile,
execution lane, fixture size, isolation or known failure mode.

PostgreSQL non-recursive CTE and set-operation compatibility
([#1863](https://github.com/nowledge-co/hawdb/issues/1863)) stays in the existing
SQL syntax, SQL lowering, relational-query and root general-test owners. Syntax
and lowering tests pin statement-scoped `WITH`, explicit CTE column aliases,
`UNION`/`INTERSECT`/`EXCEPT` `DISTINCT` and `ALL`, PostgreSQL precedence,
parenthesized branch tails and parameters; recursive execution is owned by the
separate #1865 family below.
The existing alias-boundary differential campaign keeps set operators out of
bare and explicit table aliases while recognizing them as query boundaries.
`query::tests::compound_queries` covers duplicate multiplicity, NULL equality,
numeric common types, incompatible arity/types, lexical materialization order,
catalog shadowing, unused-CTE validation without evaluation, empty typed
results including UUID-returning scalar functions, top-level and branch
ordering/limits,
intermediate-row and blocking-memory refusal, and non-executing `EXPLAIN`
beside executing `EXPLAIN ANALYZE`. Root
`relational_sql::compound_queries` reopens checkpointed fixtures and reads the
same parameterized CTE/set query in Materialized/Materialized and
OutOfCore/DemandPaged modes. These statement-scoped ephemeral relations never
enter WAL, checkpoint or publication state. Replay with
`cargo test --locked -p hawdb-sql-syntax --lib`,
`cargo test --locked -p hawdb-sql --lib`,
`cargo test --locked -p hawdb-relational compound_queries --lib`, and
`cargo test --locked -p hawdb --lib compound_queries`. No new CI lane, fixture
amplification, profile or timeout is introduced.

PostgreSQL `VALUES`, derived-table, and bounded subquery compatibility
([#1864](https://github.com/nowledge-co/hawdb/issues/1864)) remains in the
existing SQL-syntax, SQL-lowering, relational-query, and root general-test
owners. Syntax tests pin VALUES query bodies, mandatory derived-table aliases
with optional column aliases, bare or `AS` aliases, and byte spans for
`EXISTS` and scalar/row `IN (subquery)`; non-WHERE subquery positions retain
their prior rejection class. The source-bound frontend manifest is re-audited
only for the exhaustive alias-boundary match arm; its SQL inventory and frozen
outcomes are unchanged. SQL lowering tests own dense parameters, internal
collision-free derived-table names, complete predicate trees, and nested query
visitation. `query::tests::compound_queries` covers VALUES type unification,
NULLs and duplicate multiplicity, derived aliases and catalog-name collision,
correlated and uncorrelated EXISTS/NOT EXISTS, scalar and row IN/NOT IN,
empty and NULL truth tables, lexical alias shadowing, multi-level qualified
correlation, arity/type errors even when the outer scan is empty, CTE liveness
through a subquery, and fail-closed row, payload, blocking-memory, and candidate
work budgets. Focused cases pin parameterized EXISTS bounds, projection
elision with bound target and ORDER BY columns, and cardinality-sensitive
DISTINCT and set operations. CTE cases check wildcard width and qualified
and unqualified column binding when local relations shadow catalog tables
or outer columns, including later CTE definitions and nested membership.
FROM-less global aggregates retain the group when their subquery predicate
filters out the implicit input. Scalar IN tests pin the transition
from cached scanning to hash membership under repeated costly probes, the
tracked peak and fallback under a tighter memory limit, and NULL after
promotion. Early hits stay on the scan and fit a candidate-work budget that
eager hashing would exceed. The suite also checks mixed-type comparisons.
Plain EXPLAIN describes the bounded subquery strategies. EXPLAIN ANALYZE reports the executed `SubqueryPredicateExec` and
identifies hash membership when used. Root `relational_sql::compound_queries`
checks name binding before empty outer scans and AND/OR short-circuiting,
including correlated, nested and CTE references with lazy unused targets.
Paired evaluated and short-circuited EXISTS cases cover comma JOIN visibility
and outer column capture, recursively inferred seed columns, and WITH query
ORDER BY resolution against output names.
Its persistent cases checkpoint, reopen and re-run derived/VALUES/subquery reads in
Materialized/Materialized and OutOfCore/DemandPaged modes. Derived tables and
subquery results are statement-scoped only and never enter WAL, catalog, or
checkpoint state. Replay with `cargo test --locked -p hawdb-sql-syntax --lib`,
`cargo test --locked -p hawdb-sql --lib`, `cargo test --locked -p
hawdb-relational compound_queries --lib`, and `cargo test --locked -p hawdb
--lib compound_queries`. No new CI lane, profile, fixture amplification, or
timeout is introduced.

PostgreSQL bounded recursive CTE compatibility
([#1865](https://github.com/nowledge-co/hawdb/issues/1865)) remains in the
existing SQL-syntax, SQL-lowering, relational-query, and root general-test
owners. Syntax and owned-IR tests preserve `WITH RECURSIVE`, dense parameters,
the non-recursive seed, and top-level `UNION`/`UNION ALL` recursive term without
reparsing. `query::tests::compound_queries` covers working-table iteration,
user depth predicates, cyclic graph closure, `UNION` global deduplication,
`UNION ALL` duplicate preservation, NULL equality, empty seeds, preceding
non-recursive CTEs, arity/type/shape errors, and fail-closed iteration,
working-row, cumulative-work, cumulative row-read, result-row/payload, and
blocking-memory limits. Recursive rounds carry forward hydration and
row/index-read allowances instead of resetting the statement budgets.
Plain `EXPLAIN` reports `RecursiveUnionExec`, the working-table strategy, and
the 1,024-iteration hard ceiling without executing; `EXPLAIN ANALYZE` and the
typed read profile report actual iterations, peak working rows, retained output
rows, and cumulative work. Root `relational_sql::compound_queries` checkpoints,
reopens, and re-runs recursive graph and parameterized depth reads in
Materialized/Materialized and OutOfCore/DemandPaged modes. The working and seen
relations remain statement-scoped and never enter WAL, catalog, checkpoint, or
publication state. Replay with `cargo test --locked -p hawdb-sql-syntax --lib`,
`cargo test --locked -p hawdb-sql --lib`, `cargo test --locked -p
hawdb-relational recursive_cte --lib`, and `cargo test --locked -p hawdb --lib
recursive_ctes_read_persistent_snapshots_after_reopen`. No new CI lane, profile,
fixture amplification, or timeout is introduced.

Checked candidate exhaustion ([#1713](https://github.com/nowledge-co/hawdb/issues/1713))
is owned by `candidate_evidence::consumption::tests` in the existing Search unit
feature matrix, including `//crates/search:hawdb_search_tests`. Text cases
require `full-text-search`; vector/hybrid cases additionally require
`vector-search`; typed refusal diagnostics run in every profile. Two-document
resident and persisted out-of-core fixtures distinguish completed empty queries
from bounded windows, offsets, restricted ranking, unavailable/unknown
retrievers and ANN candidate generation followed by raw reranking.
Six-document fixtures also cover lossy lexical term reduction through resident,
retained-generation and persisted readers, unchanged `MostSelective` controls,
exact-vector hybrid requests, and preservation of bounded results on refusal.
The persisted cases run with and without runtime admission, retaining query
memory metrics and typed working-memory refusal alongside the coverage checks.
The public facade assertions extend `//:hawdb_fallible_search_contract_tests` and
`//:hawdb_fallible_search_contract_minimal_tests` in their existing CI owners.
Snapshot and exact-vector owners retain their existing assertions while
explicitly choosing bounded coverage for top-k. Compile-fail documentation
rejects direct hit-field access through the sealed output.
The compile-fail examples also reject host assembly of a result with an
unrelated request. They have manual ownership: replay with
`cargo test --locked -p hawdb-search --doc SearchCandidateOutput` and
`cargo test --locked -p hawdb --doc SearchProjection::search_candidates`.
Replay the Search family with `--test_arg=candidate_evidence::consumption::`.
No lane, profile, timeout or performance gate changes. See the
[checked consumption contract](specs/CHECKED_CANDIDATE_EXHAUSTION.md).

Mem query-shaped compatibility (`nowledge-co/mem#9338`) is owned by
`api::tests::mem_query_contract` in `//:hawdb_unit_general_tests` (the existing
required native general lane). The finite fixtures cover C1-C5 execution,
NULL/type/arity errors, Entity multiplicity, Space isolation, atomic constant
multi-binding SET, alias ordering, missing bindings, operation/output-memory
refusal, transaction rollback, temporal range preservation (including equal-instant
UTC-offset tie-breaks) and WAL-backed
close/reopen. They retain read CASE/UNWIND, OPTIONAL MATCH aggregation and SQL
comparison controls. Replay `cargo test --locked -p hawdb --lib mem_9338 --
--test-threads=1` or the owning Bazel target with `--test_arg=mem_9338`.
The immutable 1,427-case migration corpus is unchanged; explicit stage overrides
now qualify `mem-0361` and `mem-0420` with supplied parameters, while preserving
historical counts and missing-parameter errors. Core text-scalar and storage
minimum-preservation cases use the existing component test owners.
No new execution lane, profile, fixture amplification or timeout is introduced.
See [the contract and explicit SQL scope](specs/MEM_QUERY_COMPATIBILITY_9338.md).

Snapshot-bound typed Search candidates (`nowledge-co/hawdb#1567`) extend
`embedded_store_app_read_snapshot_tests` in the existing
`//:hawdb_unit_general_tests` owner. The fixture places a Memory behind more
than `k` nearer Source vectors, including a Source with the same external ID,
and proves that projection `kind` filtering happens before vector Top-K while
returning qualified `kind`/`external_id` identities. Resident and out-of-core
projections must return the same hit and freshness epoch before same-snapshot
graph hydration. Separate guards cover cumulative candidate-plus-graph row and
payload refusal, caller cancellation, and graph-only snapshots without a Search
pin; the same task-context guard covers deadline refusal. Replay with
`cargo test --locked -p hawdb --lib typed_snapshot_candidates -- --test-threads=1`
or the owning Bazel target with
`--test_arg=typed_snapshot_candidates`. No new lane, profile, fixture
amplification or timeout is introduced.

Request-level exact vector candidates (`nowledge-co/hawdb#1692`) live in
`embedded_store::exact_candidate_tests` in the same
`//:hawdb_unit_general_tests` owner. A 480-row, 8-dimension resident and
out-of-core fixture interleaves Source rows with `kind=memory` rows. Default
out-of-core snapshot reads must report DiskANN `graph_distance` candidates and
resident reads the adaptive `compression_disabled` scalar scan (already exact);
exact snapshot and handle reads must equal an independent brute-force cosine
top-k (IDs and score bits), report `exact_vector_search`, and keep hybrid
vector scores raw. Projection-level entry points cover the same equality and
refuse a 4 KiB working budget, and out of core a page window above the
admitted score entries, with a typed `ResourceBudgetExceeded` error (variant,
resource and budget asserted, #1748); snapshot reads refuse a 4 KiB
`query_memory_bytes` with a typed `MemoryBytes` error; exact plus an effective
compressed mode is refused. Request admission and report guards are in
`candidate_evidence::boundaries` (`//crates/search:hawdb_search_tests`). Replay
with `cargo test --locked -p hawdb --lib exact_candidate_tests` or
`--test_arg=exact_candidate_tests`. No new lane, profile or timeout.

Embedded out-of-core candidate working memory (`nowledge-co/hawdb#1722`) lives
in `embedded_store::out_of_core_working_memory_tests` (same
`//:hawdb_unit_general_tests` owner), reusing the #1692 fixture. At the
smallest admission serving text and windowed exact hybrid snapshot reads
(measured at 256 MiB), those reads succeed within the charge while an
unwindowed exact hybrid read is refused with a typed `MemoryBytes` budget
error; exact and default vector-only reads, whose blocking vector state
(~2.8 MiB here) exceeds both, succeed within the exact read's measured
admission. (Before #1917 `stream1` hydration charged a ~2.5 MiB decoder window
to every text and hybrid page, so one admission covered all three.) At 256 MiB every mode succeeds with a
nonzero `query_memory_peak_bytes` within admission, through both snapshot and
handle. `out_of_core::tests::admitted_working`
(`//crates/search:hawdb_search_tests` and the FTS+vector profiles) asserts with
the live-allocation allocator, not RSS, that the charged peak covers the live
working set (excluding the caller-owned result), that refused queries never
allocate beyond their admission, that exact hybrid is refused one byte below
its charged peak, and that at 20,000 eligible documents exact vector-only and
unwindowed exact hybrid charge between 1x and 2x their live working bytes.
`snapshot_exact_vector_capacity_is_served_and_refused_above` builds 384- and
1024-dimension out-of-core projections at an 8 MiB admission and requires
`EmbeddedReadSnapshot::exact_vector_search_capacity` to equal the duplicate-ID
cap (32,768), an exact vector-only read of exactly that many eligible
documents to succeed and one more to fail with a typed `MetadataEntries`
budget error;
`snapshot_exact_vector_capacity_is_served_and_refused_above_for_resident_reads`
picks the smallest resident admission whose snapshot capacity is exactly 1,500
eligible documents, serves that many untruncated and refuses 1,501 with a typed
`MemoryBytes` budget error (#1748).
`out_of_core::tests::out_of_core_exact_vector_window_and_hydration_caps_are_typed_budget_errors`
(`//crates/search:hawdb_search_tests`) covers the out-of-core page, rank-window,
uniqueness and hydrated-document caps of exact reads.
Caller-mistake refusals are not storage faults (#1754):
`out_of_core::tests::out_of_core_offset_and_limit_overflow_is_a_semantic_error`
asserts `Semantic` for an overflowing `offset + limit` on full and candidate
reads, `public_hydration_preserves_order_budgets_and_old_reader` asserts
`Semantic` for duplicate hydration ids, and
`hydration_byte_refusal_preserves_the_complete_operation_budget` asserts a
typed `MetadataEntries` refusal naming
`SearchOutOfCoreConfig.max_hydrated_documents` for over-limit hydration by id
and mutation-target loading (all `//crates/search:hawdb_search_tests`).
The remaining caller mistakes follow (#1767):
`public_hydration_preserves_order_budgets_and_old_reader` asserts `Semantic`
for an unknown hydration id and `Storage` for the same id on the hit-hydration
loader; `hydration_byte_refusal_preserves_the_complete_operation_budget` asserts
owner `search hydration by id`;
`resident_access_control_caller_mistakes_are_semantic_errors` and
`out_of_core::tests::out_of_core_access_control_caller_mistakes_are_semantic_errors`
assert `Semantic` for a policy-epoch mismatch and each invalid access-control
context (`acl` feature);
`out_of_core::tests::mutation_rabitq_budget_fallback_is_exact_observable_and_failure_specific`,
`required_rerank_preserves_checksum_budget_and_cancellation_guards` and
`candidate_ordinals_over_working_budget_are_a_typed_refusal` assert a typed
RaBitQ allowlist refusal naming the binding working-bytes option (all
`//crates/search:hawdb_search_tests`); and
`embedded_store::tests::embedded_handle_search_hydration_refuses_unknown_ids_on_both_paths`
(`//:hawdb_unit_general_tests`) asserts `Semantic` for an unknown id on the
resident and out-of-core embedded paths.
Lookup by id reports absent ids instead of refusing them (#1786):
`public_lookup_reports_missing_ids_and_keeps_damage_a_storage_error` asserts
request order for present and never-published ids, `Semantic` for duplicates,
a typed `MetadataEntries` refusal with owner `search lookup by id` naming
`SearchOutOfCoreConfig.max_hydrated_documents`, and `Storage` for a listed id
whose payload checksum fails; and
`out_of_core::tests::mutation_visibility_matches_merged_reads_for_delete_and_replace`
asserts that a document deleted by mutation-run visibility is missing from
lookup and `Semantic` for hydration by id (both
`//crates/search:hawdb_search_tests`). In `//:hawdb_unit_general_tests`,
`embedded_store::tests::search_projection_document_lookup_tests::lookup_reports_present_deleted_and_never_published_ids_on_both_paths`
deletes a document through the graph and catch-up and asserts, on the
resident and out-of-core paths, that `EmbeddedReadSnapshot` lookup reports it
and a never-published id missing, that hydration by id refuses the deleted id
with `Semantic`, and that duplicates are `Semantic`;
`lookup_is_charged_to_the_snapshot_row_and_payload_budgets_on_both_paths`
asserts the snapshot row and payload refusals; and
`out_of_core_lookup_count_refusal_names_max_hydrated_documents` asserts the
reader count cap through the snapshot.
Replay with `cargo test --locked -p hawdb --lib out_of_core_working_memory`
and `cargo test --locked -p hawdb-search --lib admitted_working`. No new lane,
profile or timeout.

Out-of-core reader refusal typing (`nowledge-co/hawdb#1842`) stays in the
existing core, search and binding owners. `runtime_io_wave_tests` in
`//crates/core:hawdb_core_tests` proves direct and `io::Error`-wrapped I/O-wave
reservation refusals remain typed while stops remain `RuntimeTaskStopped`.
`build_memory::read::tests::borrowed_reader_refuses_an_unbound_task_before_range_allocation_or_io`,
its vector-reader companion, and
`out_of_core::admitted_root::tests::admitted_root_preserves_io_wave_reservation_refusal`
in `//crates/search:hawdb_search_tests` force the 1/0-slot mismatch before
native work. `mutation_working_budget_rejects_combined_runs_before_second_decode`
and `out_of_core_mutation_working_budget_is_enforced_only_for_mutation_closures`
assert the complete `ResourceBudgetExceeded` identity for
`max_mutation_working_bytes`. The existing Python/FFI error-test targets check
their public kinds and fields. Replay with `cargo test --locked -p hawdb-core
runtime_io_wave_tests`, `cargo test --locked -p hawdb-search --all-features
io_wave_reservation`, and the binding error-test commands; no fixture, lane,
profile, timeout or retry changes.

The same Mem query owner also covers PR 1504 review optimizations: invariant
regexp_replace validation on empty scans, cache rebinding across pattern and
replacement values (including an invalid-pattern failure), row-dependent patterns,
Unicode whitespace/zero-width Space isolation, adjacent SET row budgets and
aliased writes after a selector property changes. Core `string_function` tests
prove prepared row evaluation does not recompile or mutate source-only cache
owners and that output admission precedes materialization. Literal/parameter
patterns use the existing source-only regex cache lifecycle; dynamic patterns
retain their evaluator path. Replacement sizing admits every piece before a
single exact buffer allocation. Query memory/work caps and mutation atomicity
remain required. Existing fixtures and execution lanes are retained.

Cypher scalar-expression regex matching (`nowledge-co/hawdb#1550`) extends the
existing expression-function and regex-cache owners without adding a target or
lane. `hawdb-cypher` parser tests retain direct-property `=~` and cover generic
string functions, parameter left operands, and parenthesized property/literal
operands, including keyword-shaped parameter names and property keys;
`api::tests::expression_functions` in `//:hawdb_unit_general_tests` covers the
same dispatch paths plus literal and parameter patterns, NULL propagation across
NOT/AND/OR, repeated left/pattern rebinding through success and typed failure,
invalid regexes, deterministic instance fingerprints and exact cache variants,
direct-property compatibility, durable reopen and concurrent reads. The
plan-cache requested-allocation oracle
keeps both property and scalar-expression regex programs source-only while
retained and execution-owned after binding. Replay with `cargo test --locked -p
hawdb-cypher parses_regex_match`, `cargo test --locked -p hawdb --lib
scalar_expression_regex -- --test-threads=1`, and `cargo test --locked -p
hawdb-plan-cache --test template_retention -- --test-threads=1`. A reviewed
44-row parser transition fixture preserves the immutable historical rejection
oracles. Shiro adds generic-function and keyword-identifier positive parser
seeds, a typed plan-differential shape that alternates literal/parameter
patterns, and capability-model references for matching plus
invalid-pattern/non-string refusals. Replay with `cargo test
--locked --manifest-path tools/shiro/Cargo.toml --lib scalar_regex` and the
existing Bazel fuzz suites. Existing regex validation limits, query work/memory
admission and cancellation checkpoints are unchanged; no new target or lane is
introduced.

[Bazel exclusive test scheduling](https://bazel.build/reference/be/common-definitions#common.tags)
places this owner after build activity and non-exclusive tests.
`//crates/executor:hawdb_executor_unit_tests` retains its full ordinary unit-test
inventory and its original default size/deadline, using one `exclusive` target
rather than another executable or a reduced filter. The existing staged-mutation
endpoint oracle keeps all 3,000 Person nodes, duplicate/missing/wrong-type rows,
both index modes, four endpoint-pattern forms and exact reference comparisons.
PR 1504 check run 125124334072 timed out while this oracle was still running;
the visible tail also shows concurrent compilation. The complete remote BEP
was not obtained, so no precise remote per-case duration or speedup is claimed.
At source `1ea024e038`, the complete local owner ran 595 passing/16 existing
ignored cases in 33.124 seconds including runner overhead; an isolated exact
replay passed in 15.42 seconds. Local compile-cache hits are separate from these
execution measurements. The isolation preserves Cargo/Bazel feature selections
and the current fixture, assertions, timeout and compilation profile; external
machine contention remains possible. Replay the existing owner with
`bazel test //crates/executor:hawdb_executor_unit_tests`.

Compressed histogram ownership stays in existing lanes:

- `//crates/core:hawdb_core_tests`: `histogram::tests` owns MCV/residual mass,
  population versus sample NDV, NULL/missing, monotone extreme numeric ranges
  and exact string bucket endpoints.
- `//crates/storage:hawdb_storage_tests`: `statistics::distribution::tests`
  owns deterministic row sampling, byte/target refusal and optional codec
  validation. External refresh's independent legacy bag/set oracle additionally
  verifies duplicate-preserving row counts and sample mass when the budget admits
  a distribution, keeping its deliberately inconsistent relationship-population
  fixture ineligible. Existing cooperative statistics cases compare the new maps,
  including late unsupported-value exclusion and cancellation/retry.
- `//crates/optimizer-graph:hawdb_optimizer_graph_tests`: catalog distribution
  cases cover shared node/relationship skew estimates, NULL-aware complements,
  duplicate IN values, exact point-count precedence and COW statistics snapshots
  shared by query-local overrides.
- `//crates/plan-cache:hawdb_plan_cache_tests`: statistics marker rebinding and
  scalar-count/payload refusal. Existing physical-key retention measurement
  includes statistical bindings under its unchanged isolated owner.
- Existing root plan-cache tests check equal-frequency MCV point classes,
  distinct hot/cold/unobserved classes, generic range templates and the unchanged
  ACL scope-rebinding cache contract. The 8-KiB external recovery fixture compares every legacy field
  and separately checks optional distribution omission versus materialized rebuild.
- `//:hawdb_unit_general_tests`: `api::tests::compressed_histogram` owns hot/cold
  physical-cache variants and complete results, update/delete with old readers,
  external refresh, missing values and checkpoint reopen. Minimal/default
  selections use the existing general owners.

No CI lane or compilation profile changes. Local replay filters are
`histogram::`, `statistics::distribution::`, `catalog::distribution::`,
`statistics_bindings_` and `api::tests::compressed_histogram::` in their respective
Cargo library packages. See [the model and bounds](COMPRESSED_HISTOGRAMS.md).

The optimizer-graph joint-statistics owner also covers a residual filter above
HashJoin when either or both marginal key NDVs are missing. Single-key and
multi-key predicates retain the existing default selectivity; compatible
marginals still avoid double counting an already-estimated hash key. Replay:
`cargo test --locked -p hawdb-optimizer-graph --lib unknown_hash_key_ndv_preserves`.

Joint graph statistics extend the existing
`//crates/optimizer-graph:hawdb_optimizer_graph_tests` owner with bounded,
unordered catalog key sets, invalid/stale/sampled/incomplete statistics,
correlated/independent reference populations, conditional access coverage,
duplicate bindings, NULL-bearing grouping, alias scope, optional rebindings,
single-key hash intermediates and selected-trace provenance. Replay with
`cargo test --locked -p hawdb-optimizer-graph --lib`. Root
`api::tests::joint_ndv_statistics` covers exact rows in auto/memo/direct modes,
pinned readers, warm cache reuse, correlated/independent/skewed keys, NULLs,
duplicate join pairs, optional unmatched rows and deterministic tied sort windows.
It belongs to `//:hawdb_unit_general_tests`; the supported minimal replay is
`cargo test --locked -p hawdb --no-default-features --lib --
api::tests::joint_ndv_statistics:: api::tests::aggregates::
api::tests::statistics:: --test-threads=1`. The default-feature replay omits
`--no-default-features`. Executor `transform::tests::limit_admission` is owned by
`//crates/executor:hawdb_executor_unit_tests`; it checks selected-window payload
admission, skipped wide rows, exhausted offsets and one-byte-deficit refusal.
Replay the complete unchanged transform family with `cargo test --locked -p
hawdb-executor --lib transform::tests`. The root integration keeps a changed
Sort plus LIMIT choice within a 2-MiB query budget. Existing batch/payload and
query ceilings remain enforced. See [the estimation contract](QUERY_JOINT_STATISTICS.md).
The manual `joint_ndv_planning` benchmark is local-only; no test lane, feature
matrix, timeout or compilation profile changes.

The same optimizer owner checks MATCH seed/target correlation, complete versus
sparse/invalid joint populations, and MCV/exact-point precedence. Catalog
controls retain the 32-group cap and ambiguity/staleness rules, share the
immutable view across query overrides and retain one label key per label.
The ignored `joint_key_lookup_measurement` compares the former owned-key
lookup with the four-key borrowed stack path, checking equal results and
reporting retained label keys. Replay with `cargo test --locked --release
-p hawdb-optimizer-graph --lib joint_key_lookup_measurement -- --ignored
--nocapture --test-threads=1`. Metadata-only timings do not qualify query latency
or process RSS; collection and persistence lanes are unchanged.

`//:pypi_publish_script_test` belongs to the required root
`//:hawdb_unit_tests` aggregate. It executes the publisher workflow's Python
preflight and registry verification with temporary distributions and mocked
PyPI responses. It covers publisher-created attestation sidecars, frozen
pre-upload hashes, incomplete or conflicting uploads, delayed visibility and
network failures without credentials, uploads or real sleeps.
The same owner checks that packaging explicitly selects the installed Rust
toolchain and that its override, installer and wheel builder agree with
`rust-toolchain.toml`, preventing release preparation from requesting development
components again. Replay with
`bazel test //:pypi_publish_script_test`, or
`python scripts/pypi-publish.test.py` with `packaging` installed. Actual Trusted
Publishing and public-install smoke verification remain release-workflow gates.

The plan-cache retention family uses
`//crates/plan-cache:hawdb_plan_cache_tests` for weighted LFU total/per-entry
limits, zero budgets, overflow, replacement and spare table-capacity accounting.
`//crates/plan-cache:hawdb_template_retention_tests` is its independent native
requested-allocation oracle: logical and physical CASE templates at 20/100/512
candidates, nested values, source-only regex templates, temporal projections with a boxed duration parameter and byte-driven churn must retain no more requested
heap than their conservative charges. The observer is thread-local and runs as
one test; requalify its standard-library layout assumptions on toolchain
changes. Replay with `cargo test --locked -p hawdb-plan-cache --test
template_retention -- --test-threads=1`. Requested heap excludes allocator
rounding and caller-owned in-flight copies; these checks are not RSS or latency
benchmarks. The facade's `api::plan_cache::retention_allocation` oracle belongs
to `//:hawdb_unit_general_tests`: it observes complete private cache keys,
physical IR, traces, shared metadata, proof-schema table/property IDs and EXISTS
strings, both scoring-key forms and table capacity
at 20/100/512 candidates, owned row-bound/nested list and path expressions, UNWIND source payloads, boxed shortest-path
descriptors with spare string capacities (Any/All selection), temporal literals,
thousands of boxed durations, temporal-function arguments, map literals and boxed
property access, and byte-driven eviction. Its thread-local
observer is enabled only in that one unit test. Replay with `cargo test --locked
-p hawdb --lib retention_allocation -- --test-threads=1 --nocapture`.
The same existing root owner covers `simple_case_dispatch` physical cache hits,
changed parameters, folded guards, lazy/cached errors, result budgets,
cancellation, zero/tiny cache-budget refusals and accepted/refused admission traces;
`query_observability` checks regex source-template hits beside a hot plan.
`knowledge_label_regex_memory_connections` retains its original physical-hit,
complete bounded-query result, snapshot and budget/error assertions. Core regex
and independent allocation tests prove that execution compilation neither lives
in nor grows the source-only cache owner.
Its vector-procedure pipeline check preserves default-feature cache bypass
and minimal-feature capability refusal before any cache lookup or bypass.
Run those filters with default and `--no-default-features` configurations.
Existing target profiles and execution lanes are unchanged.

`cargo build --locked --release --bench physical_plan_cache` builds the manual
embedded CASE cache benchmark. It covers cold/reused/fresh-handle reads at
20/100/512 candidates, scope and body scaling, complete result parity and a
separate qualification-feature allocation/preparation observer. It adds no
benchmark CI lane. With no arguments it runs a small 20-candidate, 512-row,
three-repeat smoke using the same complete-result assertions. Explicit arguments
retain the measured experiment sizes. Procedure, source-bound measurements and the per-read-handle
reuse limitation are in the [physical cache report](benchmarks/physical_plan_cache_macos_2026_10_31/README.md).

`//:storage_tla_evidence_script_test` belongs to the required root
`//:hawdb_unit_tests` aggregate. It validates the actual checked-in TLA model
inventory through `scripts/check-storage-tla.sh --manifest-json` before running
the synthetic evidence/negative fixtures. Its runfiles include every root-level
model and config plus the manifest, so unsorted/duplicate entries, undeclared
models and missing pairs fail before merge. This inventory step neither downloads
tools nor runs TLC; the existing postsubmit TLA lane retains model checking,
mutant rejection and retained-evidence verification. The existing moderate script
timeout is unchanged. Replay with `bazel test //:storage_tla_evidence_script_test`
or `bash scripts/check-storage-tla.test.sh`.

`embedded_store::tests::catch_up_admission_tests` belongs to the existing root
`//:hawdb_unit_general_tests` owner. Its two guards each exercise full-residency
and incremental projection dispatch with one explicitly configured governor.
A retained Background physical I/O wave must not reject caller-selected
Foreground catch-up; existing Background APIs still refuse. A saturated
Foreground lane must refuse before hydration and succeed after release. The
fixtures retain durable projection and permit-refund assertions, keep automatic
maintenance enabled, and do not use sleeps or admission retries. Initial task
refund is observed before opening the automatic-maintenance owner; global
admission counters are not assumed stable while that worker can run. Local replay:
`cargo test --locked -p hawdb --lib catch_up_admission_tests -- --test-threads=1`.
See [caller-priority catch-up](https://github.com/nowledge-co/hawdb/issues/1306).

Admission-time host refresh ([#1879](https://github.com/nowledge-co/hawdb/issues/1879))
uses the existing `//crates/qos:hawdb_qos_tests` and root
`//:hawdb_unit_general_tests` owners. QoS `runtime::host_refresh_tests` drive a
governor built by `detect` over a test-only scripted host whose samples are
counted: admission clears a Critical snapshot after recovery and sets it at
onset, samples at most once per interval (production interval 1 s, the
detection itself counting as the first sample), and an explicit refresh both
samples at once and defers the next admission sample. Pinned detected
governors and caller-supplied `new` snapshots are never re-sampled, even after
an explicit refresh; concurrent admission and refresh do not deadlock. Root
`embedded_store::tests::stale_memory_pressure_tests` set a Critical snapshot on
a real `open_with_options` handle and retry
`advance_search_projection_source_epoch` unchanged for up to 3 s until it is
admitted; they use the real host detector and skip their assertion if the test
host itself is under critical memory pressure. No new lane, profile or timeout.
Replay with `cargo test --locked -p hawdb-qos --lib host_refresh_tests` and
`cargo test --locked -p hawdb --lib stale_memory_pressure_tests`.

Synchronous admission waits ([#1947](https://github.com/nowledge-co/hawdb/issues/1947))
use the existing `//crates/qos:hawdb_qos_tests`, core and root
`//:hawdb_unit_general_tests` owners. QoS `runtime::blocking_admission_tests`
drive `RuntimeGovernor::admit_waiting` on a one-CPU governor: a parked caller is
admitted after a release; a later Foreground waiter precedes an unaged
Background one (its enqueue time is pinned so slow hosts cannot age it); an
aged Background waiter wakes itself without a release; same-priority waiters
are FIFO and an immediate request yields `queued_ahead` to a queued waiter
even with free capacity; an aged queued Background waiter makes an immediate
Foreground request yield by default but not under strict Foreground precedence
(`set_foreground_preempts_queued_background`), while an immediate Background
request always yields; a
short-deadline Foreground waiter takes the slot a running Background task
releases ahead of a queued Background waiter and its trace records the queued
time; the admission deadline returns the retryable refusal with `waited`; an
unsatisfiable request is refused without queueing (`waited` absent); and
cancellation or the task deadline while queued return the typed stop. Three or more aged Background
waiters overtake one short-deadline Foreground waiter at most once (default
and strict precedence), a later Foreground waiter may again be overtaken once,
and an immediate request yields `queued_ahead` only when it competes with the
selected waiter for a scarce resource (checkpoint-like maintenance passes a
waiter short of Foreground I/O but not one short of the only CPU; on two
CPUs it passes a waiter short only of I/O while a writer holds the other
CPU); a waiter short of process resident memory is not overtaken by small
memory-reserving requests; and a Background-ranked waiter in the Foreground
pool is ordered behind users and ahead of Background-ranked immediates without
taking the Background pool. Every case leaves the queue empty. The unit-test build raises the bounded re-check
interval to 60 s, so the 20 s completion bounds prove signal wake-ups rather
than polling. Core `cancellation::tests::admission_policy_*` pin the
task-context defaults, scoping and shared admission trace. Root
`embedded_store::admission_wait_tests` open a handle on a one-CPU governor
(one Background task): the default context still refuses at once with no
`waited`; Background reads and queries run in the Background pool; a waiting
bounded read is admitted after release and traced; the wait deadline (with
`waited`), cancellation and the task deadline return their typed errors;
queued statement transactions and typed maintenance hold no store guard (a
third thread takes the write guard within the bound); a reader queues behind an
open transaction. Host-shaped loops: a waiting Foreground writer completes 300
commits beside a greedy immediate Foreground reader; waiting reader and writer
alternate FIFO; a waiting reader completes 100 reads beside two greedy readers
saturating a one-slot I/O depth on seven CPUs; on a governor with strict
Foreground precedence a user read is admitted while a Background replay is
queued past aging (by default it yields `queued_ahead`) and a Background shadow
read yields `queued_ahead`; a waiting Background replay completes 300 commits
beside a greedy Background shadow reader; greedy user reads never see
`queued_ahead` from a queued Background replay; a short-deadline Foreground mailbox read is
admitted when a Background task releases the CPU; a Background shadow search
(`search_candidates_with_report_context`) queues on a held Background pool while
the Foreground search runs, then completes and is traced; and a Background shadow
reader beside a Foreground writer paced 1 ms apart never refuses the writer
while the reader progresses. `admission_wait_tests::recommended_tiering`
(feature `background-maintenance`) runs the recommended host tiering on a
durable four-CPU handle with the default one-task Background pool and 20 ms
automatic checkpoints: a Background-ranked replay writer commits 100 times
beside two Background-ranked shadow readers that hold each read open for 20 ms
and a greedy user reader; checkpoints keep completing, users never see
`queued_ahead`; the same holds for a writer given
`with_admission_priority(Background)`. Parked writers are covered by
`automatic_checkpoint::tests::headroom::queued_callers`: a real commit waits for
the paused checkpoint owner near capacity, with the writer on four CPUs at the
default Background limit, beside a long shadow read, and on two CPUs with a
caller queued for I/O; the owner's first attempt must be admitted and the commit
must succeed. Root
`api::tests::checkpoint_beside_queued_waiters` (feature
`background-maintenance`) open a durable database with a 20 ms automatic
checkpoint age on a four-CPU governor with one Foreground I/O slot and write
until automatic checkpoints complete: with a waiter queued for the held I/O
slot, beside three callers that keep re-queuing for it, and on two CPUs while
writer A holds one CPU and the I/O slot and B is queued; before the
contention rule the checkpoint was refused `queued_ahead` indefinitely. Only
that pacing and one 150 ms aging pause sleep; no new lane, profile or timeout.
Replay with `cargo test --locked -p hawdb --all-features --lib
checkpoint_beside_queued_waiters`,
`cargo test --locked -p hawdb-qos --lib blocking_admission_tests`,
`cargo test --locked -p hawdb-core --lib admission_policy` and
`cargo test --locked -p hawdb --lib admission_wait_tests`.

Idle-governor progress floor ([#2003](https://github.com/nowledge-co/hawdb/issues/2003))
uses the existing `//crates/qos:hawdb_qos_tests` and root
`//:hawdb_unit_general_tests` owners. QoS `runtime::progress_floor_tests` pin
an 8 GiB host snapshot: with 1 GiB available (256 MiB dynamic budget, 2 GiB
capacity) an idle governor admits one 256 MiB + 64 MiB Foreground typed-read
request and refuses a second concurrent one retryably (`memory_saturated`)
until the first releases; any active Foreground or Background permit disables
the floor; an idle governor also admits one Background request (including a Foreground
request lowered into the Background pool) above the dynamic budget (`nowledge-co/hawdb#2388`),
and never while any other request is active; an over-capacity request stays
non-retryable while exactly capacity is admitted; retained memory counts
toward capacity; the floor never admits more than sensed available memory
(64 MiB and zero headroom); a queued `admit_waiting` caller takes the floor
when the holder releases. `resource::tests::host_headroom_and_cgroup_limits_compose_at_admission`
now expects the floor for idle Foreground requests that fit capacity and
headroom; the zero-headroom and saturated-cgroup refusals are unchanged. Root
`embedded_store::admission_sizing_tests` open a handle on a pinned governor
sized like `default_embedded_runtime_governor` with Mem's 64 MiB result limit:
a bounded read snapshot, graph read snapshot, plain read transaction and
statement transaction are admitted with 1 GiB available (the reservation stays
`query_memory_bytes` plus the result limit); a concurrent read or transaction
inside the first read is refused retryably and succeeds once it ends;
an idle Background read is admitted and a Background read behind a Foreground read is refused
retryably; and a
floor-admitted sort exceeding a 16 KiB `query_memory_bytes` fails with the
same `ResourceBudgetExceeded` as within the budget. `HawDBRuntimeAdmission.tla`
models the floor and checks `BudgetOvercommitOnlyFromIdle`. No new lane,
profile or timeout. Replay with
`cargo test --locked -p hawdb-qos --lib progress_floor` and
`cargo test --locked -p hawdb --all-features --lib admission_sizing_tests`.

Typed admission fits a request into the governor capacity (`nowledge-co/hawdb#2003`).
`hawdb-qos` `runtime::fitted_request_tests` check `RuntimeWorkRequest::fitted_to_memory_capacity`:
a request that fits is unchanged, an oversized one is shrunk to half of the room (a quarter of
that half for results, the rest for working memory, so a Foreground and a Background request can run together), retained memory is never released and a
capacity below `MIN_FITTED_CAPACITY_BYTES` leaves the request to be refused. Root
`embedded_store::admission_capacity_fit_tests` pin a governor on a 512 MiB limit
(capacity 128 MiB, below the 320 MiB default reservation): the default config is fitted at
open and a typed read is admitted; a host-built store whose reservation is shrunk at
admission reserves half the capacity; a busy governor still refuses the shrunk request
retryably. The governor-level rule is unchanged (a direct `try_admit` above capacity stays
non-retryable); the shrink happens in the embedded typed admission only. Replay with
`cargo test --locked -p hawdb-qos --lib fitted_request` and
`cargo test --locked -p hawdb --all-features --lib admission_capacity_fit_tests`.

`embedded_store::tests::storage_pressure_tests` (`nowledge-co/hawdb#1725`)
belongs to the existing root `//:hawdb_unit_general_tests` owner. It opens a
durable handle with explicit checkpoints only and pins
`EmbeddedStoreHandle::storage_pressure_snapshot` to the `Database` snapshot
(ignoring only the wall-clock WAL age and filesystem free-space samples), both
with WAL debt and after a checkpoint. Under the root `test-support` feature,
like the other storage failpoint tests, the failpoint
`set_generation_reclamation_remove_failpoint` fails one obsolete checkpoint
deletion; the handle must report it as pending reclamation files/bytes and
`GenerationReclamationDebt` until the next checkpoint clears it. Default-feature
Bazel builds compile that case out. A reader held
across three checkpoints must report reader lag, obsolete bytes and retained
WAL generations without pending debt; after release and one more checkpoint,
reader lag and pending debt are zero and the main branch data directory holds
at most two `wal.*.hawdb` files.
Replay with `cargo test --locked -p hawdb --features test-support --lib
storage_pressure_tests -- --test-threads=1` or the owning Bazel target with
`--test_arg=storage_pressure_tests`. No new lane, profile, fixture
amplification or timeout is introduced.

`embedded_store::tests::schema_maintenance_tests` (`nowledge-co/hawdb#1739`)
belongs to the existing root `//:hawdb_unit_general_tests` owner. With
`background_maintenance = false`, it writes `Entity` nodes and `MENTIONS`
relationships schema-lessly (never `CREATE NODE TABLE`), some lacking the
property and some with an explicit NULL, and checks that no property descriptor
exists. It then declares `TYPE ANY DEFAULT 0.0` on both, observes `BACKFILL`
through `EmbeddedStoreHandle::property_schemas` and
`plan_schema_maintenance`, and drives `run_bounded_schema_maintenance(2)` over
several passes until no descriptor is in `BACKFILL`. A budget below the planned
validation estimate leaves `VALIDATING` unchanged, and the planned estimate
empties the plan. Absent keys are filled, explicit NULLs
and present values are kept, both descriptors reach `PUBLIC`, and the label
still accepts arbitrary undeclared properties. A reopen without a checkpoint
and a reopen after one preserve the fills and states. A second case pins
`CREATE PROPERTY` re-declaration: identical declarations return
`created: false`, while a changed default, type or nullability is a typed
`HawDBError::Schema { surface: Storage, .. }` refusal (Display text
`storage error: ...`) that leaves the descriptor unchanged and the handle
unpoisoned. Replay with `cargo test --locked -p hawdb --lib
schema_maintenance_tests`. No new lane, profile, fixture amplification or
timeout is introduced.

`embedded_store::tests::initial_import_checkpoint_tests` (`nowledge-co/hawdb#1707`)
belongs to the existing root `//:hawdb_unit_general_tests` owner. It pins the
split between resident-only `apply_initial_import_projection_delta` and the
full-rewrite `checkpoint_initial_import_projection`. Deferred and per-page
checkpointing yield identical documents, delta reports, and text and hybrid
hits (exact score bits), before and after reopen. A dropped store reopens at
exactly the last checkpointed generation and import epoch, including a crash
before any checkpoint and one in the last, largest gap of a doubling schedule.
Replay from the host's durable cursor (plus one already-durable page) matches an
uninterrupted run. A resume seeded from the persisted checkpointed input bytes
takes at most one more checkpoint than the uninterrupted run had left. A crash
between the resident snapshot replace and the generation manifest publish
reopens fail-closed, and a fresh re-import recovers. For 8 and 32 pages, a doubling schedule writes at most 3x
the final checkpoint in at most `log2(P) + 2` generations, while per-page
checkpointing writes at least `P / 4` final-size rewrites. The fixtures are
small temporary persistent projections (at most 640 documents, 8-dimensional
embeddings), take a few seconds, and add no lane, profile or timeout. Local
replay: `cargo test --locked -p hawdb --lib initial_import_1707 -- --test-threads=1`.
See [the contract](SEARCH_INITIAL_IMPORT_CHECKPOINT.md).

`embedded_store::tests::initial_import_checkpoint_tests::initial_import_1715_*`
(`nowledge-co/hawdb#1715`) belong to the same root `//:hawdb_unit_general_tests`
owner and cover the bounded-wait `*_with_admission` variants of the three
initial-import projection calls on a `background_task_limit = 1` governor:
slot-release completion (apply, checkpoint, and apply-and-checkpoint),
timeout/cancellation leaving pending counters and manifest bytes unchanged, and
concurrent contention with automatic graph checkpoints. Local replay:
`cargo test --locked -p hawdb --lib initial_import_1715 -- --test-threads=1`.

`embedded_store::tests::search_projection_rebuild_tests` (`nowledge-co/hawdb#1738`)
belongs to the existing root `//:hawdb_unit_general_tests` owner. It covers
`EmbeddedStoreHandle::rebuild_out_of_core_search_projection`. An old library
whose incremental projection cursor is below a two-entry change log refuses
catch-up; the rebuild into a new directory (with host-hydrated 8-dimensional
embeddings, a host-owned row, `HAS_LABEL` business labels in both directions
and a graph write committed during the scan) is stamped at the snapshot epoch,
verified, and leaves the old manifest byte-identical. Reopening on the new
directory catches up exactly the concurrent write, and the projection's
document digest and text, exact-vector and exact-hybrid hits (score bits)
equal an independent fresh build (resident full rebuild pushed through the
ordered writer). Cancellation mid-scan, a mid-scan stage image (not
openable), a target that appears before the no-replace install, a source that
drifts between the build and verification scans, an existing target and a
host-supplied epoch all leave no target and no stage (each precondition and verification refusal is asserted to be the typed `HawDBError::SearchProjectionRebuildRefused` with its `reason`, and cancellation stays `Execution`), and the old projection
reopens with its old contents; a leftover crash stage does not block a later
rebuild. The bounded-memory case rebuilds 2,500 documents of 8 KiB (20 MB) with a
24 MiB reservation and asserts, with the root unit binary's thread-local
live-allocation oracle (`api::test_allocation`), that live allocations through
the scan, external sort and build stay below the reservation and half of the
corpus. Search-crate owner
`out_of_core::generation_writer::unordered::replacement::tests::fresh_replacement_builds_an_absent_projection_and_refuses_an_existing_one`
covers the fresh-root unordered writer. The fixtures are small temporary
persistent graphs; no lane, profile or timeout is added. Local replay:
`cargo test --locked -p hawdb --lib search_projection_rebuild_tests -- --test-threads=4`
and `cargo test --locked -p hawdb-search --lib fresh_replacement`. See
[the contract](SEARCH_PROJECTION_REBUILD.md). Regression
`rebuild_host_rows_may_run_read_queries` (`SearchProjectionRebuildOptions::host_query_result_bytes`):
a host source that runs a Cypher streaming read inside `visit_host_rows` (the
read Mem's Thread metadata hydration uses) must succeed; with the reservation
forced to zero (mutation check) the rebuild fails with `runtime-admitted query
result reservation must be non-zero`. Replay: `cargo test --locked -p hawdb --lib rebuild_host_rows_may_run`.

`embedded_store::tests::search_epoch_advance_tests` (`nowledge-co/hawdb#1756`)
belongs to the existing root `//:hawdb_unit_general_tests` owner. It covers
`EmbeddedStoreHandle::advance_search_projection_source_epoch` on the resident
initial-import path and the incremental out-of-core path. Each path builds a
300-document corpus, advances across import-bookkeeping commits on
non-projection labels and a `DEFAULT` declaration, and asserts that the
generation file set is unchanged, every non-selector file keeps its inode and
length, and only the selector's bytes were written. Then:

- one `Memory` write in the range (and, incrementally, one `Memory` deletion)
  is refused with the typed `SearchProjectionEpochAdvanceRefused`
  (`ProjectionChanged`, never `Storage`), and so is a target before or beyond
  the current epoch (`RangeUnavailable`), including a `Memory` edit inside the
  range that was deleted after it;
- a two-entry change log trimmed by bookkeeping is refused as `ChangeLogGap`;
- Mem's `content_migration_state` upserts are allowed and counted
  (`allowed_relational_change_count`) only when declared with
  `with_non_projection_relational_tables`; an undeclared table and the empty
  default refuse, and empty, duplicate or `hawdb_` declarations refuse open;
- relabel statements (`REMOVE n:Memory`, `SET n:Other`) fail without
  committing;
- a concurrent graph writer (retrying `TransactionRetryRequired`) never slips
  a commit past an advance: each advance proves its exact epoch or refuses
  with a typed reason, and the final projection agrees with a rebuild;
- reopen keeps the advanced epoch;
- after incremental catch-up, the epoch and `SearchDocumentSetDigest` match
  `rebuild_out_of_core_search_projection`.

Search-crate owner `out_of_core::epoch_advance::tests`, in the existing
`hawdb-search` unit lane, covers the selector-only publication for resident
and out-of-core closures by file bytes and inode, and chained advances.
Injected aborts before and after the selector rename
(`ResidentCheckpointStep::EpochAdvance*`) reopen at exactly one epoch with
identical documents and hits. It also covers stale-reader conflicts and
resident `UncheckpointedChanges`. The fixtures are small temporary projections;
no lane, profile or timeout is added. Local replay:
`cargo test --locked -p hawdb --features test-support --lib search_epoch_advance -- --test-threads=4`
and `cargo test --locked -p hawdb-search --lib epoch_advance`. See
[the contract](SEARCH_PROJECTION_EPOCH_ADVANCE.md).

`embedded_store::tests::externally_owned_search_kinds_tests`
(`nowledge-co/hawdb#1814`) belongs to the existing root
`//:hawdb_unit_general_tests` owner. On the resident and the incremental
out-of-core path, with kinds declared through
`EmbeddedStoreOpenOptions::with_externally_owned_search_kinds`, it checks that
a graph-only update followed by changefeed catch-up leaves the host's document
byte-identical (embedding included), that a node delete removes it, that other
kinds stay graph-derived, that all six kinds can be owned at once, and that
reopen keeps the mode. The default open still replaces the document and writes
no record. A different set, including the empty set, is refused with the typed
`SearchProjectionOwnershipMismatch` without changing the record, and a removed
record is restored. The rows-required fence combines an immutable projection
incarnation with an epoch that grows within that incarnation. A stale
acknowledgement does not clear a newer epoch or a new incarnation, and read-only
opens report the token but cannot acknowledge it. A manufactured changefeed gap
(a change log of two entries) is recovered by the resident rebuild with metadata
repair and by the out-of-core rebuild. In both, documents of live nodes are
carried over byte-identical, and documents of nodes deleted during the gap are
dropped. Resident rebuild and repair raise the epoch; an out-of-core rebuild
publishes a fresh incarnation. When carry-over is made impossible by an
injected probe failure, owned documents are absent until the host re-pushes
them. A host delta applied during an out-of-core rebuild does not
fail verification, and the target publishes a fresh fence. Missing and corrupt
source rows states during an out-of-core rebuild are covered: the target uses a
fresh incarnation and rejects the retained source token. Unreadable records are
the typed `SearchProjectionOwnershipMarkerCorrupt`; a read-only reset is
refused, and a reset reopen rewrites both records with a fresh incarnation that
rejects the previous token.
Search-crate owners `projection_ownership::tests` and
`generation_cleanup::tests::cleanup_preserves_the_externally_owned_records`
cover the record format and cleanup preservation; `bindings/python`
`errors::tests::search_projection_ownership_mismatch_is_an_execution_error_with_both_sets`
and `search_projection_ownership_marker_corruption_is_a_non_poisoning_execution_error`
pin the binding mapping. The fixtures are small temporary stores; no lane,
profile or timeout is added. Local replay:
`cargo test --locked -p hawdb --lib externally_owned_search_kinds -- --test-threads=4`
and `cargo test --locked -p hawdb-search --lib projection_ownership`. See
[the contract](SEARCH_EXTERNALLY_OWNED_KINDS.md).

`embedded_store::projection_id_page_tests` (`nowledge-co/hawdb#1851`) stays in
the existing root `//:hawdb_unit_general_tests` owner. Resident and out-of-core
fixtures page the same mixed Memory/Source corpus, assert document-ID ordering,
exclusive cursors, kind filtering and path-specific generation tokens. The
resident mutation case proves a generation change is visible between pages
without the first page pinning its source. A live page raises governor retained
memory on both paths by exactly its UTF-8 ID and copied-cursor bytes and refunds
the charge on drop; both paths serve a page under a 64-byte payload cap that
cannot hold the complete projection. A 1 KiB governor refuses an oversized
page with typed `RuntimeAdmissionRefused(memory_saturated)`, and pre-cancelled
work returns typed `RuntimeTaskStopped`. The fixtures are small and add no lane,
profile or timeout. Local replay:
`cargo test --locked -p hawdb --all-features projection_id_page_tests`.

Search-crate owner `out_of_core::manifest_version::tests` (`nowledge-co/hawdb#1763`),
in the same `hawdb-search` unit lane, covers the selector version gate. A newer
selector is refused as the typed `UnsupportedStorageFormat`, never `Storage`,
through the decoder, `SearchOutOfCoreReader::open` and `SearchIndex::open`.
Damaged and version-inconsistent selectors stay `Storage`. Unversioned
selectors read and re-encode byte-identically. An epoch-advanced selector
round-trips at version 2, and a checkpoint or delta after it returns to
version 1. A new-generation build, an incremental update and a resident
checkpoint over a newer selector are refused with the typed error and leave it
byte-identical. Each refusal asserts `format() == SEARCH_PROJECTION_MANIFEST_FORMAT`;
`hawdb-core` `storage_format` tests pin the exported format constants. `bindings/ffi/src/error_tests.rs` and `bindings/python/src/errors.rs`
pin the binding kind. No lane, profile or timeout is added. Local replay:
`cargo test --locked -p hawdb-search --lib manifest_version`. See
[the policy](SEARCH_PROJECTION_MANIFEST_VERSION.md). These cases write
pre-#1917 envelope content artifacts so that versions 1 and 2 stay pinned.

Search-crate owner `out_of_core::content_blocks::tests` (`nowledge-co/hawdb#1917`),
in the same `hawdb-search` unit lane, covers block-framed content segments
([format](SEARCH_CONTENT_BLOCKS.md)). New generations write `blocks1` behind a
version-3 selector that a version-2 reader refuses with the typed error; every
document round-trips with one record per block and with several. Hydrating one
id reads the index and exactly one block (inflated bytes counted by a test
hook), three ids read three blocks, and text hits read at most one block each.
A damaged block fails only requests that read it, deep verification
(`verify_content_segments`) and whole-segment projection scans; a damaged index
fails every request in its segment. Reserved header fields, codecs,
dictionaries and newer layouts are typed refusals only behind a matching
digest; the unreleased text-record layout 1 and truncated, garbled and
non-tiling indexes are `Storage`. Binary records
(`content_blocks::records::tests`) decode to exactly the documents their text
lines decode to (tabs, newlines, `;`/`=` and non-ASCII in every string field,
empty fields, no/empty vectors, signed zero, subnormal and extreme
components), account `search_document_bytes` without decoding, and re-encode
as the canonical text lines byte for byte across 1-, 3-, 7-byte and 8-KiB
reads; the streaming record walk and in-place scan refuse wrong counts,
bounds, order, oversized ids and every truncation, and accept exactly the same
blocks for shuffled, duplicated, non-UTF-8 and prefix ids (the walk refuses
ids above the admitted header bytes and charges the ids it holds). Checksum-
valid blocks above 1 MiB holding several records with shuffled, duplicated or
non-UTF-8 middle ids are `Storage` through deep verification, a whole-segment
read that stops after its first line and hydration, while the intact block
passes all three
(`content_blocks::tests::streamed_blocks_validate_every_record_id_like_sparse_reads`).
A record above the
1-MiB buffered-block limit hydrates and deep-verifies through the streaming
re-encoder. An index whose boundary between two frames is moved (spans still
tiling the range, CRCs and inflated lengths recomputed) is refused by both a
streamed run and every single-block read. Deep verification of a ~4 MiB
document succeeds under a 3.5 MiB task reservation with a live-allocation peak
below it (15 MiB before the block-wise verifier) and is a typed `MemoryBytes`
refusal at 64 KiB. A task or query account that admits the streaming
decoder's context but not a large block's frame window is the typed
`MemoryBytes` refusal of that window, not `Storage`, through hit hydration, a
whole-segment read and deep verification
(`hydration::query::tests::a_refused_frame_window_after_an_admitted_decoder_stays_typed`).
Text-only hits are charged the bytes they hold (no stored
vector) through one count from selection to the cross-segment check and
`hydrated_bytes`: two hits sharing a segment and two hits split over two
segments are both refused between one and two hits' bytes and both served at
two, through `search_with_options` and `search_with_options_admitted`
(`hydration::tests::budgets::text_hit_budget_is_the_same_within_and_across_segments`).
Envelope
artifacts written as before #1917 still read and verify. The content cache
serves repeated reads without I/O, releases its pins, refuses admission above
its capacity without changing results, and never admits a damaged block.
Existing hydration, delta and budget cases assert block reads instead of
whole-segment reads. Power-loss and publication ordering are unchanged and stay
owned by the existing search segment qualification. No lane, profile or timeout
is added. Local replay:
`cargo test --locked -p hawdb-search --all-features --lib content_blocks`.

Search-crate owners `out_of_core::tests::value_summary_bounds`,
`out_of_core::generation_writer::artifacts::descriptor::tests` and
`document_encoding::descriptor::decode::tests` (`nowledge-co/hawdb#1746`), in
the same `hawdb-search` unit lane, cover bounded segment value summaries. A
body above the value or field bound omits the field's value set, at the exact
bounds and with Unicode lowercase growth. An omitted set never skips a segment
for `Eq`, `In` or `NotIn`, and filters on it return the same rows, while kept
sets and ranges still skip segments. A V4 generation requires selector reader version
4; readers of versions 1-3 refuse it with the typed error. The manifest-version
owner also covers all four stream1/blocks1 and complete/omitted-summary
combinations through epoch advance, short-field append and delete-only
publication, plus legacy version-2 and version-3 selector reopen. `value_summary_bounds`
covers the selector version of closures mixing `stream1` and `blocks1` segments,
compaction with a carried segment, and partitioned initial and delta
publication (`nowledge-co/hawdb#1958`). A V3 descriptor with
full bodies reopens with bounded summaries, and reader-retained value bytes and
admitted reader memory do not grow with the body length. No lane, profile or
timeout is added. Local replay:
`cargo test --locked -p hawdb-search --lib value_summar` and
`cargo test --locked -p hawdb-search --lib descriptor`.
See [the bounds](SEARCH_PROJECTION_MANIFEST_VERSION.md#segment-value-summaries).

The experimental [Windows directory-custody first packet](../scripts/windows-directory-custody-probe.ps1)
is owned by the narrowly path-filtered, same-repository
[Directory Custody Primitive Probe](../.github/workflows/directory-custody-probe.yml)
PR job on Windows2025. It is a falsification fixture for
[the captured-open investigation](https://github.com/nowledge-co/hawdb/issues/1291),
not a production SDK API or a default storage-qualification gate. Publishing or
synchronizing its PR executes native code, so exact-source review precedes that
publication. The packet retains one original GenericRead/shareWRITE|DELETE
directory owner; checks same/child-process sharing and unobstructed controls;
records separate original-object ReOpenFile and empty-name NtCreateFile
write-only open/identity/Flush outcomes; observes attribute-only equal identity;
and checks duplicate/last-handle lifetime. Its 18 cases permit at most 10 child
attempts, each 15s plus bounded termination/output collection, within a 10-minute
job. Setup/C#compile and native runtime costs are not measured yet; the runner
performs no Rust build. Artifacts keep source hashes, ABI/masks, OS/filesystem,
per-case progress, child logs and distinct negative/incomplete outcomes.
Local replay on Windows uses a fresh process and artifact directory:
`pwsh -NoProfile -File scripts/windows-directory-custody-probe.ps1 -OutputDirectory
<new-temp-artifact-directory> -ExpectedSourceRevision <exact-git-HEAD>`.
Exit 0 means a fixed primitive combination was observed with the packet controls;
exit 2 means both candidates were falsified or unqualified; exit 1 means harness or
cleanup failure. None qualifies cold-RO ACLs, independent cursors, relative child
IO, missing/foreign/reparse bindings, ordinary-client coexistence, role admission,
power-loss durability or full captured-open integration. These remain separate
required qualification; a candidate refusal is never relabeled SDK success.

The executor `spill::tests` family covers streaming binding encoding with a
full query-memory account, read/decode admission, exact disk quotas, nesting
preflight, short writes, I/O errors and scalar/nested/vector round trips.
`blocking::sort::tests` compares Sort/TopN tie order with and without spilling
and checks 16-KiB rows through bounded merges. The existing executor unit target
owns these regressions; replay with `cargo test --locked -p hawdb-executor --lib
spill::tests` and the `blocking::sort::tests` filter. The existing local-only
`//crates/executor:hawdb_sort_merge_account_fuzz_tests` campaign also exercises
adaptive buffers below an observed peak while preserving hard root refusal,
as well as the tie-order and wide-row controls. Test lanes, profiles and deadlines stay
unchanged; allocation microprobes do not establish end-to-end RSS or latency.

Native Decimal and shared numeric SQL execution (#1419) use the existing core,
SQL, SQL-syntax, plan-cache, relational, system-SQL, storage, executor and root
unit owners. Core tests check exact arithmetic, bounded parsing, midpoint-away
rounding, overflow, numeric identity/order and ordered-key encodings against
integer/rational comparisons. SQL tests check both frontends, prepared parameters,
CAST metadata and flat expression depth limits. Relational tests check exact
index boundaries, integer/Decimal joins, SUM/HAVING and atomic failed UPDATEs.
Root BIGINT mutation regressions cover NULL propagation, NOT NULL and numeric
type refusals, and unchanged rows after rejected assignments or overflow.
Vector scalar projection tests require an explicit DOUBLE fallback cast for
COALESCE and reject a mixed Decimal/DOUBLE call even on an empty table.
Native locking tests keep comparison bounds unrounded across both residency
modes. Serializable tests retain true incompatible-type and volatile-value
refusals while checking mixed BIGINT/DOUBLE results above 2^53, fail-closed
cross-domain key capture, and exact integral Decimal-to-BIGINT capture.
Storage and spill tests check raw scale, malformed/truncated payload rejection,
page projection and subsequent-record alignment. Cache keys distinguish equal
numeric values with different scales when cached results retain representation.
Root `api::tests::decimal` runs persistent SQL in both Materialized and OutOfCore
modes with demand-paged indexes, plus graph WAL/checkpoint reopen. Graph coverage
checks Decimal ranges with exact integer bounds, repeated-bound intersection,
IN, NULL, negation and ORDER BY with scalar/composite indexes in both residency
modes. Zone maps, source summaries and range-block envelopes must not prune
matching Decimal rows using incomplete mixed-numeric extrema. Mixed temporal
and Decimal records pin distinct value kinds and WAL/checkpoint/spill tags.
Explicit scalar/composite range physical plans check exact Decimal and integer
bounds plus incomparable Float bounds at each recovery stage, independently of
cost-based scan choices for properties excluded from histogram collection.
These tests also cover exact and quoted Decimal schema defaults together with
main's SQL type aliases/contextual strings, and concurrent secondary-index rekeys
locking both stored images after Decimal rescaling while allowing disjoint readers.
These tests do not independently qualify machine power-loss behavior. Replay with
`cargo test --locked -p hawdb-core -p hawdb-plan-cache -p hawdb-relational
-p hawdb-storage -p hawdb-executor --lib decimal`,
`cargo test --locked -p hawdb-sql -p hawdb-sql-syntax -p hawdb-system-sql --lib`,
and `cargo test --locked -p hawdb --all-features --lib native_decimal`.
Python parameter tests cover native `decimal.Decimal` and seeded arithmetic
against an independent `fractions.Fraction` oracle; C JSON tests cover the
exact `$decimal` marker. Existing binding lanes remain unchanged; retained
foreign numeric buffers do not gain a Decimal ABI type. Manual Shiro result
controls distinguish Decimal scale in ordered and bag comparisons, including
nested lists/maps, while retaining duplicate multiplicities and float bits.
Replay: `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib
decimal_report_preserves_exact_digits_and_scale` and the `comparison` filter.
These controls remain in the existing local-only Shiro test targets.

Cypher `LOAD CSV` and the type-conversion functions are owned by existing
targets: `hawdb-core` `conversion_function::tests` (Neo4j conversion rules and
the Kùzu `string(x)` text table),
`hawdb-cypher` `tests::load_csv` and the PEG/reference differential
`parser::frontend::tests::load_csv_matches_reference_parser`, `hawdb-plan-cypher`
`logical::load_csv_tests` (row-source binding and refusals), `hawdb-optimizer-graph`
`graph::tests::load_csv` (lowering/EXPLAIN), `hawdb-plan-cache`
`template::tests::load_csv_plans_keep_parameter_sources_unbound_and_reusable`,
`hawdb-executor` `load_csv::tests` (RFC 4180 reader, path policy and its
`Semantic`/`Execution` error classes, record/file limits and per-row mutation
resolution, using temporary directories), `hawdb-executor`
`mutation::staged::tests` (statement-level matched-relationship endpoint
resolution: result equivalence with per-row scans for duplicates, misses,
composite keys, missing labels and indexed/unindexed labels; one pass per
endpoint pattern; cancellation; ledger refusal of staged mutations and endpoint
maps; fan-out endpoints refused with the commit's own affected-row errors before
their ids are copied; charged id copies on `UNWIND` batches; the host's
configured execution memory on the store entrypoint), `hawdb-storage`
`store::tests::id_in_mutation` (id-led conjunction fast path against a
single-element `Or` scan oracle, including pending nodes, and a 5,000-source
fan-out whose recheck excludes the leading id list), and
root `api::tests::load_csv` (end-to-end LDBC-style loads, refusal without an
import root, path escapes, remote URLs, parameter rebinding, mutation/WAL/read
and query-memory budgets, explicit transactions including nodes staged earlier
in the transaction, zero per-row label scans under the write guard for
`LOAD CSV` and `UNWIND` relationship loads at 3,000 nodes and rows via the
hidden storage scan counter, `UNWIND` relationship CREATE and MERGE batches
resolving their endpoints on the autocommit and explicit-transaction paths,
fan-out loads beyond `max_affected_rows` refused
with no writes, CSV fields read through temporal constructors and `toString`
over temporal values, missing-file error classes and, on Unix, a FIFO source refused
without blocking). Replay with `cargo test --locked -p hawdb-executor
--lib load_csv`, `cargo test --locked -p hawdb-executor --lib mutation::staged`
and `cargo test --locked -p hawdb --lib api::tests::load_csv`. See
[LOAD CSV](CYPHER_LOAD_CSV.md).

The complete existing `//crates/executor:hawdb_executor_unit_tests` owner runs
with Bazel `exclusive` after competing build/test actions in the same invocation.
It keeps the same executable, features, default libtest concurrency and original
300-second ceiling. The 3,000-node / 3,005-row endpoint comparison retains both
index modes and all four endpoint patterns. No new CI job, owner, partition
script or compiler profile is needed; Cargo and native Windows selections stay
unchanged. Ref [#1462](https://github.com/nowledge-co/hawdb/issues/1462).

[PR #1502 crate CI](https://github.com/nowledge-co/hawdb/runs/125103553248), head
`1a78af07764cf960080cd827a8c4cdc406ffd9c0`, passed 105/106 targets but timed out
this existing executor owner at 300.6s; the endpoint comparison was the last
unfinished case. [The same head's root CI](https://github.com/nowledge-co/hawdb/runs/125103553427)
passed 74/75 targets, including both new checkpoint-contract carriers, while
general failed five automatic-checkpoint lifecycle cases. The complete-family
root selector from #1500 moves those cases into the existing isolated checkpoint
owner (see below). These scheduling changes preserve every fixture, assertion,
feature and deadline. Final-head CI must qualify the mitigation; local timing
and the timeout tail alone do not establish the cause or a remote speedup.

Cypher `sum()` and expression-argument aggregates are owned by existing
targets: `blocking::aggregate::tests` (Sum numeric/NULL/empty/overflow/
non-numeric/DISTINCT accumulator and partial-merge rules),
`blocking::hash_oracle` (`sum_and_expression_aggregates_match_oracle_with_and_without_spill`
and the overflow check through partial and buffered paths), the
`hawdb-cypher` parser tests, `logical::pipeline::tests` planner targets, and
root `api::tests::aggregates`. Replay with `cargo test --locked -p
hawdb-executor --lib aggregate` and `cargo test --locked -p hawdb --lib --
api::tests::aggregates`. No lane, profile or deadline changes.

Row-bound node-pattern properties and read-only `UNWIND` are owned by the
existing Cypher parser and planner targets, executor batch-dispatch coverage,
and root `api::tests::row_bound_pattern_properties` in
`//:hawdb_unit_general_tests`. The regressions cover scalar/property bindings,
optional predicate boundaries, duplicate matches and inputs, NULL/empty values,
indexed and generic execution, parameter cache rebinding, dropped/unknown scope,
and payload/result budget failures. Its `indexed_lookup` module compares indexed
single-node GraphMatch access with the unindexed path for scalar/map/native
property keys, constant and residual Space/active filters, nonunique keys,
duplicate inputs, missing/NULL/invalid keys, fallible conjuncts before and after
UNKNOWN equality on NULL stored keys, and LIMIT
stop. Scan reports require six matching node visits for four bounded input keys;
multiple available indexes retain one selected property across NULL input keys;
wide unrequested bodies remain excluded under a small source/working budget.
Canonical reopen and a snapshot pinned across update/checkpoint retain exact
results. Executor `batch::tests::graph_match::indexed_node` owns admission release
after normal completion, consumer Stop/error, mid-stream cancellation and source
budget refusal. It runs in the existing executor unit owner; no lane/profile or
timeout changes. The Mem Thread-reference regression keeps
its original Boolean/COALESCE predicate and complete MATCH → row-dependent
UNWIND → WITH/aggregate → correlated MATCH/OPTIONAL MATCH query. Per-row
expansion also covers WITH aliases/native metadata, nested and multiple sources,
NULL lists/items, duplicate multiplicities, early LIMIT stop and scalar alias
reuse. Executor `transform::tests::row_unwind` owns cancellation, stop and refusal
cleanup; plan-cache `row_unwind_parameters` owns logical/physical rebinding, and
the existing allocation oracle covers owned row-UNWIND expressions and refuses
a 1 MiB output before allocating a copy. Mutation source refusals remain owned
by the planner. Replay with `cargo test --locked -p hawdb
--lib row_bound_pattern_properties`, `cargo test --locked -p hawdb-cypher
row_bound_pattern_properties`, and `cargo test --locked -p hawdb-plan-cypher
row_bound_pattern_properties`. No CI lane or timeout is added.

Conjunctive row-sourced column lookups ([#1544](https://github.com/nowledge-co/hawdb/issues/1544))
are owned by the existing `logical::pipeline::tests` planner target and root
`api::tests::node_column_lookup_conjuncts` in `//:hawdb_unit_general_tests`.
The planner case requires one `node.property = column` conjunct to become the
`NodeColumnLookup` key with the remaining conjuncts as its node predicate, in
any conjunct position and through nested conjunctions. Optional MATCH, a
fallible residual (a function call), `column = property`, and another equality
or membership test on the node (which an index could serve) keep the per-row
scan. The root differential compares the lookup with that scan row for row and
in order, without and with an index on the key, for duplicate, NULL, missing
and mixed integer/float keys, a second label sharing the property, a residual
on a missing property, and LIMIT. Further cases check that another indexed
equality keeps the scan, that `LIMIT 1` reads one candidate (key-only and
conjunctive), and that an optional conjunctive MATCH keeps its NULL rows. The
existing `indexed_lookup` fallible-conjunct regression still requires the
scan's error. Replay with `cargo test --locked -p hawdb --lib
node_column_lookup_conjuncts` and `cargo test --locked -p hawdb-plan-cypher
--lib conjunctive_column_constraints`. No CI lane or timeout is added.

Anchored optional relationship-count sums are covered by root
`api::tests::optional_match::count_source` in the existing
`//:hawdb_unit_general_tests` owner. Indexed and unindexed fixtures retain
duplicate source keys, complete initial properties, parallel relationships,
self-loops, directed/untyped legs and missing/NULL inputs. Source diagnostics
require three indexed candidates versus five projected label candidates, with
two matching sources and the same count sum. Unrelated labels and 32 KiB
unrequested bodies remain outside a 16 KiB query-memory budget; a full-record
control must refuse. Canonical reopen and a snapshot pinned across an
update/checkpoint retain exact results. Executor
`batch::tests::count_source` covers released admission after completion,
consumer Stop/error, pre-read and mid-traversal cancellation, and source refusal.
The existing executor `projection_allocation` oracle distinguishes native/cold
unrequested payload success from requested-payload rejection before copy/decode;
both retain the original large-allocation, external-call, ledger and store-state
assertions.
Replay with `cargo test --locked -p hawdb --lib relationship_count_source`
and `cargo test --locked -p hawdb-executor --lib relationship_count_source`.
No CI lane, profile, timeout or feature scope changes.

General `shortestPath` / `allShortestPaths` coverage is owned by existing
targets: executor `traversal::shortest_path_bfs::tests` (directions,
deterministic single/all selection, parallel relationships, equal endpoints,
bounded and capped hops, excluded relationships, operator-budget refusal,
cancellation during discovery and enumeration), `hawdb-cypher` parser tests,
`logical::pipeline::tests` binder/normalization tests and root
`api::tests::shortest_paths` (IC13 OPTIONAL MATCH, WITH/ORDER BY/LIMIT,
exact-parameter plan caching, hop cap and blocking-budget failures). Replay with
`cargo test --locked -p hawdb-executor --lib shortest_path_bfs` and
`cargo test --locked -p hawdb --lib api::tests::shortest_paths`. No lane,
profile or deadline changes. See [contract](SHORTEST_PATH_EXECUTION.md).

Anchored `GraphMatchExec` (#1423) is owned by optimizer
`graph::lowering::match_order::tests` and root `api::tests::anchored_match`
in the existing general unit lane. The embedded family checks exact rows,
step order, full-scan counts against an equivalent bound-first query, and
NULL anchors with required matches and OPTIONAL padding. A projected input
scan may contribute zero to the full-node scan counter; the regression checks
that anchoring adds no per-row scan rather than assuming the input scan kind.
Replay with `cargo test --locked -p hawdb --lib api::tests::anchored_match`.
No lane, fixture, feature matrix or deadline changes.

Cost-based pattern starts at index-seekable nodes ([#1485](https://github.com/nowledge-co/hawdb/issues/1485))
are owned by optimizer `graph::pattern_start::tests` (work estimates, the 2x
margin, missing, unlabelled, `:A:B` and disjunction statistics keep the start),
`graph::chain_start::tests` (a first-MATCH `Expand` chain restarts at its
`IndexNodeSeek`, a disabled rule or optimistic catalog keeps it),
`graph::lowering::match_order::tests` (a `GraphMatchExec` path moves to a
seek, a bound node stays) and root `api::tests::cost_based_start` in the
existing general unit lane. The root differential runs six cases (chain,
variable-length chain, repeated relationship type, cycle through the seek,
OPTIONAL MATCH padding, bound endpoint) on six randomized 102-node graphs with
self-loops and parallel relationships and five parameter sets each, and
requires identical row multisets for the chosen plan, the
`CostBasedPatternStart`-disabled qualification plan and the pattern written
from the other end, plus the cached plan; it asserts the start moved where the
seek is clearly cheaper. Further cases check EXPLAIN and the trace name the
start, a seek inside a longer `GraphMatchExec` scans no nodes, and a statistics
change misses the cached plan and re-plans the start. Replay with
`cargo test --locked -p hawdb --lib api::tests::cost_based_start` and
`cargo test --locked -p hawdb-optimizer-graph pattern_start chain_start match_order`.
No lane, fixture, feature matrix or deadline changes.

Directed bounded-path estimates additionally cover heterogeneous intermediate
labels, incoming reversal and the undirected mixed-direction fallback in
`graph::pattern_start::tests`, including missing tuples in a complete horizon,
empty complete maps, legacy/truncated coverage and out-of-horizon fallbacks.
Known-zero completions retain positive planning rows and charge dense/sparse
failed prefixes and probes in both directions; relationship predicates cannot
discount the unfiltered prefix work. Rare positive two-hop and three-hop
completions also retain visits and probes for dead ends, shorter depths and
intermediate labels outside the requested endpoint pair, in both orientations. These regressions replace the former
zero-work expectation. `graph::costing::graph_match::tests` owns
frequency-aware seed/expansion costs, actual seeded-union branches with shared
input cost, imported input labels, bound endpoints, OPTIONAL cardinality floors
and bounded fallback for unbounded/type-disjunctive paths. These use the existing
optimizer unit lane and profiles. The manual embedded example
`cargo run --locked --release --example optimizer_path_statistics` compares
fully consumed, identical ordered results for ordinary and rule-disabled plans
on one pinned synthetic snapshot, with alternating order, two warmups, fifteen
measurements and raw cost/execution profiles. It is a developer experiment,
not a new CI performance gate or a general LDBC acceptance claim.

Planning prefix scratch is covered by `graph::pattern_start::tests` in the
same optimizer unit lane: orientation and hop-limit reuse, independent catalog
lifetimes, a context size at most 2 KiB, and direct-computation fallback after
16 keys. A correlated three-node walk checks joint seed/target cardinalities
while both expansions and repeated estimates share one prefix scan.
The ignored `prefix_statistics_scaling_measurement` is a manual metadata-only
experiment at 100, 10,000 and 100,000 path tuples with 64 repeated estimates.
Replay with `cargo test --locked --release -p hawdb-optimizer-graph --lib
prefix_statistics_scaling_measurement -- --ignored --nocapture --test-threads=1`.
It compares identical prefix arithmetic with and without per-estimate reuse;
its timings exclude query execution and do not establish application speedup.
No new CI lane, feature, profile override or timeout is introduced.

Bounded-path provenance follows the existing statistics lanes: storage
`statistics::tests` and `statistics::checkpoint::tests` cover completed versus
budget-exhausted collection and retained copies; checkpoint metadata tests
cover ordinary/cooperative byte parity, round-trip, duplicate rejection and
legacy unknown coverage. Root `api::tests::statistics` covers external-refresh
truncation, checkpoint/reopen and retaining runtime MATCH execution with a
positive planning floor and charged visits to 64 dead-end first-hop edges. No lane, profile, timeout or fixture scope is removed.

Early `GraphMatchExec` WHERE placement (#1424) is owned by optimizer
`graph::lowering::match_predicates::tests` and root `api::tests::early_match_predicates`.
The optimizer cases include dependencies nested in scalar conversions, temporal functions,
component access and map literals, and prove that moving conjuncts changes
intermediate work without changing the complete predicate's output cardinality.
The embedded combined regression anchors an OPTIONAL MATCH before placing its
conjuncts and final property projection. It checks exact rows, NULL padding,
the reordered step indices, and retention of a property used only by WHERE.
The executor evaluates placed conjuncts before undoing in-place candidate bindings.
Replay with `cargo test --locked -p hawdb-optimizer-graph match_predicates`.
Existing fixtures and assertions remain; CI lanes, feature profiles and deadlines
are unchanged.

`GraphMatchExec` hash joins at the meeting node and `node IN list` id-set
semi-joins ([#1485](https://github.com/nowledge-co/hawdb/issues/1485)) are
owned by optimizer `graph::chain_start::tests` (an IC11-shaped first MATCH
splits at the meeting node and joins a build started at the place seek),
executor `graph_match::hash_join` and `graph_match::membership`, and root
`api::tests::meeting_join` in the existing general unit lane. The root
differential runs eighteen cases on five randomized 565-node graphs with
self-loops and parallel relationships and four parameter sets each: the IC11
single-MATCH and LDBC forms, duplicate meeting nodes (multiplicity), OPTIONAL
padding with empty builds, NULL meeting nodes, a repeated relationship type
inside the build, residual conjuncts over input columns (guarded, a guard
written after the division it protects, and an unguarded division that must
fail in both plans), an imported node missing from the snapshot (fails in
both), IC5, and collected lists with NULLs, duplicates, NULL or empty lists,
plain values and a non-list column, plus a NULL membership followed by a
failing conjunct, a false one before it, and a membership over a non-list
before another (errors). Row multisets and errors of the chosen plan, the plan with
`GraphMatchHashJoin` and `GraphMatchIdSetSemiJoin` disabled and the cached
plan must match, and every hash-join case must run as one on some graph.
Further cases check EXPLAIN, the trace and distinct plan fingerprints, a build
that spills under a 64-KiB blocking budget (and refuses rather than truncates
at 4 KiB), cancellation and work limits, and, with `--features acl`, that the
join returns only visible nodes and applies the visibility conjuncts in its build. Replay with
`cargo test --locked -p hawdb --lib api::tests::meeting_join` and
`cargo test --locked -p hawdb --lib --features acl meeting_join::access_control`.
No lane, fixture, feature matrix or deadline changes.

Disjunctive seeded unions ([#1625](https://github.com/nowledge-co/hawdb/issues/1625)),
a first `GraphMatchExec` whose WHERE disjuncts each pin a different node by an
indexed equality (LDBC SNB IC12), are owned by optimizer
`graph::lowering::seeded_union::tests` (branch starts, the reversed
variable-length walk, the whole WHERE plus one guard per earlier seed, seed
choice per disjunct, the cost gate, a fallible WHERE, and no union for one
node, a missing index or equality, a NULL literal, OPTIONAL or correlated
MATCH, a seeking start, two paths or a disabled rule), executor
`batch::tests::graph_match::seeded_union` (branches replace the steps, the
limit spans branches, and a NULL seed value guards nothing), and root
`api::tests::disjunctive_seed_union` in the existing general unit lane. The
root differential runs eight cases on five randomized 96-node tag hierarchies
with NULL and repeated names, diamonds and parallel relationships, and seven
names including NULL: IC12 and a collected form, three disjuncts over two
nodes of one label, extra conjuncts inside and beside the disjunction, and the
non-applying one-node, OPTIONAL MATCH and fallible (errors in both) forms. Row
multisets and errors of the chosen plan, the plan with `DisjunctiveSeedUnion`
disabled and the cached plan must match; duplicate rows and rows satisfying
both disjuncts must occur. Further cases check EXPLAIN, the trace and distinct
plan fingerprints, and, with `--features acl`, that every branch binds only
visible tags and classes. Replay with
`cargo test --locked -p hawdb-optimizer-graph seeded_union`,
`cargo test --locked -p hawdb-executor seeded_union`,
`cargo test --locked -p hawdb --lib api::tests::disjunctive_seed_union` and
`cargo test --locked -p hawdb --lib --features acl disjunctive_seed_union::access_control`.
No lane, fixture, feature matrix or deadline changes.

`GraphMatchExec` record projection (#1427) is owned by optimizer
`graph::match_reads::tests` (which node properties later projections,
aggregates, filters, sort keys, nested conversion/temporal/component/map expressions
and later MATCH clauses read; whole-node
escapes, same-name columns and unknown operators keep full reads) and root
`api::tests::graph_match_reads` in `//:hawdb_unit_general_tests`. The root
family checks exact rows on a resident and a checkpointed out-of-core store
for anonymous and named relationships, relationship property patterns,
whole-node returns, `collect`, node equality, node lists, WHERE-only and
ORDER BY properties, variable-length trails, multi-label targets, bound
targets, undirected self-loops, OPTIONAL MATCH padding and cached-plan
rebinding. Persistent fixtures use process/sequence-qualified directories so
parallel cases do not depend on clock uniqueness. Its structural assertions use the always-compiled storage
`record_reads_for_test` point-read counters. Replay with `cargo test --locked
-p hawdb-optimizer-graph match_reads` and `cargo test --locked -p hawdb --lib
api::tests::graph_match_reads`. No lane, profile or deadline changes.

`GraphMatchExec` relationship conjunct pushdown and relationship projection
(#1483) extend those owners: optimizer `graph::lowering::match_predicates::tests`
(which conjuncts read only a one-hop step's relationship, including OR, NOT,
IS NULL, mixed, constant, bound, reused, anonymous and variable-length cases),
optimizer `graph::match_reads::tests` (relationship property demand, pattern
properties, whole-relationship escapes, imports and variable-length steps),
executor `batch::tests::graph_match` (edge-conjunct result equivalence, error
deferral and malformed placement), and root `api::tests::edge_predicates` in
`//:hawdb_unit_general_tests`. The root family checks exact rows on a resident
and a checkpointed out-of-core store for three-valued conjuncts, pattern
properties, whole relationships, OPTIONAL MATCH padding when every edge fails
and errors raised only for complete matches. Its structural assertion uses the
`record_reads_for_test` counters, including the new `projected_relationships`,
to show that rejected relationships read no target. Replay with `cargo test
--locked -p hawdb-optimizer-graph match_`, `cargo test --locked -p
hawdb-executor graph_match` and `cargo test --locked -p hawdb --lib
api::tests::edge_predicates`. No lane, profile or deadline changes.

Canonical point-read segment reuse (#1482) is owned by storage
`canonical::point_read_scope_tests` and root `api::tests::point_read_reuse`
(`//:hawdb_unit_general_tests`). Storage cases prove that reads inside a
`CanonicalPointReadScope` seek the descriptor tree once per segment in
ascending and descending id order (gaps and out-of-range ids included), equal
unscoped and full reads for every property selection and value shape (the
length-based skip of a directory-validated segment and per-read validation of a
small segment agree on rows and admitted bytes), never cross reader
generations, stay per thread, never retain detached or over-budget leases, and
release every cache pin when the scope closes. Corruption cases rebind the
segment digest to invalid UTF-8 or an unknown value tag in an unselected
property and still fail closed and poison the reader, as do digest and
descriptor corruption, including when a valid segment is retained. The root
case reads 300 messages of one creator out of core with a bounded number of
descriptor seeks and checks rows against the resident store after an update,
a checkpoint, a pinned older snapshot and a reopen. Structural assertions use
the always-compiled `point_descriptor_seeks_for_test` counter. Replay with
`cargo test --locked -p hawdb-storage point_read_scope` and `cargo test --locked
-p hawdb --lib api::tests::point_read_reuse`. No lane, profile or deadline
changes.

Canonical point-read work per record (#1615) is owned by storage
`canonical::point_directory::tests` and `canonical::point_read_scope_tests`
plus root `api::tests::point_read_reuse` (`//:hawdb_unit_general_tests`).
Storage cases prove that a point directory's stride adapts to the segment's
frame size while its bytes never exceed the larger of the former 32-record
stride directory and 1/24 of the segment, that reads of dense-id segments
examine exactly one directory entry and at most one stride plus one frame
(gapped ids still binary search), and that a directory entry with a wrong id,
a wrong offset or a wrong length fails closed. The single-walk projected
decode equals the two-walk reference in rows and admitted bytes on three
records of a directory-backed segment for a bounded table of named
selections: none, each key alone (one per encoded value type of the
fixture), exactly the eight-value located capacity, nine values (which falls
back to the two-walk path), every key, and absent keys; each admission sees
the reference bytes before decoding and a refusal decodes nothing. The root
case compares out-of-core projected rows with the resident
store before and after committed uncheckpointed updates, deletions
(tombstones) and creations, with spilled selected and unselected values, and
after a checkpoint and reopen. Structural assertions use the test-only
`point_frames_examined` and `point_directory_entries_examined` counters.
Replay with `cargo test --locked -p hawdb-storage point_directory`, `cargo
test --locked -p hawdb-storage point_read_scope` and `cargo test --locked -p
hawdb --lib api::tests::point_read_reuse`. No lane, profile or deadline
changes.

Shared graph-slot cleanup (#1615) is owned by executor
`binding::graph_slots::tests` in the existing executor unit lane. It proves
that discarding a slot never clones its shared record, leaves retained output
snapshots intact, and releases the final slot array; owned `remove` still
returns an independent record. MATCH, OPTIONAL and hash-join cleanup use this
discard path. The ignored `shared_slot_cleanup_measurement` compares 10,000
owned-removal/discard operations at 64 B, 4 KiB and 64 KiB payloads, asserting
the exact clone count and copied payload bytes. Replay with `cargo test
--locked --release -p hawdb-executor --lib shared_slot_cleanup_measurement --
--ignored --nocapture --test-threads=1`. This is a cleanup-kernel measurement,
not full-query latency or process-RSS evidence. No lane/profile/timeout changes.

The adaptive execution family extends those existing executor owners with
encoded non-expression key selection, complete-record validation, 64-KiB nested
payload forwarding, descriptor/memory-driven 8/4/2-way merges, and live host
pressure releasing sort capacity. The existing sort differential campaign
includes the wide-record, fan-in and pressure controls, plus sustained-pressure
TopN cutoff preservation (4,096 inputs, 48 retained, no spill for ascending or
descending arrival). Executor kernel tests bound soft-target polling to once
per 64 safe checks without delaying hard refusal or the progress floor. The admitted hash-join
unit family covers pressure arriving after build completion without duplicate
probe output. QoS `runtime::memory_target::tests` owns unchanged grants, child
propagation, mixed foreground/background tasks, recovery hysteresis and
unavailable process feedback halving work areas while admission stays closed.

The vector-projection unit owner also covers filtered execution feedback at
0.1%, 1% and 10% eligible fractions, contiguous/sparse IDs, exhaustive filtered
ground truth, productive traversal, insufficient work and mid-scan cancellation.
Its additional manual-only
`//crates/vector-projection:hawdb_diskann_feedback_fuzz_tests` target runs those
controls with the existing small-beam recall differential case. Do not add this
campaign to CI. Existing report-value differential tests cover the new adaptive
scan counter. The release-only `spill_resource_probe` example measures identical
small, wide, many-run and four-query workloads; `--governed` binds foreground
permits to one shared governor and process policy. It is not a CI performance gate.
See [the implementation and measurement contract](specs/ADAPTIVE_EXECUTION_MEMORY_SPEC.md).
No existing feature matrix, test deadline or compilation profile is removed.

The executor `scan::indexed_tests::bounded_index_projection` family covers
admitted scalar-index projection reads with work budgets, single/multiple keys,
NodeId-ordered duplicate merging, cross-property union deduplication, missing
index fallback, residual predicates, cancellation, work refusal, early limits,
payload/consumer refusal refunds, and pinned snapshots across update/delete.
Empty input and early Stop preserve a prior or callback-caught work refusal.
Its 256-row resident fixtures and complete-scan controls require selective reads
to finish within 32/64 work units rather than enumerate the graph. One unit is
charged before each scalar index probe and each posting-iterator advance,
including end-of-list; heap capacity is admitted and proportional to query keys,
not matching rows. The existing `//crates/executor:hawdb_executor_unit_tests`
owner discovers all cases through `:hawdb_executor_tests`; replay with
`cargo test --locked -p hawdb-executor --lib bounded_index_projection`.
The existing `hawdb_projection_allocation_tests` owner retains before-copy
payload-admission coverage. No test lane, timeout or feature scope changes.
Constant-map list lookups (`constant_list_lookup`) are covered by the existing
optimizer-graph unit owner and the root `simple_case_dispatch` family. They
cover safe CASE lowering, first-duplicate ordering, idempotence, bounded and
unsafe-shape refusal, eager-reference comparison, NULL/missing keys, repeated
parameter rebinding, output budgets and trailing errors after a successful
match. Value-sensitive guards also rebind index 0/1/-1 and string/NULL/numeric
keys through the same read transaction, compared with an eager identity
projection. Default/minimal root general CI and optimizer-graph CI retain ownership.
Replay with `cargo test --locked -p hawdb-optimizer-graph constant_list_lookup`
and `cargo test --locked -p hawdb --lib constant_list_lookup`.
The manual `mem_query_resources` benchmark's `current-mem-ranking` workload
replays the fixed-text candidate association query at 20/100/512 candidates,
including score rebinding and complete ranking-field checks. See
[the manual benchmark contract](MEM_QUERY_RESOURCES.md); it adds no CI job.
Root `api::tests::query_execution::bounded_scalar_index_queries_rebind_in_and_union_parameters`
also checks ordinary parameterized Cypher equality/IN/OR, fused projection plans,
ordered output and parameter rebinding under a 64-unit task budget. Its existing
general root owner runs both default/minimal selections.

Conjunctive Thread identity unions are covered by root
`api::tests::thread_metadata_reads::union_residual` and optimizer
`graph::tests::plan_structure::union_residual`, plus private access-path proof
controls. Existing root general default/minimal and optimizer-graph CI owners
retain these cases. The fixtures compare indexed/unindexed COALESCE and typed
CASE/trim Space reads, parameter rebinding, native-node overlap deduplication,
logical-id multiplicity, scope before LIMIT, missing indexes, the 64-lookup cap,
complete residual predicates, cost competition, unsafe/UNKNOWN error fences
(including non-string regex operands with missing union keys in both conjunct
orders), proof limits, unrequested 64 KiB bodies, typed query-memory refusals and
canonical
pinned snapshots across update/checkpoint/reopen. Replay with
`cargo test --locked -p hawdb --lib union_residual` and
`cargo test --locked -p hawdb-optimizer-graph --lib residual_union`.
Candidate counters measure five unique matching identities in the synthetic
fixture; they do not establish physical I/O or route latency. No test lane,
feature matrix, profile, timeout or exclusive measurement gate changes.

The `api::tests::materialized_views` family covers synchronous SQL view DDL,
projection/group retractions, differential SELECT equality, admission refusals,
rollback, concurrent commits, cascade deletes and WAL/checkpoint recovery.
Its `extrema` submodule covers retractable BIGINT/TEXT MIN/MAX, NULL-complete
source index admission, affected-prefix row budgets, exact creation row costs,
visible/unique view indexes, and Mem Thread message summaries with indexed
parameterized reads in shadow/demand-paged modes. The Mem schema fixture is
pinned in the test and guide; it does not claim legacy timestamp parsing parity.
It belongs to the existing root general unit lane and Cargo library tests;
local replay: `cargo test --locked -p hawdb --lib api::tests::materialized_views`.
Fixtures are small and do not introduce a new fuzz or CI lane. Supported modes
and limits are documented in [the implementation guide](MATERIALIZED_VIEWS.md).
The existing storage unit lane also covers admission-aware view recovery, WAL
decode parity, indexed MIN/MAX schema copying, and reservation release through
`cargo test --locked -p hawdb-storage --lib controlled_materialized_view_recovery`.
Storage's `relational::materialized_view::tests` checks the 250,000-row default,
the unchanged 64 MiB payload ceiling and exact refusal boundaries through counter
charges, without allocating large backfills. Its `live_memory_tests` submodule
verifies foreground live-memory reservations through a real `hawdb-qos`
`RuntimeGovernor`: distinguishing simultaneously live bytes from cumulative
logical work across superseded `MIN`/`MAX` extrema, atomic over-budget refusal
before publication, exact release on rollback and cancellation, shared
retained-snapshot ownership without double charging, and recovery independence
from tight foreground quotas. Replay: `cargo test --locked -p hawdb-storage --lib relational::materialized_view::tests`. The existing storage unit target
checks that explicit maintenance limits also set hydration row, compressed-byte,
decompressed-byte and working-memory bounds. Its decoder matrix checks that WAL
row admission covers default mutations and checkpoint decoding covers WAL row,
value, schema and record shapes; independent logical/encoded byte limits are
not required to be equal. The same target
also owns `wal_recovery_ignores_foreground_work_limits_and_preserves_view_maintenance`
(two source rows and one COUNT view), decoder/default row-bound compatibility,
and both row and replay-access encoder/decoder admission parity with two-entry
fixtures and injected one-entry bounds. Replay:
`cargo test --locked -p hawdb-storage --lib wal_`.
The existing recovery preparation/discard case additionally lowers foreground
payload admission to one byte; recovery still stages and retries without
changing live state until installation. No CI lane, feature or timeout changes.

The `api::tests::search_indexes` family ([#1654](https://github.com/nowledge-co/hawdb/issues/1654))
covers engine-owned SQL search indexes through SQL only: `CREATE`/`DROP SEARCH
INDEX` guards and catalog visibility, `text_search` argument and shape refusals,
ordinary `EXPLAIN` without execution and `EXPLAIN ANALYZE` search-work evidence,
BM25 results compared bit-for-bit with a brute-force oracle over `SELECT *
FROM events` (Latin, Chinese, Japanese and Korean text) after inserts, updates, primary-key
moves, NULLs, deletes, upserts and drop/re-create backfill, WHERE-before-top-k
filtering with outer ORDER BY/LIMIT/OFFSET, explicit transactions and rollback,
WAL replay, checkpoint reopen, a torn WAL tail (strict refusal; repair drops the
incomplete transaction's rows and postings together), Shadow/DemandPaged index
modes, OutOfCore residency, Authoritative refusal, branch isolation, four
concurrent writers, transaction-budget refusal of an oversized backfill, an
oversized document and an 800,000-ideograph pseudo-random CJK document (refused
during admitted analysis, with its row), and coexistence with a materialized view. Three cases own
the compact postings layout: tails sealing into 128-posting blocks for terms in
every, every other and every fourth document, older documents gaining, changing
and losing terms inside sealed blocks at block boundaries, and one transaction
splitting an overgrown block; 300 updates of one document keeping its ordinal
and leaving bounded rows; and delete-heavy churn compacting shrunken blocks,
re-insertion after compaction, and the relation emptying with its last
document; every layout check also verifies each block bounds row against its
block and the lengths of its documents. A focused compaction regression
empties the retained first block while its successor has 192 postings, then
shrinks that successor to 19 postings and verifies the merged length bound,
remaining rows and exact search results. The `scan` submodule owns the
`Bm25IndexScan` access path: exact top-k and stream-filtered top-k equal to
the oracle (ids and score bits) after documents in early, middle and late
blocks shorten (`search_index_scan_stays_exact_after_documents_shorten`); a
one-row top-k over 3,000 documents decoding a small fraction of
the postings with most blocks never read (asserted from `EXPLAIN ANALYZE`);
filters by bounded over-fetch (several rounds, the stream's own top-k,
bounded hydration, a filter nothing satisfies); LIMIT pushdown in rank order
only; the EXPLAIN operator tree and ANALYZE fields; and the concurrency
footprint (source writers do not conflict with writers of other tables or
rows, and a serializable `text_search` read conflicts with a concurrent
source change only). The generated differential campaign
`search_index_scan_generated_campaign` (four random Zipf-like corpora, random
queries, `k`, stream filters and churn; the corpus seed is in every failure
message) is `#[ignore]`d, local only and not run by CI:
`cargo test --locked -p hawdb --lib search_index_scan_generated_campaign -- --ignored`.
The family belongs to the
existing root general unit lane and Cargo library tests; the reopen/mode case
takes about 25 seconds locally and the admission case about 5 seconds. Replay:
`cargo test --locked -p hawdb --lib api::tests::search_indexes`. The storage
unit lane owns the `cjk_ngram`, `unicode_fold`, language stemming, and CJK analyzer cases (including
`unicode_fold_normalizes_multilingual_text_and_preserves_cjk`,
`unicode_fold_streams_document_terms_and_refuses_oversized_cjk`,
`language_analyzers_stem_multilingual_text_and_preserve_nfd_and_cjk`,
`cjk_analyzers_round_trip_tags_and_normalize`,
`indic_analyzers_round_trip_tags_and_normalize`,
`analyzer_streams_document_terms_and_matches_materialized_tokens` and
`analyzer_refuses_large_cjk_document_before_expanding_it`, which observes the
thread's allocations with `test_allocator` and requires refusal of a
1,000,000-ideograph value within a few times the 64 KiB admission limit), the layout codec cases (varints
at every width and refusal of truncated, overlong and trailing spellings;
posting blocks, block bounds, dictionaries, statistics and lengths rows
round-tripping and refusing unordered ordinals, zero frequencies, inconsistent
counts and bounds; every single-bit flip of a sealed block or bounds row
fails its CRC32C, and a bounds row must agree with its block's verified
header) and the schema codec round trip with unknown-analyzer and
unknown-layout refusal
(`cargo test --locked -p hawdb-storage --lib search_index`); `hawdb-sql`'s `tests::search_index` covers the DDL and table
function grammar (`cargo test --locked -p hawdb-sql --lib search_index`).
`hawdb-executor`'s `bm25::tests` own the shared scorer and Block-Max WAND
kernel: brute-force equality (hits, keys, score bits) on named cases (empty
input, block boundaries, loose length bounds), ties among identical
documents ordered by key, and a 100,000-document corpus on which a one-row
top-k decodes under 5% of the postings
(`cargo test --locked -p hawdb-executor --lib bm25`; well under a second).
The 400-case generated campaign `block_max_wand_generated_campaign` is
`#[ignore]`d, local only and not run by CI; each failure names its case
seed, replayed by `generated_case(seed)`:
`cargo test --locked -p hawdb-executor --lib bm25::tests::block_max_wand_generated_campaign -- --ignored`.
`hawdb-relational`'s `query::tests::text_search_admission` indexes 4,096
documents sharing one term (and 16,384 in a second corpus) and requires both
top-10s to run within one 512 KiB blocking budget (the full-ranking scan
needed 56 bytes per match, 917 KB for the larger corpus), skipping most
blocks unread, to be refused by the `Bm25IndexScan` account under a tiny
budget, and to honour cancellation. The budget charges the fixed lengths
directory, all decoded entry slots (including deleted slots), and key bytes;
it replaces the earlier 320 KiB estimate based on encoded lengths payloads.
A sparse-after-deletion regression retains only the last document of each
of 32 lengths rows, succeeds at 128 KiB, and requires refusal at 32 KiB before
half the control's decoded-array allocation bytes are allocated. SQL prepare
runs outside this allocator probe so CST growth cannot be mistaken for BM25
execution work. Its multi-term case on a second corpus
(ten short documents repeating the term) compares exact rows and score bits
with a residual-filtered scan and a whole-match-set ranking across
sealed-block boundaries, visiting fewer postings and skipping blocks
(`cargo test --locked -p hawdb-relational --lib text_search`). The
Bun suite (`bindings/bun/tests/hawdb.test.ts`, Native Bindings matrix) runs the
same SQL through `querySQL` on a persistent database and a read-only reopen.
No new lane, profile, timeout, fixture or fuzz target. See
[the guide](SQL_SEARCH_INDEXES.md).

The manual [IMV work-limit diagnostic](benchmarks/imv_work_limits_2026_10_30/README.md)
measures process peak RSS at the row-work ceiling and near the unchanged payload
ceiling through the public SQL facade. It is an unpublished temporary Cargo host
over the retained Rust source, outside library archives and all CI/test suites.
Large fixtures belong only to this explicit resource measurement; ordinary
admission UTs remain counter-based or use two-row fixtures. The guide records
the exact default-feature checked profile, source/binary fingerprints, replay
commands and the limits of cumulative process high-water measurements.

The `api::query_request::tests` unit family covers compact request collection
through the ordinary read-transaction API. The 2,048-row collection regression
compares rows and payload accounting with validated consumer delivery, checks
owned-result completion/peak charges, rejects row and payload overflows, and
reuses the snapshot after refusal. Existing scoring, access-control, EXPLAIN,
and cancellation cases exercise the same compact collector. Mem bounded read
snapshots use this collector and retain cumulative statement budgets.

`api::tests::knowledge_entity_deletes` retains its six deletion scenarios through
ordinary parameterized requests: incident edges, scoped nonmatches, idless
identity, invalid syntax, read-only refusal and WAL replay. It no longer uses
single-entity deletion adapters or their DTOs. `graph_route_evidence` and
`workload_fixtures` retain private route statement qualification, while the
readiness crate tests its generic reducer with a small parameterized statement.
These remain in their existing root/readiness CI owners; the weekly native
runtime lane also selects the deletion and route-evidence families.

`api::tests::{community_assignments,community_cleanup}` retain their seven
scenarios through bounded ordinary Cypher: scoped and global NULL assignment,
invalid syntax before WAL, preservation of other labels, detach/incident-edge
deletion, empty no-op, one-batch durability and reopen. They use query rows and
commit epochs instead of removed business response DTOs. Their existing root
general unit owner remains unchanged.

`api::dependency_read::tests` checks both Cypher and SQL source mappings under
zero, undersized and sufficient result reservations, plus cancellation and
failed-proof refusal. Consumer catch-up admits result memory separately from
publication working memory. The registered Consumer integration cases in
`mvcc_staging_session` exercise graph/SQL delta and full-source verification,
rebuild, reopen and released admission, including the native Windows lane.
Standalone staging/baseline fixtures explicitly reserve results too; a zero
reservation remains a refusal. Request parity also checks explicit zero SQL
payload limits. CI owns these regressions; the weekly native runtime lane
explicitly selects the prepared-source reservation/cancellation case.

`api::concurrent::lock_dependency_tests` covers incremental pessimistic SQL
locking after disjoint commits, unchanged snapshot reads and read-your-own-writes,
overlapping/ABA changes, empty-range inserts, deterministic queued-wait commit
and rollback, schema barriers, first-statement refresh, and both residency modes
through pinned checkpoint and WAL/checkpoint reopen. It belongs to the
existing root concurrent CI owner. Storage's
`store::read_dependencies::locked_ranges::tests` checks interval boundaries
against the standard-library range oracle, payload/rekey/tombstone summaries,
oversized-key barriers, source/history refusal, metadata admission and a
65,537-stamp fixture with constant point-seek work and bounded broad validation.
The table-guard regression also checks same-value and absent-key primary write
intents under shared/exclusive table guards, disjoint point validation and the
existing broad-work cap. The concurrent API regression checks the corresponding
stale broad UPDATE without a wait in both residency modes. Its saved seed42/case147
is `tools/mvcc-fuzz/cases/stale-broad-after-same-value.mvcc`; use the existing
standalone tool's `replay` command. No new CI campaign or timeout is introduced.
The existing storage CI owner runs it. Focused replay uses
`cargo test --locked -p hawdb --lib lock_dependency_tests` and
`cargo test --locked -p hawdb-storage --all-features --lib locked_ranges`.
Required manual MVCC and local fuzz campaigns keep their existing owners and
profiles; these resource assertions do not measure transaction throughput.

`api::concurrent::composite_lock_tests` extends the same root concurrent owner
with composite order-prefix mutations, exclusive/inclusive suffix boundaries,
empty-range inserts, secondary/primary lock coordination, nullable secondary
entries, literal/parameter rekeys, and deterministic queued refresh/deadlock
schedules, plus later-key validation after implicit table escalation. Full-scan
waits retain validation of unchanged/absent write intents, and contradictory
single-key predicates remain lock free. Both
materialized and out-of-core fixtures reopen checkpointed data
before exercising locks. Candidate discovery uses the ordinary pinned SQL row
and index readers, caps output at 65 rows and 1 MiB, and bounds candidate work;
more than 64 discovered lock entries or 1 MiB of staged key values escalates to
a table guard. The suite checks large assignment parameters before key fanout and
that escalation cannot expose a partial lock set, including a `LIMIT 1` query.
Sparse 5,000-row residual scans exercise internal work-budget escalation for
locking reads, UPDATE and DELETE, including autocommit and both primary-key
shapes/residencies. Typed work/output refusals distinguish internal probe caps
from caller limits; smaller caller limits still fail without table escalation.
Hydration retains caller limits while the streaming probe bounds visited rows.
Relational aggregate unit tests, `tests/execution_request_contract.rs` and
Python `test_read_controls.py` pin the public work-refusal contract: Rust
`ResourceBudgetExceeded` / Python `ResourceBudgetError`, with query-scoped
work units and the originating budget option. Existing cancellation, output
and memory refusal controls remain distinct in their current owners.
DB-API pickle regressions separately retain generic execution-error attributes
and typed work-budget attributes with their respective PEP 249 classifications.
Focused replay: `cargo test --locked -p hawdb --lib composite_lock_tests`.
Constraint-key changes and nonliteral index rekeys retain conservative guards;
nullable index version validation retains its existing table dependency.

`api::sql_runtime::tests` passes prepared SQL mutations through the database and
transaction kernels with diagnostic-only text, detecting accidental parser
fallback. DDL, INSERT/RETURNING, UPDATE, DELETE and Strict Append preserve bound
parameters, output refusal, earlier transaction work and publication. Root
general and the native runtime lane own these cases.
The same owner reuses a cached UPSERT across replacement values, transaction
rollback and a second database with a different key type, proving that cached
syntax still binds the current schema and parameters.
The relational crate's
prepared-mutation cases rebind current schemas/parameters and append routing;
its existing manual statement compiler campaign reuses templates across inputs
and compares independent typed writes. No new fuzz CI owner is introduced.

`hawdb-sql::template_cache::tests` keeps branch-catalog inspection out of the
selected branch's data-query cache without reparsing its returned template.
The same SQL crate unit owner covers separately bounded parsed DML retention,
INSERT/UPSERT/UPDATE/DELETE reuse, SELECT isolation, disabled/oversized retention,
churn and concurrent immutable hits. The mutation-retention child tests charge
spare vector/string capacity and nested expressions. DML keeps current-state
binding/compilation; only parse templates are retained (256 entries, 4 MiB total,
256 KiB per entry, reduced or disabled by the existing entry configuration).
The existing root recovery
`branch_lifecycle` family preserves the ordinary database cache-isolation check.

The executor `result_delivery::tests::borrowed` family checks native columnar
payload pointer identity for immediate consumers, compact validated delivery
across source retirement and segment boundaries, logical quota refusal before
callbacks, cancellation/error/unwind release, schema rejection and nested-copy
admission independent of source spare capacity. The executor unit owner runs
these regressions in CI. Root `api::tests::query_execution` checks the public
borrowed streaming entrypoint's compact views and zero-prefix budget refusal.
The weekly native runtime lane also selects these borrowed-result cases on
Windows and macOS. These do not yet qualify a native scan-to-consumer production
path.

The `api::query_request::adapter_tests` family exercises shared Cypher and SQL
requests across database, pinned-read, explicit-write, concurrent optimistic and
pessimistic, and Embedded transaction paths. Cases include parameters, scoring,
ACL availability, zero/output limits, parent/request cancellation, prepared-policy
invalidation, SQL RETURNING and Cypher SET RETURN refusal before private staging
or publication. A changed ACL requires fresh preparation; a missing ACL capability
retains its typed error. Branch-switch cases retain the distinct branch error.
Cypher cases retain earlier successful statements through refused
updates in both locking modes, enforce exact/zero row and payload limits, and
distinguish aggregate result size from affected-node count and zero matches.
Persistent coverage reopens a database after refused SET RETURN statements and
checks that only successful transaction statements survived. The executor
mutation-preflight owner independently proves output refusal precedes any storage
write call.
The production qualification fixture counts separate preparation/execution
admissions. Its small mixed soak funds both phases and bounded stream buffers
with two checkpoint working-memory floors plus a 24 MiB margin for its own
foreground and background work (the automatic owner and an explicit
checkpoint can each hold a floor at once, #2070),
retains a raw dataset twice that size (3,728 nodes, 32 KiB payloads),
and preserves the 32 KiB blocking-operator/64 KiB segment-cache limits, complete
query counts, checkpoint advancement and final zero-admission assertions.
`api::query_request::host::tests` also covers host-scorer delivery through the
concurrent and transaction entry points. These remain root-unit regressions;
the weekly platform runtime lane exercises the request families with ACL enabled
and disabled. Core cancellation tests cover linked cancellation/waker cleanup,
controller preservation and common-ancestor work accounting in that lane.

`api::query_request::budget_tests` exercises one mixed Cypher/SQL read budget
while concurrent writes advance, rejects cumulative row/payload overflow without
debiting failed owned results, and charges EXPLAIN's delivered report. These
cases share the request family's root-unit and weekly platform owners.
`embedded_tokio::request_tests` covers owned request attachments, ACL enabled
and disabled, host-scorer invocation/disposal, streaming ceilings, cancellation,
admitted SQL template reuse with rebound parameters, SQL/Cypher RETURNING rejection
before commit with unchanged epochs and refunded admission, and refusal while an
explicit Embedded transaction is open. The weekly
runtime lane runs the complete Tokio family with `tokio-runtime`, then these
request cases with `tokio-runtime,acl`. Its saturated-admission case also proves
SQL waits for capacity before parsing. Native CI owns execution; local strict
Clippy checks compile the same test sources.

The capability-based [API naming migration](PUBLIC_API_NAMING.md) moves the
embedded store families to `embedded_store::`. Candidate facade identity and
entrypoint checks remain in `embedded_store::candidate_facade_tests`, and the
search-owned builder, report and shadow cases retain their existing search
test targets and feature matrices. The renamed families keep their execution
lanes and assertions.

`embedded_store::concurrent_owner::tests` requires a second writer to commit while
the first transaction callback remains suspended, then checks both the retained
old snapshot and the newly published state and released admission memory. It
uses the existing App snapshot fixture and root general unit owner.
The weekly native runtime lane also runs this family and
`embedded_store::app_read_snapshot_tests`, preserving their mixed-statement,
publication-failure, unwind, admission and old-generation assertions after Mem
switches to the concurrent transaction kernel.

`api::concurrent::graph_preparation_tests` compares actual planner bypass counts
with pessimistic execution/replay counters. One statement prepares once even when
new locks require two executions; the next statement rebinds its parameters and
uses the staged schema. Refused output restores the statement without dropping
earlier writes or their locks. This is owned by the root general unit suite and
the macOS/Windows runtime lane. Existing request, lock and serializability
families continue to cover the shared execution kernel; preparation counts are
not latency or allocation measurements.

The same family also pauses a sealed graph transaction between compaction and
WAL encoding, proves a disjoint writer commits during that pause, and verifies
that an intervening conflicting writer is rejected before WAL and stays rejected
after reopen. `api::concurrent::publication::tests` covers borrowed read-only
Cypher views across publication generations, mutable/EXPLAIN fallback, limits,
cancellation, reports and private observation refresh. These additions retain
the existing root general/concurrent owners, checked profile and timeouts.

Storage's existing unit owner covers cached COW page weights through replacement,
mutable guards, splitting, retain/unwind and saturating payload sizes;
relationship record sharing preserves old snapshots and untouched payload
addresses. `version::page_history_tests` exercises page-owned history charges,
last-owner refunds, unmanaged-root adoption, epoch-cache invalidation and pruning
without spare history budget. Existing retention, checkpoint admission and WAL
codec/recovery families remain their complementary owners. Manual release-only
`cargo bench --locked --bench mvcc_hot_paths` compares identical fixed-work
harnesses on baseline and candidate for small/large COW pages, pinned/unpinned
relationships, concurrent Cypher reads and synchronized graph commits including
reopen validation. It is excluded from CI; measurements and limits are linked
from [the MVCC validation protocol](MVCC_COMMIT_VALIDATION_PROTOCOL.md).

`api::concurrent::autocommit::tests` covers ordinary Cypher writers sharing a
label but updating distinct unique keys, readers progressing while private
execution is suspended, intervening commits without replanning, excluded unique
candidates, schema invalidation, cancellation/output refusal, and durable create
IDs after reopen. The root concurrent suite and macOS/Windows runtime lane own these
cases, along with out-of-core unique lookup, EXPLAIN ANALYZE rejection, mutation
summary ceilings and expression/NULL predicate parity.
The expression fallback uses a supported `COALESCE` comparison. The concurrent
read-observation cases pause SQL and Cypher private execution before publication;
post-commit telemetry is not a prepublication synchronization point.
`embedded_store::read_execution::tests` additionally exercises the actual
admitted report adapter with two such writers, captured plans, one preparation
per statement and full admission refund. These are correctness/operation-count
checks, not release latency or allocation evidence.

`embedded_tokio::concurrency_tests` covers both ordinary languages with two
writers and advancing readers, preparation reuse across intervening commits,
direct-host mutation exclusion, database replacement refusal, cancellation and
complete admission refund. It uses the same concurrent kernel phase gates as the
facade regressions. Root Tokio and the existing macOS/Windows Tokio-entrypoint
lane own this family; these are correctness checks, not release benchmarks.
The held-commit-owner regression additionally requires newly submitted SQL,
Cypher and streaming reads to finish against the previous complete publication
before the writer releases its owner, then observe the new value after release.
`embedded_concurrent::tests` belongs to the existing root general partition and
covers the synchronous admitted facade, publication replacement, cold persistent
SQL template reuse, explicit transaction refusal, mutation result-budget atomicity
and permit refunds. Deterministic clock regressions distinguish autocommit and
new read-transaction start times over one unchanged publication from repeated
statements and forks inside one transaction. Replacement tests saturate the
owner governor, check both inner and outer ordinary admission and retained-node
admission, and retain live old/replacement cursors to verify charge custody and
full refunds. Both full-handle and database-only replacement are covered, with
and without a prior retained read. The removed database is adopted by a separate
`EmbeddedGraph` before the next facade cursor; its governor must receive no
charges from that cursor, including when the shared binding is still cold.
Both first-read orders are covered: new graph cursors charge only the graph,
including node views that outlive their cursor; new facade cursors charge only
the facade. A snapshot captured before transfer opens its first retained cursor
after adoption and still charges and refunds the original governor.
The unique-lookup fixture contains 128 rows so retained-node admission uses an
index seek rather than the optimizer's tiny-label scan.
Administrative callbacks and replacement must also preserve visibility of live
retained charges through the database's retained-result snapshot.
The existing Tokio family also checks SQL clocks on worker threads and governor
consistency after full-handle replacement; the FFI temporal family checks fresh
SQL autocommit clocks without intervening writes. No lane or timeout changes.
`bindings/ffi/src/concurrency_tests.rs` belongs to the existing native FFI target;
it exercises ordinary ABI reads while the database owner is held. Retained
numeric/node cursor ownership continues in the existing FFI retained families.
Retained FFI fixtures configure the embedded owner's governor through typed open
configuration, including the shared handle quota and pinned resource limits.
Their 256 MiB ordinary memory budget also funds schema setup and mutation
reservations; retained byte and handle limits remain independently constrained.
The inadequate-handle-limit case proves pre-binding refusal, then transfers the
same database into a newly configured owner before any result has been issued;
administrative database replacement does not replace a live facade's governor.
The manual `embedded_mvcc_bench` example compares serialized and MVCC admitted
entrypoints in the same process with alternating order, one/four workers,
read-only/90:10 workloads, per-operation latency and exact final write counts.
It is not a CI target or a persistent-durability throughput qualification. See
[embedded MVCC concurrency](EMBEDDED_MVCC_CONCURRENCY.md) for commands and scope.
Planning regressions now test compatibility across data/checkpoint changes,
configuration refusal and durable execution/reopen rather than the retired
whole-publication equality fence. Existing explicit transaction fences remain.

`api::concurrent::autocommit::sql::tests` covers two ordinary SQL point writers
and advancing readers, old publication release before lock waiting, fresh-snapshot
arithmetic, changed constraint scopes, excluded predicate candidates versus
explicit writers, independent table inserts with UUID defaults, FK cascades,
RETURNING refusal, precommit cancellation and durable reopen. Prepared DDL/Strict
Append execution receives diagnostic-only text to detect parser fallback. The
root concurrent unit suite and an exact required macOS/Windows runtime filter own
these cases. Existing explicit-transaction stale-snapshot tests remain unchanged.
These assertions establish scope/ownership behavior, not release speedup.

`HawDBAutocommitScope` joins the existing `docs/tla:storage_models` positive
owner. Its three manual controls (`UnprotectedPredicate`, `EarlySnapshot`,
`IgnoreSchema`) distinguish predicate protection, snapshot ordering and admission
invalidation. They do not replace positive checking or native scope-mapping tests.

`embedded_store::read_execution::tests` covers ordinary owned/streaming and report
reads from published views: streaming and report-observation callbacks must allow
a writer and fresh reader to finish, and execution-admission telemetry must
release the preparation view in both ordinary and report entrypoints.
Data-only commits remain reusable; schema and database-instance changes reject
the old preparation before execution. Every case checks released admission
memory. Report cases also require one cache lookup per preparation and preserve
physical-plan capture with rebound parameters. External text/vector seed reports
admit the published projection's I/O depth without retaining its generation while
waiting; graph-only reports and plain EXPLAIN do not reserve projection I/O.
A projection I/O-depth change during admission rejects the old request and
releases its preparation, execution memory and I/O reservations.
The root general unit owner and weekly runtime lane execute this family.
Production resource-profile cases in the same family require completion while
the publication owner is held, live cache observations with the original durable
and manifest metadata, one preparation, host/statement ceilings and full refund
after refusal. Admission telemetry advances data, schema or the database instance;
profiling releases its preparation view and rejects stale evidence against the
execution epoch. `store::tests::detached_snapshots_preserve_live_cache_and_captured_manifest_observations`
additionally checks nested snapshots after their writable owner closes. These
observations are shared cache/process metrics, not per-query concurrency attribution.
The family also checks schema guidance and generated queries against the last
published view while a direct writer holds the owner. Generated reads use one
preparation lookup, retain parameter/row/payload checks, and reject a stale
generated context after an ordinary data commit during admission. Plain EXPLAIN
observation covers read, DML and DDL plans while a writer and fresh reader finish.
Generated parameter rejection uses an explicitly typed `Thread.id` property; an
undeclared `Any` property correctly accepts integers. Both admitted generated-read
entrypoints reject invalid parameters before preparation and leave the plan-cache
counters unchanged; snapshot epoch validation still occurs at execution.
EXPLAIN observation uses a
separate 64 KiB host result budget for retained plan/schema metadata; ordinary
App reads keep 16 KiB. Failed observations surface the original query error
after releasing the waiting writer, without panicking inside telemetry.
`api::query_runtime::tests` checks that plain EXPLAIN never executes write plans,
ANALYZE rejects DML/DDL, zero diagnostic budgets fail, and direct/forked read
snapshots retain captured query settings with statement-local overrides. These
tests use the existing root general and weekly runtime owners and features.
Small logical-payload cases preserve successful bounded reads and typed payload
refusals while separately testing a stricter caller result-memory reservation and
zero delivery on refusal. Governor counters include both preparation and execution
admissions, with complete release after each statement.

The App snapshot family also exercises out-of-core generation replacement through
the actual Mem maintenance entrypoint while a snapshot callback remains active.
It checks the old graph/projection pair, the newer pair, generation advancement,
release of the old reader after callback completion, and refunded admission.
The FD-pressure retry case holds descriptor reservations on another thread so
refresh cannot borrow them; it checks the old pinned reader and same-handle retry.
This covers `SearchOutOfCoreReader::refresh_shared` through its embedded host;
the resident fixture now applies three graph/projection updates while an old
snapshot remains active and checks fresh/old pairs plus final refund. Resident
report-observation tests cover ordinary and external text queries while a writer
and a fresh reader advance. Search resident-generation units cover shared funding,
capacity refusal/retry, last-owner release and frozen freshness in query reports.
The existing Search feature matrix and root runtime lanes own these cases.
The resident text-seed fixture requires the graph, SQL and projection writer to
finish before the retained snapshot callback returns, then verifies its old
results and epoch remain stable. Incremental out-of-core helper fixtures submit
documents in the generation writer's required strictly increasing ID order.
The text-seed fixture also exercises the report entrypoint and EXPLAIN ANALYZE
with the captured out-of-core external operator. Plain/analyzed explain rows
have an explicit 1 MiB diagnostic cap and debit their delivered row/payload from
the cumulative snapshot ledger; ordinary reads keep their 8 KiB snapshot cap.

The root general `embedded_store` family exercises out-of-core text, hydration,
graph context and `CALL vector_search` with default DiskANN and explicit RaBitQ
artifacts. It checks typed ANN/raw score sources and the raw-scan behavior of
disabled compression. Replacement/shadow evidence fixtures explicitly select
RaBitQ because their compression gate remains required; sampled default-backend
recall retains DiskANN. `production_search::tests` likewise builds explicit
RaBitQ artifacts for its required/preferred compression lifecycle probes.
The default/minimal staging session family counts both deleted native keys and
legacy document tombstones before reducing the complete pinned source interval.

## Execution lanes

| Lane / entry point | Problems covered | Execution policy |
| --- | --- | --- |
| GitHub Actions root: `//:hawdb_unit_tests`, `//:hawdb_system_sql_loom_tests`, `//:hawdb_linux_ci_smoke_tests`, CLI/shadow and package-parity targets | Embedded facade behavior, concurrent publication, recovery, public consumers, compatibility protocols and benchmark evidence | Required PR and mainline regression coverage. The PR lane excludes the explicit checkpoint targets below; the mainline lane retains the aggregate coverage. Fuzz is excluded. |
| GitHub Actions root, `test-support`: `//:hawdb_unit_test_support_tests` (member of `//:hawdb_unit_tests`) | Root unit cases that exist only with the `test-support` feature: reads beside immutable-object retirement (#1959), leftover checkpoint candidates (#1979), checkpoint crash temporaries (#1974), WAL-tail failures, stationary-Consumer refusals, carried-graph repair | Required in the existing GitHub Actions root context through its suite; see [root cases gated on test-support](#root-cases-gated-on-test-support-1965). |
| GitHub Actions crates: `//:hawdb_presubmit_crate_tests` | Internal component contracts and exact Search feature profiles | Required checked-profile component coverage (the release-only observer target runs in the native lane). Each package owns `:presubmit_tests`; manual-only targets must not accidentally enter implicit suite discovery. |
| Race test: `.github/workflows/race.yml`, `api::tests::race::concurrent_commits_reads_and_checkpoints_hold_snapshots` (also runs in the ordinary root lib suite) | Concurrent autocommit commits, pinned reads and checkpoint publication/reclamation under real threads. ThreadSanitizer reports Rust data races while the test asserts pinned snapshot stability, monotonic latest counts, the final count and reopen durability | PR path-scoped GitHub Actions lane (`src/**`, `crates/**`, Cargo, `rust-toolchain.toml` or the workflow itself), nightly `-Zsanitizer=thread -Zbuild-std` on `x86_64-unknown-linux-gnu`, 60-minute job ceiling and `CARGO_BUILD_JOBS=2`. Replay with `RUSTFLAGS=-Zsanitizer=thread TSAN_OPTIONS=halt_on_error=1:second_deadlock_stack=1 cargo +nightly test -p hawdb --features tokio-runtime -Zbuild-std --target x86_64-unknown-linux-gnu --lib api::tests::race::`. Not a fuzz or timing campaign. |
| GitHub Actions checkpoint growing-table presubmit: `//:hawdb_unit_checkpoint_headroom_growing_table_tests` | Complete steady-insert growing-table headroom regression | Required PR context `Linux / checkpoint-growing-table`; exclusive local test execution over the shared checked root binary. |
| GitHub Actions checkpoint large-commit presubmit: `//:hawdb_unit_checkpoint_large_commit_tests` | Uninterrupted whole-district and oversized-commit checkpoint controls | Required PR context `Linux / checkpoint-large-commit`; exclusive local test execution over the shared checked root binary. |
| GitHub Actions checkpoint lifecycle presubmit: `//:hawdb_unit_checkpoint_lifecycle_tests`, `//:hawdb_unit_checkpoint_large_commit_interrupted_tests` | Lifecycle, cancellation, deadline and process-stop cases | Required PR context `Linux / checkpoint-lifecycle`; exclusive local test execution over the shared checked root binary. |
| GitHub Actions checkpoint lifecycle presubmit (slow cases): `//:hawdb_unit_checkpoint_lifecycle_sustained_tests`, `//:hawdb_unit_checkpoint_lifecycle_floor_tests` | The three slowest `api::automatic_checkpoint::tests` lifecycle cases (`progress::default_facade_sustained_writes_checkpoint_beyond_default_operation_limit`; `working_memory_floor::checkpoint_charges_stay_within_the_floor_and_row_envelope_from_1x_to_8x`, `working_memory_floor::budget_below_floor_refuses_retryably_then_recovers`), moved out of `//:hawdb_unit_checkpoint_lifecycle_tests` ([#2372](https://github.com/nowledge-co/hawdb/issues/2372)) | Required PR context `Linux / checkpoint-lifecycle` (targets listed explicitly in `scripts/linux-ci/test.sh`); not part of `//:hawdb_unit_tests`, so the root job never runs them; `exclusive`, single-threaded, per-target 900 s limit. |
| GitHub Actions checkpoint controls presubmit: `//:hawdb_unit_checkpoint_headroom_controls_tests` | Remaining headroom controls | Required PR context `Linux / checkpoint-controls`; exclusive local test execution over the shared checked root binary. |
| GitHub Actions dense analytics: `//:hawdb_unit_analytics_rss_tests` | Persistent graph identity admission, edge streaming and bounded incremental RSS in a fresh process | Separate exclusive target; dense fixture construction is outside the measured child's RSS baseline. |
| GitHub Actions storage crash recovery: `//:hawdb_storage_crash_recovery_tests` | Subprocess termination at persistence boundaries, complete transaction recovery, endpoint integrity and artifact generations | Dedicated job binds evidence to source/toolchain/features. Process termination does not alone establish power-loss safety. |
| Node.js and Electron binding ([#1829](https://github.com/nowledge-co/hawdb/issues/1829)) | `bindings/node/tests/database.test.mjs` covers parameterized SQL/Cypher, lossless int64/binary/tagged values, worker-environment finalization, atomic callback transactions and expired scopes, persistent reopen, backup/restore, logical dumps, budget refusals and reentrant close. `package.test.mjs` packs and installs a root/platform pair into a fresh consumer. `tests/electron.mjs` uses that installed package in an actual Electron utility process, then repeats SQL/Cypher, transactions, bigint IPC and reopen in an ASAR-packaged app. It checks the native addon's unpacked archive metadata using a host-native member path and confirms the unpacked file exists. Owned by `.github/workflows/node-bindings.yml` on macOS arm64/x64, Linux glibc arm64/x64 and Windows x64; all use the repository profile, two Cargo build jobs and serial Node tests, with a 90-minute job ceiling (not an execution-time measurement). Each case uses its own temporary database paths. No fuzz or benchmark lane. Independent binding strict Clippy runs per host. Replay and explicit unsupported targets/publication setup: [Node binding](../bindings/node/README.md#build-and-validation). The pinned Electron installer runs before runtime qualification, with at most three attempts, 5/10-second backoff and a 10-minute installation ceiling; exhaustion fails the job. Actual and ASAR-packaged runtime tests execute once, without retries. No Electron version is qualified until its runtime lane passes. |
| Native bindings: `//bindings/ffi:hawdb_ffi_tests`, `//bindings/go:hawdb_go_tests`, `bindings/bun`, `//bindings/python/...` | C ABI retention, host ownership/errors, Go integration/race checks, Bun FFI ownership/lossless `i64` behavior (native and wide JSON paths, nested records, signed zero and escaped event bodies via `cd bindings/bun && bun test tests/json.test.ts`), reentrant close and sparse-array refusal, and Python behavior | Binding-specific PR/mainline workflows; the Unix Native Bindings matrix runs Bun against the same Bazel-built C ABI as Go. Bun lifecycle regressions run an instrumented internal native bridge in isolated child processes (5s per child), covering parameter/option getters that close a database or library, deterministic pointer-address reuse, and healthy-call ownership; the real-engine suite remains in the parent process. Open options (#1656): C ABI `open_options_tests` and Bun `tests/open-options.test.ts` cover every `hawdb_open` key (durability observed through `SHOW CURRENT BRANCH`, row and payload budget refusal, the monotonic-append fast path with out-of-order/duplicate fallback and reopen), unknown-key and invalid-value rejection before the database path is created, and defaults restored on a reopen without options; replay with `bazel test //bindings/ffi:hawdb_ffi_tests --test_arg=open_options` and `bun test tests/open-options.test.ts` (needs `HAWDB_LIBRARY`). Backup, restore and scrub (#1658): C ABI `maintenance_tests` and Bun `tests/maintenance.test.ts` back up an open database, keep writing, restore into a fresh directory with an identical report and reopen it at the backed-up state; scrub the original, a read-only handle and the restored copy; flip a byte of the served canonical checkpoint in a restored copy and expect a CRC32C/SHA-256 scrub failure that poisons only that handle; and refuse a damaged backup, an existing destination, read-only/in-memory backups and NULL arguments without creating the destination. Bun lifecycle scenarios `backup-close`, `backup-reuse`, `restore-backup-library-close` and `restore-destination-library-close` pass boxed paths whose conversion closes the database, closes and reopens one at the same address, or unloads the library, and assert that nothing is dispatched; `maintenance-healthy` is the control. Replay with `bazel test //bindings/ffi:hawdb_ffi_tests --test_arg=maintenance_tests` and `bun test tests/maintenance.test.ts` (needs `HAWDB_LIBRARY`). Transactions (#1657): C ABI `transaction_tests` cover SQL and Cypher statements committing together across reopen, rollback, use after commit/rollback (`no_transaction`), nested begin and autocommit beside an open transaction (`transaction_open`), a failed statement followed by rollback, close-with-open-transaction rollback, and a read-only handle; Bun `tests/transaction.test.ts` covers commit-on-return, rollback-on-throw, misuse errors, and crash/reopen through `tests/fixtures/transaction-crash.ts`, a child that SIGKILLs itself inside the transaction body (before commit is called) or after commit returned (30s per child), after which the parent sees none or all of it respectively. A kill between durable publication and commit's return is not exercised; that lost-acknowledgment outcome is documented as unknown but never partial. Replay with `bazel test //bindings/ffi:hawdb_ffi_tests --test_arg=transaction_tests` and `bun test tests/transaction.test.ts` (needs `HAWDB_LIBRARY`). JSON tests cover top-level/nested sparse arrays and dense null/empty-list controls. Replay with `bun test tests/json.test.ts tests/lifecycle.test.ts` from `bindings/bun`; these targeted tests need no native library. Windows contracts and scheduled qualification are distinct receipts. See workflow definitions for current triggers. |
| Swift: root `Package.swift`, `bindings/swift/Tests` | Owned C ABI results; exact signed/unsigned 64-bit codecs and native tags; unmodified map/parameter names; SQL/Cypher, empty/NULL results, error recovery, persistence/reopen, read-only and budget refusal; transaction commit/rollback, nesting and escaped-handle refusal; concurrent query/close and deinit cleanup; downstream SwiftPM product/module-map consumption | Existing Native Bindings Linux/macOS matrix, using its existing Bazel-built shared library. Ubuntu uses Swift 6.0.3; macOS uses the runner's Swift 6+ toolchain. `swift test -j 2 -Xswiftc -warnings-as-errors` runs the complete XCTest inventory, followed sequentially by `swift run --package-path bindings/swift/Tests/Consumer -j 2 -Xswiftc -warnings-as-errors`, both with explicit native library search and runtime paths. See [Swift replay commands](../bindings/swift/README.md#verification). No crash/power-loss or Apple mobile-platform qualification is implied. First build includes Swift module compilation plus the shared existing engine build; no new Rust build profile or benchmark lane. |
| Swift iOS: `.github/workflows/swift-apple.yml`, `bindings/swift/build-apple.py`, `bindings/swift/test_build_apple.py` | Device arm64 plus simulator arm64/x86-64 archives; refusal of missing slices, stale headers, and unrepresented native link dependencies; generated SwiftPM binary consumption and all 21 Swift codec/query/lifecycle/transaction cases in an iPhone simulator | Manually dispatched macOS lane. Builds default-feature static archives sequentially under the repository release profile, two Cargo jobs, then strict release-profile iOS C ABI Clippy for all three targets. Generic-device Swift compilation and the complete simulator XCTest suite follow sequentially, with parallel testing disabled. Uploads the source-bound package only on success, with independent logs/xcresult evidence. Portable packaging refusal controls run first. Physical-device runtime, App Store and power-loss acceptance are separate; see [Apple replay](../bindings/swift/README.md#ios-and-xcframework). First build includes three native release compilations, target-specific Clippy metadata and Swift/Xcode module builds; no speedup is claimed. |
| Darwin host primitives for Swift iOS | Storage `file_io::rename_new::tests` and QoS `process_memory::tests::peak_rss_uses_native_platform_units`: native exclusive directory publication, current-process Mach RSS, and byte-valued Darwin peak RSS without Unix KiB multiplication | Existing storage/QoS Rust lanes retain every test and profile. Apple cfg branches now include iOS, while the existing non-Apple fallback is unchanged. iOS C ABI cross-target strict Clippy compiles these library paths; simulator Swift persistence/concurrency tests exercise the linked engine. Replay `cargo test --locked -p hawdb-storage file_io::rename_new::tests` and `cargo test --locked -p hawdb-qos process_memory::tests`. |
| MoonBit Native: `//bindings/moonbit:hawdb_moonbit_tests` (Rust lifecycle + real-engine conformance) | Direct Rust adapter builds against `//:hawdb`; Rust ownership, codec (including exact Decimal text, malformed-tag refusal and literal marker maps), autocommit/transaction separation, SQL/Cypher, transactions and durability contracts | Native Bindings Bazel runs the toolchain-free `//bindings/moonbit/native:hawdb_moonbit_rust_tests` on Linux for engine changes and on macOS by dispatch. `.github/workflows/moonbit-native.yml` runs the `manual`-tagged executable conformance through Bazel on Linux (also macOS by dispatch) and through Cargo on Windows, for SDK changes and mainline engine changes; the MoonBit compiler must be on `PATH`. |
| Python release: `.github/workflows/pypi.yaml` | Released tag/version/main-history agreement, reviewed shared dependency identities, byte-identical sdist lock/profile and tool exclusions, five native wheel builds from that sdist, installed default/Pydantic binding tests, typing/license/metadata payloads and PyPI file hashes | Manual dispatch for an existing release tag. Linux x86-64/AArch64 use manylinux 2.28; macOS x86-64/AArch64 and Windows x86-64 build natively. Reuses `bindings/python/tests` on CPython 3.11; the final public install smoke is Linux x86-64 with bounded index/CDN retries. No fuzz campaigns or new presubmit test lane. Build cost includes a first release-profile compilation on each platform. See [publishing](../bindings/python/README.md#publishing). |
| Native C ABI release: `.github/workflows/native-release.yml`, `//:native_release_package_script_test`, `//:native_release_mode_script_test` | Release-mode mapping: the mode test evaluates the real workflow's job and step conditions with the real `scripts/native-release-mode.py` and proves manual dispatch for a stable `v<x.y.z>` release uploads and publishes under npm `latest`, a `-dev.<n>`/`-nightly.<n>` prerelease under `dev`/`nightly` (`test_each_release_kind_uploads_and_publishes_under_its_dist_tag`), while a draft, a tag/version mismatch and a prerelease flag that disagrees with the version reach no build, upload or npm job (`test_refused_releases_ship_nothing`); `publish-assembled.sh`, run against stand-in `npm`/`jq`, refuses unknown dist-tags, a prerelease version under `latest` and channel mismatches, and never lets `npm` read its package list (a 2FA prompt reading it once failed local publishes with `EOTP`); release tag/version agreement across the root, `bindings/ffi` Cargo/Bazel and `bindings/bun` versions; `--config=prebuilt` C ABI archives for macOS arm64/x86-64, Linux glibc x86-64/AArch64 and Windows x86-64; per-archive manifest (revision, default feature profile, ABI rule, measured macOS deployment target or glibc floor, static-link flags, file hashes); macOS `@rpath` install name and ad-hoc signature; shared and static C links of `bindings/ffi/examples/embed.c` (Windows: import library); the Bun suite against each unpacked archive; `SHA256SUMS`; byte-identical release-asset retries; npm trusted publishing and a public zero-argument install smoke | Manual dispatch for a published stable GitHub Release (`v<x.y.z>`) or a development prerelease (`v<x.y.z>-dev.<n>` or `-nightly.<n>`). Pull requests changing the pipeline build and test Linux and Windows archives without upload or publish. Both script tests are in the required root `//:hawdb_unit_tests` aggregate; the packager test runs with stand-in libraries and mocked `otool`/`objdump`/`readelf` output. Replay with `bazel test //:native_release_package_script_test //:native_release_mode_script_test`, or `python3 scripts/package-ffi-release.test.py` and `python3 scripts/native-release-mode.test.py`. Build cost is a first release-profile compilation on each of the five runners. The npm job runs only when the `NPM_TRUSTED_PUBLISHING` repository variable is `enabled`. See [prebuilt libraries](PREBUILT_LIBRARIES.md). |
| Bun npm packages: `bindings/bun/tests/platform.test.ts`, `bindings/bun/tests/npm-package.test.ts` | Host to `@nowledge/hawdb-ffi-<platform>` selection; glibc/musl detection from the running executable's ELF program interpreter (synthetic images: a glibc process on a host that also has musl installed selects glibc, a musl process stays refused, static/non-ELF/32-bit/unknown interpreters give no libc; on Linux hosts also the real Bun process); unsupported-host, missing-package and other-release refusals (a resolved platform package whose `package.json` version differs from the main package); platform table agreement with the release matrix; packed main/platform tarball contents and zero-argument `loadHawDB()` from a fresh `node_modules` tree, and refusal of an older platform package installed in place of the pinned one | `platform.test.ts` needs no library: `bun test tests/platform.test.ts` from `bindings/bun`. `npm-package.test.ts` uses the harness `HAWDB_LIBRARY` and runs in the Unix Native Bindings Bun step and in every Native Release build (Windows installs the assembled directories instead of tarballs). |
| Python dependency lock: `bindings/python/test_check_lock.py` and `check_lock.py` | Reject shared version/source/checksum drift and local engine version mismatch; accept reviewed multiple-version selections and binding-only dependencies | Existing Python Bindings pip job, before its locked wheel build. Replay: `python -m unittest discover -s bindings/python -p test_check_lock.py` and `python bindings/python/check_lock.py` with Python 3.11+. These pure metadata controls do not join the Bazel native-binding test inventory or compile the engine. |
| Weekly platform and daily Windows abandonment qualification | Supported platform/feature combinations and the complete Windows abandonment/GC fault matrix | Scheduled or explicit workflows. They are not fuzz time budgets. |
| Cypher PEG frontend | The default statement, profiled, pipeline and projected-filter entries use the compiled peg grammar with a Cypher-specific lexer. Selected captures lower to owned ASTs; immutable pre-removal and independently compiled main fixtures cover complete AST/source spans and rejection classes, including the current Mem query contracts. Generated clause/wrapper, contextual-keyword, UTF-8 truncation and backtracking cases cover anonymous-name order, hints, procedure admission and independent work/capture/nesting limits. The core function catalog supplies list/string names. Compact capture tests cover branch span/count boundaries, alias tag overlap, borrowed child slices and arena fallback; property-only scalar lists lower directly without temporary value lists. Private 12-byte lexer tokens retain the existing byte/token limits; range/layout tests cover full admitted offsets, UTF-8, named parameters and EOF. Logical capture budgets are unchanged. Rank CASE lowering has 2,026 independently exported main statement/pipeline outcomes covering literal and parameter branches, mixed references, operators, parentheses, invalid values and nesting boundaries; complete AST hashes include source spans. Independent main diagnostics cover 693 CSV-message, string-decoding, argument-arity, computed-UNWIND location and overflowing-integer location repairs, checking complete error strings and source positions. A third independent fixture adds 815 value/scalar-default diagnostic repairs and four procedure-argument controls, preserving existing correct diagnostics and checking complete messages and positions. A fourth fixture adds1,590 predicate, punctuation and trailing-input repairs (1,548 distinct cases); a Unicode-message/context regression verifies single-buffer diagnostic formatting. SQL retains its separate memoized PEG engine and resource tests. Handwritten drivers, the duplicate Cypher DSL and backend selection feature are removed. | `cargo test --locked -p hawdb-cypher`; `bazel test //crates/cypher:hawdb_cypher_tests //crates/cypher:hawdb_cypher_backtracking_fuzz_tests`. SQL engine regressions remain in `//crates/sql-syntax:hawdb_sql_syntax_tests`; SQL/PGQ integration targets remain unchanged. No new CI or crate boundary. |
| Local Shiro and MVCC tools | Generated SQL/Cypher result relations, parser/storage campaigns, independent Decimal/Cypher/temporal/keyless models, optimistic history checking and composite/secondary/keyless range-lock models | Manual only. Existing `//tools/shiro:shiro_tests` and `//tools/shiro:shiro_cli_tests` own Shiro controls. MVCC range controls use `cargo test --locked --manifest-path tools/mvcc-fuzz/Cargo.toml ranges`; campaigns/replay/reduction are documented in [Shiro](../tools/shiro/README.md) and [MVCC](../tools/mvcc-fuzz/README.md#composite-secondary-and-keyless-range-models). Preserve legacy replay formats; new coverage uses explicit protocols. No CI, scheduling, profile or deadline change. |

## Root regression owners

Namespace durability anchors use the existing storage descriptor tests,
`branch_project_open` integration target and root power-loss family. Storage
cases cover bounded inclusive barriers, unchanged default ancestry, failed
barrier retry/accounting, pre-effect validation, canonical aliases, symlink
escape and live-owner configuration conflicts. Related sibling components
inherit the explicit host anchor while retaining their own finite descriptor
domains; nested components keep the containing domain's capacity. Detached
producer scratch keeps the initiating project's descriptor accounting. Scratch
inside its explicit anchor stops there inclusively; scratch outside retains its
complete ancestor walk. Both paths propagate failed barriers without leaking
permits. Storage directory-sync cases retain failed operation/path/native-source
diagnostics and typed descriptor-budget classification through contextual IO
errors. These use the existing storage unit/native owners without a new lane.
The Windows descriptor case uses a fresh thread with a restricted token, removing administrator-group
authority and privileges without changing machine ACLs. It opens and reopens a
private project and sibling component beneath the OS-owned temp directory. The
embedded facade case round-trips graph and SQL data, opens and reopens the
sibling search store, checks its live descriptor domain's anchor, and refuses missing incremental projections
without creating them. The anchored initial-installation recorder
reuses the complete before/after mkdir, lost-write and committed mixed-transaction
oracles of the default installation case. These cases add no CI job or profile;
the native Windows storage descriptor lane discovers the restricted-token case.
Local replay filters are `namespace_anchor` (storage) and
`namespace_durability_anchor` (facade integration and power-loss owners).
The recorder requires the root `test-support` feature; the ordinary default
unit executable does not contain it. Replay it with
`bazel test //:hawdb_unit_test_binary --//:windows_native_profile=facade_all --test_arg=namespace_durability_anchor`
or `cargo test --locked -p hawdb --all-features --lib namespace_durability_anchor`.
Its existing full-feature qualification owner is the branch power-loss
workflow's `remaining` partition; the native Windows storage shard separately
owns the restricted-token descriptor case.

| Target / family | What it detects | Notes |
| --- | --- | --- |
| `//:hawdb_manual_checkpoint_tests`, `//:hawdb_manual_checkpoint_minimal_tests` | Explicit ordinary/concurrent/embedded checkpoints preserve durable publication independently of background support/admission. Embedded controls retain one same-governor background or foreground I/O permit, distinguish allowed foreground work from legitimate refusal, and check reopen and refunds. | Compatibility labels for the unpublished `hawdb-test-contracts` crate; default merges these five cases with six WAL recovery cases, and minimal retains those five plus all six WAL cases already available under Cargo without default features. Both required root carriers retain the original 300s deadline and use exclusive/single-thread execution. Replay `cargo test --locked -p hawdb-test-contracts --test checkpoint_contracts`, adding `--no-default-features` for minimal. The existing root automatic-checkpoint `publication_io` family also pauses the actual owner with its acquired wave, observes manual suspension, and checks durable completion/refunds under [#1219](https://github.com/nowledge-co/hawdb/issues/1219). |
| `//:hawdb_unit_general_tests` | Embedded API, schema/query and general facade regressions | Shared unit executable; partition script assigns each discovered case an owner. |
| Embedded query-report optimizer feedback | `embedded_store::tests::graph_query_with_report_can_capture_physical_plan_on_demand` keeps plan capture opt-in and correlates the selected fingerprint, optimizer estimates and executor actual rows through stable plan-local operator IDs. `graph_query_report_keeps_template_estimates_distinct_from_bound_observations` distinguishes reusable-template estimates on cache miss/hit from bound estimates on forced `memo` and `direct_fallback` bypasses, using 95/5 bindings and complete operator identity maps. The ordinary report path retains executor actuals while proving plan identity and optimizer estimates stay absent without capture. | Existing `//:hawdb_unit_general_tests` owner, profile and timeout; focused replay: `cargo test --locked -p hawdb --lib graph_query_with_report_`. Ref [#1596](https://github.com/nowledge-co/hawdb/issues/1596). |
| Automatic checkpoint `read_handoff` | Read callbacks, concurrent and SQL reads adopt ready generations; invalid identities fail closed; typed EXPLAIN ANALYZE progresses without the owner mutex | Six cases in `//:hawdb_unit_checkpoint_lifecycle_tests`, including shared embedded read-only handoff with an old snapshot pinned and no subsequent write. The seal-pause fixture waits for the owner's handoff-pause acknowledgement before adoption or guard release; observing `Phase::Handoff` alone races probe entry. The invalid-identity case prepares its foreign persistent database before entering the bounded owner pause, keeping unrelated setup I/O outside the 15-second assertion window. Existing query, admission refund, snapshot and reopen assertions and deadlines remain. Replay: `bazel test //:hawdb_unit_checkpoint_lifecycle_tests --test_arg=api::automatic_checkpoint::tests::read_handoff`. Ref [#1116](https://github.com/nowledge-co/hawdb/issues/1116); this fixture race is distinct from other checkpoint/branch-open stalls. |
| `//:hawdb_unit_concurrent_tests` | Transaction locks, read observation, commit admission and concurrent publication races | Known long target: [#972](https://github.com/nowledge-co/hawdb/issues/972). Preserve barriers and observations; a deadline is not a substitute for a deterministic schedule. |
| Covered pessimistic graph mutations (`covered_graph`) and concurrent metrics (`api::concurrent::metrics::tests`) | Retained staged results under existing locks, new-target/upgrade replay, stale-epoch refusal, lock timeout/retry, rollback, failed-statement atomicity, durable reopen, disabled-by-default instrumentation and explicit metrics inspection during writer ownership | Owned by `//:hawdb_unit_concurrent_tests`; local replay with `--test_arg=covered_graph` or `--test_arg=api::concurrent::metrics::tests`. Assertions use work counts and final rows rather than timing thresholds. |
| Typed pessimistic retry errors | Core transaction-error tests cover typed-only classification and preserve optimistic conflict behavior. Root concurrent transaction tests verify SQL/Cypher stale snapshots, repeated query and commit calls, typed deadlock victims, lock release, unchanged rejected graph mutations and usable transactions after statement-level lock timeout. Owned by existing core and `//:hawdb_unit_concurrent_tests` CI; replay with `cargo test --locked -p hawdb --lib pessimistic_` and `cargo test --locked -p hawdb --lib deadlock_`. |
| `//:hawdb_unit_analytics_core_general_tests` | Graph algorithms, projected artifacts, identity and generation behavior | Separate from isolated dense RSS ownership. |
| `//:hawdb_unit_analytics_rss_tests` | Dense persistent graph algorithms with bounded reader RSS and streamed adjacency | 128 nodes / 16,256 relationships. Isolated by #1030; history in [#1027](https://github.com/nowledge-co/hawdb/issues/1027). Uses the same repository test profile as every other root partition. |
| `//:hawdb_unit_recovery_tests`, `//:hawdb_unit_storage_crash_matrix_tests` | Transaction persistence, checkpoint/compaction and recovery boundary regressions | Dedicated crash-job evidence has additional identity and completeness checks. |
| `//:hawdb_unit_row_page_compaction_{materialized,out_of_core}_tests` | Physical row-page reclamation while pinned readers retain old generations; correct reopen/scrub in both residency modes | Full 16-table churn fixture and physical-byte assertions. Repository-wide checked test profile. Split by residency in #959; history in [#889](https://github.com/nowledge-co/hawdb/issues/889). |
| `//:hawdb_unit_row_page_compaction_admission_tests` | Budget refusal, retryability, failpoints and admission release around compaction | Ordinary compilation; separate from the two full convergence cases. |
| `//:hawdb_mvcc_joined_reads{,_minimal}_tests` | Joined-read dependencies, absent/filtered parents, off-page children, key bindings and sticky errors | Root presubmit; full and minimal feature contracts, each compiled once and executed as eight disjoint exact-case Bazel shards. The 16 cold/warm, point/page and parent/child-effect scenarios are individually named tests, distributed two per shard alongside seven other joined-read cases (23 cases total). Every fixture and assertion remains; each shard retains the 300-second deadline. Fixed scenario matrix rather than timed fuzz. The shard script rejects empty inventories, invalid coordinates, failed or zero-case selections; its regression checks cover both 8-case and uneven 23-case inventories. Issue #1158 tracks loaded-run timeout headroom. |
| `//:hawdb_mvcc_projection_publication{,_minimal}_tests` | Projection publication versus concurrent reads and transaction validation | Preserve publication barriers and complete observation evidence. |
| `//:hawdb_mvcc_staging_session{,_minimal}_tests` | Fixed-E graph/SQL mapping, complete-E phantom/delete/content guards, disjoint-write rejection, append/projection isolation, registered Consumer publication, cancellation and reopen | Root CI; one-item batches and hot/cold full-rebuild equality. Registered Consumer cases also run on native Windows. The competing-registration/candidate fixture uses one background slot and proves idle tokens retain no execution slots. The stationary Consumer family covers fresh publication admission, 260 resident refusals with unchanged allocation ledger/directories, native birth retirement, seal/intent FD pressure with injected pre-selection failure and seven publication/ACK/cache boundaries with live resolution and reopen. FD observers require `test-support`; other cases run in the default unit lane too. Final artifact construction is blocking. See [source-coherent catch-up](specs/SOURCE_COHERENT_SEARCH_CATCH_UP_SPEC.md) and [registered publication](REGISTERED_CONSUMER_CATCH_UP.md). |
| `//:hawdb_mvcc_full_source{,_minimal}_tests`, `//:hawdb_mvcc_baseline_comparison{,_minimal}_tests` | Exhaustive pinned visible-record enumeration across deleted-ID holes and later writes, exact per-document mapping-query accounting, duplicate IDs, full set/content comparison and full-rebuild reference | Root CI; small deterministic hot/cold fixtures. Complete-E verification adds a full-source pass and conservatively rejects every post-E write. |
| `//:hawdb_branch_project_open{,_minimal}_tests` and root branch lifecycle units | Existing-project open, recovery, leases and resource ownership | Includes V2 project selectors, exactly one retained metadata directory handle, strict foreground saturation/export retry, pending-child internal recovery completion at four descriptors, and cold branch publication and branch switching while strict foreground capacity is occupied. Verify durable identity, catalog results, reservation retirement, source isolation and reopen. Native FD scaling runs in an isolated subprocess and verifies return to baseline after closure. Persistent fixture cost is distinct from randomized exploration. |
| `//:hawdb_execution_request_contract_tests`, process-memory/search-consumer contracts | Request budgets, refusal behavior, projection generation publication and host resource policy | Preserve exact error and readiness assertions. |
| Registered stationary Consumer unit family (`cargo test -p hawdb --all-features --lib api::search_projection_consumer::`) and `//:hawdb_search_projection_consumer{,_minimal}_tests` | Native creation/catch-up/reopen, immutable old pins, completed receipts, revocation, disposable-cache recovery, transient IO retry and allocation capacity | Includes 260 actual catch-ups with an old pin, 256 unresolved rows with typed exhaustion, and transient retry through both direct open and pending-publication `open_or_create` startup recovery without reinitialization. The long capacity fixture suspends automatic checkpoint publication; checkpoint concurrency remains covered separately. Root checked-profile lane plus Unix native binding targets; positive `registered_stationary` and `_1043_` selections execute in the Windows native contract lane. [Protocol, limits and remaining gates](CONSUMER_STATIONARY_PUBLICATION.md). |
| `api::search_projection_consumer::tests::recovery::registered_stationary_*` | Same-handle preparation/lost-response retry, interrupted initializer, late generation/resident refusal, exact reservation reuse and cleanup custody | Registered in the root unit family and selected by the existing Windows `registered_stationary` lane. The FD/rename-observer cases require `--features test-support` (included by Windows `--all-features`); the remaining cases also run in the default root lane. Post-intent descriptor pressure must not cause target refusal; injected pre-selection failures reuse the same operation without rerunning the initializer; unknown cleanup evidence must survive. Rejected selectors and pre-selection source advancement settle creation, release capacity and private controls, and require explicit fresh-target rebuild. Lost metadata replies refresh expired/changed lease policies. Recovery capacity applies even to a registry that needs reinitialization. Terminal cleanup retries preserve foreign evidence and succeed after another operation compacts the completed row. Ref [#1106](https://github.com/nowledge-co/hawdb/issues/1106). |
| Native configured directory components (`native_directory_component`) | Captured-parent native name open/exclusive birth, exact space/Unicode/native-unit spelling, nofollow/reparse and collision refusal, original capture evidence, descriptor/model pre-effect refusal and retained Created after a real post-mkdir observer error | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner and explicit Windows storage failure-boundary selection. Tests reuse the real namespace backend and recorder; lost-response fault synchronously poisons only a local test observer after actual mkdir. Names retain Linux raw-byte/Windows UTF16-unit budgets. Apple raw input fits PATH_MAX scratch while native create/lookup decide eligibility; real long Unicode and canonical-equivalent lookup use held-file identity to retain one original recorder inode/path. Exact model keys need one FD; alias probe admission is lazy, outside the engine lock, and refunded on refusal. A real governor-backed caller wrapper funds the native-specific conservative trace bound until directory Drop, including longer registered spellings and pre-IO budget refusal. Artifact names stay ASCII-only. Before/after crash images and the actual parent barrier remain separate from process recovery. Replay `cargo test --locked -p hawdb-storage --lib native_directory_component`. Cross-compilation does not qualify Windows native name/reparse/rename behavior. This primitive grants no captured-open, SDK custody or activation permission. |
| Storage `consumer_allocation::bootstrap_tests`, `file_io::source_directory::control_candidate::tests`, `held_wal_rollback` | Torn bootstrap candidate isolation, lost ledger reply, pre-effect retry versus uncertain rename, foreign-name cleanup refusal and original-WAL header preservation | Existing storage unit owner plus explicit native Windows failure-boundary selection. Torn/reordered images use the finite power-loss model, separately from process reopen and native execution. |
| Storage WAL admission (`store::durable::wal::tests`) | Healthy mutation admission avoids generation-directory inventory; refusal retains exact pressure measurements and reasons | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner. Two pure cases cover lazy observation and 1,536 pressure combinations, including integrity, WAL/delta, free-space, cache and retained-reader states. Public pressure reports and durability/namespace checks retain their existing owners. |
| Storage source-sync and captured-WAL units | Non-strict source-barrier progress versus uncertain durability failure | Source barriers complete under strict foreground descriptor pressure without losing the live handle; captured WAL append prepays native validation handles before writing even when a competing owner fills remaining capacity. The latter also executes explicitly in the native Windows contract lane. |
| Storage WAL identity-cache and source-directory namespace units | Reuse pinned descriptor identity while preserving fresh namespace lookup, rotation, symlink retargeting and strict admission | Existing storage unit owner. Unix-only cache coverage complements captured-WAL replacement, uncertain append, rollback and power-loss tests; Windows keeps the existing native identity path. |
| Private checkpoint WAL resume and verbatim suffix fixtures | Partial append rollback through the original native object, completed-prefix retry, exact payload preservation and independent reopen | Existing storage unit and weekly Windows and manual macOS storage lanes. Windows rollback verifies that recovery handles can exceed the foreground FD ceiling while remaining accounted. Independent test copies exclude the source's active ownership-lock sidecar. |
| Search generation cleanup captured-source units | Relative enumeration/unlink preserve foreign replacement files; both sweeps reject foreign retention without losing retries | Existing search unit and vector platform feature lanes. Windows replaces the path after native directory capture and before opening child locks; Unix also replaces it after publication/source binding. Both require an actual replacement and preserve all deletion/retention assertions; native ancestor-rename refusal is separately covered by storage source-directory units. |
| Storage `file_descriptors::tests::capacity_policy` and root `api::tests::descriptor_capacity` | Soft capacity with pinned readers, strict foreground refusal, non-strict internal progress, joined-worker policy handoff and accounting retirement | Existing storage/root checked-profile owners; deterministic small fixtures. Refusal cases explicitly select strict mode. Both project constructors and the database facade preserve typed strict/soft configuration conflicts, the active policy and counts; a policy can change after all previous owners close. The existing compat protocol-server unit lane round-trips both policy-conflict directions and rejects non-boolean fields. Unix subprocesses lower only their own soft limit to verify the shared process OS allowance across three project domains, namespace/standalone accounting, active/retired prepaid-slot ownership, atomic final-slot admission by competing projects, failed-open retirement, typed pre-effect refusal, unchanged WAL bytes, same-handle retry and reopen; native exhaustion remains a separate Linux test. The default full-budget reservation test also uses an isolated Unix process so it cannot consume another test's process allowance. Namespace-probe fixtures verify independent-project and alias isolation, initializing standard-library OS error formatting before measuring exact native handle retirement on every iteration. Native Bindings `windows-native-contracts` runs the complete descriptor family and facade capacity tests, records source/toolchain and retains output; native Windows execution remains distinct from cross-compilation. Metadata/bootstrap, ownership-lock, sidecar publication, source synchronization, change capture and search/initializer cleanup regressions cover internal progress or native failure retirement at occupied strict capacity. Change capture retains its preimage byte limits and complete replay assertions. See [descriptor capacity](FILE_DESCRIPTOR_CAPACITY.md). |
| Default/minimal/graph-text consumer, host allocator and portable tests | Public feature boundaries, allocator ownership, in-memory portability and excluded native dependencies | Do not replace exact minimal-feature compilation with a default-feature run. |
| Scoped Consumer preparation (`cargo test --locked -p hawdb --all-features --test mvcc_staging_session registered_consumer_`) | Real writer commits between capture, reservation, construction and selection; repeated durable watermarks; graph/SQL/schema/source fences; reserved/prepared drop recovery and cold reopen | Root integration lane owns the tests. The split API is described in [Consumer progress and retention](CONSUMER_PROGRESS_AND_RETENTION.md); manual `consumer_publication` timing also records commits during native construction. |
| Read-only conflict history (`cargo test --locked -p hawdb-storage --lib snapshot_retention_tests`) | Long readers release unrelated stamps; stale read-to-write upgrades fail closed; writable savepoints preserve delete/reinsert conflicts; snapshot allocation accounting | Storage unit lane owns the tests. Read data and dependency/write validation pins have separate lifetimes. |
| Cross-crate FD refusal and owned cleanup (`spill::tests`, relational `descriptor_exhaustion`, vector `artifact::descriptor_tests`, Search descriptor/root-registry/stage-cleanup families, storage control-candidate and root derived-repair units) | Strict foreground rejection versus internal progress, native cleanup failure, lock custody and exact retry | Existing crate/root checked-profile CI owners and the complete Search feature matrix. Foreground refusal fixtures explicitly select strict mode, and repair metadata/database owners share that policy. Pressure loops stop at the configured target rather than running to OS exhaustion. Abandoned projection writers, private stages, stationary producers and publication locks must progress at occupied strict capacity while preserving pinned readers and peer exclusion. Captured publication leases use bounded directory duplicates, preserve foreign lock-path evidence on native failure, release failed registration, and retry under strict pressure; background-only/vector-only matrices must not use native process exhaustion as the fixture. Directory blockers or injected native unlink failures retain cleanup debt, bytes, host charges and retry dispositions; cancellation/memory refusal and root-alias/foreign-root registry isolation remain covered. Native Windows selects storage control-candidate, stationary Consumer and captured-publication lease families explicitly; the lease cases reuse the existing all-feature Search test binary and retain their own evidence file. No feature matrix, fixture, assertion budget or timeout is reduced. |
| Resident search checkpoint atomicity (#1711) | `api::tests::power_loss::resident_search_checkpoint` (Unix `test-support` power-loss family) cuts the fourth full-residency `EmbeddedStore` checkpoint for the runtime `apply_search_projection_delta_and_checkpoint` path, `apply_initial_import_projection_delta_and_checkpoint` and the deferred `checkpoint_initial_import_projection`. The cuts are the first write (including torn writes), the generation snapshot and layout renames, before and after the selector, the snapshot and lexical aliases, and the first cleanup unlink. Every image reopens to the previous or the new checkpoint with identical documents, epochs and Text, Vector and Hybrid hit score bits. Pre-selector cuts must keep the previous checkpoint. `resident_checkpoint_atomicity_tests` in the existing `hawdb-search` unit owner abort at each step, including a crash on the Nth repeated delta, an old-layout upgrade, an old-layout mixed snapshot that still fails closed, damaged-generation refusal (both as the typed `HawDBError::SearchProjectionMismatch`, #1735) and a reopen sweep that removes only resident checkpoint scratch. `resident_alias_identity_distinguishes_hard_links_from_equal_copies` exercises native Unix/Windows file identity, while `resident_generation_snapshot_reference_rejects_installed_same_length_changes` checks the pre-selector snapshot verification. `pre_1711_crash_state_is_a_typed_search_projection_mismatch` opens the pre-#1711 crash state through `EmbeddedStoreHandle`, asserts the typed refusal with unchanged text, an intact unpoisoned graph-only reopen and a rebuild into the refused directory. Replay with `cargo test --locked -p hawdb --features test-support --lib api::tests::power_loss::resident_search_checkpoint -- --test-threads=1` and `cargo test --locked -p hawdb-search --lib resident_checkpoint_atomicity`. | No new lane, profile or timeout. Recorder images do not qualify physical devices or Windows namespace semantics. Registered Consumer checkpoints are outside this family. See [resident checkpoint](SEARCH_SEGMENT_POWER_LOSS_QUALIFICATION.md#resident-checkpoint). |
| Superseded branch-private WAL reclamation ([#1727](https://github.com/nowledge-co/hawdb/issues/1727)) | Root unit owner `embedded_store::tests::wal_generation_reclamation_tests`: graph-only, resident and incremental search projection with `background_maintenance` off and on, eight write+`checkpoint()` rounds; at most two `wal.*.hawdb` per WAL directory, no growth across checkpoints, zero `generation_reclamation_pending_*` debt, and every written node reads back after reopen. `api::automatic_checkpoint::tests::branch_wal_reclamation` drives six unattended automatic publications with adoption and off-gate retirement (no manual checkpoint) to the same per-directory bound and zero debt, then reopens all rows. Storage unit owner `store::immutable_root::tests::branch_wal_reclamation`: only the head-selected branch WAL survives repeated parent checkpoints while a forked child (and its own checkpoint) keeps reading from sealed objects; an injected removal failure is retryable debt, an injected failure of the head re-read or of the pre-removal directory synchronization removes nothing and is retryable debt, and the next checkpoint clears both; an open reader without a known pin set keeps every data-root generation while the superseded branch WAL is still reclaimed; failures before head publication keep the selected WAL and failures after it leave a leftover the next checkpoint reclaims; names above the selected generation and reader-pinned generations are kept. The existing `checkpoint_candidate_branch_tail_survives_reopen_and_later_seal` keeps an uncertain-publication name intact through allocation and catch-up and now expects it reclaimed once the newer head is durable. `concurrent_transaction_publishes_graph_relational_and_append_writes_in_one_wal_epoch` reads its superseded transaction WAL through a hard link taken before the schema checkpoint. Power-loss family `api::tests::power_loss::branch_wal_reclamation` cuts before/after the superseded-WAL unlink under both durability policies; every lost/reordered/isolated image recovers the full epoch and a later checkpoint reclaims the leftover with no debt. `unsynchronized_head_rename_survives_restart_sweep_and_power_loss` restarts on the visible state of a process crash after the head rename but before its directory barrier (`PowerLossModel::resume_after_process_crash` keeps that rename pending), lets the restarted runtime sweep the WAL the adopted head superseded, and requires every subsequent power-loss image to keep the new head and all data. Replay with `cargo test --locked -p hawdb --lib wal_generation_reclamation_tests`, `cargo test --locked -p hawdb-storage --lib branch_wal_reclamation` and `cargo test --locked -p hawdb --features test-support --lib api::tests::power_loss::branch_wal_reclamation -- --test-threads=1`. | Existing owners and lanes; no new profile or timeout. Recorder images do not qualify physical devices or Windows namespace semantics. |
| Configurable checkpoint-generation retention | Existing storage owner `store::tests::checkpoint_current_only_retention_reclaims_every_previous_generation` and root facade owner `api::tests::storage_recovery::current_only_checkpoint_retention_reclaims_previous_generation`. The storage fixture writes and checkpoints three generations under `CheckpointGenerationRetention::CurrentOnly`, then requires only checkpoint/WAL/canonical/adjacency/properties/property-index generation 3 in the branch data root and reads all rows after reopen. The facade fixture drives `DatabaseConfig::checkpoint_generation_retention` through three public `Database::checkpoint` calls, applies the same generation inventory check, and bounds unique-inode project bytes at 1.5x the first checkpoint so a retained superseded immutable closure fails. Reader pins remain authoritative: `api::tests::read_transactions::current_only_reader_pin_retains_pinned_generation_and_reclaims_previous` keeps an out-of-core old snapshot across five checkpoints, verifies old reads and exact generation inventory under `CurrentOnly`, then reclaims the pinned generation after drop; existing default-policy reclamation tests remain. Replay with `cargo test --locked -p hawdb-storage --lib checkpoint_current_only_retention_reclaims_every_previous_generation`, `cargo test --locked -p hawdb --lib api::tests::storage_recovery::current_only_checkpoint_retention_reclaims_previous_generation` and `cargo test --locked -p hawdb --lib api::tests::read_transactions::current_only_reader_pin_retains_pinned_generation_and_reclaims_previous`. | Existing owners and lanes; no new profile, fixture, timeout or feature matrix. |
| Checkpoint block codec (block-level COW Phase 1A) | Existing storage unit owner `checkpoint_block::tests`: round-trip for canonical nodes, canonical relationships, adjacency and property-projection kinds with and without a spill namespace; object-reference identity separation by kind, bucket, part and spill namespace; inclusive bucket endpoints including singleton and `u64::MAX` IDs, maximum `part`/`record_count`; exact maximum encoded length and one-byte-over rejection; and rejection of inverted bucket/record/payload specs plus corrupt magic, version, kind, flags, payload checksum, trailing digest, truncation and trailing bytes. The codec is not connected to checkpoint publication or the generation manifest yet; the object kind is added to the immutable-object directory inventory for the later integration. Replay with `cargo test --locked -p hawdb-storage-codec --lib checkpoint_block`. | Existing storage unit lane; no new profile, fixture, timeout or feature matrix. |
| Search generation cleanup above the verification ceiling ([#1755](https://github.com/nowledge-co/hawdb/issues/1755)) | Existing `hawdb-search` unit owner `generation_cleanup::ceiling_tests` lowers `max_verification_bytes` to 64 KiB with every generation above 256 KiB: six resident checkpoints (content and epoch-only) each report a verified, non-retrying `projection_cleanup` and leave at most the current and previous generations; after forgetting this process's verification records a small-ceiling pass deletes nothing (`captured_closure_unverified`), successive passes converge and reclaim, a closure file changed after verification is re-hashed and blocks deletion, and an explicit pass with `max_verification_bytes = u64::MAX` stream-verifies a resident snapshot above the fixed decode bound (test hook) without decoding it (`verification_decoded_snapshot_bytes == 0`) while still reclaiming. Root unit owner `embedded_store::tests::search_cleanup_ceiling_tests` covers resident `apply_search_projection_delta_and_checkpoint` / `checkpoint_initial_import_projection` and incremental out-of-core publications through `EmbeddedStoreHandle`, including the explicit `retry_search_projection_cleanup` refusal and reclaim after a simulated restart. Replay with `cargo test --locked -p hawdb-search --lib ceiling_tests` and `cargo test --locked -p hawdb --lib search_cleanup_ceiling`. | Existing owners and lanes; no new profile or timeout. Small fixtures exercise the over-ceiling path; they do not measure 128 MiB generations. |
| Superseded immutable-object reclamation ([#1736](https://github.com/nowledge-co/hawdb/issues/1736)) | Root unit owner `embedded_store::tests::object_reclamation_tests`: ten write+`EmbeddedStoreHandle::checkpoint()` rounds (relational table plus graph nodes) with `background_maintenance` off and on; after every checkpoint `checkpoint-artifact/` holds only objects of the selected head, the head it superseded and any still-stored catalog creation baseline; zero `object_reclamation_*` debt, `object_store_*` reported, the admitted `EmbeddedStoreHandle::reclaim_branch_storage` finds nothing pending, and all rows and nodes read back before and after reopen and a further checkpoint. `reader_pins_its_checkpoint_closure_until_released` keeps a held reader's closure across three checkpoints and reclaims it after release. `api::tests::object_reclamation` creates a child from an older parent root and holds a read transaction on it while the parent checkpoints five times; the old root, child head and parent head closures stay complete, the child then reads, writes and checkpoints (its own sweep), and both branches reopen with exact data. `api::automatic_checkpoint::tests::object_reclamation` drives eight unattended automatic publications with adoption and off-gate retirement; at most three sealed roots remain and debt is zero. Storage unit owner `store::immutable_root::tests::object_reclamation`: with both durability policies, a child created from an older root, its head and a pinned reader survive parent sweeps while the namespace equals exactly the live closures and `main`'s bootstrap base root is released once `main` advanced ([legacy bootstrap reclamation](test-index/storage-legacy-bootstrap-reclamation.md)); injected listing, pre-removal barrier, unlink and post-removal directory-sync faults keep the checkpoint successful, remove nothing before the barrier, record retryable debt and are cleared by the next checkpoint; a checkpoint with nothing to publish retries debt and an automatic pass never waits for a held catalog metadata lock; explicit reclamation above its limits removes one bounded batch per pass and drains the rest; a corrupt unreachable object is retained and named in the pressure snapshot while sweeps continue and explicit reclamation still refuses; another admitted owner's registered reader pin on its own superseded root survives foreign sweeps until released; two owners checkpointing concurrently (publications racing sweeps) never lose a live closure; a damaged object reachable from a retained root is reported as `object_reclamation_live_object_damaged` (nothing removed) until repaired; garbage this process published is removed without re-hashing under a 1-byte budget, while objects without a publication record drain one re-hashed batch per pass. `branch_abandonment::tests::automatic_evidence_verifies_each_archive_once_and_protects_unverifiable_sources` serves a verified archive from the per-process cache after its bytes change (explicit evidence refuses) and, over budget, protects the quarantined source instead of failing the sweep. Power-loss family `api::tests::power_loss::object_reclamation` (see [branch power-loss qualification](BRANCH_POWER_LOSS_QUALIFICATION.md)). Replay with `cargo test --locked -p hawdb --lib object_reclamation`, `cargo test --locked -p hawdb-storage --lib object_reclamation` and `cargo test --locked -p hawdb --features test-support --lib api::tests::power_loss::object_reclamation -- --test-threads=1`. | Existing owners and lanes; no new profile or timeout. Recorder images do not qualify physical devices or Windows namespace semantics. |
| Cooperative automatic object GC and urgent bypass (#2113) | Private-generation retention, descriptor/append decoding, data-root traversal and WAL pruning also retain cursors over Yield. Added large-directory (4,096 files) High-checkpoint/cancellation regressions, retained-pin/corruption gates and WAL barrier/head-change retry cases in the existing lanes; codec fixture covers a 2,048-binding append manifest. Details and replay: [block activation](test-index/storage-checkpoint-block-activation.md), [scheduler feedback](test-index/scheduler-feedback.md). Existing storage owner `checkpoint_block_publication::tests::automatic_metadata_mark_yields_and_completes_multiple_large_roots_without_quotas`: 37,000-block shared table above the former 4 MiB quota, two retained roots, zero caller memory reservation, resumable decoding, cancellation before unlink, complete live closures, obsolete/orphan deletion, reopen between dispatches and same-length metadata corruption retention. Additional `automatic_sweep_` controls cover root publication and candidate replacement after Yield. Root owner `api::automatic_checkpoint::tests::retirement_io` now requires completion while an unrelated I/O wave remains occupied, while preserving data/reopen/resource checks. Root owner `api::automatic_checkpoint::tests::reclamation_scheduler`: real typed GC starts Low, retains its key over many yields, is promoted by real aging under competing dispatches, runs after higher-priority work, cancels while the only worker is blocked and permits direct synchronous maintenance before that worker is released. Automatic GC has no per-job byte/memory ceiling; a native project lease serializes jobs, and metadata publication locks are released at Yield. Existing scheduler owner covers feedback and aging. Handoff/manual tests now require GC progress under occupied governor execution/critical pressure and retain all snapshot/reopen assertions; the isolated headroom active-cleanup test retains its storage safety fence without expecting governor execution/I/O charges. Native catalog tests prove a job excludes a second collector while publication can acquire its independent lock. | Existing storage and root general checked lanes; no new lane, feature scope, optimization or timeout. Replay: `cargo test --locked -p hawdb-storage --lib automatic_metadata_mark` and `cargo test --locked -p hawdb --lib reclamation_scheduler`. Native calls remain non-preemptible; these tests establish cooperative boundaries, not a wall-clock latency bound or a formal liveness proof. |
| Consumer physical reclamation (`cargo test --locked -p hawdb --all-features --lib consumer_reclamation`) | Old snapshot and initial-lease protection, durable branch and pending-operation roots, bounded retries, unknown-evidence retention, FD/memory release and ledger retirement before unlink | Seven lifecycle cases belong to the root unit lane, including cleanup and retry at occupied strict foreground FD capacity; two recorder cases belong to the power-loss family. The recorder fixture and database opens explicitly share the strict 32-descriptor configuration. The Windows native contract lane selects all nine through its existing family filter. Recorder cases explore lost/torn/reordered uncovered writes at the first retirement unlink and verify sealed-producer inode sharing before the target-directory barrier, durable linked data after scratch retirement, scratch-removal synchronization and Consumer reopen. Replay the latter pair with `cargo test --locked -p hawdb --features test-support --lib api::tests::power_loss::consumer_reclamation`. Close/reopen fixtures do not qualify the complete platform power-loss matrix. See [cleanup ownership](SEARCH_CLEANUP_OWNERSHIP.md). |
| Publication-owner admission (`api::publication::tests`) | A waiting admitted reader precedes later writers, an admitted writer precedes later readers, reader callbacks remain concurrent, and nonblocking writers honor the gate, retry after release and reject poisoned admission | Existing root unit lane, ordinary profile. Channel-controlled cases inspect only the private acquisition gate; they do not claim platform-wide FIFO fairness. Validation/publication exclusion and error/retry tests retain their existing ownership. No additional CI job. |
| Registered covered-token reclamation (`registered_consumer_reclamation_preserves_continuously_invalidated_covered_base`) and manual `consumer_publication` benchmark | Actual post-E writer commits while preparation is paused, typed refusal and retained base during GC; outer publication-owner latency and watermark progress under 1/4/8 writers | Regression: default/minimal `mvcc_staging_session` and native Windows registered selection. Benchmark: manual only, repository bench profile, disabled/legacy/covered/scoped-blocking/detached controls and raw p95/p99 samples. The opt-in `--sustained true` detached workload continues publication until writers finish or its explicit attempt ceiling, with checkpoints every 16,384 foreground writes and retained checkpoint samples. Its finite-progress qualification is separate from latency controls and the original strict writer gate. Manual `python3 scripts/measure-consumer-publication.test.py` checks executable/profile matching and actual feature provenance; no default CI registration. The separate opt-in `--with-readers` driver cohort adds one pinned canonical reader per writer and phase-boundary Linux process RSS/high-water/CPU-tick/I/O observations. It checks every document identity/content and retains per-request owner wait and preparation-overlap intervals. Missing resources, zero reads or drain-only reads cannot qualify; process high-water marks do not prove phase heap ownership. Reader measurement remains manual and does not change the completed writer-only cohorts. Whole-Database post-E dependencies retain conservative refusals; Domains-scoped finite progress is qualified separately. The helper records intake/mapping call counts with a `2 * feed.items + 1` host bound for its Done-only/no-delta mapper, without changing feed/mapping resources. A 60,000-update manual regression exercises complete coverage and native publication past the old 100,000-call bound; no new CI job. Quiescent drains are not sustained progress. [Workload and qualification boundaries](CONSUMER_PUBLICATION_QUALIFICATION.md). |
| `//:hawdb_system_sql_loom_tests` | Bounded modeled system-table publication interleavings | Model exploration; not a wall-clock fuzz campaign. |
| Package parity, query-limit inventory and root-partition script tests | Missing package ownership, unbudgeted query routes, duplicate or omitted test partition selection | Keep these structural checks when moving targets. |

The `_1043_` deleted-prefix fixture updates a surviving node in the same
prefix transaction so its one-operation budget still truncates before the
deletion after live-upsert filtering. Both residency modes retain prefix
refusal, unchanged durable checkpoint and complete-retry/rebuild parity.
The `api::tests::search_projection_catch_up_refusals` and
`embedded_store::tests::search_catch_up_probe_tests` root unit families (#1924)
require the typed `SearchProjectionPrefixBehindSource` and
`SearchProjectionBatchBudgetExceeded` refusals, unchanged display text,
unchanged watermarks and an unpoisoned handle from every bounded entry point,
including `max_batches` retries without concurrent writes, host-derived rows
over `max_projection_operations_per_batch` (resident and incremental), a write between a
covering probe and catch-up, the incremental durable cursor and the read-only
`search_projection_change_batch_probe`. A covering retry then completes. The
probe and changefeed readiness report a missing, unmaintained or ambiguous
projection as non-poisoning `Semantic`; after a failed incremental reattach
they keep answering from the reader that still serves (#2117).
Replay with `cargo test --locked -p hawdb --lib catch_up_refusals` and
`cargo test --locked -p hawdb --lib search_catch_up_probe`; existing root lane.
The `embedded_store::tests::qualified_search_epoch_tests` root unit family
(#1932) qualifies a 100,000-document projection (the production minimum; rows
carry no vectors, so each checkpoint takes seconds), writes to the graph and
requires the qualified out-of-core open, through `EmbeddedStore` and
`EmbeddedStoreHandle`, to refuse with the typed
`SearchProductionQualificationGraphEpochMismatch` and unchanged display text.
The graph then reopens writable and unpoisoned, and a caught-up, re-qualified
open succeeds. A projection generation published after qualification is the
typed `SearchProductionQualificationRefused` with its sorted blocker codes.
`lexical_readiness::tests::stale_release_qualification_is_a_typed_refusal_not_storage`
in the existing `hawdb-search` unit owner checks the same refusal for a stale
projection and release identity. Replay with
`cargo test --locked -p hawdb --lib qualified_search_epoch` and
`cargo test --locked -p hawdb-search --lib stale_release_qualification`;
existing lanes, no new profile or timeout.

Brace notation describes several concrete labels; expand it before invoking
Bazel. A family description does not imply every leaf belongs to every lane.

### Automatic-checkpoint frontend deadline controls

The required `//:hawdb_unit_checkpoint_headroom_tests` compatibility label
aggregates two explicit targets over the same checked root binary:
`//:hawdb_unit_checkpoint_headroom_growing_table_tests` owns the complete
growing-table steady-insert regression and
`//:hawdb_unit_checkpoint_headroom_controls_tests` owns every other discovered
control. Both retain exclusive scheduling, one libtest thread, the 900-second
deadline, complete fixtures/assertions/retry bounds and ordinary features. The
runner refuses unexpected Bazel sharding, empty selections and cross-target
substring overlap; `//:root_unit_partition_script_test` owns complete/disjoint
inventory and protocol controls. Source-bound 31-case timings, both earlier
Linux timeouts, progress diagnostics and local replay are in
[checkpoint qualification](CHECKPOINT_HEADROOM_QUALIFICATION.md). This separates
execution budgets and allows required CI to place them in different Pods; it
does not claim less total work or a measured remote speedup. Issue
[#1512](https://github.com/nowledge-co/hawdb/issues/1512) retains independent
progress/stability qualification.

For pull requests, `Linux / checkpoint-growing-table` owns the
growing-table target and `Linux / checkpoint-controls` owns the
remaining headroom target. The main root presubmit excludes both leaves; the
compatibility aggregate remains available for local and mainline replay.

`//:hawdb_unit_checkpoint_headroom_tests` owns
`api::automatic_checkpoint::tests::headroom` in the isolated default-feature root CI lane
(`background-maintenance` required). It retains the checked profile, 320-row
write/reopen fixtures and
target timeout ceilings. Functional idle/retiring/prepared-prefix tests freeze
only the private test clock for frontend capacity/backoff policy, so compiler
contention cannot consume a deliberately paused owner's production deadline.
Synthetic Preparing/Discarding/Releasing capacity and preparation-backoff cases
advance to one nanosecond before and exactly at the original deadlines, with
repeated notifications and synthetic builder/checkpoint progress proving that
neither wakes nor progress renew a caller's total deadline while capacity stays
critical. Production uses `Instant::now()` and keeps the 10 ms backoff and 5 s
capacity policy.
Replay with `cargo test --locked -p hawdb --lib
api::automatic_checkpoint::tests::headroom`; also check
`--no-default-features --features background-maintenance`. The ordinary minimal
feature matrix remains unchanged.
This change does not establish a remote speedup or fix every #1116 stall;
joined-read sharding is owned by PR #1217.

### Relational live-overlay checkpoint pressure

`api::automatic_checkpoint::tests::relational_live_overlay` joins the sustained
WAL/delta pressure cases in the isolated `//:hawdb_unit_checkpoint_headroom_tests`
lane (`background-maintenance` required) and uses default storage limits and a one-hour checkpoint age, so only live-overlay pressure can
schedule work ([#1438](https://github.com/nowledge-co/hawdb/issues/1438)).
Four hundred whole-table update rounds on one handle (512 rows of 1 KiB) exceed
the 64 MiB live envelope several times; base `bb30c40` rejects round 97 before
WAL append. The 400-round writer retries only the pre-WAL
`BranchBusy { resource: "automatic checkpoint capacity" }`, at most 32 times
in the complete campaign, without advancing the round or admitted-entry count.
A parked real checkpoint owner deterministically forces a relational update to
hit that capacity deadline; its source identity and overlay remain unchanged,
then the same round succeeds after checkpoint and survives reopen. These controls
remain in `//:hawdb_unit_checkpoint_headroom_controls_tests`, with the existing
exclusive/serial policy and timeout. Cases assert every commit, peak occupancy
within the envelope, at
least two pressure-triggered generations, values before and after reopen, exact
debt/residency accounting folded by checkpoint, the shared 70%/80% boundaries
for all four row/index pairs, a reader pinned across two drains, and a
subprocess stop at `during_checkpoint_publication` and
`after_manifest_publication` of the pressure-triggered drain that recovers every
acknowledged round whole before continuing. The post-recovery writer retries
only the pre-WAL `automatic checkpoint capacity` refusal (at most 32 times),
which a slow checked-profile drain may return after its bounded wait; any other
error still fails immediately. An insert-only case grows one
TPC-C ORDER_LINE-shaped table (composite primary key plus a secondary index,
2,500 rows per commit) through five pressure-triggered drains on one handle and
asserts every commit, no failed checkpoint attempt (each drain's capture of the
recovery delta plus the live overlay is admitted), live row/index occupancy
below its envelope after each commit, the delta charged as debt, point and
secondary-index reads before and after reopen, a further commit on the reopened
handle and exact totals once folded (writers retry the bounded-wait
`BranchBusy`, which applies nothing, when an unoptimized drain is slow) ([#1464](https://github.com/nowledge-co/hawdb/issues/1464));
`c8d767cd` refuses the second drain's capture three times and rejects commit 48.
`relational::row_page::live` pins the live-overlay and checkpoint-capture
charge of that row shape. The `large_commit` cases fill the overlay to about
67% with small ORDER_LINE commits, below the trigger, then commit whole
districts ([#1479](https://github.com/nowledge-co/hawdb/issues/1479)): two
consecutive 40,000-line commits (about 59% of the envelope each) each drain first and
succeed, with no failed attempt, exact totals and reads after reopen (base
`bd26dc4d` rejects the first, commit 22, before WAL append). A 30,000-line
autocommit statement drains first too. A commit larger than the whole envelope
is rejected, in a transaction and in autocommit, with the limits and its size
named, no drain, an unchanged epoch and nothing written. When the owner can
drain but its attempt is deferred (a one-byte governor denies background
admission, as under memory pressure), a district that needs the drain gets the
retryable `BranchBusy` with an unchanged epoch, no completed checkpoint and
nothing written, then commits once the governor admits the drain
([#1637](https://github.com/nowledge-co/hawdb/issues/1637),
[#1618](https://github.com/nowledge-co/hawdb/issues/1618); main returns the
non-retryable live-view admission error). An owner made unable to drain while
it is held before the drain a waiting district requested (suspended or
stopped) keeps that live-view rejection, with nothing written, and the district
commits after a manual checkpoint. A failed owner (integrity failure) fails the
district closed with the integrity error, never with `BranchBusy`, re-arms
nothing and applies nothing; reopening recovers exactly the committed rows at
the same epoch. An owner whose operation retries are
exhausted while held is re-armed by the waiting district after the 1 s backoff
([#1618](https://github.com/nowledge-co/hawdb/issues/1618)): the district gets
at most `BranchBusy` with nothing applied, then commits without a manual
checkpoint (one new epoch, `operation_retry_rearms >= 1`). The
concurrent-handle and task cases hold the idle owner just before it starts the drain that a
waiting district requested (no sleeps or free-running threads): on a concurrent
handle a reader keeps its published view during the wait, and another writer
queues behind the district and commits after it. A district whose task is
cancelled (concurrent handle, admitted permit) or whose deadline passes (single
handle) during that wait fails once the drain is adopted, with no new epoch or
rows; the permit, the sequencer and the barrier are released and the same keys
commit afterwards (`6f7c2e1c` commits both after the wait). A subprocess stop at
`during_checkpoint_publication` and `after_manifest_publication` of the drain
that a district requests recovers exactly the acknowledged commits, and the
recovered handle admits the district. The `large_commit` cases run in their own
`//:hawdb_unit_checkpoint_large_commit_tests` partition, and the interrupted
ones (`large_commit::interrupted`: cancellation, deadline, process stop) in
`//:hawdb_unit_checkpoint_large_commit_interrupted_tests` (each one libtest
thread, Bazel `exclusive`, the same 900-second deadline). Each case drives full
checkpoints of a table near the default envelope; inside
`//:hawdb_unit_checkpoint_headroom_tests` they pushed that partition past its
deadline in CI, and one shared lane later did too, mostly from a free-running
reader and writer competing with the drain. On an Apple M4 in the Cargo test
profile the two lanes take about 98 s and 92 s (about 365 s together on
efficiency cores only). Concurrent cases stage a district as 5,000-line
statements: one 30,000-line statement in a concurrent transaction stages about
four times slower than six smaller ones. Replay:
`bazel test //:hawdb_unit_checkpoint_large_commit_tests
//:hawdb_unit_checkpoint_large_commit_interrupted_tests`.
For pull requests, `Linux / checkpoint-large-commit` owns the first
target and `Linux / checkpoint-lifecycle` owns the interrupted target
alongside checkpoint lifecycle. The main
root presubmit excludes these explicit leaves.
Replay with `cargo test --locked
-p hawdb --lib api::automatic_checkpoint::tests::relational_live_overlay`.

Transient checkpoint faults on a long-lived handle
([#1618](https://github.com/nowledge-co/hawdb/issues/1618)) inject the fault
deterministically: a regular file at the next generation's private staging path
makes every automatic preparation fail with an operation error before any
selector or WAL mutation, and removing it clears the fault (no timing or disk
exhaustion is needed). `steady_inserts_outlast_a_transient_checkpoint_fault_and_keep_draining`
(in `//:hawdb_unit_checkpoint_headroom_controls_tests`) runs the growing-table
2,500-line commits with the fault in place until the stopped circuit has been
re-armed and failed again, clears it, and continues through two drains. Every
commit succeeds or gets the retryable `BranchBusy` (at most 200 retries), live
and, until the first drain, base-relative row debt stay below the envelope,
failures stay within three plus one per re-arm, and reads and totals hold after
reopen; base `1141d6a7` rejects commit 26 with exactly the #1618 live-view
admission error (67,500 entries/67,299,228 bytes). In
`//:hawdb_unit_checkpoint_large_commit_tests`,
`a_district_commit_retries_while_its_drain_fails_and_succeeds_once_the_fault_clears`
fills to about 67% and retries one 40,000-line district: each rejection applies
nothing (unchanged epoch), and once the fault clears the district drains first and
commits; without the re-arm, the retry after the third failure returns the
non-retryable live-view rejection.
On an Apple M4 (Cargo test profile, loaded host) each takes about 52 s, most of
it the bounded 1 s/2 s/4 s re-arm backoff. `api::automatic_checkpoint::tests::operation_retry`
(`//:hawdb_unit_checkpoint_lifecycle_tests`) pins the circuit itself without a
database: the recorded cause, one attempt per re-arm and the doubling backoff up
to its 30 s cap; its existing cases still prove that an idle handle never
retries a stopped circuit and that a manual checkpoint re-arms it. Replay with
`cargo test --locked -p hawdb --lib transient_checkpoint_fault`,
`cargo test --locked -p hawdb --lib drain_fails_and_succeeds` and
`cargo test --locked -p hawdb --lib operation_retry`. No lane, profile,
feature matrix or deadline changes.

## Component regression owners

The manual `concurrent_writers` benchmark accepts
`--pessimistic-statements 1|8|32` for repeated updates of each writer's disjoint
node under pessimistic transactions. It keeps the 1/4/8-writer matrix, checks
every final row and durable reopen, and uses wave barriers to prevent unrelated
epoch drift from requiring retries. Record staging and commit latency separately;
barrier overlap is not evidence of parallel engine execution. This optional
workload does not change default or CI benchmark selection.

| Component / `:presubmit_tests` family | Problems covered |
| --- | --- |
| Manual work-admission benchmark | `HAWDB_EXECUTOR_BENCH_MODE=work-admission bazel run //:hawdb_bench_executor_vectorization` compares complete one-hop property hydration at degrees 32/1,024 and an 8,192-row predicate scan, with a deadline and no work cap. Three warmups, 11 raw samples of eight iterations, checksum/row-count and final-zero ledger assertions. Explicit opt-in only; default `full` and CI coverage are unchanged. Compare identical harness/profile/source identities; local timings are not remote CI speedups. |
| Core, expression, SQL/SQL-syntax, Cypher and DDL | Typed values, expression semantics, parsing/binding and schema constraints. |
| Fused Cypher node identity projection | Existing root general unit lane covers a bounded-cache out-of-core checkpoint reopen, one-candidate pruning, parameter rebinding, residual filters, label rejection before wide-value admission, missing/invalid IDs, live deletion and pinned snapshot visibility. Replay: `cargo test --locked -p hawdb --lib projected_node_id_seek_respects_residency_labels_and_snapshot`. See [storage residency](STORAGE.md#out-of-core-residency). |
| Ordinary relational projection admission | Existing `//crates/relational:hawdb_relational_tests` / GitHub Actions crates owner. Borrowed previews admit repeated projection values, locator sort keys and DISTINCT ordering keys before copying. Ordinary, ordered, borrowed and FROM-less paths retain their existing result contracts. A test-only, thread-local System allocation probe compares cumulative large-payload allocation traffic with the same-source narrow control; it does not measure peak RSS. Guards cover canonical memory and persisted row snapshots, expression aliases, refusal/refund/retry, empty and LIMIT 0 input, duplicate/NULL values and exact result-payload boundaries. Replay: `cargo test --locked -p hawdb-relational --all-features --lib projection_admission`. No feature, deadline, profile or lane change. See [projection admission](RELATIONAL_PROJECTION_ADMISSION.md). |
| Cypher temporal types | Core `temporal::` tests cover ISO parsing/rendering, constructors, components, arithmetic, `duration.between`, truncation, comparable order versus `Value` order/hash and the shared binary payload (golden bytes, corruption). Storage tests pin WAL fields 11–15, canonical tags 11–15 and text `D/T/L/Z/P` encodings with golden bytes, unknown-tag/field fail-closed decoding and background-writer parity; executor spill tags 10–14 round-trip. Parser (`tests::temporal`) and planner (`logical::temporal_tests`) cover syntax, depth limits, constant folding to `PropertyCompare` and the pinned statement clock. Root `api::tests::temporal` covers the embedded API: constructors, components, CREATE/SET/MERGE, WAL replay, checkpoint reopen in materialized and out-of-core modes, range-index seeks, CASE-based ORDER BY keys containing temporal component arithmetic with changing parameters and warm cache hits, and the LDBC IC3/IC4, IC7 and IC10 shapes. FFI, Python and Go binding tests cover tagged JSON. The root and Python binding locks exercise minimum `time` 0.3.47 and preserve their shared dependency identities; the other independent Cargo binding locks retain compatible 0.3.55, preserving the temporal facade names in both configurations. Existing CI lanes apply. Replay: `cargo test --locked -p hawdb-core temporal`, `-p hawdb-storage temporal`, `-p hawdb --lib temporal`. See [contract](CYPHER_TEMPORAL.md). |
| Kùzu `string(x)` cast ([#1682](https://github.com/nowledge-co/hawdb/issues/1682)) | Mem thread version stamps compare Kùzu `string(x)` text across migration, so the cast must reproduce Kùzu 0.11.3 bytes, not `toString`. Core `conversion_function::tests::kuzu_string_matches_kuzu_0_11_text` is a differential table of values measured with Kùzu 0.11.3 (timestamps with trimmed microseconds and zones dropped to the UTC instant, BC/five-digit years, `%f` floats including `inf`/`nan`/`-0`, `True`/`False`, lists/structs with empty NULL members, every interval part and sign, UUIDs, blob escapes, float vectors); `kuzu_string_alias_null_and_unsupported_types` covers the `to_string` alias, NULL in/NULL out, unchanged `toString` and the local-time/decimal errors. The text is measured by an exact non-allocating length pass and charged before it is rendered: core `charged_conversion_is_refused_before_rendering` (refusal before rendering, exact charges, exact lengths for every table case) and `unaccounted_conversion_refuses_oversized_text` (64 MiB cap for plan-time parameter binding and batch mutation rows); executor `expression::value::borrowed::conversion_tests` refuses `string()` of 1,000 `1e308` floats, a 4,096-dimension vector and nested integer lists through a 64 KiB query-memory account with the account's own error kind and unchanged available bytes, charges successful results at least their length and releases them, and bounds the account-less path. Root `api::tests::kuzu_string_cast` runs the issue table through Cypher and the two halves of the Mem stamp `COALESCE(string(t.updated_at), '') + '|' + COALESCE(string(t.message_count), '')` (joined on the host) over whole-second, sub-second, zoned, NULL and missing `updated_at` (also after SET and WAL replay), and pins that epoch-nanosecond `timestamp(...)` integers render as integers; `thread_version_stamp_expression_matches_kuzu` runs the full expression with string `+` concatenation (#1791). Existing CI lanes apply. Replay: `cargo test --locked -p hawdb-core --lib kuzu_string` and `cargo test --locked -p hawdb --lib kuzu_string`. See [conversion functions](CYPHER_LOAD_CSV.md#kùzu-stringx). |
| Cypher JSON scalar selection ([#1605](https://github.com/nowledge-co/hawdb/issues/1605)) | `//:hawdb_in_memory_portable_tests` owns strict `json_value` selection and its explicit `NULL ON NONSCALAR` array/object-to-NULL mode. Literal and parameter paths cover projection, predicates, `CASE`, `COALESCE`, `WITH` and bounded aggregates; malformed/non-string/oversized documents, integer overflow, query-memory refusal and cancellation remain errors. The same target is the minimal browser WASM contract. Replay: `cargo test --locked -p hawdb --test in_memory_portable null_on_nonscalar` and the strict-Clippy command in `docs/WASM.md`. See [contract](CYPHER_JSON_VALUE.md). |
| Cypher string-only JSON selection ([#1759](https://github.com/nowledge-co/hawdb/issues/1759)) | Existing `//:hawdb_in_memory_portable_tests` owns decoded exact string selection, escaped/nested keys, parameter-path rebinding, NULL and every non-string kind including signed/unsigned boundaries, predicate/CASE, nested scalar expressions over UNWIND/WITH aliases, and partial/buffered aggregate behavior. Strict malformed/non-string/oversized-document, invalid-path, deadline and configured/runtime memory refusals remain covered. The shared JSON expression-position admission matrix runs both selectors for string fields. Existing cypher and plan-cypher crate targets own syntax/arity/clause rejection and distinct plan fingerprints. The portable owner also runs in the minimal browser WASM lane. Replay: `cargo test --locked -p hawdb --test in_memory_portable json_string`; shared admission guard: `cargo test --locked -p hawdb --test in_memory_portable json_expression_positions`; no new lane, profile or timeout. See [contract](CYPHER_JSON_VALUE.md#string-only-selection). |
| Selected-record hydration ([#1611](https://github.com/nowledge-co/hawdb/issues/1611)) | `//crates/search:hawdb_search_tests` (`out_of_core::hydration::tests::document_line_summary_matches_the_decoded_document`) and every existing hydration owner, whose debug builds assert each selected record's summarized bytes equal its decoded `search_document_bytes`. Document hydration decodes only the selected records of a segment; the summary of the others gives their id and exact byte count. |
| Configured default DiskANN navigation beam ([#1614](https://github.com/nowledge-co/hawdb/issues/1614)) | `//crates/search:hawdb_search_tests` (`out_of_core::tests::vector_segments::configured_default_navigation_beam_applies_unless_a_query_sets_one` and `default_navigation_beam_bounds_graph_work_and_preserves_explicit_wide_search`). The ordinary out-of-core reader beam is 256; resident and canonical serving remain at 1024. Reader configuration applies when a query sets none, and a per-query setting wins. The fixed 4,400-document fixture, larger than the small-domain scan covers at beam 256, preserves its exact top ten while matching explicit-256 graph work and reading less than explicit 1024. The out-of-core admission/window fixture explicitly retains its graph-covering beam; resident admission keeps its original default contract. Replay `cargo test --locked -p hawdb-search --all-features --lib navigation_beam`. |
| Spread-probed exact completion in DiskANN search ([#1970](https://github.com/nowledge-co/hawdb/issues/1970)) | Kernel: `//crates/vector-projection:hawdb_vector_projection_tests` (`diskann::tests::diskann_small_domain_scan_*` and `diskann_completed_scans_match_exhaustive_results_bit_for_bit`). A cosine fixture whose nearest vector has one in-link is missed by direct beam-256 traversal that scores over 80% of the graph, and is returned by the default search, filtered and unfiltered; a narrow beam is the negative control. Other cases cover exhaustive parity for both metrics, LSG, sparse/missing IDs and ties, determinism, the size cap and spread threshold boundaries, scoring each vector once, work limits that keep traversal, unchanged memory admission and mid-scan cancellation. Search: `//crates/search:hawdb_search_tests` (`out_of_core::tests::vector_segments::small_store_default_query_finds_a_hard_to_reach_cosine_neighbor`) compares the default query with brute force and the explicit exact path bit for bit. Core: `vector::tests::prepared_encoded_distance_matches_validated_vectors_and_refuses_malformed_input` and `cancellation::work::tests::remaining_work_is_the_tightest_enclosing_limit`. The feedback fixtures use domains of 65 or more so that they still exercise traversal. Replay `cargo test --locked -p hawdb-core -p hawdb-vector-projection -p hawdb-search --all-features --lib -- small_ completed_scans prepared_encoded remaining_work`. |
| Result bound shared by segment graphs ([#1918](https://github.com/nowledge-co/hawdb/issues/1918)) | Kernel: `//crates/vector-projection:hawdb_vector_projection_tests` (`diskann::bound_tests`). Scripted graphs pin the expansion where traversal ends for both metrics, beams 64 to 1024, the minimum rank, the reach condition (a detour before the nearest vertices, with a control that stops), the candidate count, complete and partial filters, the precedence of the small-domain scan including the hard-to-reach #1970 fixture, refusal of invalid bounds, work limits, unchanged memory admission and cancellation. Real graphs (uniform, clustered and clustered per graph, both metrics; about 10 s) compare recall and scored vectors with and without the bound. Search: `//crates/search:hawdb_search_tests` (`out_of_core::tests::vector_segments::segmented_graphs_share_a_result_bound_without_losing_results`) compares a three-graph store with brute force and a result as wide as the candidate window, filtered and unfiltered, with repeat determinism. `out_of_core::tests::vector_segments::segmented_graphs_share_an_euclidean_result_bound_without_losing_results` repeats the comparison for Euclidean distances and records that the last layer receives a bound. `out_of_core::generation_writer::tests::diskann::graph_result_bound_ignores_superseded_and_deleted_versions` supersedes or deletes the ten nearest base vectors in a delta graph and checks the bound passed to that graph (recorded by a test-only hook) against visible base distances, and the results against the exact path. Replay `cargo test --locked -p hawdb-vector-projection -p hawdb-search --all-features --lib -- result_bound`. |
| Batched four-vector distances | Core: `//crates/core` unit tests (`vector::tests::four_encoded_distances_match_single_bits_errors_and_work`, `vector::kernel::tests::batched_four_kernel_matches_ordered_scalar_across_tails_extremes_and_unaligned_bytes`, `vector::kernel::tests::batched_four_rejects_nonfinite_in_any_lane_and_falls_back_cleanly`) compare the batched encoded distance (x86_64 AVX2 and AArch64 NEON 4-operand kernels) with four single ones bit for bit, over tiny, tail, block-boundary and multi-block dimensions, unaligned rows and extreme values, and check that non-finite, short and zero rows in each lane give the single-vector error and that every checkpoint can refuse. Kernel: `//crates/vector-projection:hawdb_vector_projection_tests` (`diskann::artifact::tests::diskann_batched_mapped_scores_match_single_scores_and_reports`) compares mapped (batched) with in-memory (single) searches: hits, distances and complete reports, filtered and unfiltered, with and without the exact completion. Non-AVX2/non-NEON hosts run the single-vector path in both. Replay `cargo test --locked -p hawdb-core -p hawdb-vector-projection --all-features --lib -- four_encoded batched_four batched_mapped`; manual release timing replay `cargo test --locked --release -p hawdb-core --lib vector::kernel::measurement::exact_four_distance_measurement -- --ignored --nocapture` and paired full DiskANN search `cargo bench --locked -p hawdb-search --bench diskann_search_hotpaths`. |
| Candidate filters decode only their fields ([#1613](https://github.com/nowledge-co/hawdb/issues/1613)) | `//crates/search:hawdb_search_tests` (`document_decoding_tests::metadata_key_decode_keeps_only_the_requested_keys`) and every existing filtered-search owner, which now builds candidate sets through the key-restricted decode. Building a metadata-filtered candidate set decodes only the predicates' metadata keys, and segment pruning summarizes only those fields. |
| Metadata value postings ([#1613](https://github.com/nowledge-co/hawdb/issues/1613)) | `//crates/search:hawdb_search_tests` (`out_of_core::postings::tests`). Layout V4 metadata artifacts hold per-segment value postings under one field-semantics registry: ordinary normalized scalars, canonical `kind` aliases and defaulted `space_id`; multi-valued and unsupported predicates remain residual. `postings_select_the_scanned_candidates_and_hits` and `query_admitted_postings_select_the_scanned_candidates` compare complete postings and postings-plus-residual prefilters with the forced metadata scan on the non-query and admitted query paths, across generation-writer and resident-checkpoint projections and a distinct-value cap that excludes a field. They cover candidate IDs and vector ordinals, hybrid hits, Eq/In/AND filters with mixed case and whitespace, missing/empty/default `space_id`, `kind` aliases, documents without embeddings, absent fields, and residual shapes (`labels`, `metadata.*`, NotIn, range, presence, unsatisfiable). `postingless_v2_layouts_search_through_the_metadata_scan` builds a real V2 projection without postings, compares it with V4, and checks that V2 with postings, unknown formats and misplaced postings ranges are refused. `payload_validation_refuses_inconsistent_postings` also verifies that legacy `HDPOST01` postings still serve ordinary fields but make V4 semantic fields fall back. `corrupt_postings_ranges_fail_closed` flips a postings byte. `postings_reads_fail_closed_under_a_tight_query_budget` sweeps query budgets, which either refuse with a budget error or return identical candidates with a refunded ledger. `candidate_evidence::boundaries::report_json_preserves_complete_field_set_and_provenance` pins all four postings counters in both candidate and readiness JSON. Encoder admission regressions use an 8 KiB account to verify byte-identical postings for ordinary scalars and `space_id` with large ASCII/Unicode whitespace padding, empty scalars and Unicode lowercase expansion, while unknown `kind` values retain exact spelling and raw-byte admission; both successful encoding and budget refusal refund the ledger. The remaining cases cover fields left unindexed by the distinct-value or 256-byte value cap, payload size limits, reader-budget fallback, structural corruption and overwritten/deleted/newer-layer documents. Test segments hold two documents, so the cap is set per thread in tests (production: 4,096). |
| Ordinary squared-L2 projection scoring | Existing Search vector feature-matrix owners run `vector_metric_tests::ordinary_squared_l2`, `vector_metric_tests::out_of_core_squared_l2` and `vector_metric_tests::squared_l2_refuses`: nonunit norms, 1536-dimensional 0.80 boundaries, zero vectors, zero-score neighbor order, resident exact/default, checkpoint/reopen and retained generations, streamed exact/DiskANN, document/scores-only output, inherited incremental policy, cancellation/memory refusal, incompatible metadata and conflicting-option checkpoint refusal before snapshot replacement. Root general unit owners run `embedded_vector_seed_preserves_ordinary_squared_l2_score` for resident/out-of-core embedded Cypher output. Existing profiles, feature selections, timeouts and CI lanes remain unchanged. Replay: `bazel test //crates/search:hawdb_search_tests --test_arg=squared_l2` and `bazel test //:hawdb_unit_general_tests --test_arg=embedded_vector_seed_preserves_ordinary_squared_l2_score`. See [scoring contract](SEARCH_VECTOR_SCORING.md); ref [#1541](https://github.com/nowledge-co/hawdb/issues/1541). |
| Shared SQL/Cypher vectors | Core/SQL targets cover dimensions, encoding and exact distance; storage covers value/schema codecs, fingerprints and cooperative cancellation; root `hawdb_unit_general_tests` covers exact filtered ranking versus candidate post-filtering, traversal, rollback and WAL/checkpoint/read-only reopen. Executor allocation tests and native FFI/Python/Go targets cover payload accounting and ownership. Shiro reports retain vector dimensions and coordinate bits. Existing CI lanes apply. Focused replay: `--test_arg=shared_vector --test_arg=vector_schema --test_arg=vector_encoding --test_arg=vector_distance`; include `checkpoint_units` for storage cancellation and `owned_record_bounds` for the allocation oracle. See [contract](specs/VECTOR_COLUMN_SCHEMA_SPEC.md). |
| SQL TIMESTAMP / TIMESTAMPTZ ([#1453](https://github.com/nowledge-co/hawdb/issues/1453)) | Core temporal metadata tests preserve negative-epoch flooring, unpadded years/numeric fields, whitespace and omitted date/clock separators, and leap-second millisecond normalization. Core `sql_timestamp::` tests cover PostgreSQL/ISO parsing, rejected offsets and malformed text, half-up sub-microsecond input, `TIMESTAMP(p)` rounding away from 2000-01-01 (including pre-1970 values), PostgreSQL 18 finite range edges, BC/AD output, 24:00 rollover, extended timestamp encoding, full-width carrier ordering and 8-byte enum alignment, typed sort/hash spill truncation and overflow, ISO text output and TEXT casts. SQL-syntax and SQL tests cover `WITH/WITHOUT TIME ZONE` in DDL, typed literals and casts. Storage tests pin row-page, relational WAL/checkpoint codec and schema precision encodings, out-of-range payloads as corruption, ordered-key order across value kinds and primary-key range successors at the range edges and across the i64 Unix-microsecond boundary. Relational `pgq_create_tests` keep timestamp graph properties, timestamp literals and time-zone casts failing closed, and `query::projection_memory::tests` charges `CAST(text AS TEXT)` its operand payload under a tight batch budget. Root `api::tests::sql_timestamp` covers the PostgreSQL finite endpoints and i64-extension boundary in both primary/secondary indexes, WAL replay, checkpoint reopen and checkpoint-plus-tail reopen in Materialized and OutOfCore modes with demand-paged indexes, AutoRepairTornTail truncation inside the last transaction, primary-key/point/secondary-index range seeks (checked through EXPLAIN), ORDER BY with NULLS LAST, GROUP BY, DISTINCT, MIN/MAX, joins, casts, LocalDateTime/DateTime/text parameters, `information_schema.columns`, rejected literals and mixed TIMESTAMP/TIMESTAMPTZ comparisons, and strict append tables (assignment conversion, unrounded partition lookups). Python `tests/test_temporal.py` binds naive and aware `datetime` parameters (including non-UTC zones stored as their UTC instant) through `execute_sql` with tagged-dict results, comparisons and an index seek; `tests/test_dbapi.py` checks that cursors return naive/aware-UTC `datetime` values matching `DATETIME` and keep unrepresentable values tagged. FFI `temporal_tests` round-trips SQL timestamps through `hawdb_query_sql`. `tests/logical_dump.rs` also verifies BC, upper-domain and midnight timestamp defaults through export/import and subsequent insertion. Go and MoonBit add no timestamp-specific tests (their tagged temporal encodings are unchanged). Existing lanes, profiles and timeouts apply. Replay: `cargo test --locked -p hawdb-core --lib sql_timestamp`, `-p hawdb-storage --lib timestamp`, `-p hawdb-relational --lib timestamp`, `-p hawdb --lib sql_timestamp`. See [the SQL timestamp contract](specs/POSTGRES_SQL_PGQ_SPEC.md#sql-timestamps). |
| Schema-bound vector indexes | Core tests cover resolved descriptors and canonical metadata; Search tests cover binding persistence, backend identity and typed budget diagnostics. Root tests exercise complete SQL/node source capture, empty/NULL inputs, composite keys, source/schema read-domain fencing, full rebuild after updates/deletes/NULL transitions, retained old domains and reopen, signed distances, cancellation and admission retry. Existing Search feature-matrix and root general CI lanes own these cases. Focused replay: `--test_arg=vector_index`; include `--test_arg=projection_fallback_requires_a_typed_resource_error` and `--test_arg=search_projection_consumer::tests` when changing shared Consumer publication. Eligible-domain cases cover SQL/Cypher parity after an ineligible nearest prefix, typed read-domain identity, source-work refusal even with no surviving candidate, bounded canonical fallback, duplicate paths and upstream LIMIT, ordered range/LIMIT with rebound parameters, and shared-ledger eligible/output memory handoff. The existing ACL capability runner also selects the traversal visibility test, which exercises exact and filtered-ANN modes and refuses a missing test name; its fixture covers hidden intermediate nodes. Storage adjacency tests independently meter rejected edges before emission. Core scoped-work tests cover shared clones, parent limits and cancellation. Storage projection admission borrows work ownership separately from payload admission and preserves typed exhaustion without allocator probes. Core guards distinguish unbounded work no-ops from explicit cancellation checkpoints. Executor point-read guards use a shared ledger sized for exactly one payload plus fixed callback overhead, covering resident and canonical nodes/relationships, repeated reads, missing/label-rejected reads and complete refund. Storage point guards meter missing/tombstoned/rejected reads and preserve sticky work refusal; existing adjacency guards cover rejected edges. Language cases cover missing/duplicate/unknown parser options, rejected SQL shapes and Cypher YIELD bindings, SQL/Cypher foreign-governor refusal, SQL single/early/final callback cancellation, consumer-error precedence and fresh-task read-domain reuse, typed parameters, signed distances, SQL composite-key hydration, post-window filtering, Cypher canonical traversal, and exact canonical identities across old/current/reopened generations. A smaller-than-input ANN window asserts actual rerank counts. Filtered-ANN guards assert zero collection scoring, eligibility before candidate generation, smaller-than-domain bounded reranking, validated empty eligibility, same-scope native mapping work refusal/retry and preserved default post-filtering. Native mapping units reject missing, duplicate-visible and NULL-ordinal mappings, exercise typed memory refusal at initial reserve and per-key growth, retry after pressure is released and refund their admitted memory on every exit. Root empty-index mapping tests preserve errors and same-permit retry; captured candidate-spill and Stage cleanup guards independently cover native resource owners; empty-domain queries still enforce binding/mode/candidate caps and perform no spill or vector scan. Rebuild/update/delete/NULL and old-pin cases exercise all three modes. Allocation-owner tests cover canonical SQL point reads, wide-row/repeated-projection/empty-literal refusal before copying, LIKE/ILIKE layout admission with Unicode/escape controls, covered-catch-up refusal before mapping/allocation, foreign-governor refusal before skipped execution, retry, producer workspace refusal and cancellable I/O-wave admission, same-database branch mismatch and uncertain selection recovery with old pins. Minimal consumer and portable facade cases refuse schema-bound index construction before filesystem work when the native backend is absent. See [contract](specs/VECTOR_INDEX_BINDING_SPEC.md). |
| SQL result column order | `//crates/executor:hawdb_executor_unit_tests` covers named rows ordered by a declared schema, empty results and rejected column drift. Root `//:hawdb_unit_general_tests` (`relational_sql::tests`) pins each shape's EXPLAIN plan and runs it with and without matching rows: borrowed scans, key and index lookups, inner and LEFT joins, scalar functions, index-ordered, top-N (on projected and non-projected columns, also over inner and LEFT joins), DISTINCT and alias-ordered projection, wildcards over top-N, DISTINCT and LEFT joins, LIMIT 0, and columnar, row-at-a-time and grouped aggregates, including HAVING and joins. A cost-reordered wildcard join and strict-append SELECT also run with and without rows; FROM-less SELECT and COUNT DISTINCT always return one row. Repeated output names and the reserved `__hawdb_relational_sort_` prefix fail during preparation, including EXPLAIN. `crates/qualification` `evidence_digest::tests` keeps result digests independent of column order, matching name-keyed reference rows. The Python binding reports these schemas unchanged as `QueryResult.columns`; `tests/pg-regress` sorts column names and does not cover order. Existing CI lanes apply. Replay: `cargo test --locked -p hawdb-executor --lib named_rows_follow_the_declared_schema` and `cargo test --locked -p hawdb --lib -- relational_sql::tests::database_sql_ relational_sql::tests::unordered_and_wildcard_joins`. Catalog and SQL EXPLAIN coverage is listed below. Cypher RETURN and the vector-index SQL streaming callback, which receives name-keyed maps, remain outside this family. |
| Catalog and SQL EXPLAIN column order | Root `api::tests::result_column_order` covers explicit and aliased catalog projections across Database, snapshot and transaction reads, empty results, declared wildcard order, mixed wildcard/explicit projections, duplicate output rejection and unchanged row/payload refusal. `api::tests::relational_explain_output` pins relational SQL EXPLAIN/ANALYZE column order; its `strict_append` module covers all three entrypoints. Owned by existing `//:hawdb_unit_general_tests` CI; focused replay: `cargo test --locked -p hawdb --lib -- result_column_order relational_explain_output`. Python DB-API regression coverage runs in its existing CI family. Cypher coverage is listed below. |
| SQL CURRENT_TIMESTAMP, now() and LOCALTIMESTAMP ([#1453](https://github.com/nowledge-co/hawdb/issues/1453)) | SQL tests (`parser::timestamp_tests`) cover lowering to a per-execution clock constant, precision arguments, quoted column names, clock column defaults and rejected shapes. Storage tests cover the additive clock-default tag through the existing schema codec owners. Root `api::tests::sql_current_timestamp` covers one transaction-start instant across SELECT, INSERT defaults and later statements, a separate per-statement Cypher clock in the same transaction, increasing values across transactions, read transactions, one instant across all rows of an auto-commit statement, fresh values on plan-template reuse, precision rounding under a pinned host clock, information_schema defaults, recorded defaults after WAL replay and checkpoint reopen, `WHERE due > CURRENT_TIMESTAMP` index range seeks checked through EXPLAIN, and rejected shapes. Existing lanes apply. Replay: `cargo test --locked -p hawdb-sql --lib timestamp`, `-p hawdb --lib sql_current_timestamp`. |
| Cypher general SET expressions ([#1791](https://github.com/nowledge-co/hawdb/issues/1791)), read pipelines and RETURN modifiers around SET ([#1795](https://github.com/nowledge-co/hawdb/issues/1795)) | `MATCH ... SET` values beyond the fixed forms (CASE, comparisons, float arithmetic, string `+`, other variables' properties) plan as `MatchSetExec`: the clauses before SET become a read plan returning entity ids and scalar values, and the executor evaluates every SET item over all rows before applying it, then commits one `SetEntityProperties` mutation. Parser `tests::set_expressions` pins that fixed forms keep their AST and that a value continuing past them parses as a general expression (also in MERGE). Planner `logical::pipeline::tests::general_set_values_bind_row_evaluation_and_fixed_forms_keep_their_commands` covers bindings, fixed forms inside row evaluation, unchanged single-pattern plans and refusals. Planner `read_pipelines_and_return_modifiers_feed_row_evaluated_set` covers WITH/OPTIONAL MATCH/UNWIND prefixes, alias and entity ORDER BY keys, SKIP/LIMIT binding and refusals. Executor `mutation::match_set::tests` covers RETURN ORDER BY/SKIP/LIMIT/DISTINCT selecting rows after every row was updated, Kùzu's per-item evaluation across rows, sequential items, NULL targets, the affected-row budget, type errors and missing entities without a mutation; `expression::value` arithmetic tests cover string concatenation with NULL. Root `api::tests::set_expressions` runs each issue shape on `Database` autocommit and transaction and `ConcurrentDatabase` autocommit and optimistic/pessimistic transactions with values checked against Ladybug: CASE/COALESCE upserts, float promotion and NULL propagation, concatenation, comparisons, sequential items, multi-row and cartesian updates, relationship SET reading endpoints, no-match, all-or-nothing type errors (also inside a transaction savepoint), the affected-row budget, typed properties and unique constraints, WAL reopen, search-projection delta and EXPLAIN; for #1795, WITH projections feeding SET, ORDER BY/SKIP/LIMIT/DISTINCT after SET that return selected rows while every row is updated, a carried node feeding a second MATCH and SET, OPTIONAL MATCH no-op targets, WITH aggregation, UNWIND rows, WITH ORDER BY LIMIT selecting updated rows and atomic refusals; for [#1801](https://github.com/nowledge-co/hawdb/issues/1801), items reading other variables in statement order (`SET a.x = b.y, b.y = 1`) and a large-string multi-row SET refused with `ResourceBudgetExceeded` under a small query memory budget and accepted under a larger one; executor `entity_copies_and_computed_values_are_charged_to_query_memory` pins the typed refusal, the released charge and the peak. For [#1803](https://github.com/nowledge-co/hawdb/issues/1803), root `repeated_unwind_rows_on_one_node_keep_the_last_write` pins last-write-wins across UNWIND rows, executor `result_limits_refuse_before_projecting_every_row` pins typed incremental result-row refusal with and without ORDER BY, and executor `distinct_window_alone_consumes_result_budgets` plus root `distinct_set_return_budgets_apply_only_to_the_final_window` cover DISTINCT with SKIP/LIMIT, LIMIT 0, mutation row/payload limits, host-output limits, returned rows and committed SET effects. Replay: `cargo test --locked -p hawdb --lib set_expressions`, `cargo test --locked -p hawdb-cypher set_expressions`, `cargo test --locked -p hawdb-executor --lib match_set`. See [semantics](CYPHER_SET_EXPRESSIONS.md). No new lane, profile or timeout. |
| Relationship CREATE/MERGE from general reads ([#1790](https://github.com/nowledge-co/hawdb/issues/1790)) | A relationship CREATE or MERGE between two bound nodes that the two-endpoint commands decline (IN lists, NOT EXISTS pattern predicates, UNWIND rows, WITH, OPTIONAL MATCH, self-loops) plans as `MatchSetExec` with a relationship write and commits one two-endpoint command per row, addressed by node id. Planner `relationship_writes_the_endpoint_commands_decline_bind_over_read_rows` covers each shape, direction normalization and refusals; `relationship_merge_batch_preserves_scope_and_refuses_unrepresented_clauses` records the batch shapes now bound over rows. Root `api::tests::relationship_writes_from_rows` runs each issue shape on `Database` and `ConcurrentDatabase` autocommit and transactions with Ladybug-checked effects: IN-list MERGE with missing and repeated ids and idempotent reruns that keep ON CREATE values, UNWIND CREATE returning one row per relationship with row-dependent properties, UNWIND MERGE reusing an earlier row's relationship, a NOT EXISTS guard, rows whose OPTIONAL MATCH endpoint is NULL writing nothing for CREATE and MERGE while still being returned, self-loop CREATE and MERGE, incoming patterns, refusals (row budget, type error, RETURN of the created relationship, ON MATCH SET, new endpoint nodes) that write nothing, a relationship unique constraint and EXPLAIN. Replay: `cargo test --locked -p hawdb --lib relationship_writes_from_rows`. See [semantics](CYPHER_SET_EXPRESSIONS.md#relationship-create-and-merge-from-rows). No new lane, profile or timeout. |
| Relationship SET with OR / IS NULL predicates ([#1792](https://github.com/nowledge-co/hawdb/issues/1792)) | A relationship SET whose source or relationship predicate the storage property filters cannot represent (parameter `IS NULL`, constants, expression comparisons) plans as `MatchSetExec` instead of failing at execution; predicates the filters represent keep `SetRelationshipProperty`. `hawdb_expression::Predicate::is_property_filter` is the planner check; executor `property_filter_conversion_agrees_with_the_planner_check` pins it against `property_filter_from_predicate`. Planner `relationship_set_filters_storage_cannot_evaluate_bind_over_rows` covers both routes. Root `api::tests::relationship_or_predicates` runs the null-aware repair shape with NULL, matching and missing `$old` and the rehome shape (AND of null-aware groups, RETURN) on `Database` and `ConcurrentDatabase` autocommit and transactions with Ladybug-checked effects, and checks both EXPLAIN routes. Replay: `cargo test --locked -p hawdb --lib relationship_or_predicates`. No new lane, profile or timeout. |
| Cypher result column order | Root `api::tests::result_column_order` covers declared RETURN ordinals, empty matches and LIMIT 0, cache reuse with rebound parameters, DISTINCT, hidden sort keys, WITH, interleaved aggregate/group outputs, numeric projections, SET RETURN and structured EXPLAIN/ANALYZE across database, snapshot and transaction entrypoints. Repeated output names retain the existing collision suffixes. Planner coverage in `plan_cache::output_schema::tests` pins RETURN and LIMIT 0 schemas for vector/text seeds, graph seeds, vector-index search and legacy graph algorithms. Executor result-delivery tests cover named and borrowed value reordering across segments and changing source orders, schema drift, empty-schema memory admission and reservation release after refusal. Owned-result tests bound repeated permutation validation to linear name visits and verify cache admission/release. Existing root/executor CI lanes own these tests; Python `test_smoke.py` checks declaration order and empty schemas on both backends; `test_notebook.py` retains empty-result HTML headers. Focused replay: `cargo test --locked -p hawdb --lib result_column_order` and `cargo test --locked -p hawdb-executor --lib result_delivery`. |
| Relationship-seeded scans from unlabeled sources and relationship-property `IN` ([#1548](https://github.com/nowledge-co/hawdb/issues/1548)) | Root `//:hawdb_unit_general_tests` (`api::tests::relationship_property_seeds::unlabeled_in`) and `//crates/optimizer-graph:hawdb_optimizer_graph_tests` (`graph::tests::costing::relationship_seeded_scan_costs_in_lists_and_unlabeled_sources`). Unlabeled and anonymous endpoints with relationship equalities seed from every node (outgoing, incoming, undirected, LIMIT; the report has no label and counts every node). Mem's `skill_mirror` check `MATCH ()-[r:SYNTHESIZED_FROM]->() WHERE r._nmem_source_table_id = $table_id AND r._nmem_source_offset IN $offsets RETURN true LIMIT 1`, and its row form, equal the node-first expand (`WITH` binds the source) for single, several, empty, NULL-only, NULL-containing, duplicated, missing, other-table, other-type and 60-value lists, resident, out of core (persisted projection plus delta writes), inside an uncommitted transaction and under tight query/batch budgets; a non-list parameter fails the same way. EXPLAIN shows `in=` on the seeded scan with the `PropertyIn` filter kept, the report names the probed `IN` property, a cached plan rebinds the list, and the instance fingerprint follows the values while the template fingerprint does not. A labeled source with only an `IN` list seeds; an empty literal list folds to `EmptyExec`. Costing scales the one-value estimate by distinct non-NULL values. Replay: `cargo test --locked -p hawdb --lib relationship_property_seeds::unlabeled_in`. No new lane, profile or timeout. |
| Optimizer, optimizer-{graph,relational,predicate,vector}, plan-{core,cache,cypher}, explain | Rewrite legality, plan construction, cache/publication concurrency and observable plans. |
| Graph row-goal costing | Existing optimizer-graph unit and root general owners cover consumed work through filters, projections, lookup/probes and expansion fanout; startup, nested/zero/saturated windows, missing statistics, conservative blocking/retrieval boundaries, one postorder costing visit, small/large ordered-alternative choices, exact ASC/DESC native keyset implication (mismatched bounds/direction and extra residuals remain conservative), unbounded prefix-only ordered access with full work in both memo and direct lowering, joint-filter selectivity reaching row goals with selected provenance intact, skewed full-result parity, NULL/type rebinding, deterministic ties, explicit search directives, cancellation and row/payload budgets. Replay: `cargo test --locked -p hawdb-optimizer-graph --lib row_goals` and `cargo test --locked -p hawdb --lib row_goal_planning`; repeat facade coverage with `--no-default-features`. The existing `//:hawdb_linux_ci_optimizer_summary_smoke_test` retains exact costs, decisions, fingerprints and repeated-planning assertions, including the filter-above-aggregate consumed-work cost. Existing lanes, profiles, budgets and timeouts apply. Manual Cargo-only `row_goal_planning` benchmark records source-bound release query/preparation timing and admitted memory/work with full result checks; no fuzz/benchmark CI job is added. See [costing contract](QUERY_ROW_GOALS.md) and [Apple Silicon measurements](benchmarks/row_goal_costing_macos_2026_10_31/README.md). |
| Bounded graph property proofs and qualification | `//crates/cascades:hawdb_cascades_tests` and `//crates/optimizer-graph:hawdb_optimizer_graph_tests` own bounded controls, Applied-only assertions, nullable keys, equality/order, aliases, fanout, evaluator and budget fences. Executor `transform` tests own exact column/literal batch sizing, duplicate-alias suffix preservation, bounded alias inventories and computed/graph-column fallback; root proves singleton-group replacement under the unchanged 2-MiB budget. Root `//:hawdb_unit_general_tests` owns `api::tests::optimizer_proofs`: same-statement pinned execution, errors, strict output limits, parameter rebinding, lifecycle/EXISTS cache identity, actual distinct plans and unchanged raw costs across ranking seeds. Replay with `cargo test --locked -p hawdb --lib optimizer_proofs`. Existing local-only `//tools/shiro:shiro_tests` / `shiro_cli_tests` own opt-in variants, replay, coverage separation and negative oracles; independent Cargo replay filter `optimizer_qualification`, plus `--bin shiro` for CLI controls. The manual `cargo bench --locked --features qualification --bench property_proofs -- distinct 10000 warm 5` reports complete parity and admitted memory. Existing uniform profiles, complete suites, assertions and timeouts remain. See [contract and scope](specs/OPTIMIZER_PROOFS_SPEC.md). |
| Sparse composite prefix ranges | `//crates/optimizer-graph:hawdb_optimizer_graph_tests`, `//crates/storage:hawdb_storage_tests` and root `//:hawdb_unit_general_tests` cover [#1183](https://github.com/nowledge-co/hawdb/issues/1183): missing/NULL suffix values, one or multiple leading equalities, strict/inclusive bounds, checkpoint/delta/reopen and retained views. Storage differentials force owned/admitted access independently of planner selection, preserve Stop and admission refusal, and check native index work for complete keys. Unconstrained wider suffixes use a complete fallback; full-key ranges retain their existing path. The contiguous-prefix projection fixture uses a complete `(prefix, range)` key; candidate guards separately reject an unconstrained suffix. Existing profiles and lanes apply; fixtures stay small. Focused Cargo replay: `cargo test --locked -p hawdb-storage sparse_composite`, `cargo test --locked -p hawdb sparse_composite`, or optimizer-graph package filter `composite_range_candidates`. |
| Native keyless SQL tables ([#1454](https://github.com/nowledge-co/hawdb/issues/1454)) | Existing storage unit owner: `relational::tests::hidden_row_id` covers duplicate identities, stable update handles, snapshot retention, deletion/checkpoint allocation fences, WAL replay, failed durability publication, concurrent allocation and exhaustion. Existing root general owner: `relational_sql::postgres_compat` covers Materialized and OutOfCore/DemandPaged SQL, implicit INSERT, duplicate rows, secondary and unique indexes, UPSERT, rollback, WAL and checkpoint reopen, and ALTER TABLE. `api::tests::hidden_row_id` checks allocation-only checkpoint changes and read-only recovery; `api::concurrent::key_range_tests::hidden_row_id` checks pessimistic lock conflicts. No new CI lane. |
| SQL UPDATE arithmetic on DOUBLE PRECISION, BIGINT and DECIMAL ([#1446](https://github.com/nowledge-co/hawdb/issues/1446)) | Pins the UPDATE assignment contract of the shared numeric kernel (#1429) for balance-style updates. Root general owner `relational_sql::update_arithmetic` covers DOUBLE/BIGINT/NULL parameters and cast literals, BIGINT promotion to DOUBLE PRECISION and exact integral conversion back, multiple assignments reading the original row (including a dependent swap `SET balance = ytd, ytd = balance` and arithmetic on the swapped pair), key and non-key predicates, DECIMAL exactness, BIGINT-to-DECIMAL promotion and assignment rescale, DECIMAL/DOUBLE PRECISION mixing only through CAST (including DECIMAL parameters beside DOUBLE operands; bare numeric literals are coerced per #1516), and all-or-nothing rejection of overflow, non-finite operands, fractional BIGINT results, precision overflow, NULL into NOT NULL and non-numeric operands or targets; plus rollback, WAL replay and checkpoint reopen. `api::tests::concurrent_transactions::double_arithmetic_update_uses_the_same_lock_and_conflict_contract` checks pessimistic point locks and optimistic first-committer-wins. Replay: `cargo test --locked -p hawdb --lib update_arithmetic`. No new CI lane. |
| Unbounded variable-length relationship patterns ([#1489](https://github.com/nowledge-co/hawdb/issues/1489)) | Root `//:hawdb_unit_general_tests` (`api::tests::unbounded_var_length`) and the cypher/plan-cypher crate tests. `*`, `*0..` and `*n..` reach every hop of a chain in both directions and undirected, equal the bounded pattern that covers every relationship, and join a second pattern. On a cycle with a self-loop, trails terminate and equal the covering bounded pattern. A 256-relationship chain is enumerated fully; one more relationship makes the 257-hop trail fail with an error naming the 256-relationship limit instead of truncating. `EXPLAIN` prints `hops=2..`. The parser transition table `migration_main_1489_unbounded_var_length_peg_baseline_v1.jsonl` records the 2 reviewed statement/pipeline transitions, and corpus case `owner-0094` now parses and plans an unbounded expand. Replay: `cargo test --locked -p hawdb --lib unbounded_var_length`, `cargo test --locked -p hawdb-cypher`, `cargo test --locked -p hawdb-plan-cypher`. No new lane, profile or timeout. |
| Out-of-core relationship-seeded node scans ([#1548](https://github.com/nowledge-co/hawdb/issues/1548)) | Root `//:hawdb_unit_general_tests` (`api::tests::relationship_property_seeds::out_of_core`). An out-of-core store seeds `RelationshipSeededNodeScan` from the persisted relationship equality projection of its canonical base (smallest estimated posting first, capped by the label's node count), skipping tombstoned and delta-rewritten relationships and merging the delta through its relationship property index. Every case is compared with the node-first expand (`WITH` binds the source): the canonical base alone (inline patterns, Mem's parameterized form, a missing value), committed delta creates, deletes of canonical relationships and updates that move one into or out of a match or rewrite another property, the same writes inside an uncommitted transaction, a snapshot pinned before them, tight query/batch budgets, and Auto residency crossing its materialization threshold at an in-process checkpoint. The scan-pruning report names the probed property and shows the seeds, and relationship equality projection reads increase. An incomplete projection (an oversized key) and a property first written after the checkpoint (no projection) keep the label scan. Rewritten canonical relationships stay in the delta adjacency and relationship property index (unfiltered expands still see them; the property index consistency report is clean). Replay: `cargo test --locked -p hawdb --lib relationship_property_seeds::out_of_core`. No new lane, profile or timeout. |
| Pattern predicates, pattern comprehensions and relationship-value endpoints ([#1488](https://github.com/nowledge-co/hawdb/issues/1488)) | Root `//:hawdb_unit_general_tests` (`api::tests::pattern_expressions`, plus the updated `relationship_type_disjunction` and `scalar_math_reduce_endpoints` cases) and the cypher, plan-cypher and executor crate tests (`tests::pattern_expressions`, the `migration_main_1488_pattern_predicates` frozen transitions, `logical::pattern_expression_tests` including nested-program visibility, `logical::math_reduce_endpoint_tests`, `expression::value::borrowed::math_reduce_tests`). LDBC SNB IC7 (`not((liker)-[:KNOWS]-(person))` in RETURN), IC10 (a pattern predicate over a list comprehension element and the bound-target friend filter) and IC14 (a pattern comprehension inside `reduce` over `relationships(path)` with `startNode`/`endNode` of relationship values) run on a small social graph and are compared with `EXISTS { MATCH ... }`, OPTIONAL MATCH + `collect`, MATCH counts or hand-derived rows. Further cases cover correlation through row variables, `WITH` columns, comprehension elements and outer columns read in the WHERE; introduced and anonymous variables; relationship uniqueness, bounded variable-length and reversed-anchor patterns; nesting in `size`, `head`, `reduce`, list comprehensions and other pattern comprehensions; WITH, WITH ... WHERE, MATCH ... WHERE (including multi-hop, disjunction and named-target pattern predicates), ORDER BY with and without LIMIT, grouping and aggregate arguments; NULL OPTIONAL MATCH variables (empty list, false predicate); list comprehension WHERE with NULL predicates; cached-plan rebinding of parameters inside the pattern; a 1 MiB query memory budget refusing an oversized produced list; a scanning pattern with no matches hitting the list work limit (work is charged per visited candidate); ORDER BY preferring a projected alias; one-hop WHERE predicates over UNWIND node values carried by WITH; column CASE forms inside a pattern body; relationship values that must name a stored relationship (forged, empty and stale after DETACH DELETE maps fail); prepared source reads refusing pattern expressions; and, with the `acl` feature (`access_control` submodule, replay with `--features acl`), comprehensions and predicates that cannot see or probe hidden nodes and endpoint reads that return NULL for hidden path nodes; and clear rejection of bare patterns, path variables, unbounded and kind-conflicting patterns. The 87 reviewed frozen parser transitions are all previously accepted WHERE predicates with an anonymous source node (see `crates/cypher/fixtures/README.md`). Replay: `cargo test --locked -p hawdb --lib pattern_expressions`, `cargo test --locked -p hawdb-cypher`, `cargo test --locked -p hawdb-plan-cypher`, `cargo test --locked -p hawdb-executor`. No new lane, profile or timeout. |
| Seeded pattern comprehensions ([#1607](https://github.com/nowledge-co/hawdb/issues/1607)) | Root `//:hawdb_unit_general_tests` (`api::tests::pattern_expressions::seeded_pattern_comprehensions_equal_the_unseeded_pattern`, `api::tests::pattern_expressions::access_control::seeded_pattern_expressions_see_only_visible_nodes`) and `//crates/plan-cypher:hawdb_plan_cypher_tests` (`logical::pattern_expression_tests::where_equalities_seed_an_introduced_node`). A WHERE that pins an introduced node in every disjunct (`a = startNode(r)`, LDBC SNB IC14) seeds the match; results equal the unseeded pattern, including a self-loop hop and NULL or non-node seeds, and access control restricts the seeded program. |
| Relationship-value point reads ([#1644](https://github.com/nowledge-co/hawdb/issues/1644)) | Root `//:hawdb_unit_general_tests` (`api::tests::relationship_value_point_reads`). `startNode(r)`/`endNode(r)` of a relationship value, and a relationship value imported into a pattern, read the relationship by id: on a 3000-relationship source each endpoint call is one projected relationship point read, no full relationship read and no adjacency visit (thread-local `record_reads_for_test`/`adjacency_visits_for_test`), resident and from the checkpointed out-of-core canonical base. Also covers committed uncheckpointed overlay relationships (created, updated over a canonical record, deleted canonical tombstone), relationships created or deleted earlier in the same transaction and rollback, and swapped-endpoint values. Forged/wrong-endpoint/ACL cases stay in `api::tests::pattern_expressions`. Replay: `cargo test --locked -p hawdb --lib relationship_value_point_reads`. No new lane, profile or timeout. |
| Retained descriptor leaves for adjacency seeks ([#1615](https://github.com/nowledge-co/hawdb/issues/1615)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner. `graph_descriptor_tree::demand::tests::leaf_scope` builds a three-level tree of 25-entry leaves: inside a `DescriptorLeafScope`, consecutive endpoint seeks equal ordinary prefix scans (values, control, emitted/examined counts, depth) while seeks strictly inside a retained leaf visit one page with no cache lookup or I/O (test-visible hit counter); prefixes equal to a leaf's first or last key, spanning two leaves, or outside every leaf take the root traversal, empty ranges and stopping consumers inside a leaf are answered from it; clones share retained leaves, other codec limits, reopened roots and other threads do not; the retained leaf still counts against `max_pages`/`max_page_bytes` (admission, not poison); a poisoned reader fails closed; nested scopes keep and the outermost releases every pin. `store::graph_read::adjacency_descriptor_read_tests` compares every node's adjacency (both directions, each type and untyped) and `HAS_TYPE\|IS_SUBCLASS_OF*` reachability over a multi-leaf adjacency descriptor tree with an independent relationship scan for resident, cold and warm out-of-core stores, including uncheckpointed additions and tombstones, and requires scoped reads to equal unscoped reads exactly. Replay: `cargo test --locked -p hawdb-storage --lib -- leaf_scope adjacency_descriptor_read_tests`. No new lane, profile or timeout. |
| Per-row query memory ledger operations ([#1615](https://github.com/nowledge-co/hawdb/issues/1615)) | Existing `//crates/executor:hawdb_executor_unit_tests` / GitHub Actions crates owner. `memory_ledger::reference_tests::ledger_matches_ordered_map_reference_across_random_operations` drives 64 seeded sequences of reserve, grow, shrink, split, absorb, transfer, drop, `can_reserve` and `available_bytes` against an ordered-map model of the charging rules, and requires equal outcomes (typed refusal scope, class, requested, used and budget), lease bytes, account peaks and snapshots after every step, a zero ledger after all leases drop, and more than 100 admissions, account refusals, query refusals and execution errors each. `leases_keep_their_ledger_and_child_backing_after_every_account_handle_drops` keeps a child grant charged until its last lease drops. `batch::tests::graph_match::ledger_accounting` runs expansion, two-hop, list/map-building, grouping and DISTINCT queries over a fixture with strings, lists, maps and missing properties: each fits a query budget equal to its observed peak with identical rows, is refused with `ResourceBudgetExceeded` one byte below it, and leaves a zero ledger after success, refusal, mid-stream cancellation, consumer error and downstream stop. `binding::tests::row_mutation_previews_equal_full_walks_and_settle_the_ledger` checks replacement and projection previews against full walks across overwrites, list/map growth, nulls and drops. Replay: `cargo test --locked -p hawdb-executor --lib -- reference_tests ledger_accounting row_mutation_previews`. No new lane, profile or timeout. |
| Buffered relational checkpoint encoding ([#1520](https://github.com/nowledge-co/hawdb/issues/1520)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`relational::codec::checkpoint::tests::checkpoint_buffered_payload_*`). The legacy row checkpoint stages encoded fields in one admitted block of at most 64 KiB; each written block is one `write`, one hash update, one I/O wave and one QoS unit, and the overflow-reachability pass takes one unit per 4,096 values. A test-only counting writer (no timing) proves physical writes and work units grow with bytes / block size and value groups, not with fields (96,000 extra fields add 14 writes and 38 units), with output byte-identical to the ordinary encoder. Other cases cover write errors surfacing at the final flush and mid-stream (no write after the failure, header untouched), cancellation at every unit with no write after the stop and a complete retry, and the staging lease being charged while blocks are written, released before the overflow section/header, and falling back to the original write-through path without recording a failure when memory admission refuses it. The existing image, wide-row (32 KiB budget) and durable publication cases keep byte equality and exhaustive CPU/I/O cuts. Replay: `cargo test --locked -p hawdb-storage --lib relational::codec::checkpoint::tests`. No new lane, profile or timeout. |
| Linear relational row-page packing ([#1521](https://github.com/nowledge-co/hawdb/issues/1521)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`relational::row_page::mutation::tests::linear_packing_*`). The packer sizes each candidate page arithmetically instead of encoding the whole page after every row. A reference copy of the previous encode-per-row packer runs on the same input through `RelationalRowPageBootstrap`; page partitions, page ids, encoded bytes and error messages must be identical. Inputs cover narrow rows at and one past the 256-row cap, wide rows, NULL, boolean, double, bytea, empty text and overflow references, strictly increasing text keys whose length shrinks after long keys, a sweep of every third byte limit from the 140-byte header to 6,000 bytes with row caps 1, 2, 3, 7 and 256, and rows the codec rejects (over the row limit, larger than a page, wrong column count, key over the key limit). Replay with `cargo test --locked -p hawdb-storage --lib linear_packing`. No lane, fixture, feature matrix or deadline changes. |
| Row-page dirty budget and pending schema checkpoints ([#1593](https://github.com/nowledge-co/hawdb/issues/1593)) | Root `//:hawdb_unit_general_tests` (`api::tests::relational_row_dirty_budget`). A test-only publication override (`set_relational_row_publication_config_override_for_test`) forces a small dirty budget for one database directory, so each case uses 3,000 rows (about 0.7 MiB encoded; twelve 1 MiB slots under the former v1 format). A 2 MiB budget admits the schema rebuild and a one-transaction update of one row per page, both refused before #1593 because each page was charged its 1 MiB slot; both reopen. Under format v2 the charge is also the bytes written. A 64 KiB budget refuses the schema checkpoint: the DDL commits, the checkpoint stays pending with its reason, resident reads and writes keep working without retrying or poisoning, an explicit checkpoint fails without an integrity error, reopen still opens with the checkpoint pending, and removing the override lets recovery complete it (the on-disk state a poisoned handle leaves on main). Out-of-core handles reject DDL before the WAL, so the out-of-core case creates the pending state on a resident handle: an out-of-core reopen refuses the uncheckpointed schema WAL with a non-integrity recovery error, a resident reopen completes the checkpoint, and out-of-core reads then serve the new table. `api::automatic_checkpoint::tests::relational_schema_pending` keeps automatic checkpoints enabled (20 ms age) and keys its 64 KiB override by the canonical database root so macOS `/var` aliases match the durable path. The budget refuses the schema checkpoint and a writer commits every 50 ms for three seconds: background attempts stop at the existing three-failure circuit (measured: 3 attempts, about 0.18 s process CPU including the writes), and the pending reason appears in the automatic checkpoint report and in the relational row residency report until an explicit checkpoint clears both. `api::tests::system_schema_registry` (crash after WAL sync) and `store::relational_row_pages::tests::durable_open_replays_wal_into_a_generation_pinned_row_delta` now expect resident rows, not an integrity error, while the schema checkpoint is pending. The 131k/300k-row production sizes are measured with a release harness, not in CI. Replay with `cargo test --locked -p hawdb --lib relational_row_dirty_budget`. No lane, fixture, feature matrix or deadline changes. |
| Per-table row-page rewrite on schema change ([#1593](https://github.com/nowledge-co/hawdb/issues/1593)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner. `store::relational_row_pages::tests::schema_change_rewrites_only_the_changed_tables` checkpoints three 300-row tables, then: `CREATE TABLE` plus an insert into another table in the same commit writes exactly that table's leaf and an empty new table; an uncheckpointed insert followed by `ADD COLUMN` rewrites only the altered table (including the insert) with page ids above its previous allocator in the new physical generation; `CREATE INDEX` rewrites only its table; untouched tables keep identical `(logical id, physical generation)` descriptors throughout, and a reopen recovers every table, the new column and the index. `relational::row_page::publication::tests::table_replacement_keeps_the_allocator_and_drops_every_base_page` rejects replacements that reuse an id below the base allocator or list explicit deletions, publishes a valid one without base pages, and keeps a pinned root's pages. Replay with `cargo test --locked -p hawdb-storage --lib schema_change table_replacement`. No lane, fixture, feature matrix or deadline changes. |
| PostgreSQL covering indexes with `INCLUDE` ([#1873](https://github.com/nowledge-co/hawdb/issues/1873)) | Existing root `//:hawdb_unit_general_tests`, storage, relational and SQL crate owners. `api::tests::covering_indexes` proves index-only point/range and ordered reads, base-row fallback, `pg_indexes`, payload-only live updates, key-only unique/NULL/UPSERT/foreign-key semantics, the 16 KiB physical-entry refusal without partial mutation, and atomic DDL refusal over an already externalized included value. Materialized checkpoint/reopen, OutOfCore Shadow publication, Authoritative reads, explicit transaction update/rollback, live overlay, WAL replay and successor checkpoint/reopen all retain the payload from the statement-pinned index view. Storage tests reject unknown, duplicate and key-overlapping included columns, pin the physical delete/insert write-amplification pair, fold that pair for logical constraints, publish only logical key prefixes for read dependencies, qualify covering unique indexes through base/live/recovery views, reject encoded externalized payload references, and cover v4 row-page/v5 durable-codec admission and corruption. A tiny-page covering fixture matches resident logical lookups and bounded metadata counts across physical payloads. An oversized inline payload with a NULL unique key contributes no posting during Shadow publication and permits replacement or deletion, while a non-NULL key still enforces the entry limit. The #1874 partial-index writer fixture reopens with its predicate and verifies the selected rows. Relational row-runtime tests reject malformed or wrongly typed payloads without silently fetching another generation's base row. Fixed-slot row-page v1 retains its typed refusal. Fixtures cover the supported v2/v3/v4 index layouts, and the manifest checksum binds each layout to its payload. Logical dumps round-trip `included_columns` while the format-1 golden fixture without the optional field remains importable. The source-bound `frontend_main_1873_covering_index_peg_baseline_v1.jsonl` transition layer records all 15 accepted `CREATE INDEX` Debug-AST changes; earlier frontend fixtures remain immutable. Replay: `cargo test --locked -p hawdb api::tests::covering_indexes -- --test-threads=1`, `cargo test --locked -p hawdb-storage --lib covering`, `cargo test --locked -p hawdb-storage row_page_manifest_ -- --test-threads=1`, `cargo test --locked -p hawdb-relational --lib covering_index_payload_corruption`, `cargo test --locked -p hawdb --lib api::tests::relational_checkpoint_layout_refusal -- --test-threads=1`, and `cargo test --locked -p hawdb --test logical_dump -- --test-threads=1` (the persistent fixtures are serialized to stay below the local 256-file-descriptor ceiling). No new CI lane, profile, isolation or timeout. |
| Row-page format v2: packed exact-length pages ([#1521](https://github.com/nowledge-co/hawdb/issues/1521), [#1460](https://github.com/nowledge-co/hawdb/issues/1460)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`relational::row_page::publication::tests::format_v2`). Pages are written back to back by exact length: descriptors hold the byte offset, the length and the page's own header digest, and the artifact length equals the packed pages. Read-side tampering is re-signed past the descriptor binding so the page checks fire: an offset into a page, an offset selecting another valid page, a length one byte short, a range past the generation allocation (rejected before page I/O), a descriptor digest flip and an on-disk page byte flip all fail as corrupt. The packer closes multi-row pages at the target and keeps a row wider than the target in a page of its own; a table replacement that rewinds the hidden row-ID allocator is rejected (#1601 review). A page with a consistently re-signed digest and descriptor but an out-of-order row directory is rejected by plain reads, by the cooperative checkpoint read and by the mutation planner. The v1 fixed-slot manifest returns typed `UnsupportedStorageFormat`. The v2 through v5 decoders verify their layout magic against the checksum, and unsupported header revisions in a recognized layout remain corruption. Existing publication, crash-trace, pinned-reader, scrub, compaction, demand, snapshot and facade tests keep the v2 packed geometry under current format v3, except where they formerly asserted slot sizes: those now assert exact lengths, byte-based occupancy and exact-length demand charges; full physical scrub recomputes both live page counts and the exact descriptor-length byte sum, rejecting checksum-consistent occupancy drift. The store layout tests pin the former 256-row cap through the test-only publication override. Follow-up fallout fixes: SQL row-read budgets no longer divide intermediate rows by the row cap; pages are bounded by rows read plus one, and the byte limit uses the hard maximum for every admitted page because consecutive single-row pages may all exceed the writer target. `relational_row_read_byte_budget_uses_the_hard_page_maximum` pins that derivation, while `storage_recovery::out_of_core_sql_scan_admits_consecutive_pages_wider_than_the_writer_target` checkpoints and reopens twenty wide one-row SQL pages, scans them under a one-row output cap and rejects the former target-sized false refusal. `content_store_row_pages::tests::initial_content_store_tables_are_qualified_through_canonical_row_pages` also qualifies; the production Content Store and overflow-compaction qualification fixtures keep their row artifact above the segment cache with larger inline payloads (production) and a 64 KiB cache (overflow compaction), since exact-length pages are no longer slot-inflated; the monotonic-append absence proof reads the one page that straddles a partition end (`metadata_only_monotonic_append_is_default_off_and_reduces_hydration_when_enabled` now runs on v2 geometry, and its fallback reads that page per point); the `relational_index_access` bench oracle reads the fixture's published page count with a separate full scan, and the `relational_monotonic_append` bench smoke hits the fast path again. Replay with `cargo test --locked -p hawdb-storage --lib format_v2`, `cargo test --locked -p hawdb-storage --lib row_page_manifest_requires_recreation`, `cargo test --locked -p hawdb-storage --lib physical_scrub_rejects_authenticated_occupancy_drift_and_old_file_growth`, `cargo test --locked -p hawdb --lib relational_row_read_byte_budget_uses_the_hard_page_maximum` and `cargo test --locked -p hawdb --lib out_of_core_sql_scan_admits_consecutive_pages_wider_than_the_writer_target`. No lane, fixture, feature matrix or deadline changes. |
| Parallel DiskANN construction ([#1472](https://github.com/nowledge-co/hawdb/issues/1472)) | Existing vector-projection crate tests (`diskann::parallel_build_tests`). With several admitted workers, batched Vamana construction gives a link-for-link identical graph for 2, 3 and 8 threads, with and without LSG, and under a `max_build_threads` cap. One worker (no task, one admitted thread, an executor-thread limit of one, or a budget that fits only one worker) keeps the sequential construction: its link hash equals the pre-change sequential builder's on a fixed 600-node dataset, with and without LSG. It differs from the batched graph. Worker threads follow the admitted parallelism (one without a task), the cap, the executor-thread limit, and the per-thread traversal scratch that fits in `max_working_bytes`; a budget of exactly the sequential bound still builds and falls back to one sequential worker; several workers also need room for the batch buffers. Cancellation during parallel construction returns no graph. Batch sizes start at one insertion, double up to 1% of the nodes and cover every insertion. The existing recall test against exhaustive filtered ground truth still passes. Replay: `cargo test --locked -p hawdb-vector-projection diskann`. No new lane, profile or timeout. |
| Relationship type disjunctions in MATCH ([#1489](https://github.com/nowledge-co/hawdb/issues/1489)) | Root `//:hawdb_unit_general_tests` (`api::tests::relationship_type_disjunction`) and the cypher/plan-cypher crate tests (`parses_relationship_type_disjunctions`, `relationship_type_disjunctions_stay_generic_graph_matches`, `relationship_type_disjunctions_are_rejected_outside_match_reads`). On a graph with types `A`, `B` and `C`, one-hop `[:A|B]` and `[:A|:B]` equal the union of `[:A]` and `[:B]` outgoing, incoming, undirected and from every node; a bound relationship reports each match's own type; a later MATCH, an OPTIONAL MATCH and an optional `count(r)` keep the union. `[:A|B*1..3]`, `[:A|B*0..]` and `[:A|B*]` follow trails that mix types (which neither type alone reaches) and terminate on cycles. A name absent from the catalog matches nothing (`[:A|Missing]` equals `[:A]`; `[:Missing1|Missing2]` returns no rows, or only the zero-hop row with `*0..`). `EXPLAIN` prints `A|B`, fingerprints of different type sets differ, and alternating `[:A]`, `[:A|B]`, `[:A|C]` and parameterized variants through the plan cache return their own rows. CREATE, MERGE, SET and DELETE queries, shortest paths and relationship existence predicates with a disjunction fail with an error instead of using the first type. The Debug text of single-type patterns and plans is unchanged, so no parser corpus transition is recorded. Replay: `cargo test --locked -p hawdb --lib relationship_type_disjunction`, `cargo test --locked -p hawdb-cypher`, `cargo test --locked -p hawdb-plan-cypher`. No new lane, profile or timeout. |
| Relational overflow pruning per commit ([#1439](https://github.com/nowledge-co/hawdb/issues/1439)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`relational::tests::overflow_pruning`) and root `//:hawdb_unit_general_tests` (`relational_sql::tests::relational_bulk_load_with_overflow_values_keeps_constraints_and_payloads`). A thread-local `#[doc(hidden)]` counter of rows examined for overflow reachability bounds each insert commit by its own rows (40 commits of 50 always-overflowed rows), independently of table size; an update that keeps its value examines its two row images. Exactness covers content-shared segments, release and reuse within one transaction, values of rows an upsert did not store, whole-table column rewrites and checkpoint encode/decode, which rejects unreachable segments. Checked builds also compare every incremental result with the full reachability pass. The SQL case loads parent/child tables with shared overflow bodies across 20 commits, then checks primary-key, unique and foreign-key rejection, cascade delete, value replacement and checkpoint reopen. Replay: `cargo test --locked -p hawdb-storage --lib overflow_pruning` and `cargo test --locked -p hawdb --lib relational_bulk_load_with_overflow`. No new lane, profile or timeout. |
| Cypher ORDER BY NULL placement and aggregate-scoped keys ([#1407](https://github.com/nowledge-co/hawdb/issues/1407), [#1408](https://github.com/nowledge-co/hawdb/issues/1408)) | Root `//:hawdb_unit_general_tests` (`api::tests::cypher_order_by_nulls`), the executor crate owner (`blocking::sort::tests::sort_and_top_n_place_null_last_ascending_and_first_descending`), the plan-cypher owner (`logical::pipeline::tests::aggregating_projections_reject_order_keys_outside_their_groups`) and the expression crate (`tests::sort_direction_places_null_like_open_cypher`). NULL sorts last ascending and first descending for property, projected-column, expression (#1403) and aggregate-output keys, NULL in the first or second of several keys, ORDER BY … LIMIT/SKIP on the asserted `TopNExec` path, `WITH … ORDER BY … LIMIT`, and a range-index-served order (asserted sort elision; its range predicate rejects NULL) next to sorted queries over the same indexed property. A 16-KiB `blocking_operator_bytes` database asserts spilled `SortExec` runs for encoded property keys and re-evaluated expression keys and a spilled `TopNExec` heap against an independent oracle; the executor unit test covers sort/top-k, resident/spilled and column/expression keys in both directions. SQL keeps its PostgreSQL defaults and explicit `NULLS FIRST`/`NULLS LAST`, with and without LIMIT. After an aggregating RETURN or WITH, property, id, column and expression keys over unprojected values fail with a semantic error instead of becoming hidden grouping keys; projected names, aggregates and keys equal to a projected grouping expression (`ORDER BY n.lastName` for `n.lastName AS last`) still order the unsplit groups. Replay: `cargo test --locked -p hawdb --lib cypher_order_by_nulls`. No new lane, profile or timeout. |
| Relationship-seeded node scans for single-hop expands ([#1548](https://github.com/nowledge-co/hawdb/issues/1548)) | Root `//:hawdb_unit_general_tests` (`api::tests::relationship_property_seeds`). A mandatory single-hop expand over a plain source label scan with relationship property equalities plans `RelationshipSeededNodeScan` when fewer relationships are estimated to match than the label has nodes. Results are compared, row for row and in order, with the same expand after `WITH` binds the source (asserted to keep `SeqNodeScan`). The inline cases cover outgoing, incoming and undirected, one or two properties, a shared property, a missing value, decoy labels and types, and LIMIT. Mem's parameterized `WHERE r.table = $t AND r.offset = $o` runs over six parameter sets on one handle (cached-plan rebinding). Uncommitted creates, deletes and updates are visible inside the writing transaction, and a snapshot pinned before them keeps its view. Further cases cover an undirected self-loop, a label union (scan kept), and tight query/batch budgets (equal results, or both refuse on the per-row ceiling). The scan records a node scan-pruning report (60 label nodes, two seeds), and a bound source records none. Out-of-core seeding has its own row (`relationship_property_seeds::out_of_core`). Replay: `cargo test --locked -p hawdb --lib relationship_property_seeds`. No new lane, profile or timeout. |
| Relational scans over many uncheckpointed rows ([#1480](https://github.com/nowledge-co/hawdb/issues/1480)) | Root `//:hawdb_unit_general_tests` (`api::tests::relational_overlay_scans`). After a checkpoint, 20,000 rows are inserted in five uncheckpointed commits, above the former fixed 16,384-entry overlay limit. In materialized and out-of-core residency, `COUNT(*)`, `SUM`, `ORDER BY ... LIMIT` (both directions) and a filtered scan return exact results. Overlay replacements (5,000 updated rows) and deletions (1,000 rows) merge exactly, a transaction scans the same view, and the checkpointed result is equal. With `max_read_result_rows = 100` the full scan still stops at its row bound, and a point read succeeds. Replay: `cargo test --locked -p hawdb --lib relational_overlay_scans`. No new lane, profile or timeout. |
| Relational intermediate-row ceiling separate from result rows ([#1679](https://github.com/nowledge-co/hawdb/issues/1679)) | Root `//:hawdb_unit_general_tests` (`api::tests::relational_intermediate_row_limit`, `api::dependency_read::tests::prepared_read_statement_rows_lower_both_row_ceilings`), `//crates/relational:hawdb_relational_tests` (`query::tests::aggregate_memory`) and the FFI crate tests (`open_options_tests`). Regression guard: with only `max_read_result_rows = 100`, `SELECT COUNT(*), SUM(OCTET_LENGTH(content))` over 3,000 rows (2,000 checkpointed, 1,000 in the overlay) is still refused at the inherited intermediate bound, in materialized and out-of-core/demand-paged modes, also from a session with no result ceiling. With `max_read_intermediate_rows = 10_000` the aggregate returns exact values through the database, a session limited to one row and a transaction, while streaming and ordered `SELECT id` over the table are refused at 100 rows and `LIMIT 100` succeeds. An intermediate ceiling of 500 refuses the aggregate without a result ceiling; `Some(0)` removes only the intermediate ceiling. Unset limits derive identical `RelationalQueryLimits` to the former coupled values for every result/request combination; explicit values drive candidate, index, hydration, overlay and row-page budgets, and request rows lower only output. `PreparedRead` keeps the minimum of each ceiling and `statement_rows`. Constant memory: in the relational crate, the query-memory-ledger peak for the columnar and row-at-a-time `COUNT/SUM` aggregates is the same at 10,000 and 200,000 rows (asserted within 1 KiB), with exact results and a refusal one row below the table size. Replay: `cargo test --locked -p hawdb --lib relational_intermediate_row_limit`, `cargo test --locked -p hawdb-relational --lib aggregate_memory`. No new lane, profile or timeout. |
| Checkpoint producer inode sharing ([#1385](https://github.com/nowledge-co/hawdb/issues/1385)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner: `immutable_object::work_tests`, `power_loss::tests::sealed_publication_syncs_unsynced_source_without_staging_payload_writes`, `store::immutable_root::tests::object_reclamation::checkpoint_producer_artifacts_share_immutable_object_inodes`, and `store::immutable_root::tests::graph_store_prepares_root_and_private_successor_wal` cover normal/initial publication, public-copy isolation, native inode sharing, COW detachment under an owned project domain, competing-stage cleanup, classified link fallback, per-block cold validation and cancellation/retry. Existing Cargo facade recorder owner: `api::tests::power_loss::object_reclamation::shared_checkpoint_publication_cuts_preserve_atomicity_and_child` exercises staging (non-Unix) or direct producer (Unix) link, object link and branch-head cuts plus acknowledgement, mixed-transaction atomicity, child isolation and reopen under default/all/reversed/isolated persistence plans. Recorder facade evidence requires `--all-features`; ordinary Bazel facade discovery does not execute it. No new lane, timeout or feature. Manual footprint probe and evidence: `examples/checkpoint_inode_sharing.rs`, `docs/benchmarks/checkpoint_inode_sharing_2026_11_23/README.md`. |
| Checkpoint publication work units ([#1527](https://github.com/nowledge-co/hawdb/issues/1527)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`immutable_object::work_tests`). With a checkpoint work context, `publish_file_with_work` takes exactly one work unit and one I/O wave per streamed 64 KiB block for the hashed staging copy (5 for a 3-block-plus payload; the synced staging inode is installed without a read-back, see the same-process publication row), and reuse of an existing object validates it with one unit per block. The progress counter advances by the same count, and at most one unit is active. Cancelling at every unit and at every I/O wave leaves no staged file and no installed object, keeps the source bytes, and a retry publishes. The closure digest takes one unit and wave per block, equals the uncontrolled digest, and cancels at each unit. Replay: `cargo test --locked -p hawdb-storage --lib immutable_object::work_tests`. No new lane, profile or timeout. |
| Batched checkpoint unit admission ([#1616](https://github.com/nowledge-co/hawdb/issues/1616)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`background::checkpoint::batch_tests`), `//crates/qos:hawdb_qos_tests` (`batch_tests`) and root `//:hawdb_unit_checkpoint_lifecycle_tests` (`api::automatic_checkpoint::tests::qos_units`: the real owner prepares under a one-operation budget, every started unit ends, and admissions are fewer than units). Checkpoint builder units share one one-operation `LocalQosBatchPermit` per at most `CHECKPOINT_UNITS_PER_ADMISSION` (64) units. Storage cases: 1,000 units give exactly 16 admissions and 16 clock reads, and unit, finished, abandoned and progress counts add up, including `classify` and dropped units. Cancelling after every unit 1..131 (inside and across batches) starts no further unit and leaves no charge; cancellation from another thread is seen by the next unit. A dropped unit releases its batch at once with a failed outcome. A competitor takes the only operation between units and the next unit is deferred, while a running unit keeps it. Nested units join the running batch. An expired deadline is refused at admission, and one that passes mid-batch is observed after the batch's remaining units. `next_input` still takes one I/O wave per item, and two contexts sharing a one-operation budget alternate by reclaiming each other's idle batch. QoS cases: an idle batch is excluded from `state()`/snapshots and reclaimed only when its charge would refuse an admission, with one completion event; a reclaimed batch is not refunded twice; replacing the sink reclaims idle batches; a thread racing `resume`/`idle` against `try_start` never exceeds a one-operation budget. Existing per-unit cancellation sweeps and probes (`CheckpointWorkProbe`, `CancelAt`, `CancelPlanning`, `DenyNextUnit`, `CancelCheckpointAtFile`, `StopPreparedSource`) count units through `QosTelemetrySink::record_qos_unit`; their cut points and exact counts are unchanged. Replay: `cargo test --locked -p hawdb-storage --lib background::checkpoint`, `cargo test --locked -p hawdb-qos --lib batch_tests`, `cargo test --locked -p hawdb --lib qos_units`. No new lane, profile or timeout. Spec: [pressure-driven checkpoint](specs/PRESSURE_DRIVEN_CHECKPOINT_SPEC.md#batched-local-admission-of-builder-units). |
| Checkpoint context bookkeeping per unit ([#1651](https://github.com/nowledge-co/hawdb/issues/1651)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`canonical::checkpoint_writer::state::rebind_tests`, `background::checkpoint::batch_tests`) and `//crates/core:hawdb_core_tests` (`cancellation::tests::reason_fast_path_and_ancestor_walk_select_the_same_first_cause`). A canonical writer encodes 300 nodes under one shared `CheckpointWorkContext` handle and again under a distinct handle per record (the former per-record clone). Started, completed and progress units, batch stats (units, finished, abandoned, admissions, refusals, clock reads) and records are identical. Cancelling after units 1, 2, 7, 63, 64, 65, 129 and 500 stops at the same unit in both modes, and no unit starts after the cut. The test-only `REBINDS` counter shows the shared handle replaces no builder context while a fresh handle per record replaces at least four per record. Batch cases: clones charge one batch and progress counter, and builders copy on write. `rebind` replaces only another context or a `classify` scope. Units without a scheduler count progress exactly and observe cancellation at every unit, and a unit with no progress counter holds nothing. The core case checks that a root token answers from its own state and that linked and child tokens keep their depth-first reason order. Replay: `cargo test --locked -p hawdb-storage --lib -- rebind_tests batch_tests`, `cargo test --locked -p hawdb-core --lib reason_fast_path`. No new lane, profile or timeout. Spec: [pressure-driven checkpoint](specs/PRESSURE_DRIVEN_CHECKPOINT_SPEC.md#per-unit-context-bookkeeping). |
| Same-process published-object re-hash skip ([#1521](https://github.com/nowledge-co/hawdb/issues/1521), [#1440](https://github.com/nowledge-co/hawdb/issues/1440)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`immutable_object::published_tests`, `file_descriptors::tests::published_object_mount_and_cold_handle_skip_rehash_until_forgotten`) and root `//:hawdb_unit_general_tests` (`api::tests::published_object_verification`). A streamed `publish_file` records its synced, hashed staging inode (native identity, length, mtime) after the namespace barrier; the branch-selector dependency check (`verify_stored_trusting_publication`), branch mount and cold immutable-handle validation then skip the identity re-hash and charge no validation bytes for that exact unmodified inode. Buffered publication, reuse of an existing object, reclamation, recovery `verify_and_sync`, and `verify_stored` as used by doctor WAL repair and derived-artifact health (`diagnostic_verification_ignores_publication_records`) never consult the record. A forgotten record (as in a new process), a replaced inode or a later mtime re-hash and reject a flipped byte. End to end, a same-process reopen returns identical graph and SQL results with skips recorded; after forgetting every record, nothing is skipped and scrub passes. Every non-empty skipped object of the fixture (checkpoint image, manifests, descriptor roots and pages, canonical segments, adjacency, row pages, property projection and spill artifacts; at least 10 required), damaged in place with its mtime preserved, is either refused by a format checksum on open/read or reported by `scrub_storage`, and reads that succeed return the clean results; a cold open refuses the same damage at branch admission. Replay: `cargo test --locked -p hawdb-storage --lib published` and `cargo test --locked -p hawdb --lib published_object_verification`. No new lane, profile, fixture amplification or timeout. |
| Mount verification reused by the next cold handle open ([#1440](https://github.com/nowledge-co/hawdb/issues/1440)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`file_descriptors::tests::mount_verification_is_reused_once_by_the_next_cold_open`, `file_descriptors::tests::a_write_racing_the_mount_hash_leaves_no_reusable_record`, `file_descriptors::tests::mount_verification_records_are_bounded_per_project`, `file_descriptors::tests::mount_verification_record_payload_is_bounded`) and root `//:hawdb_unit_general_tests` (`api::tests::published_object_verification::new_process_open_hashes_each_mounted_object_once`). An object found on disk (no publication record) is hashed in full by every mount; the next cold handle open of it charges no validation and hashes nothing (`FileDescriptorMetrics::identity_verified_bytes` unchanged, `mount_verification_reuses` + 1) and reads the exact bytes. The record is one-shot: after eviction a cold open hashes again and refuses an mtime-preserving flipped byte. A refused remount discards an earlier unconsumed record, so the following cold open still hashes and refuses. A later mtime or a replaced inode with equal bytes is hashed in full. The mount stamps the descriptor before its first payload read and records only a stamp unchanged after the hash, so a modification-time change that lands while the mount is hashing leaves no record and the next cold open hashes in full. Unconsumed records are capped per project: mounting one more object than the cap without opening any evicts exactly the oldest record (`mount_verification_evictions` = 1), whose cold open then hashes in full while the newest record is still reused, and remounting an object that still has a record replaces it without evicting another. End to end, a new-process open (every publication record forgotten) returns identical graph and SQL results, `identity_verified_bytes` equals the total size of the distinct artifacts named in the active sealed root's checkpoint bindings. The expectation excludes retained producers from older generations. At least one mount verification is reused, and mtime-preserving damage to the largest mounted object is refused with `StorageIntegrity` at branch admission. `relational_index_view::tests::mounted_context_tests::mounted_base_validation_accounts_once_and_warm_reads_keep_complete_results` now pins that the first cold read after a mount charges only root and leaf, while a cold read after eviction still charges whole-object validation plus root and leaf exactly once; that fixture's damage helper advances the mtime explicitly so coarse timestamp clocks stay deterministic. Replay: `cargo test --locked -p hawdb-storage --lib mount_verification_is_reused`, `cargo test --locked -p hawdb-storage --lib a_write_racing_the_mount_hash`, `cargo test --locked -p hawdb-storage --lib mounted_context_tests` and `cargo test --locked -p hawdb --lib published_object_verification`. No new lane, profile, fixture amplification or timeout. |
| Reads beside immutable-object retirement ([#1959](https://github.com/nowledge-co/hawdb/issues/1959)) | `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner: `immutable_files::retirement_tests` pauses one retirement inside its critical section (`RetirementPause`, `test-support` only): warm reads finish, cold reads wait, stop on cancellation/deadline, or report damage; leases, sweeps, name reuse, aliases and an exhaustive step model. Root unit owner: `api::tests::immutable_retirement_reads` (row pages, out-of-core graph, damage) and `api::search_projection_consumer::tests::stationary::search_artifact_reads_survive_a_paused_immutable_retirement`. Each root case takes a few seconds; the pause is bounded at 60 s. Replay: `cargo test --locked -p hawdb-storage --lib immutable_files::retirement`; `cargo test --locked -p hawdb --all-features --lib retirement`. The root cases need `test-support` and run in the required `//:hawdb_unit_test_support_tests` lane (#1965). |
| Canonical segment corruption after checkpoint sharing | Root `//:hawdb_unit_recovery_tests` and `//:hawdb_unit_analytics_core_general_tests`. Fixture corruption flips a single payload byte in place while preserving the mounted inode, length and mtime. The segment digest detects the damage, and the query tests require the mismatch counter, handle poisoning, and invalidation of previously pinned snapshots. Graph algorithm tests first read all nodes successfully, then require a relationship digest failure with no result, unchanged commit epoch and unchanged publication frontier. Replay: `cargo test --locked -p hawdb --lib -- out_of_core_segment_is_corrupted user_invalidates_old_snapshots_when_checkpoint_or_projection_reads_corrupt_canonical_data projected_graph_relationship_corruption_fails_without_partial_results`. Existing lanes and timeouts apply. |
| Resident index rebuild on reopen ([#1440](https://github.com/nowledge-co/hawdb/issues/1440)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates lane. A checkpoint round trip verifies pointer identity between resident text primary keys and both unique and multi-page nonunique postings. Replay with `cargo test --locked -p hawdb-storage --lib reopened_secondary_postings`. |
| Relational checkpoint read-ahead on open ([#1440](https://github.com/nowledge-co/hawdb/issues/1440)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`relational::codec::read_ahead_tests`). The ordinary relational checkpoint decode and format-validation input reads and hashes the payload in 64 KiB blocks. Fields of mixed sizes, including fields straddling blocks and one larger than a block, reproduce a 3-block payload; the first one-byte field reads exactly one block and read-ahead never runs more than one block ahead. A request past the payload end fails before any read-ahead, with the unchanged message, logical position, underlying offset and an untouched destination. A flipped byte in the last block fails at `finish` with the unchanged checksum message, and `verify_remaining` hashes the unread tail. Replay: `cargo test --locked -p hawdb-storage --lib relational::codec::read_ahead_tests`. No new lane, profile or timeout. |
| Out-of-core relationship property writes ([#1584](https://github.com/nowledge-co/hawdb/issues/1584)) | Root `//:hawdb_unit_general_tests` (`api::tests::out_of_core_relationship_set`). After a checkpoint, an out-of-core store copies a canonical relationship into the delta when a property is written; the copy must enter the delta adjacency and relationship property index because canonical reads skip delta-held relationships. A `SET` on one of two canonical relationships of a node is followed by unlabeled and typed outgoing expands, an incoming expand, a typed relationship scan and an expand on an untouched property of the rewritten relationship, all returning both relationships, inside the uncommitted transaction and after commit, and the property index consistency report is clean. A materialized store runs the same flow as a control. Replay: `cargo test --locked -p hawdb --lib out_of_core_relationship_set`. No new lane, profile or timeout. |
| Relationship mutations with unlabeled endpoints ([#1552](https://github.com/nowledge-co/hawdb/issues/1552)) | Root `//:hawdb_unit_general_tests` (`api::tests::unlabeled_endpoint_mutations`). Relationship `DELETE`, `SET`, `DETACH DELETE` of relationship targets and retarget `MERGE` (to and from the matched target) with the source, the target or both left unlabeled change what the same pattern reads, in autocommit and in an explicit transaction. A label the catalog does not know, a node filter or a relationship property that matches nothing still writes nothing. Relationships created earlier in the same transaction are updated and deleted through unlabeled patterns. With `max_affected_rows = 2` over eight nodes, an unconstrained source does not collect every node, so a one-relationship `SET` and `DELETE` succeed. Replay: `cargo test --locked -p hawdb --lib unlabeled_endpoint_mutations`. No new lane, profile or timeout. |
| Rematching nodes bound by read-side UNWIND ([#1486](https://github.com/nowledge-co/hawdb/issues/1486)) | Root `//:hawdb_unit_general_tests` (`api::tests::unwind_node_match`) and existing `//crates/plan-cypher:hawdb_plan_cypher_tests` / GitHub Actions crates owner (`logical::pipeline::tests::unwound_variables_import_as_nodes_in_later_matches`). LDBC SNB IC6- and IC9-shaped queries that `collect` friends, `UNWIND` the list and `MATCH` from the unwound variable with relationship and label constraints return the same rows as the query without `collect`/`UNWIND`, also after `WITH DISTINCT`, across two `UNWIND` levels and with `collect(DISTINCT ...)`. A NULL element matches nothing (OPTIONAL MATCH yields its NULL row), an empty list yields no rows, and integer, string (parameter), map and relationship elements fail with `MATCH variable 'f' must be bound to a node`. The planner imports the unwound variable as a node column; `WITH 1 AS f` and unwound relationship variables keep the existing refusal. Replay: `cargo test --locked -p hawdb --lib unwind_node_match`. No new lane, profile or timeout. |
| Logical rewrites below read-side UNWIND ([#1606](https://github.com/nowledge-co/hawdb/issues/1606)) | Root `//:hawdb_unit_general_tests` (`api::tests::unwind_node_match::unwound_collect_keeps_the_start_index_seek`) and `//crates/optimizer-graph:hawdb_optimizer_graph_tests` (`graph::logical_rewrite::tests::rewrites_run_below_unwind_rows`). `WITH collect(..) AS xs UNWIND xs AS x` (LDBC SNB IC9) still pushes the start filter below the expansion, so the start person is an `IndexNodeSeek`, and the rows equal the same query without the list. |
| Consuming an unread UNWIND source column ([#1606](https://github.com/nowledge-co/hawdb/issues/1606)) | Root `//:hawdb_unit_general_tests` (`api::tests::unwind_node_match::unwind_consumes_a_list_column_only_when_nothing_reads_it`), `//crates/optimizer-graph:hawdb_optimizer_graph_tests` (`graph::match_reads::tests::unwind_consumes_only_an_unread_source_column`) and `//crates/executor:hawdb_executor_unit_tests` (`transform::tests::consuming_row_unwind_moves_the_source_column_out_of_the_rows`). After `WITH collect(..) AS xs UNWIND xs AS x`, a column that no later operator reads and no `DISTINCT` compares is taken out of each row (`consumes_source=true`) instead of being copied into every output row; reads of the column, imports and `DISTINCT` keep it, and the rows equal the query without the list. |
| Single-walk row sizes and moved rows between operators ([#1615](https://github.com/nowledge-co/hawdb/issues/1615)) | Existing `//crates/executor:hawdb_executor_unit_tests` (`binding::tests::single_walk_sizes_equal_separate_walks_across_value_kinds`, `batch::tests::byte_bounded_batch_tests::single_walk_emission_matches_separate_memory_and_payload_walks`, `transform::tests::projection_moves_unchanged_columns_and_copies_everything_else`, `batch::tests::graph_match::moved_projection_and_match_rows_preserve_results_and_settle_the_ledger`). One walk yields each row's ledger charge and observer payload bytes; across every value kind, nested lists and maps, empty containers, nodes, relationships and paths it equals `binding_memory_bytes`/`binding_payload_bytes`, and the operator-boundary emitter charges, splits and reports exactly as the separate walks did and settles its ledger. A projection moves an unchanged non-inline column out of its consumed input row (a column projected twice moves once and is copied once; nested and computed values are copied), MATCH moves each consumed input row and its NULL-extended OPTIONAL row; results equal the copying paths and the ledger returns to zero at one- and many-row batches. Replay: `cargo test --locked -p hawdb-executor -- single_walk moved_projection projection_moves_unchanged`. No new lane, profile or timeout. |
| Group keys and `WITH DISTINCT` by entity identity ([#1615](https://github.com/nowledge-co/hawdb/issues/1615)) | Existing `//crates/executor:hawdb_executor_unit_tests`, `//crates/plan-cypher:hawdb_plan_cypher_tests` and root `//:hawdb_unit_general_tests`. `batch::tests::graph_match::identity_group_keys` runs 26 queries on ten random graphs (equal properties on different nodes, missing properties, a property name sorting before `_id`, self-loops, parallel edges) in memory and with forced spills, and compares the identity grouping with the map-keyed grouping and map-column planning it replaced (`with_legacy_map_keys`, `hawdb_plan_cypher::with_legacy_graph_group_keys`): node, relationship and NULL (OPTIONAL MATCH) keys, entities mixed with scalars, `WITH DISTINCT` over entities and over groupings, RETURN maps, later MATCH, UNWIND, WHERE, ORDER BY/LIMIT and pattern comprehensions over the carried variable; rows must match as multisets, or in order when the query orders totally (a spilled unordered `LIMIT` compares its size). It also requires every slotted shape to plan `graph_keys` slots and forced spills to reach node, relationship, NULL, partial, buffered and DISTINCT groupings. `blocking::aggregate::identity_tests` checks that a slot output shares the input record, COUNT state does not grow with rows sharing one record, the observed peak is an exact admission boundary with a zero ledger, rows of one entity with divergent records (a write between rows) form one group with the first record where map keys split them, and the spill key codec round-trips records and refuses misplaced slots. `ledger_accounting` adds slotted grouping, slotted DISTINCT and map-output grouping to its peak/one-byte-below/zero-settle and cancellation queries. `api::tests::identity_group_keys` compares slotted plans with map-column plans through the embedded API on resident and out-of-core stores, checks that carried records hold every property later clauses read without a re-import, and that no write can feed a grouping in the same statement. The migration corpus records the seven plans that now carry slots. Replay: `cargo test --locked -p hawdb-executor --lib -- identity_group_keys identity_tests ledger_accounting`, `cargo test --locked -p hawdb --lib -- api::tests::identity_group_keys`. No new lane, profile or timeout. |
| Pattern-expression arguments and seeds by entity identity ([#1615](https://github.com/nowledge-co/hawdb/issues/1615)) | Existing `//crates/executor:hawdb_executor_unit_tests`, `//crates/plan-cypher:hawdb_plan_cypher_tests` and root `//:hawdb_unit_general_tests` (the ACL case also under `--features acl`). `batch::tests::graph_match::pattern_identity_imports` runs 18 queries on eight random graphs in memory and with forced spills and compares plans that pass import-only arguments and seeds by identity with plans that copy every value (`hawdb_plan_cypher::with_legacy_pattern_value_imports`): node and relationship arguments from graph slots, `collect()`ed lists, `WITH`/`UNWIND` map columns and OPTIONAL MATCH NULLs; seeds from slots, bound relationship endpoints, list elements, map columns, an enclosing pattern's match, and seeds that are relationships, NULL or scalars (#1607/#1610 shapes). Rows must match (as multisets unless totally ordered), both ledgers settle to zero and the identity peak never exceeds the copying peak; a row refused by the forced-spill payload limit must be refused alike. It also requires slot seeds to skip the `node_owned` existence read that value seeds keep, and wrong-kind, non-entity, missing-node, missing graph variable and missing argument column errors to be identical. `logical::pattern_expression_tests::import_only_columns_reach_the_match_by_identity` pins which columns plan as identities (row-column CASE reads keep their value). `api::tests::pattern_identity_imports` repeats the comparison through the embedded API with the optimizer on resident and out-of-core stores, compares import errors, pins that nodes written by CREATE/MERGE in the same statement cannot reach a pattern seed or import (`nodes_written_in_the_same_statement_behave_as_value_imports`: refused, with the same error as value imports), and (`acl`) checks that hidden nodes passed as list elements, map columns or seeds match nothing under a visibility scope, equal to copied values. Replay: `cargo test --locked -p hawdb-executor --lib -- pattern_identity_imports`, `cargo test --locked -p hawdb-plan-cypher --lib -- import_only_columns`, `cargo test --locked -p hawdb --lib --features acl -- pattern_identity_imports`. No new lane, profile or timeout. |
| Resident relationship property pruning probes ([#1546](https://github.com/nowledge-co/hawdb/issues/1546)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`store::graph_read::resident_pruning::tests`). A `#[cfg(test)]` thread-local count of visited relationship-property index entries bounds Mem's occurrence lookup (`table = 7 AND offset = 42` with a shared table posting) at two probed keys with a one-relationship cap. A shared posting above the cap is rejected after one key, a range reads only its property's 300 keys, and `IsNotNull` reads its three keys, beside look-alike property names and a second relationship type. Pruned results equal plain adjacency for AND, Eq, In with duplicate and missing values, NotEq and Range. The existing filter-family case keeps rows, reports and stop. Replay: `cargo test --locked -p hawdb-storage --lib resident_pruning`. No new lane, profile or timeout. |
| Per-query vector navigation beam and candidate window ([#1470](https://github.com/nowledge-co/hawdb/issues/1470)) | Existing `//crates/search` unit tests (`out_of_core::tests::vector_segments::graph_navigation_beam_and_candidate_window_are_per_query`, `resident_diskann::tests::resident_graph_navigation_beam_is_per_query`). `VectorSearchExecutionOptions::with_navigation_beam` and `with_candidate_window` set the DiskANN beam and candidate window per query. Passing the defaults explicitly (beam 256, window 128) gives the same hits and graph payload bytes as not passing them. A narrow beam reads less of the graph and still returns the limit. A beam below the candidate count is raised to it, and the window sets the generated candidates but never goes below the limit or rank window. Out of core, a window covering the corpus matches brute force when the reader admits it, and a window above `max_vector_candidates` is refused with a message naming that option. Replay: `cargo test --locked -p hawdb-search --all-features navigation_beam`. No new lane, profile or timeout. |
| Numeric functions, `reduce()` and `startNode()`/`endNode()` ([#1487](https://github.com/nowledge-co/hawdb/issues/1487)) | Root `//:hawdb_unit_general_tests` (`api::tests::scalar_math_reduce_endpoints`) and the core, cypher, plan-cypher and executor crate tests (`numeric_function::tests`, `tests::math_reduce_endpoints`, `logical::math_reduce_endpoint_tests`, `expression::value::borrowed::math_reduce_tests`). `abs`, `ceil`, `floor`, `round`, `sign` and `sqrt` parse in RETURN, WHERE, ORDER BY and nested scalars; every function maps NULL to NULL, `abs` keeps INTEGER, `sign` returns INTEGER and the others return FLOAT, `round` rounds ties toward positive infinity (`round(-1.5) = -1.0`, Neo4j's one-argument form), and non-numeric arguments or a wrong argument count fail. Conversion functions accept arithmetic arguments (`toFloat(a - b)`), which the LDBC IC7 latency expression needs; single-operand arguments keep their AST. `reduce(acc = init, x IN list \| expr)` folds left to right over literals, properties, `collect()`, `nodes(p)` and `relationships(p)`, nests and appears inside comprehensions and WHERE; a NULL list is NULL, a non-list fails, the initial value reads the enclosing row, and names that shadow a visible variable or each other are rejected. Accumulators stay charged to the working-memory account (an oversized fold fails and releases its charge) and each element is a list work unit. `startNode(r)`/`endNode(r)` return the stored source/target node value for outgoing, incoming and undirected matches (including anonymous endpoints), are NULL after an unmatched OPTIONAL MATCH, and fail for a node or a projected relationship value. Planning resolves them to the two node variables of the one-hop step that binds `r`, which GraphMatchExec reads whole; in cyclic GraphMatchExec patterns where another variable (`a`) binds the same node but reads only `name`, the endpoint is still the complete node, outgoing, incoming and undirected. IC7- and IC14-shaped fragments run on a small graph. No frozen parser baseline or corpus case changes outcome, so no transition table is recorded. Replay: `cargo test --locked -p hawdb --lib scalar_math_reduce_endpoints`, `cargo test --locked -p hawdb-cypher`, `cargo test --locked -p hawdb-plan-cypher`, `cargo test --locked -p hawdb-executor math_reduce`. No new lane, profile or timeout. |
| Kùzu `label(x)` and openCypher `labels(n)` ([#1678](https://github.com/nowledge-co/hawdb/issues/1678)) | Root `//:hawdb_unit_general_tests` (`api::tests::entity_label_functions`, `api::tests::graph_match_reads::label_filters_and_returns_read_no_full_records`) and the cypher, plan-cypher and executor crate tests (`tests::entity_labels`, `parser::frontend::tests::frozen_main_1678_label_transitions_preserve_complete_ir`, `logical::entity_label_tests`, `expression::value::borrowed::label_tests`). `label(n)` returns a node's single label and `label(r)` the relationship type (equal to `type(r)` over every row of an undirected match and as an `IN $types` filter); `labels(n)` lists node labels. Resident and checkpointed out-of-core stores cover RETURN, WITH (column and carried node), WHERE `IN $param`, `IN` literal lists, empty/NULL/unmatched lists, comparisons, `NOT ... IN`, ORDER BY in RETURN and WITH, aggregation keys, nested scalars, NULL from OPTIONAL MATCH, a mix with `b.id IN $ids`, plan-cache parameter rebinding and the verbatim Mem identity-view statements (`graph_nodes`, outgoing/incoming `neighbor_rows`, `graph_edges` with and without a Space). Executor units cover the zero-label NULL, the multi-label error, `labels(r)` errors and memory charging; the read-demand case proves a label filter reads no full node or relationship. With `--features acl`, `entity_label_functions::access_control` checks that hidden nodes never contribute a label to filters, aggregates, neighbor reads or OPTIONAL MATCH. The frozen parser corpora change for 18 already-accepted `label(r)` cases (reviewed in `migration_main_1678_label_peg_baseline_v1.jsonl`, each the exact `RelationshipType` to `Label` substitution) and the `owner-0090` plan golden; no case changes between rejection and acceptance. Replay: `cargo test --locked -p hawdb --lib entity_label_functions`, `cargo test -p hawdb --lib --features acl entity_label_functions`, `cargo test --locked -p hawdb-cypher`, `cargo test --locked -p hawdb-plan-cypher`, `cargo test --locked -p hawdb-executor label_tests`. No new lane, profile or timeout. |
| [Checkpoint summary recovery](test-index/relational-checkpoint-summaries.md) (#3081) | Storage unit tests compare reference counts with a full scan after refusal, retry, and the first ordinary edit after metered recovery. | Existing storage lane. Replay with `cargo test --locked -p hawdb-storage --lib -- resident_row_bytes overflow::checkpoint::tests`. |
| Relational resident row bytes per commit ([#1519](https://github.com/nowledge-co/hawdb/issues/1519)) | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner (`relational::tests::resident_row_bytes`, `store::relational_row_pages::tests::relational_row_bytes`). Each resident row map keeps the exact sum of its row-entry size estimates beside its row count, so durable commit admission and storage-pressure checkpoint sizing are O(tables). A `#[cfg(test)]` thread-local count of sized row entries bounds a single-row durable UPDATE commit at 1,000 and 8,000 resident rows (at most 576 entries, against at least 16,000 for the previous per-commit walk), with a positive control that a real walk is counted. Direct row-root recovery also checks duplicate and descending keys at entry and byte split boundaries, empty tables and oversized rows. Exactness against the full fold covers insert, replacement, primary-key change, upsert, delete, page splits and emptied pages, allocation-metered inserts and page copies, sparse hydration, both column-rewrite paths, COW clones and staged states, a rejected transaction, checkpoint encode/decode, row detachment, and durable WAL replay plus checkpoint-and-WAL reopen. Checked builds also compare the maintained total with the full fold on every read and on metered checkpoint decode. Replay: `cargo test --locked -p hawdb-storage --lib row_bytes`. No new lane, profile or timeout. |
| SQL composite index intervals and row-constructor cursors ([#1866](https://github.com/nowledge-co/hawdb/issues/1866)) | Root `//:hawdb_unit_general_tests` (`api::tests::relational_range`), SQL parser, optimizer-relational, relational unit and storage unit / existing GitHub Actions crates lanes. Compare indexed SQL with an unindexed database across open/closed, one-sided, NULL/contradictory bounds, duplicates, aliases, parameters, residuals, uniform ASC/DESC, OFFSET/LIMIT and first-column ranges. Row-constructor cases cover all six comparison operators, PostgreSQL left-to-right NULL behavior, explicit `ROW`, parameters, JOIN/HAVING/UPDATE/DELETE predicates, arity errors, and arbitrary-length ASC/DESC composite keyset seeks after DemandPaged reopen. Explicit and shorthand constructors share the exact expression-nesting limit. Mutation predicates retain linear representation and lazy left-to-right field evaluation: an earlier decisive pair suppresses a later division error, a tied pair exposes it, and NULL remains unknown; successful UPDATE/DELETE recovery reopens the durable predicate codec. Literal- and parameter-left fields preserve comparison direction through a first-field tie, with SELECT, UPDATE and DELETE agreeing across WAL replay. Cover nullable unique suffixes, checkpoint/live/pinned/private/recovery views in Shadow/DemandPaged/Authoritative modes. A 5,000-row prefix must deliver a late LIMIT 3 under a four-row index budget with three observed index rows and early Stop. Tiny-page and scalar/encoded-bound differentials cover trailing-key ties and extrema. Replay: `cargo test --locked -p hawdb-sql --lib row_constructor_comparisons`, `cargo test --locked -p hawdb-optimizer-relational --lib keyset`, `cargo test --locked -p hawdb --lib api::tests::relational_range`, storage filters `encoded_partial_bounds` / `relational_index_shadow_range_seek`, and the relational index-runtime suite. See [contract](specs/POSTGRES_RELATIONAL_CONTENT_STORE_SPEC.md). No persisted-format, lane or profile change. |
| SQL primary-key prefix intervals ([#1523](https://github.com/nowledge-co/hawdb/issues/1523)) | Root `//:hawdb_unit_general_tests` (`api::tests::relational_primary_key_range`), optimizer-relational unit (`relational::cost_tests`) and storage unit (`relational::primary_key_range`) / existing GitHub Actions crates lanes. Compare a `PRIMARY KEY (a, b, c)` table with the same randomized rows under a surrogate key (full-scan oracle) across one- and two-column equality prefixes, open/one-sided/two-sided/repeated/contradictory/NULL/extreme bounds, first-column bounds, residuals, aliases, ASC (sort-free) and DESC orders, OFFSET/LIMIT and COUNT, in memory, Materialized and OutOfCore/DemandPaged checkpoints, committed live overlay, reopen/recheckpoint and inside transactions with uncommitted inserts/updates/key moves/deletes plus rollback. The py-tpcc `getNewOrder` shape must plan `TableRangeScanExec` without a selection and visit one row (at most two inside a transaction), through `snapshot_rows` out of core; cached templates rebind NULL/empty intervals. Storage differentials cover middle-column successor bounds. Replay: `cargo test --locked -p hawdb --lib api::tests::relational_primary_key_range`, `cargo test --locked -p hawdb-storage --lib primary_key_range`, `cargo test --locked -p hawdb-optimizer-relational cost_tests`. See [contract](specs/POSTGRES_RELATIONAL_CONTENT_STORE_SPEC.md). No new grammar, persisted format, lane or profile. |
| Vector planning | Shared vector IR and bounded vector optimizer tests are owned by `hawdb-vector-planning`; the former `hawdb-plan-core` and `hawdb-optimizer-vector` tests remain available through `cargo test --locked -p hawdb-vector-planning` and `//crates/vector-planning:hawdb_vector_planning_tests`. The existing empty crate presubmit suite remains unchanged. |
| Executor, query and system-variable policy | Operator execution, result delivery, cancellation and budget/refusal behavior. System-variable policy unit tests are owned by `api::system_variables::policy::tests` in the root general unit lane, covering typed updates, invalid assignments and query hints. Small borrowed-projection units in the existing executor unit / GitHub Actions crates lane compare 1–8 simple columns with the general path, preserve duplicate-alias and computed/wide fallback, exact wide-row refusal and workspace refunds, and release preparation before a byte-boundary Stop without repeated evaluation. Replay: `cargo test --locked -p hawdb-executor --lib expression::projection::tests`. No new lane, feature, fixture deadline or profile. Text-seed result-owner unit cases cover prepaid window storage and the internal capacity-growth path, including simultaneous replacement admission, exact row limits, sticky refusal and parent-allowance retention. Allocation probes use the repository profile; compare measurements only within the same profile. |
| Complete lexical and grouped evidence | Existing Cypher/Plan-Cypher, executor, Search, readiness and root general lanes cover opt-in complete providers, exhaustion/skipped reports, candidate ceilings before canonical filtering, lazy capacity growth, scalar MAX and bounded per-group evidence. Root differentials cover mixed supported keys, signed zero, ID maxima, permutations, graph eligibility and retained reads across raw/resident/layered disk sources with replacement and deletion. Executor allocation probes cover ID admission, one owned copy of repeated wide scalar keys, retained callback ownership and cancellation/error precedence. Search regressions compare canonical field phrase-alias occurrences and full-corpus scores, including raw window/complete parity and actual allocation peaks. Sparse overlapping-layer regressions cover metadata predicates, external identities and exact live-corpus scores in window/complete modes. The `grouped_evidence` and `grouped_evidence_native` release benches manually qualify scalar and native lexical/graph paths; neither is a CI performance gate. See [measured results](benchmarks/GROUPED_RETRIEVAL_RESULTS.md). See [contract](specs/GROUPED_RETRIEVAL_SPEC.md). |
| Mixed numeric range projections | Existing storage unit (`//crates/storage:hawdb_storage_tests`) and root general (`//:hawdb_unit_general_tests`) CI owners. Scalar node, relationship and composite projection ranges preserve numeric predicates when Value ordering separates Int and Float. Reference envelopes cover clipped equality prefixes, strict/inclusive bounds, extreme values and NaN; homogeneous blocks must still prune. Persistent/API cases refresh bounded statistics and rebind after cold reopen to require native scalar/composite range plans, then cover delta type changes, pinned reads and reopen; the original reference and snapshot assertions remain intact. Replay filters: `mixed_numeric`, `composite_numeric_range_envelopes`. No lane, feature or profile change. |
| SQL numeric literals beside DOUBLE PRECISION ([#1516](https://github.com/nowledge-co/hawdb/issues/1516)) | A schema- and parameter-bound pass (`hawdb_expression::sql::NumericLiteralCoercion`, bound per execution by `hawdb_relational::literal_coercion` for SELECT/FROM-less SELECT and INSERT/UPDATE/DELETE) converts a constant built only from numeric literals (`12.5`, `-12.5`, parenthesized, `1e3`, folded `12.5 + 1.0`) to the nearest DOUBLE when an arithmetic, comparison, IN or COALESCE operand is DOUBLE PRECISION (column, DOUBLE parameter, CAST, SUM/MIN/MAX of DOUBLE), matching PostgreSQL's implicit numeric-to-float8 cast. Expression unit `sql::literal_coercion::tests` covers literal forms, nearest-double conversion, unchanged DECIMAL columns/parameters/casts and integer literals, and folding errors. Root general owner `relational_sql::numeric_literal_double` differentially compares each literal form with its `CAST(... AS DOUBLE PRECISION)` spelling in UPDATE SET (all five operators, both orders) and WHERE, DELETE WHERE, INSERT VALUES, SELECT list/WHERE/IN/COALESCE/aggregate/HAVING/JOIN with an indexed DOUBLE column and FROM-less SELECT; keeps DECIMAL columns, parameters and casts beside DOUBLE strict (#1429); and pins exact BIGINT assignment with fraction/out-of-range messages instead of the 38-digit limit. CASE, BETWEEN, GREATEST/LEAST, ABS and ON CONFLICT arithmetic are unsupported SQL and outside this family. Replay: `cargo test --locked -p hawdb-expression literal_coercion` and `cargo test --locked -p hawdb --lib -- numeric_literal_double update_arithmetic`. No new CI lane. |
| Storage descriptor bound traversal | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner. Forward and reverse inclusive-bound scans retain ordered delivery, tree-height/page/descriptor admission, early Stop and caller refusal. Reverse guards cover cross-leaf/group boundaries and binary upper-bound work on a verified warm page; skipped prefixes must not be visited. Replay: `cargo test --locked -p hawdb-storage --lib reverse_bound_scan` and `warm_page_views_reuse_integrity_proof`. No new profile or lane. |
| Composite ordered query and cache | Existing optimizer-graph / GitHub Actions crates and root general lanes cover exact two-direction keyset concatenation versus full canonical sorting, runtime capability, non-NULL typed unique suffix proofs, strict continuation, parameter numeric-shape changes, ordered prepared-plan invalidation versus unrelated point-plan reuse, ambiguous aliases, mixed directions, index availability across checkpoint, retained reads, moves/deletes/inserts, consumer error/retry and reopen. See [contract](specs/COMPOSITE_ORDERED_SEEK_SPEC.md). Plan-cache units verify used-binding type-proof ownership, unused-list omission and shape separation. Actual resident native plans and canonical checkpoint/delta/reopen plans are asserted separately; pre-checkpoint OutOfCore pages retain full semantic references without forcing a cost decision. Focused replay filters: `ordered_composite` and `parameter_type_proofs`. The opt-in `composite_ordered_seek` manual benchmark measures raw alternating samples, index work and admitted memory at shallow/deep continuations; it is not a CI performance gate or device-cold claim. Persistent preparation uses explicit Materialized mode before checkpoint/OutOfCore reopen. Fixture loading uses bounded transactions, followed by full uniqueness validation, index creation and an exact row-count preflight; complete setup cost is separate. See [source-bound read measurements](benchmarks/composite_ordered_seek_2026_10_23/README.md). No existing lane/profile changes. |
| Ordered composite projection and overlay | Existing storage unit / GitHub Actions crates owner. Immutable ordered pages compare with a complete two-direction reference, including global block ordinals, exclusive continuation, deep descriptor work, cold/full versus warm/logarithmic block decoding, verified-cache capacity refusal and admitted scratch refund after refusal/Stop. Store pages merge canonical base with moved/deleted/inserted delta keys across retained views, checkpoint and reopen; the low-level domain consists of complete non-NULL keys, with canonical-query coverage proved separately by planning. Explicit ordered checkpoints preserve cancellation without payload probes or work-unit charges. Replay filters: `composite_ordered_pages`, `ordered_composite`, `ordered_scratch_checkpoint`. No new CI lane or compilation profile. |
| Storage borrowed key intervals | Existing `//crates/storage:hawdb_storage_tests` / GitHub Actions crates ownership. Forward, reverse and alternating-end traversal matches a BTreeMap reference across immutable segment boundaries, empty/singleton/outside intervals and COW mutation with a retained snapshot. Replay: `cargo test --locked -p hawdb-storage --lib borrowed_key_interval`. No new feature/profile/lane or timed campaign. |
| Storage, integrity, cascades and artifact/bootstrap | WAL/checkpoint, encoded artifacts, indexes, corruption/refusal and startup ownership. Projection capture covers 65,537-node commits, oversized-preimage gaps, cold node/adjacency/relationship/spill capture under strict foreground descriptor pressure, nested resource/cancellation refusals versus physical corruption across canonical readers, and cancellation across grouped replay work. |
| Native projection keys and immutable reuse | Existing storage unit/native platform owners cover deleted native node candidates for built-in and custom labels, materialized/out-of-core residency, pinned feed end epochs, WAL failure/uncertain recovery, checkpoint and reopen (`cargo test --locked -p hawdb-storage --lib search_projection_capture`). The restart-safe change-log checkpoint case also retains the deleted native candidate together with its legacy document tombstone and verifies canonical absence after reopen (`cargo test --locked -p hawdb-storage --lib checkpoints_search_projection_changes_for_restart_safe_catch_up`). `captured_link` cases in `file_io::source_directory` cover native inode reuse after both labels move, occupied names, foreign project/source identities, component validation, Unix symlinks and platform descriptor refusal/retry. The recorder cases model lost unsynchronized links, before/after cuts, required target-directory barriers and retention after source unlink; they do not qualify complete Consumer selection. Replay with `cargo test --locked -p hawdb-storage --lib captured_link` and `cargo test --locked -p hawdb-storage --lib power_loss`. Windows replaces captured directory labels before opening descendant files; Unix retains replacement after file capture. A separate Windows link case attempts ancestor rename with an already-open file and verifies original-object linking and unlink custody after either success or native pre-effect refusal. All inode, foreign-name and recorder/barrier assertions remain. Windows strict Clippy also owns its native FileLinkInformation path. Registered Consumer installation uses these links only for sealed immutable producer output; arbitrary source installation retains independent copying. No lane, profile, source-format or durability-default change. |
| Search change log across schema commits ([#1745](https://github.com/nowledge-co/hawdb/issues/1745)) | Additive schema commits (label/type/table/property creation including `DEFAULT`, index and constraint creation, table/property states `WRITE_ONLY`/`BACKFILL`/`VALIDATING`/`PUBLIC`) must leave a continuous change log: after each one, incremental graph-delta catch-up must reach the graph epoch and equal a full `rebuild_search_projection`, and Cypher reads must be unchanged. Default backfill fills are captured as record changes; records created under a default receive it at write time. Retiring states (`DELETE_ONLY`, `GC`) keep the rebuild floor, and rebuild-then-catch-up converges. Continuity holds after reopen with and without a checkpoint in both residencies. The embedded incremental out-of-core path covers declaration, reopen, Mem's declare-then-import preparation flow and backfill. Storage closure cases pin the classification boundary for nested, direct-single and failed-append schema commits. | Existing root general unit owner (`src/api/tests/search_projection_schema_states.rs`, `src/embedded_store/tests/schema_change_log_gap_tests.rs`) and storage unit owner (`search_projection_capture::closure_tests`); no new target or lane. Replay: `cargo test --locked --lib search_projection_schema_states`, `cargo test --locked --lib schema_change_log_gap`, `cargo test --locked -p hawdb-storage --lib search_projection_capture`. Rules: [STORAGE.md](STORAGE.md). |
| Search | Unit behavior plus nine explicit feature profiles; public streamed-document and source-policy lifecycle fixtures have independent owners below. |
| Default resident DiskANN | Existing Search unit targets and the unchanged vector feature profiles own `resident_diskann` (`cargo test --locked -p hawdb-search --lib resident_diskann`). They compare default filtered graph candidates with explicit exhaustive scoring across replacement, deletion, NULL and reinsertion, preserve original graph identity, and cover zero/signed-cosine behavior, non-finite-source refusal, offset pagination, hybrid fusion versus exact scoring, validated delta atomicity, checkpoint/reopen, typed memory/work refusal, cancellation and retry, and retained runtime allocation ownership through cache destruction. Concurrent admission blocking must not retain the cache lock, and initialization wait obeys the query deadline. Checkpoint cases require HDANN002, actual native graph execution, unchanged retained-reader bytes/results, and explicit RaBitQ settings across reopen/replacement. Reopen must reuse a verified mapping, remain queryable below the construction envelope, and keep its original baseline across CRUD and clean checkpoint copying. Corruption cases retain quarantine evidence and reject stale-source fallback. Directory replacement, stale cleanup and memory/cancellation fixtures retain both explicit RaBitQ and default graph coverage. Native registered source/MVCC and persistent artifact qualification have separate owners below. No CI lane or profile change. |
| Default out-of-core DiskANN | Existing Search targets and feature-matrix lanes own `generation_writer::tests::diskann` (`cargo test --locked -p hawdb-search --all-features --lib generation_writer::tests::diskann`). Filtered default queries compare with explicit exhaustive scoring after insert/replacement/delete/NULL deltas, with and without LSG. Guards check inherited topology settings, unchanged base graph bytes/native inode, retained old-reader results, abandoned-candidate rollback, cancellation and typed graph memory refusal, empty and deletion-only layers, legacy zero-cosine semantics across mixed graph/compatible layers, and refusal to satisfy explicit compression with a raw graph. Readiness also covers an empty-vector first segment, complete graph/visibility identity, exact live vector counts after mixed text/vector retractions, deletion-only and NULL-only heads, empty vector domains, old pins, cold reopen, and reuse of validated retraction counts during refresh. Mixed graph/legacy-codec closures cannot qualify as a pure graph. Explicit RaBitQ parameters also survive default delta preparation. The ordinary reader-refresh identity case checks model/version/dimension drift against the persisted graph binding. These are standalone projection segment-reuse cases; schema-bound canonical source-feed publication and power-loss qualification remain separate. Existing RaBitQ fixtures select their backend explicitly. No feature matrix, profile or lane is removed. See [delivery contract](specs/FILTERED_DISKANN_SPEC.md). |
| Analytics and vector-projection | Streaming algorithms, projected artifact IO and vector representation behavior. `//crates/vector-projection:hawdb_vector_projection_tests` also owns the Filtered DiskANN kernel/artifact family (`cargo test --locked -p hawdb-vector-projection --all-features diskann`; omit `--all-features` for standalone file I/O): Vamana full-beam/exhaustive distance parity, small-beam filtered recall against exhaustive ground truth, navigation without rejected-vector scoring, optional LSG and duplicate radii, deterministic construction, typed work/memory refusal, work-bounded workspace on a virtual large graph, and cancellation. File cases cover parameter/link/distance round trips, byte-identical mapped successor copying and cancelled-copy source retention, bounded header inspection, source/epoch/generation drift, truncation/trailing bytes/checksums, semantically invalid records with a matching checksum, admission refusal/retry and release of all charges. Core `projection_distance` tests also cover raw queries against unaligned byte-backed vectors and cooperative failure. Small synthetic fixtures use the repository profile; this is kernel/artifact evidence, not default-engine or database CRUD/MVCC qualification. See [delivery contract](specs/FILTERED_DISKANN_SPEC.md). |
| Exact vector arithmetic and prepared queries | Existing Core, Search and vector-projection owners cover ordered-f64 scalar/AVX2/NEON bit parity, forced short/unaligned native loads, finite/zero/dimension checks, work/error precedence, query-norm reuse, native DiskANN providers and raw-score parity. Replay: `cargo test --locked -p hawdb-core vector::`; `cargo test --locked -p hawdb-search raw_vector_math_tests`; `cargo test --locked -p hawdb-vector-projection --all-features diskann`. Native tests differ from cross-target compilation. Prepared distance entry points retain direct scalar evaluation below 16 dimensions, including work/error precedence. Auto uses portable arithmetic below 16 dimensions and for AArch64 L2/norm; NEON/AVX2 implementations remain directly covered. The ignored Core `exact_distance_measurement` and Cargo-only `exact_vector_profile` example are manual global-release component/complete-Search measurements, excluded from CI/fuzz scheduling: `cargo test --locked --release -p hawdb-core exact_distance_measurement -- --ignored --nocapture --test-threads=1`; `cargo run --locked --release --example exact_vector_profile`. No per-target profile or timeout changes. See [native ARM experiment, including adverse file controls](benchmarks/exact_vector_simd_macos_2026_10_30/README.md). Ref [#1339](https://github.com/nowledge-co/hawdb/issues/1339). |
| WASM SIMD default and parity | Shared exact arithmetic selects `simd128` on `wasm32` without consumer target flags; vectors below 16 dimensions keep scalar. The same Core kernel suite runs manually through wasm-bindgen-test in Node.js, covering bitwise sums, unaligned/tail/extreme inputs and work/error precedence; existing native Core CI keeps AVX2/NEON coverage. The existing `in_memory_portable` owner adds SQL/Cypher scalar-bit parity at dispatch and work boundaries and runs manually in a browser Worker. Replay and engine requirements: [WASM contract](WASM.md#simd-enabled-by-default). The ignored `wasm_kernel_measurement` is a manual, serialized global-release scalar/default comparison with structured samples in [the report](benchmarks/wasm_simd_2026_11_15/README.md); no new CI/fuzz lane, profile override or timeout. Ref [#1820](https://github.com/nowledge-co/hawdb/issues/1820). |
| RaBitQ metric and score policy | Existing vector-projection unit owner and Search default/vector feature-matrix owners cover both 1/4-bit cosine and norm-corrected squared L2, inverse-alignment self similarity, exact/subnormal/maximum norms, zero queries, allowlists, delta metric inheritance, file/reopen parity, checksum-valid norm corruption and obsolete-format refusal. Search covers ordinary Mem Float32 scores (including the 0.80 boundary and zero-score far-neighbor order), explicit/default backend selection, metric-aware cold-cache validation for wrong dimensions/non-finite/zero queries, empty filtered domains and zero-size pages without cold RaBitQ/DiskANN cache construction while reusing existing caches and backend diagnostics, cancellation before construction, during capacity admission and during row fetch, cancellation-aware cache locking, refusal before cache construction and on failed Required scans (never partial/empty success), mixed DiskANN/compatible-layer zero-cosine behavior, shared transient quantizer admission/poisoning without duplicate charge, pinned checkpoint/reopen, streamed deletion-only successors with retained readers and schema-bound cosine/Euclidean raw reranking. Existing conflict-before-checkpoint coverage now rejects schema-binding conflicts while accepting RaBitQ. Replay: `cargo test --locked -p hawdb-vector-projection --lib metric_tests`; `cargo test --locked -p hawdb-search --all-features --lib vector_metric_tests`. Core codec tests retain Euclidean RaBitQ descriptor round trips. The root general owner also extends `vector_index_incremental_retains_explicit_rabitq_and_euclidean_zero_semantics` with both RaBitQ Euclidean widths, preserving the original cosine RaBitQ and Euclidean DiskANN controls through SQL CRUD, canonical catch-up and cold Consumer reopen. The ignored `rabitq_metric_measurement` is a manual checked-profile 32/2,048-row, 1,536-dimensional nonunit corpus probe of both widths/metrics and 64/256-candidate windows, with raw rerank counts, quality and scalar/Auto result parity; replay with `cargo test --locked -p hawdb-search --all-features rabitq_metric_measurement -- --ignored --nocapture --test-threads=1`. It is excluded from ordinary CI execution; see [measured component results](benchmarks/rabitq_metrics_2026_11_03/README.md). See [contract](specs/RABITQ_VECTOR_PROJECTION_SPEC.md). No CI lane, profile or timeout changes. |
| RaBitQ SIMD scoring | Existing `//crates/vector-projection:hawdb_vector_projection_tests` and native vector-platform CI own bitwise scalar/AVX2/NEON parity, CPU selection, all code values, unaligned and short inputs, dimension tails, filtered memory/file scans, ties and worker merging. Replay: `cargo test --locked -p hawdb-vector-projection kernel::`. The two ignored `simd_` release probes are local-only throughput and deadline-response measurements, run serially. The existing `rabitq_query_profile` example adds a local `compare` mode for interleaved scalar/native-SIMD complete-query measurements over 100,000 vectors, including raw-vector reranking and hydration with exact final-result parity. These probes do not replace native AArch64 qualification. See [method and limitations](RABITQ_VECTOR_PROJECTION_BENCHMARK.md). No CI lane, profile or fuzz job is added. |
| QoS, cgroup, telemetry, resource-profile and runtime-tokio | Resource detection/admission, metrics and synchronous/async runtime boundaries. Existing `//crates/qos:hawdb_qos_tests` owns SharedHost SSD no-hint 12/3 defaults, explicit-hint clamps, unchanged non-SSD/mobile profiles and independent foreground/background I/O saturation/refund. Host-detector initialization refusals preserve unknown host readings, the fallback budget and independent cgroup pressure; native recovery reuses the successful detector. The cgroup parser and detection tests are owned by `hawdb-util::cgroup::tests`; the existing cgroup CI step runs `cargo test -p hawdb-util cgroup::tests`. Focused replay: `cargo test --locked -p hawdb-qos resource::tests`. No benchmark or device-discovery qualification is implied. |
| Readiness (including shared contracts), evidence, route-ownership, compat and qualification | Typed readiness, complete evidence identity, compatibility and host integration contracts. |
| `crates/fuzz-contracts` | Production readiness contract values only. Its fast unit tests are not the Shiro generator/campaign. |
| Python DB-API (`bindings/python/tests/test_dbapi.py`) | The PEP 249 layer in `hawdb.dbapi`: module globals and the PEP 249 exception hierarchy, with every engine error and every built-in error from statement parameters raised as its PEP 249 class while keeping its own type, attributes and pickling, or raised unchanged if it cannot be rebuilt as that class; a duplicate primary key and a NOT NULL violation raised as `IntegrityError` and a wrong-type value as `DataError` in autocommit and in a transaction, each still the `StorageError` or `ExecutionError` of its path, selected by the binding's `kind` (`tests/test_transactions.py` pins that `kind` on both native SQL paths, the binding's Rust `errors::tests` and FFI `error_tests` its mapping, and root `embedded::tests::relational_refusals_carry_their_kind_on_both_sql_paths` the engine's `HawDBError::Constraint`/`Schema` surface); tuple rows in SELECT-list order, a `description` with type codes, also for a key lookup that matches nothing, and identity-hashed type objects; type codes from a column's first non-null value anywhere in the result, known before any fetch, including NULL-led columns longer than a fetch chunk and all-NULL columns (`None`); rows converted per fetch (#1726): the cursor keeps no tuple it returned and releases the `QueryResult` once exhausted, on the next statement and on close, and a `tracemalloc` regression on 20,000 rows bounds `execute` to under 256 KiB of Python allocations and the `fetchall` peak to 1.25 times the returned list (the binding side, `fetchmany_tuples`, fresh dicts per fetch and `_first_non_null`, is in `tests/test_smoke.py`); `rowcount` from the engine's affected-row count for INSERT, UPDATE (including no match) and DELETE in autocommit and in a transaction, with `ON CONFLICT DO NOTHING` skips uncounted and -1 for DDL and `executemany`, plus `QueryResult.affected_rows` on `execute_sql` in both modes (Root `embedded::tests::autocommit_sql_reports_committed_affected_rows` and `transaction_sql_reports_provisional_affected_rows` pin the engine side under `//:hawdb_unit_general_tests`); the temporal constructors: `Date`, `Time` and `Timestamp` are the `datetime` classes, the `*FromTicks` constructors read ticks in UTC (also before 1970, for `__index__` integers such as NumPy's, and under a POSIX `TZ` eight hours behind UTC where `time.tzset` exists), their values bind as `TIMESTAMP`/`TIMESTAMPTZ` in autocommit and in a transaction, and `Date`/`Time` parameters are a `ProgrammingError` that is also a `SemanticError` and leaves the transaction usable; lazily begun connection transactions with commit, rollback, close and context-manager semantics; autocommit set at connect or between transactions, read-only and branch-command routing; `executemany` delegation and the aborted state after a failed batch; parameter containers matching the native rule; and refusal of closed objects and of other threads, including reused thread idents. Owned by `//bindings/python:hawdb_python_tests` and the Python Bindings pip job. Engine transaction semantics run on file and in-memory databases, durability, read-only and branch cases on a file database, and the rest in memory. The engine's column order per query shape belongs to the SQL result column order family. Catalog queries also pin tuple order and empty-result descriptions under both autocommit and transactions; SQL EXPLAIN and EXPLAIN ANALYZE pin their diagnostic column and tuple order. The `pandas.read_sql` smoke skips without pandas; the pip job installs a pinned pandas and selects it with `-k pandas`. Replay: `pytest tests/test_dbapi.py` in `bindings/python` with the wheel installed. |
| Python Arrow export (`bindings/python/tests/test_arrow_export.py`) | `QueryResult.to_arrow()`, `to_pandas()` and `to_polars()` (the export half of #942): one Arrow column per result column, in result order, typed from the engine's values. Covered: null-only and empty columns as `null`; scalars with exact values; UUIDs as canonical `string`, also mixed with strings; decimals widened to the largest scale and integer digits, and `decimal256` beyond 38 digits; float32 vectors as fixed-size lists, or lists when dimensions differ; exact nanosecond dates, times, timestamps and durations, including extended years and negative components; zoned datetimes with their shared offset as the time zone, or UTC for differing offsets and for an offset with seconds; maps, nodes and relationships as nested structs over the union of their keys. `to_pandas()` keeps integers beyond 2^53 exact next to nulls, as `Int64` columns and as nested Python integers. `to_polars()` refuses a column that needs `decimal256`, also nested, with `TypeError` naming its path, and still converts `decimal128`. `TypeError` names the column, row and nested path of a mixed kind, quoting keys that are not identifiers, and `ValueError` a value outside its Arrow type, each next to a value at the edge of the range. Conversion ignores and keeps the fetch cursor, and works in transactions and on SQL tables. A missing package raises `ImportError` naming its extra, with the original error as its cause, and `import hawdb` and queries load none of the three packages. Owned by `//bindings/python:hawdb_python_tests`, whose environment lacks the three packages, so only the missing-package and import tests run there, and by the Python Bindings pip job. That job installs pinned pyarrow 26.0.0, pandas 3.1.0 and polars 2.1.0 in turn, and runs the file, then `-k pandas`, then `-k polars`. No Bazel target or dependency is added. Replay: `pytest tests/test_arrow_export.py` in `bindings/python` with the wheel and the optional packages installed. |
| Embedded SQL admission, transaction statement recording and fail-closed parity (#1732, item 4 of #1234) | Root `embedded::tests::admitted_autocommit_sql_is_refused_when_saturated_and_reports_affected_rows` and `admitted_transaction_sql_is_refused_when_saturated_and_keeps_the_transaction`: with every CPU slot of the facade's governor held, `HawDBEmbedded::query_sql_request_admitted_with_result` and `transaction_query_sql_request_admitted_with_result` refuse INSERT, SELECT and unparsable text with a retryable `EmbeddedQueryError::Admission` (`cpu_saturated`) and run or stage nothing; a pre-cancelled task context is `Stopped`; the transaction stays open; after release both report committed or provisional `affected_rows` and the governor returns to idle. `admitted_sql_result_budget_follows_the_governor_and_names_the_read_ceiling`: with the governor's result budget aligned to a 24 MiB `max_read_result_payload_bytes` (as the Python binding aligns it to its configured ceiling, 64 MiB by default), an admitted ~20 MB SELECT succeeds in autocommit and in a transaction, and a ~40 MB one fails with `HawDBError::ReadBudgetExceeded` (`PayloadBytes`, limit = the ceiling, `budget_option()` = `max_read_result_payload_bytes`). `admitted_branch_catalog_sql_does_not_wait_for_a_busy_runtime`: an admitted `SHOW BRANCHES` on a reader whose runtime is deferred behind a writer is served from project metadata, as on the raw path. `transaction_and_admitted_sql_are_recorded_like_autocommit_sql`: explicit-transaction SQL (admitted and not) and admitted autocommit reads appear in `system.statement_summary` with their own text and statement kind, a refused statement as an error, unparsable text not at all, and successful ones in the slow-query log. `transaction_sql_fails_closed_on_a_poisoned_handle`: after a storage integrity poisoning, transaction reads, writes and admitted statements fail with the poisoned-handle error like autocommit. Binding Rust `database::tests` drive `Database.execute_sql`, `Transaction.execute_sql` and `Database.executemany_sql` with a saturated governor and expect `hawdb.exceptions.AdmissionError` with `code` and `retryable`, an open transaction (or a rolled-back batch) and working `affected_rows`; `errors::tests::admission_refusal_carries_its_code_and_retryability` pins the mapping, and `read_ceilings_are_typed_budget_errors_naming_their_option` maps read ceilings to `ResourceBudgetError` with `budget_option`. Python `tests/test_dbapi.py::test_a_large_select_keeps_the_default_read_ceiling` reads ~20 MB through the DB-API in autocommit and in a transaction at default options, and `test_a_result_over_the_read_ceiling_names_its_option` expects `OperationalError`/`ResourceBudgetError` naming `max_read_result_payload_bytes` in both modes. Python `tests/test_transactions.py::test_transaction_sql_is_recorded_in_the_statement_summary` checks the statement summary through the wheel; `tests/test_dbapi.py::test_an_admission_refusal_is_operational_and_keeps_its_code` the DB-API class. | Root tests under `//:hawdb_unit_general_tests`; replay with `cargo test --lib embedded::tests`. Binding tests in the Python Bindings pip job's `cargo test --release --locked --lib` step (`database::tests errors::tests`); Python tests in `//bindings/python:hawdb_python_tests` and the pip job. The wheel exposes no way to saturate the governor, so the native refusal is pinned in the binding's Rust tests rather than pytest. |
| LlamaIndex property graph store (`integrations/llama-index-graph-stores-hawdb/tests`) | `HawDBPropertyGraphStore` under LlamaIndex's `PropertyGraphStore` contract, on in-memory and file databases: replaced nodes, rewrites for changed properties alone, kept relations and placeholder endpoints, and indexed copies of `triplet_source_id` and `ref_doc_id` that follow a rewrite; chunk text, label, empty-label and vector embedding round trips, including a rewrite for a changed embedding alone; LlamaIndex node round trips and deletion by chunk or document; id and property filters, JSON comparison by type, `None` versus empty lists and refused keys, values and out-of-range integers; hostile labels, ids and values bound as parameters; entity names matched by name where they differ from ids; entity-only triplets, with every property member matching on the same end; breadth-first `get_rel_map` depth, limit and ignored labels, with the limit counting each relation once and endpoints found by the ids they are stored under; per-filter deletes; the statements of each read snapshot and write transaction, recorded through a proxy under patched limits: reads split into pages by id count and node size, through the indexed copy of `ref_doc_id`, `get_triplets` over a snapshot, and `get_rel_map` as one statement per hop followed by paged endpoint sizes and reads; writes split into transactions by bytes and by row count; digest reads before any write, no write for unchanged nodes, one statement for new nodes, one per changed node, and one each for relation endpoints and relations, because each write statement the store runs takes time that grows with the stored graph; deletes split into transactions by nodes and relations, each label transaction deleting its own sources' relations, as a failed second transaction shows; filters combined in one transaction; relationships of any type counted; a node whose relations go to other deleted nodes deleted after them; and a node or relation source over the limit refused before anything is deleted; 1,500 vector embeddings of 3,072 dimensions split across 16 MiB WAL records; 3,000 chunks of 25,000 characters written, read and deleted although they exceed the 64 MiB one statement in a read snapshot returns and, on a file database, a 16 MiB WAL record; node pages that count ids, labels and names, with nodes whose labels, or ids and names, exceed a 1 MiB result limit read back by id and in full; the widest nodes and relations the store accepts, which a statement matching a relationship holds in one 16 MiB intermediate row, read back in full by `get`, `get_rel_map`, `get_triplets`, the schema and a delete by relation label: nodes of 4 MiB of values with 64 KiB ids and labels, 1 MiB of properties also kept as an indexed copy and, in entities, an embedding, linked by relations with 64 KiB labels and 1 MiB of properties; writes refused before any transaction commits (node values over 4 MiB of UTF-8, counting 4 bytes per embedding coordinate, also in CJK, node ids and labels and relation labels and endpoint ids over 64 KiB of UTF-8, also in CJK, node and relation properties over 1 MiB of JSON, non-finite or out-of-range embeddings, unencodable strings, NaN or unserializable properties, other node classes); schema labels, counts of the store's own label and type only, refresh and `aget_schema_str`; constraint and index creation that a reopened or read-only database reuses; `WrongThreadError` from every public method on another thread and on LlamaIndex's async worker thread; and one offline `PropertyGraphIndex` insert, retrieve and delete with a fixed extractor, mock LLM and embedding model and a whitespace splitter. Owned by the Python Bindings pip job on Ubuntu only: after the pandas step it installs a pinned `llama-index-core`, installs the package without dependencies over the wheel built from the same commit, runs `pip check` and the tests (about 19 seconds locally, about 14 of them opening file databases; the 3,000-chunk case takes about 0.5 seconds per database and the embedding case about 0.3). Not part of Bazel or `//bindings/python/...`; needs no network or API keys. An autouse fixture collects garbage on the test thread after each test, so no `hawdb.Database` is freed on LlamaIndex's worker thread. Replay from the repository root with a hawdb 0.28.0 or later wheel installed: `pip install ./integrations/llama-index-graph-stores-hawdb pytest` and `pytest integrations/llama-index-graph-stores-hawdb/tests`. |
| LangChain graph store (`integrations/langchain-hawdb/tests`) | `HawDBGraph` under LangChain's `GraphStore` contract, on in-memory and file databases: two nodes and a relationship created with parameterized Cypher and read back through `query`, which returns what `Database.execute(...).fetchall()` returns, and a schema refresh that then lists their labels, relationship type, pattern and property types; statements run as written and engine errors raised unchanged; `add_graph_documents` writing nodes, relationships and their properties, endpoints no document lists created with only their id, and nothing about the source without `include_source`; stored nodes and relationships keeping their properties; the first occurrence in a call winning, also over an earlier bare endpoint mention; labels as part of node identity, with id indexes also for labels that only endpoints have; integer ids kept apart from string ids, and self-relationships; source `Document` nodes with text, metadata, MD5 or metadata ids, metadata named `text` replacing the content, one `MENTIONS` per listed node and none for bare endpoints, the caller's metadata unchanged, the first document with an id winning within a call, and stored documents keeping their properties; scalar, bytes, `Decimal`, temporal, list, map and vector values round-tripping with their schema types, and `None` not stored; node types, relationship types and property names HawDB Cypher cannot spell (spaces, non-ASCII, leading digits, empty, backticks, hyphens, metadata keys), property names that `RETURN n` and `RETURN r` hide, ids other than strings and integers, and other document classes, all refused before any transaction; the statements and parameter rows of one call, recorded through a proxy: one transaction with id indexes for new labels first, then grouped `UNWIND` statements for sources, nodes, bare endpoints, relationships and mentions, because each write statement after the first takes time that grows with the stored graph, and no index created again later; a failure injected at the last statement, and a value the binding refuses, writing nothing, indexes included; calls with nothing to write opening no transaction; nodes, source documents, ids and relationship properties over the 4 MiB and 1 MiB caps refused with short messages, and ones at the caps written and read back by the schema refresh and in read snapshots; list, map and vector properties that the statistics leave out found by sampling one node per label and one relationship per type, properties the sampled node and relationship lack found through the statistics, and their types read past explicit nulls; schema text equal to `construct_schema`; constraints and indexes listed in the schema metadata; `refresh_schema=False` reading nothing; a read-only database serving queries and the schema and refusing writes; read budgets set on `hawdb.open` applying to `query`, with writes still working because the store reads the indexes of one label at a time; `WrongThreadError` from `query`, `refresh_schema` and `add_graph_documents` on another thread and from `ainvoke` on LangChain's worker thread; other clients refused; and one offline `GraphCypherQAChain` run with a fake LLM, whose prompt holds the store's schema. Owned by the Python Bindings pip job on Ubuntu only: after the LlamaIndex step it installs a pinned `langchain-community`, installs the package without dependencies over the wheel built from the same commit, runs `pip check` and the tests (74 cases, 18 to 32 seconds locally on a loaded machine, most of it opening file databases). Not part of Bazel or `//bindings/python/...`; needs no network or API keys. An autouse fixture collects garbage on the test thread after each test, so no `hawdb.Database` is freed on a worker thread. Replay from the repository root with a hawdb 0.28.0 or later wheel installed: `pip install ./integrations/langchain-hawdb pytest` and `pytest integrations/langchain-hawdb/tests`. |
| RAGFlow graph store (`integrations/ragflow-hawdb/tests`) | `HawDBGraphStore`, which keeps a RAGFlow v0.27.3 dataset's GraphRAG graph, on in-memory and file databases without RAGFlow or a document engine: a merged subgraph traversed one hop with `source_id` still on the entity and relation, read through the store and through direct parameterized Cypher; merges against a test-local restatement of RAGFlow's `graph_merge` (appended descriptions, `source_id`, weights and keywords, kept entity types and extra attributes, relations named from either end, merge order of entities and documents, `rank` as the degree), and 8 seeded random histories of merges and document removals, with self-relations and hostile names, against it and a restatement of `n_neighbor`; one- and two-hop paths that never step straight back, stop at a self-relation, end early at a dead end and count a missing weight as 0, ordered heaviest first then by name, truncated to `max_paths` with a warning; argument checks; the statements of each call, recorded through a proxy around `hawdb.open`: schema DDL only on a path's first write, one write transaction per merge and per document removal, one read snapshot per read, every statement one of the module's constants and names only in parameter rows; an injected failure rolling a merge back; subgraphs naming documents the graph already holds skipped, or refused when only some are held; malformed subgraphs, empty `source_id`, non-JSON attributes, directed graphs and entities or relations over the 4 MiB and 1 MiB caps refused before anything is written, also when a merge would grow an entity past the cap; entities and relations near the caps read back and traversed two hops; a merge over one 16 MiB WAL record committing atomically across chunked WAL records and reading back; document lists, `document_change`, document removal that strips `source_id`, deletes what only the document named and takes a deleted entity's other relations; `apply_change` for an entity resolution that moves relations without naming them, and a change split over transactions that completes on retry after an injected failure; `import_graph` skipping what `tidy_graph` purges and refusing a store with documents; an import of 5,001 documents stopped after its first transaction at the default limits, which leaves `holds_graph` False and every other call, including a merge of a document it has not recorded yet, failing with `StoreFormatError` until the next import deletes what it wrote and starts over, also when that restart stops while deleting; an empty import discarding an unfinished one, an empty import into an empty database writing no bookkeeping node, and an import that fits one transaction never marking the store; the store generation: a graph read before a `clear` refused with `StaleImportError` after it, a `clear` on a missing path creating the database to record its generation, an import after a `drop` refused and creating nothing, an import refused once another call created the store, and an import that starts over keeping the generation, with a stale one refused before the unfinished import is deleted; `holds_graph` after merges, removals, imports and clears; `clear`, an interrupted clear failing every call with `StoreFormatError` until a second clear finishes, and a foreign layout version refused; `CHECKPOINT` after the written-bytes threshold and after `clear`, with a failed checkpoint leaving the write committed; `drop` deleting only a HawDB database directory, never a symlink, leaving neither its lock file nor a renamed directory and creating no lock file when it refuses; `drop` renaming and deleting the directory while it holds the database, with a second process refused before the rename, at the path after it, and at the new name after it and when the deletion starts, and a handle opened with `hawdb.open` before the drop finding no database; a drop stopped while deleting, after it deleted the manifest, leaving nothing at the path and the new name and the directory's device and inode in the lock file, and finished by the next one; no directory a drop did not rename deleted: unrelated `.dropping` siblings kept, and another directory or a symlink at a recorded name, a taken new name and six kinds of foreign lock file content refused with `StoreFormatError`; a rename the system refuses deleting nothing and leaving the lock file empty; a directory sync that fails with `EIO` after the deletion leaving the drop record in place, and the next drop syncing the parent directory before it clears that record even when the renamed directory is already gone; a directory sync a file system refuses with `EINVAL` still completing the drop; the schema created again after a drop or after another process deleted the database; reads, removals and drops on a missing path creating nothing; every paging, range, statement and transaction limit patched small by rows and by bytes giving the same history; `WrongThreadError` on another thread; six threads merging through stores on one path; a second Python process holding the database, with a call and a `drop` that give up with `StoreBusyError`, the drop deleting nothing, and ones that proceed once it closes; a second process holding the lock file, as a store does from before it opens the database, keeping `drop`, reads and merges waiting; the lock file unlocked even when deleting it fails, and a call that locked a lock file a drop had just deleted locking the new one instead; `view_graph`; `store_for` id checks; and the patch file recording the RAGFlow commit, the view marker, only methods the store has, the generation passed to `import_graph`, and both graph wipes going through `wipe_graph`, which clears the store twice. Owned by the Python Bindings pip job on Ubuntu only: after the LangChain step it installs NetworkX 3.6.1, which RAGFlow v0.27.3 locks, installs the package without dependencies over the wheel built from the same commit, runs `pip check` and the tests (161 cases, 71 to 112 seconds locally with Python 3.11 and 3.13 at a load average near 7; the slowest cases, the second-process lock and drop cases, the 5,001-document import, the checkpoint, random histories, clears and a stale import, take 1.8 to 3.9 seconds each). Not part of Bazel or `//bindings/python/...`; needs no network, RAGFlow, document engine or API keys. An autouse fixture collects garbage on the test thread after each test. Replay from the repository root with a hawdb 0.36.0 or later wheel installed: `pip install ./integrations/ragflow-hawdb pytest` and `pytest integrations/ragflow-hawdb/tests`. The patch itself is checked manually, outside CI, by `integrations/ragflow-hawdb/patches/verify_patch.py` against a RAGFlow v0.27.3 checkout with the patch applied: it loads the patched `rag/graphrag` modules over in-memory stand-ins for the document engine, Redis and the models, runs merges with failed and retried chunk writes, a skipped document, entity resolution, a dataset moving into HawDB, an import stopped after some documents that the next task starts over or discards once the dataset's graph is gone, a merge by another process into a new and into a cleared store before the first import, whose refused import is ignored with the store marked ready, a wipe of a dataset's graph interleaved with a first use that imports it (the whole wipe after the first use read the chunks, and the import between the deletion of the chunks and the wipe's second clear), each leaving the graph in neither the store nor the document engine, a wipe whose store fails keeping the chunks, and HawDB turned off, and compares 40 random graphs with RAGFlow's own `graph_merge` and `n_neighbor` (about 45 seconds with Python 3.13; see the package README). |
| Dify plugin (`integrations/dify-plugin-hawdb/tests`) | The Dify tool plugin and its external knowledge `POST /retrieval` endpoint against file databases, built by `main.py` and loaded by `dify_plugin`'s `PluginRegistration`, with each request driven through the SDK's request handler and a writer that records the lines the plugin daemon would read: manifest, tool and endpoint declarations and equal `pyproject.toml` and `requirements.txt` dependencies; a Cypher create with a parameter read back, and SQL with positional parameters, `affected_rows` and a parameter-count error; row and payload budgets as tool errors that send no rows, and as a retrieval error without records, accepting `ExecutionError` or its subclass `ResourceBudgetError` across binding releases; read-only access mode; bytes, decimal, non-finite float, temporal and vector values as JSON tags, and nodes and relationships as maps; parameter errors refused before a database is created; provider credential checks, including a refused payload budget of 0; a result over 4 MiB of JSON refused while a 4 MB result fits in one daemon line under 5 MiB; endpoint authorization (401 with error code 1001, 403 with 1002, an empty key setting and one with whitespace), malformed requests (400), Dify's validation request, an ignored `metadata_condition`, the score threshold then top-k in statement order, defaulted titles and metadata, rows that are not records, setting and statement errors, a read-only open that creates nothing and refuses writes, a large response in 64 KiB chunks and an unknown path (404); a database another handle holds as a `BranchError` tool error, including a retained diagnostic frame collected on a worker after explicit owner-thread fixture release; concurrent tool and retrieval greenlets on one database that take turns, with a control that collides without the per-path lock; a statement that blocks its worker thread while other greenlets keep running; handles closed after each call, with unraisable warnings, such as a handle freed on another thread, failing the run; and `main.py` run as a process answering a tool call and a retrieval request over stdin and stdout. Owned by the Python Bindings pip job on Ubuntu only: after the LlamaIndex steps it creates a Python 3.12 virtual environment, installs the wheel built from the same commit with a pinned `dify_plugin`, runs `pip check` and the tests (about 13 seconds locally; the read-only cases share one module database, since creating a database takes about 0.6 seconds). Not part of Bazel or `//bindings/python/...`; needs no Dify server, network or API keys. Replay from the repository root with Python 3.12 or later: `pip install -r integrations/dify-plugin-hawdb/requirements.txt pytest` and `pytest integrations/dify-plugin-hawdb/tests`. |

## Default WAL recovery

The existing storage unit owner includes `store::doctor::recovery_tests::recovery_995_*`:
bounded suffix evidence, real recorder images with lost/torn/reordered relaxed
writes, durable-prefix protection, policy changes, grouped synchronization and
per-persistence-step IO retry and native repair crash images. The existing facade recovery owner includes
`api::tests::storage_recovery::wal_tail` for typed readiness and subprocess
append/repair cuts. Both are explicitly selected by the Windows native storage
shard; no new fuzz CI lane is added. Local replay uses
`cargo test --locked -p hawdb-storage --lib recovery_995 -- --nocapture` and the
existing facade recovery target. The local WAL-tail oracle remains
`bazel run //crates/fuzz:hawdb_storage_fuzz -- --wal-tail --seed 174 --cases 64`.
See [recovery protocol](STORAGE.md#repair-evidence-and-retry) and
[qualification limits](BRANCH_POWER_LOSS_QUALIFICATION.md#default-wal-recovery-and-synchronization-fences-995).

The same manual `concurrent_writers` benchmark accepts
`--after-relaxed-interval` to seed one relaxed append, then measure synchronous
ungrouped/grouped commits in that generation. It reports the first relaxed
append separately and preserves all row, epoch and reopen checks. Compare this
opt-in diagnostic against an identical baseline harness; do not pool it with
the ordinary post-checkpoint/reopened cohorts or claim that it measures steady
relaxed throughput. It has no additional CI owner.

## WAL identity performance qualification

The manual `concurrent_writers` harness retains its post-checkpoint control and
adds an explicit `--reopen-before-measure` fixture for captured WAL ownership.
The manually dispatched writer job runs separate fixed 40-pair cohorts with
identical baseline/candidate harnesses, retained raw samples and unchanged
per-cohort thresholds. It is excluded from default/scheduled execution.
The concurrent matrix selects writer counts from one through half of the
effective physical-core/cgroup capacity, with explicit manual writer/reader
overrides. Fresh snapshot readers verify atomic row pairs and published epochs
while a retained initial snapshot stays stable. Timed request intervals must
prove mixed progress, and every final durable state is reopened and checked.
Read/write p50/p95/p99 and fixed-work rates remain separate from the historical
single-stream control. CPU topology fixtures run locally; the manual workflow
retains complete paired receipts. See [matrix and replay protocol](CONCURRENT_WRITER_QUALIFICATION.md).
Replacement, rotation, symlink/unlink, strict-capacity and captured append
recovery regressions remain in their existing storage/native CI owners.
See [protocol, coverage diagnosis and retained evidence](benchmarks/wal_identity_linux_2026_10_23/README.md).
The [source 823e8e9c publication follow-up](benchmarks/publication_qualification_2026_10_23/FINAL_823E.md)
retains the completed 18-cohort allocation, all nine read-latency regressions,
and observational epoch/interval strata. These diagnostics do not change the
manual execution lane, fixtures, exact checks or strict acceptance thresholds.

The Filtered DiskANN kernel/artifact cases also run in the existing
`vector-projection-platform` job in `.github/workflows/ci.yml`, through its
standalone and `storage-io` Cargo test steps on Linux x86_64/aarch64, macOS
aarch64 and Windows x86_64. The virtual-large-graph fixture allocates
only its bounded query workspace; it does not create billions of records.

Default vector recall probes execute the same resident DiskANN path as ordinary
queries. `resident_diskann` owns sampled exact/graph parity, verified mapped
qualification identity and refusal to qualify a changed overlay. The
`recall_validation` units bind the reported backend to the artifact algorithm;
RaBitQ recall cannot qualify a DiskANN graph. Existing compressed recall cases
use the explicit compressed probe/qualification entrypoints. The production
RaBitQ qualification family also selects its original codec and probes
explicitly, including ACL cases; the compression advisor still requires RaBitQ
evidence. The embedded facade checks default-graph sampled recall and its
separate preferred-compression control. The minimum
production dataset size and complete release binding remain required. Replay
with `cargo test --locked -p hawdb-search --all-features --lib recall` and the
resident family above. These cases stay in the existing Search feature profiles.
The standalone/storage-io artifact family also checks the complete CRC32C
fingerprint captured during admitted verification. The manual
`rabitq_query_profile` example explicitly selects its original RaBitQ codec;
its corpus, profile and query assertions are unchanged.

The manual `filtered_diskann_qualification` example is a thin public-library
fixture, outside automated test/CI execution. It builds a fresh clustered
synthetic graph with an explicit memory envelope and optional LSG, then runs
held-out synthetic queries with unfiltered, correlated and anti-correlated
10%/1% filters against exhaustive eligible-domain ground truth. It refuses
ineligible/duplicate hits, an unexpected/fallback backend, empty ground truth or
mean recall below 950,000 per million for any filter family. JSON lines retain
every sample's recall, per-family aggregate recall, build/open/query timing, graph
identity, build resource evidence, scored-vector and read-byte counters; those
admitted/counted bytes are not measured RSS or physical disk traffic. Build and
query processes are separate, so process-lifetime RSS can be measured externally.
Use the repository profile consistently across controls. Local replay:
`cargo run --locked --example filtered_diskann_qualification -- build /tmp/new-diskann-fixture 1000 16 64 plain`,
then `cargo run --locked --example filtered_diskann_qualification -- query /tmp/new-diskann-fixture 8`.
Use another fresh path and `lsg` for the LSG control. The fixture retains its
files, refuses existing build paths, and grants no canonical incremental/CRUD
or production-data qualification by itself.

The manual `vector_navigation_beam` example compares the built-in beam with
explicit 128/256/512/1024 settings on one immutable L2 graph. It reads bounded
fvecs inputs (up to 100,000 base rows and 128 held-out queries), computes
independent scalar f64 L2 ground truth with stable ID ties, and rotates query
order across variants and repetitions. JSON summaries separate graph distance
comparisons, generated candidates and exact reranking, and report recall,
query-only throughput and p50/p95 for unfiltered and deterministic 10%/1%
metadata domains. It uses `ScoresOnly` with one query worker; it is not a
concurrent-serving or canonical-update qualification. Use the global release
profile for performance comparisons:
`cargo run --locked --release --example vector_navigation_beam -- build /tmp/new-beam-index /tmp/base.fvecs 100000`,
then `cargo run --locked --release --example vector_navigation_beam -- compare /tmp/new-beam-index /tmp/base.fvecs /tmp/query.fvecs 64 2`.
Retain input provenance/hashes, revision, build profile and raw JSON alongside
the report. Full eligible-domain filtered scans are controls, not approximate
filtered-recall proof; summaries include adaptive-exact counts and fallback codes.
Use a target directory dedicated to the worktree. The fresh SIFT result and
limits are in `docs/benchmarks/default_navigation_beam_2026_11_23/README.md`.
This driver is manual-only; no CI lane or timeout is added.

The same manual example's `canonical` mode owns synthetic source ingestion,
default-parameter plain/LSG builds and mixed replacement/delete/NULL/insert
workloads at an explicit changed-key rate. Initial loading is sealed every 10,000
rows within the default live-row overlay bound, before retaining the source/index
baseline. It checks canonical exact recall, independent eligibility, retained old
MVCC results, stale-source refusal, graph
reuse, restore/reinsertion, no-op maintenance and cold reopen. Existing library
tests retain their CI owners. The opt-in Native Bindings
`canonical_vector_lifecycle` dispatch runs four fixed 100k-by-128 workloads
in four independent matrix jobs: plain/LSG at 1%/10% changed keys, sixteen query samples per family and
state, a 320 MiB canonical source/producer envelope, source-feed work bounded
from the row count and a 2 GiB host governor, with a 180-minute ceiling per job.
The source capture explicitly funds the complete atomic changed-key envelope:
4,096 entries for the 1% controls and 10,000 for the 10% controls, with the
unchanged 256 KiB capture byte limit. These typed workload settings leave
library defaults intact. The host wrapper retries typed retryable background-task
saturation or `BranchBusy` for at most 30 seconds, only while the completed
stationary source and selection remain unchanged, and records every retry.
Every control retains its complete lifecycle; failures do not cancel siblings.
The original 128 MiB envelope correctly refused
the conservative resident source charge plus point-query workspace before graph
construction; graph-only preflight is not canonical-build qualification.
It preserves partial JSON/timing evidence,
source/tree/toolchain/profile and binary hash separately per job, including
repeated compilation cost. Compilation and each full
lifecycle have separate process time/RSS observations. Default/scheduled CI,
existing test deadlines and repository compiler profiles are unchanged; no fuzz
tool is registered. Replay and resource-evidence limits are documented in
[the canonical lifecycle protocol](specs/FILTERED_DISKANN_SPEC.md#manual-canonical-lifecycle-qualification).

Canonical SQL point CRUD is additionally covered by Storage's
`relational_row_workspace::tests::primary_key_mutations` in the existing
`//crates/storage:hawdb_storage_tests` / GitHub Actions crates owner. Replay with
`cargo test --locked -p hawdb-storage --all-features --lib relational_row_workspace::tests -- --test-threads=1`.
A native 16-row fixture changes three keys under a four-entry budget, compares
captures with the materialized oracle, encodes/decodes WAL, replays the exact
working set and checks unchanged old views. Residual NULL/contradictory/missing
key predicates, rekey destination closure/collision, complete composite-key
ordering, scan-only refusal, and legacy full-scan WAL recovery with strict drift
rejection are separate controls. Existing differential smoke and manual campaign
ownership, profiles and CI lanes remain unchanged.
The same owner also checks retained-row Materialized CRUD under that four-entry
budget, compares residual UPDATE/DELETE captures with the legacy scan oracle,
and recovers both access shapes with transient rows and primary-key changes.
Surplus access entries must fail exact replay validation. Storage's existing
checkpoint-admission cases also exercise controlled point-key allocation.

Composite-key mutation coverage uses the same Storage owner, with no new lane
or profile. `relational_row_workspace::tests::composite_key_mutations` compares
prefix and interval UPDATE/DELETE with the legacy full-scan oracle, keeping a
fixed eight-entry budget while unrelated orders grow from 3 to 1,000. It checks
candidate decode/workspace counts, residuals and empty/open/closed intervals,
transient/rekeyed rows, exact legacy and new WAL replay, admission refusal, and
pinned old views. `relational::primary_key_range::tests` checks all supported
ordered scalar domains, including signed zero, NaN payloads, embedded NUL and
maximal keys, against predicate truth and encoded ordering. Root
`storage_recovery::composite_mutations` in the existing general unit lane checks
parameterized SQL, multi-statement rollback/commit, warehouse isolation, old
reads, WAL reopen and checkpoint reopen under both residency modes. Focused
replay: `cargo test --locked -p hawdb-storage --all-features --lib composite_mutation`,
`cargo test --locked -p hawdb-storage --all-features --lib primary_key_range::tests`,
and `cargo test --locked -p hawdb --lib composite_mutations`.

SQL mutation `RETURNING` and data-modifying CTE coverage for
[#1862](https://github.com/nowledge-co/hawdb/issues/1862) remains in the existing
SQL, relational and root unit owners. Parser source-bound transitions cover
`UPDATE`/`DELETE ... RETURNING`; relational statement tests cover CTE source
ordering. `sql_session_update_delete_and_upsert_return_final_row_images` and the
two `data_modifying_cte` SQL-session cases cover old/new row visibility,
zero/many rows, generated defaults, conflicts, output row/payload refusal and
final-query failure without publication. The root execution-request contract
applies the same payload ceilings to INSERT, UPDATE and DELETE `RETURNING`
through session, direct-transaction and callback routes, including rollback
after a caught refusal. Storage's
`mutation_outcome_row_capture_is_explicit` keeps ordinary non-`RETURNING`
mutations count-only, without hydrating or retaining changed row payloads. Root recovery adds
`data_modifying_cte_replays_then_survives_checkpoint_reopen` for WAL replay and
checkpoint generations, plus
`data_modifying_cte_is_one_recoverable_wal_record_at_append_cuts`, which crashes
a subprocess at the beginning, middle and end of the combined WAL append and
requires neither target table to expose a partial mutation before repair. Local
replay uses `cargo test --locked -p hawdb-sql --lib`,
`cargo test --locked -p hawdb-relational --lib data_modifying_ctes`, and
`cargo test --locked -p hawdb --lib data_modifying_cte -- --nocapture`. No lane,
profile, feature matrix or timeout changes.

The existing root vector API family additionally owns explicit source-capture
capacity refusal/success, single-background-slot and held-catalog admission with
unchanged selection and retry, no-op behavior under saturation, and
automatic-checkpoint feed preservation. The admission and automatic-checkpoint
controls require `background-maintenance`;
the feed control waits for a real automatic checkpoint, then suspends the owner
while validating the captured feed and catch-up so another checkpoint cannot
reacquire the sole background slot between an idle observation and admission.
They remain in the existing GitHub Actions root and native API lanes. Replay with
`cargo test --locked -p hawdb --all-features --lib api::vector_index:: -- --test-threads=1`.
The existing Consumer vector uncertainty test also requires stationary-receipt
refusal after selector publication, so a host cannot mistake an uncertain
outcome for a safe retry.
The same Consumer vector owner checks explicit reopen working-memory ceilings,
host-capacity refusal, admission refunds, unchanged selected generation and
successful retry through both default and explicitly funded opens. Replay with
`cargo test --locked -p hawdb --all-features --lib vector_index_reopen_honors_explicit_working_memory_and_host_capacity`.
The manual canonical qualification declares its existing 320 MiB construction
envelope for cold reopen through `open_search_projection_consumer_with_task`;
the public default, generation-size and resident compatibility limits stay fixed.

The out-of-core DiskANN family also checks candidate-window propagation on a
512-vector fixture: independent navigation coverage, default output window, explicit rank window, configured
ceiling, excess-window refusal and unchanged explicit exhaustive behavior.
The ceiling must not silently become the requested candidate count. Replay with
`cargo test --locked -p hawdb-search --all-features --lib default_graph_uses_the_requested_candidate_window`.
Resident `default_graph_navigation_is_funded_independently_of_its_output_window`
also requires navigation beyond the 128 output candidates, rejects the former
smaller workspace without changing the cached graph, and retries with sufficient
funding. Both remain in existing Search lanes with the repository profile.

The vector-projection DiskANN family also owns sorted-ID filtered entry points,
small-domain ID lookup without rejected-link scanning, two-hop rejection bounds
with poisoned rejected-vector reads, late bridge promotion in dense/sparse
visited state, unknown-ID work refusal, parent work accounting, and deterministic
unique entry selection at ordinal/address-space boundaries. Existing arbitrary
provider multi-hop cases remain covered. Replay with
`cargo test --locked -p hawdb-vector-projection --all-features diskann`.

The existing Search resident DiskANN owner additionally covers an actual
1,024 x 16,384 source above the 64 MiB cache cap: default vector/hybrid and ACL
queries retain filtered scalar results and a typed fallback reason, and full
checkpoint/reopen preserves deletes and NULL transitions. A second fixture
holds a dirty cache with more than 32 MiB of real ID storage while checkpoint
uses the streaming compatible codec. Small-source graph use and explicit
query-budget/cancellation refusals remain covered by the same family. Replay:
`cargo test --locked -p hawdb-search --all-features --lib resident_diskann::tests`.
The storage `relational_row_workspace::tests::primary_key_mutations` family
also compares a non-PK UNIQUE update against the full reference, rejects both
existing-row and same-batch collisions, and replays the bounded access closure.
The power-loss partition script's six native controls include a discovered
case whose name contains the exact GC case; the remaining partition uses
complete exact names, preserving its membership without substring exclusions.
The existing Windows native search shard also executes the resident family,
retaining a separate fresh BEP/log/XML for it. No test lane, compilation profile
or timeout changes.

Resident read generations additionally retain default graph state and isolated
CRUD retractions alongside shared immutable document pages. The existing Search
owner covers old/current exact-result parity after insert, replacement, NULL and
delete, with the graph created before or after capture. Generation capacity
includes default graph construction/cache bounds and any mapped graph payload;
explicit compressed lazy-projection admission remains covered independently.
Replay with `cargo test --locked -p hawdb-search --all-features --lib resident_snapshot::`.

Canonical vector construction additionally verifies publication admission for
default, smaller and larger explicit task memory, over-budget refusal, and
propagation into the private graph builder. A pure 100,000-by-128 preflight and
governed reservation crosses the former 64 MiB ceiling without allocating graph
vectors. This is budget propagation evidence, not a large-graph build benchmark.
The existing root/Search owners retain these tests; replay with
`cargo test --locked -p hawdb --all-features --lib vector_index_publication_funds`
and `cargo test --locked -p hawdb-search --all-features --lib canonical_vector_builder_uses`.

The root vector-index family also owns
`api::vector_index::build::tests::diskann` (Cargo replay:
`cargo test --locked -p hawdb --lib vector_index`). It covers the schema-bound
DiskANN default, optional-LSG SQL/node publication and reopen, both filtered
language paths, large finite L2/zero-vector inputs, and old MVCC pins across a
full-rebuild successor after update/delete/NULL/insert. Explicit RaBitQ controls
remain in `search_projection_consumer::tests::vector_index`. These cases use
the existing root unit/presubmit lane. A vector Consumer metadata-only case
checks bounded snapshot size, no encoded resident rows, logical counts,
descriptor/freshness access, refusal of resident-index access, native queries
and reopen. Search's `vector_index` family rejects duplicate/mixed/unbound
summaries and impossible counts. Ordinary Consumer coverage retains the full
resident-index contract.

`api::vector_index::build::tests::incremental` belongs to the same root unit lane
and `vector_index` replay. It covers SQL/custom-node C..E updates with optional
LSG, repeated keys, two-vector construction for four changed keys over a
32-vector base, old graph byte/inode reuse, exact/filtered-ANN parity across
layers, old MVCC domains, no-op generation stability, empty/delete-only/reinsert,
checkpoint/reopen, rollback and cancellation, feed/memory/key pre-encoding refusal
and retry, explicit RaBitQ and Euclidean-zero behavior, schema/backend drift, host
origin spoof refusal and terminal builder invalidation. Incremental construction
must complete with its single admitted I/O wave: nested writer phases borrow
the synchronous phase instead of acquiring another governor slot. Search's
`generation_writer::tests::io_waves` and Consumer producer family also verify
wave waiting, cancellation, idle release and cleanup. The sibling
`api::search_projection_consumer::tests::vector_index::incremental_recovery`
family replays fixed-field SQL/custom-node publication faults before reservation,
after preparation, before/after selector publication and its barrier, before
acknowledgement and before/after registry publication. Live resolution and cold
reopen must preserve registration/operation identity after later source writes,
return the selected complete C or E generation, refuse binding it to newer G,
then catch up to G without reviving deleted/NULL vectors. Live old canonical
domains and original graph bytes remain unchanged. Replay with
`cargo test --locked -p hawdb --all-features --lib vector_index_incremental_publication_faults`;
the existing root unit and Windows consumers owners retain this scope. Its
`vector_index_incremental_prepared_fd_pressure` case covers both full rebuild
and incremental maintenance for SQL/node fields before/after intent under
occupied strict descriptor capacity. Original custody survives registry refresh,
execution slots are released, and later source advancement uses a new operation.
The root vector-index build family also owns
`vector_index_canonical_completion_scopes_full_source_to_declared_field`:
SQL/node baseline builds and explicit rebuilds must complete under finite work
limits with unrelated SQL/graph data and the operational schema-migration
table present.
Initial construction and explicit rebuild share the descriptor-scoped source
cursor. Its name keeps it in the existing Windows consumers selection. No
incremental feed, feature lane or compiler profile changes.
The acknowledged-image
owner is `api::tests::power_loss::consumer_vector_incremental` with `test-support`;
it checks SQL and custom-node sources under both durability policies, original
source/index pairing, old pins and
materialized power-loss reopen at strict 32-descriptor capacity. Its `faults`
submodule captures the first installed native link, before/after the sealed
candidate directory barrier that retires producer scratch, actual private selector writes, selector renames, and the final project
root barrier. SQL/custom-node sources and both durability policies retain one
atomic source transaction, original old pins, complete C/E data and exact native
IDs after replay. Every lost/reordered/isolated/torn plan is evaluated; only
identical full namespaces, inode aliases and bytes share a native reopen. This
bounds repeated startup cost without dropping fault plans or assertions. A lost
relaxed transaction may leave only C while an unselected E preparation exists;
recovery settles that logical operation, preserves all candidate bytes and permits
fresh catch-up. Selected E still requires its durable canonical source and full
artifact verification. Source-bound logs report plan and distinct-reopen counts;
these are known slow local replay families, not fuzz timeout durations. Replay
with `cargo test --locked -p hawdb --all-features --lib vector_index_incremental_power_loss_`.
Its `faults::recovery` family continues the actual recorder from a verified
physical image, then interrupts recovery publication before intent, with an
unselected intent and with a selected intent. Seven cuts cover the private
recovery write, both file-sync boundaries, both rename boundaries and both root
barriers, for SQL/custom nodes and both durability modes (84 combinations), plus
28 relaxed-mode combinations where E is actually lost before intent or during
private selector preparation. Recovery must preserve the surviving C source.
Every lost, isolated, reordered and applicable torn plan is evaluated; identical
physical states share reopening. Acknowledged recovery and two repeated reopens
retain the original selection receipt, source/index epochs, candidate bytes and
inode aliases. Stale C still refuses a current-E canonical binding. Native
Windows artifact assertions check exact lengths and read only the expected
bytes, including empty locked lease files, without an EOF probe.
Windows weekly power-loss and required native-consumer matrices isolate these
recovery cases in seven required shards: births, unselected intents, selected
intents, and lost relaxed SQL/node sources split by Link versus SelectorWrite
origin. The first three retain 28 combinations each; the final four retain seven
each, for the same 112 combinations. Linux/macOS retain the complete family in
one process. Three additional Windows shards own the existing first-crash
artifact-closure, torn-selector and selector/root-barrier tests, preserving all
32 cut/source/durability combinations. The weekly consumer-publication and
ordinary native consumer selections exclude the complete vector fault module
because these ten exact selections own it. The Windows `remaining` partition
also excludes these cases through the same discovery inventory. A shared selector
validates actual Rust discovery and both workflow matrices; a runtime coverage check requires
every `(origin, cut, durability, source family, source-updated)` combination
exactly once. All fault plans, physical-image deduplication, two repeated reopens,
single-process test concurrency, compiler profiles and 120-minute job ceilings
remain unchanged. Native runner negative controls reject missing coverage even
when the Rust test itself reports success. The former combined Windows lane
reached its 120-minute ceiling after only 34 recovery combinations; isolated
first-build and execution costs require final-head CI evidence. Replay the
selector through `bazel test //:power_loss_partition_script_test` and the runner
controls with `bash scripts/run-windows-native-bazel.test.sh`. Issue #1343 tracks
the remaining runtime headroom: pre-split BEP recorded 1684.2 seconds of native
vector selection execution, 1591.2 seconds for lost SQL source recovery and
1076.5 seconds for lost node source recovery. New shard concurrency can repeat
cold compilation; final-head Actions evidence must separate that cost from test
execution before claiming a speedup.
The weekly Windows matrix also retains all eight branch-abandonment cases in
their own serial shard; they consumed about 41 minutes before recovery began
in the former combined lane. This preserves their assertions and the existing
separate native GC campaign. The remaining partition is checked against actual
discovery, with automatic checkpoints, recovery and abandonment excluded only
because required sibling shards own them.
The subsequent Windows run at `60f8b596` also reached the unchanged 120-minute
ceiling in the combined remaining selection and the automatic manifest case.
Its consumer publication cases consumed about 31 minutes and its single
deletion/GC case about 48 minutes before later cases could finish. Windows now
owns consumer publication, Search projection publication and that GC case in
separate required shards; the core remaining selection retains all other cases.
The manifest test is split by `SyncOnEveryWrite` and `SyncOnCheckpoint`, retaining
both observation boundaries and all three successive generations per policy.
This changes four automatic Rust tests to five, and the complete root power-loss
discovery from 48 to 49 cases, while preserving all 48 automatic
`(cut, policy, boundary, generation)` configurations and the same physical plans.
A runtime checker requires each automatic configuration exactly once and a
positive physical-image completion summary for every selected test. Missing or
duplicate records fail even after a successful Rust exit. Linux/macOS still run
the entire family; Windows partitions must remain disjoint, exhaustive and
nonempty against compiled discovery. Compiler profiles, assertions, fixtures,
single-process concurrency and the 120-minute job ceilings are unchanged.
Complete discovery, first-build logs, execution logs and coverage receipts remain
artifacts; a partition change alone is not a final-head speedup claim.
The storage `power_loss::tests::recovery_` family owns recorder continuation,
bounded baseline import, hard-link identity, second torn writes, native drift,
active-handle refusal and failed-attachment cleanup; the Storage unit/native
owners run it. `resume_from_image` accepts only an exact native materialization
before runtime open, and treats the surviving image as the new durable baseline.
The root general `search_projection_graph_delta` family preserves the legacy
batch API's live-node candidate contract before applying its operation ceiling.
Materialized/out-of-core checkpoint reopens retain raw deleted native keys for
fixed projectors while a one-operation legacy delete remains admissible. The
point visibility check tests immutable record membership without owning property
values; existing segment I/O still applies. Whole-commit refusal and legacy
tombstones remain unchanged.
The storage `observations_capture` family owns captured-root directory barriers
and descendant writes, including rejection of escaped/non-normal paths. The
existing root and Windows consumers owners retain all feature scopes, profiles
and timeout ceilings. Recovery-publication cuts and K-proportional total I/O remain
separate qualification items.

## Search feature and lifecycle matrix

The pinned dictionary loader's `cjk_dictionary::tests` family verifies the
complete upstream byte digest and 48 upstream token/offset fixtures with HMM
enabled and disabled. It remains in every existing Search unit profile; the
standalone `hawdb_search_analyzer_workspace_allocation_tests` target imports the
same loader and retains its complete scratch/TLS qualification; that standalone
target is native-only because browser WASM omits Jieba. The browser fallback
test `cjk_tokenizer::tests::browser_fallback_keeps_han_ngrams_without_jieba`
asserts the no-Jieba analyzer identity and Han n-grams and is compiled by the
WASM `--lib --tests` check. Bazel declares the compressed resource as compile
data, including direct-source unit profiles.
Replay with `cargo test --locked -p hawdb-search --lib cjk_dictionary` or
`bazel test //crates/search:hawdb_search_tests --test_arg=cjk_dictionary`.
The [unregistered component probe](benchmarks/jieba_dictionary_loading_2026_10_27/README.md)
compares the old and new loaders outside the production dependency graph. It
must not be added to CI, a workspace, or a published library archive.

See [SEARCH_FEATURE_TESTS.md](SEARCH_FEATURE_TESTS.md) for feature-specific
expectations. The concrete profile set is default, acl, minimal, text_only,
vector_only, background_only, text_vector, text_background and vector_background.

| Target pattern | What it detects | Cost and known issues |
| --- | --- | --- |
| `//crates/search:hawdb_search_tests` and `hawdb_search_<profile>_tests` | Search unit, persistence/recovery and feature capability behavior | Large lifecycle fixtures include 128-MiB sources. The three admitted-root heap-reclamation probes run in exact-case child processes because staging-registry nodes are shared across operations; all peak and final-zero assertions remain. The `io_waves` family runs through the isolated owners below, using these same executables. Repository test profile; the full matrix still runs. Existing deadlines remain unchanged. |
| Binary vector sidecars (`out_of_core::vector_segment::tests`, `out_of_core::vector_query::tests`, `out_of_core::tests::vector_segments`) | Layout V2 round trip of exact `f32` bits for every row subset, multi-byte IDs and empty segments; head/row CRC detection of every corrupt head byte and of corrupt selected rows (unselected corrupt rows are never read); count/dimension/length/bounds/order mismatches; refusal of superseded V1 text payloads and layouts with a rebuild message; encoder rejection of non-finite, ragged and unordered rows; query-account admission refunds, bounded run reads and cancellation; exact, filtered, DiskANN, RaBitQ and hybrid serving equal to brute-force cosine bits; Required rerank checksum/budget/cancellation guards; ID-only head mapping | Existing Search unit feature-matrix owners and repository checked profile. Graph/compressed/hybrid serving cases require `vector-search` (hybrid also `full-text-search`); format cases run in every profile. No CI scheduling or timeout changes. Replay: `cargo test --locked -p hawdb-search --lib vector_segment` and `cargo test --locked -p hawdb-search --lib vector_query`. Ref [#1469](https://github.com/nowledge-co/hawdb/issues/1469). The text-decimal selected-decode family (`out_of_core::vector_selection_tests::`) and the selected-vector arm of `out_of_core::vector_query::layout_probe::` were retired with the V1 text sidecar; their recorded results remain in [VECTOR_SELECTED_DECODE_BENCHMARK.md](VECTOR_SELECTED_DECODE_BENCHMARK.md) and [the layout investigation](benchmarks/vector_adjacency_layout_2026_10_29/README.md). |
| Out-of-core hit hydration levels (`out_of_core::hydration::tests::hit_hydration_levels`) | Default document hydration versus sidecar hydration for vector-only requests (identical hits, no document payload reads), `SearchHitHydration::Metadata` (hits equal to `Documents` without matched terms/spans, no payload reads or content cache hits, in every mode; one lexical document block read per page, not per hit) and `SearchHitHydration::ScoresOnly` (identical IDs and ranking scores, no hydration reads) across exact, filtered and graph vector modes, plus text/hybrid requests that keep full hydration | Existing Search unit feature-matrix owners and repository checked profile; graph cases require `vector-search`, text/hybrid cases `full-text-search`. Replay: `cargo test --locked -p hawdb-search --lib hit_hydration_levels`. |
| One-pass matched terms and spans (`query_matches::tests`) | The single analyzer pass per field equals the reference whole-document term analysis plus per-word span analysis for default, empty, Nowledge-memory and alias/stopword lexicons: phrase aliases, identifier parts, repeated words, CJK, Unicode, digits, metadata-only matches and empty queries; span count and byte refusals equal the reference collector's; a field-long unpunctuated CJK word holds and funds only its distinct query terms, not one entry per occurrence | Existing Search unit feature-matrix owners and repository checked profile; no fixtures. The out-of-core query-funded path is compared with the same reference by `out_of_core::query_output::tests`. Replay: `cargo test --locked -p hawdb-search --lib query_matches`. |
| Ascending document-id prober (`lexical_projection::tests::robustness::ascending_document_prober_reads_each_mapping_block_once`) | Batched hit routing: over a multi-block mapping, ascending present/absent/out-of-range probes plus unordered restarts and repeats answer exactly like single probes, read each block once in an ascending pass, report bytes only for reads, and hold at most one query-funded block (released on drop) | Existing Search unit feature-matrix owners and repository checked profile; small temporary projection. Replay: `cargo test --locked -p hawdb-search --lib ascending_document_prober`. |
| Adjacency layout investigation (`out_of_core::vector_query::layout_probe::adjacency_layout_measurement`) | Manual persistent-component A/B measurement of IDs-only/property adjacency scans with disabled/bounded engine caches | One ignored probe requires the repository-wide release profile and stays out of CI/fuzz scheduling: `cargo test --locked --release -p hawdb-search --lib layout_probe:: -- --ignored --nocapture --test-threads=1`. [Methods, results and limits](benchmarks/vector_adjacency_layout_2026_10_29/README.md). Payload-visit counters are not physical I/O; an engine cache disabled run is not an OS-cold run. The selected-vector arm was retired with the V1 text sidecar (#1469). Ref [#1326](https://github.com/nowledge-co/hawdb/issues/1326). |
| `hawdb_search_io_wave_tests` and `hawdb_search_<profile>_io_wave_tests` | Complete standalone writer Task/Wave admission, idle release, cancellation and cleanup contracts | All nine unit feature profiles reuse their existing executable. Required crate presubmits run this family with one libtest thread and Bazel `exclusive`; no additional Rust executable or compilation profile. The runner rejects empty discovery and overlapping skips and preserves caller arguments and failures. The existing 20-second task deadlines and enclosing target timeouts are unchanged. Replay: `bazel test //crates/search:hawdb_search_text_background_io_wave_tests`; the runner itself is covered by `//crates/search:search_unit_family_script_test`. |
| Search BM25 decode and filter reuse (`lexical_projection::`, `text_seed`) | Reusable posting buffers, corrupt-frame rollback, stable internal predicates, arbitrary callback semantics, exact metadata routing and memory ownership | Existing Search unit feature-matrix owners and repository checked profile; public text-seed cases require `full-text-search`. Allocation probes serialize through the existing measurement gate and cover 8/128/4096 postings; filter cases cover false results, cancellation, complete/window counts and sparse overlapping layers. Local replay: `bazel test //crates/search:hawdb_search_tests --test_arg=lexical_projection:: --test_arg=text_seed --test_arg=--nocapture`. Existing ignored differential campaigns remain local-only. Ref [#1206](https://github.com/nowledge-co/hawdb/issues/1206). |
| Search BM25 posting-block ranges (`lexical_projection::tests::block_ranges`) | Binary-searched per-term posting-block ranges equal a linear manifest scan for every block boundary, spanning and absent terms; manifest key comparisons per query stay within two partition points per term (test-only counter) for statistics, local scoring and globally pruned scoring; overlapping or decreasing posting-block keys are refused at manifest decode with the storage ordering error; a cancelled posting stream yields at most its current block's decoded postings | Existing Search unit feature-matrix owners and repository checked profile; no new lane, profile or timeout. Replay: `cargo test --locked -p hawdb-search --all-features --lib lexical_projection::tests::block_ranges`. Ref [#1940](https://github.com/nowledge-co/hawdb/issues/1940). |
| Search BM25 cursor selection (`lexical_projection::tests::cursor_selection`) | Exact score bits, tie-breaking, exhaustive match counts and callback order across empty/unknown and 1/4/16/32-term queries; pruning eligibility before the rank window fills | Existing Search unit feature-matrix owners and repository checked profile; existing pruning regressions cover active WAND and overlays. Replay: `bazel test //crates/search:hawdb_search_tests --test_arg=lexical_projection::`. The ignored 4096-document warmed timing probe is local-only: `cargo test --locked -p hawdb-search --lib cursor_selection_query_measurement -- --ignored --nocapture --test-threads=1`; two warmups and 21 repetitions per query, including statistics reads, excluding fixture construction. Ref [#1208](https://github.com/nowledge-co/hawdb/issues/1208). |
| Resident BM25 query-term statistics (`resident_bm25::tests`) | Legacy full-vocabulary oracle versus query-only DF/TF: exact score bits, weighted fields, phrase/identifier aliases, CJK, empty/unknown terms, filtered corpus, tied rankings, offsets, complete hit counts and hybrid rank windows; vocabulary-heavy allocation regression | Existing nine Search unit feature-matrix owners and repository checked profile. Scalar oracle/allocation cases run in every profile, resident text integration requires `full-text-search`, and hybrid integration also requires `vector-search`. Replay with `--test_arg=resident_bm25:: --test_arg=resident_text_seed::`. The ignored `resident_bm25_measurement` probe compares legacy/candidate statistics and scalar scoring inside one test binary, excluding fixture setup, filtering, hydration and result shaping; two warmups and 21 alternating timed pairs per workload. It is a manual allocation/timing diagnostic, not an RSS or end-to-end latency gate: `cargo test --locked -p hawdb-search --lib resident_bm25_measurement -- --ignored --nocapture --test-threads=1`. Ref [#1289](https://github.com/nowledge-co/hawdb/issues/1289). |
| Search BM25 verified dictionary reuse (`lexical_projection::tests::query_context::dictionaries`) | One FST validation per loaded shared block, bitwise BM25 and bounded-window parity for 1/4/32 terms, zero-allocation cache hits, Vec reuse at eviction, cancellation and failed-dictionary retry | Existing Search unit feature-matrix owners and repository checked profile. The ignored `dictionary_reuse_query_measurement` is a local-only work-count, allocation and warmed timing probe: `cargo test --locked -p hawdb-search --lib dictionary_reuse_query_measurement -- --ignored --nocapture --test-threads=1`. It uses 128/4096 single-token documents, 32 warmups and 21 timed batches; includes statistics reads and excludes fixture construction. Current writer blocks contain at most 128 total postings, so frame-only decoding cannot yet reduce their decoded memory bound. Ref [#1278](https://github.com/nowledge-co/hawdb/issues/1278). |
| Search BM25 global windows and shared physical buffers | Global bounded segment merge versus exhaustive scores, exact text counts/offsets/ties, duplicate-live-layer refusal, inherited WAND floors before the local heap fills, one physical read for co-located terms, cancelled cache hits and failed-read retry, borrowed wide ranking IDs and admission refunds | Existing Search feature-matrix owners; window integration requires `full-text-search`, buffer/ranking/pruning guards run in minimal profiles too. Replay with `--test_arg=lexical_projection:: --test_arg=out_of_core::tests::bm25_windows --test_arg=out_of_core::query_ranking::`. The ignored `bm25_window_allocation_measurement` and `rank_id_allocation_measurement` probes are manual allocation measurements under the repository test profile, not latency/RSS benchmarks or CI gates: `cargo test --locked -p hawdb-search --all-features --lib -- bm25_window_allocation_measurement rank_id_allocation_measurement --ignored --nocapture --test-threads=1`. Fixtures are built outside the allocator observation; probes use the existing serial measurement gate. |
| `hawdb_search_source_policy_tests` and `hawdb_search_<profile>_source_policy_tests` | Inherited source/token admission policy through build, replacement, compaction, deletion and reopen; valid over-default-budget reader bodies | Million-token boundaries intentionally remain large. Five FTS profiles previously exceeded 900s: [#1034](https://github.com/nowledge-co/hawdb/issues/1034). Non-FTS decomposition: [#872](https://github.com/nowledge-co/hawdb/issues/872). |
| `hawdb_search_streamed_lifecycle_tests` and FTS profile variants | 32-MiB streamed bodies through projection update, replay, compaction/retraction and budget refusal | Five complete FTS feature profiles. Reuse the same feature-profile library; compilation is uniform across the repo. |
| Allocation-specific integration targets | Identifier, descriptor, segment, analyzer and related allocation accounting | Uses the same repository profile; preserve measurement assumptions and compare allocation evidence after profile changes. |

Weekly platform steps use Bash's fail-fast execution on every OS, including
Windows, so an earlier failing native command cannot be hidden by a later
successful test command. The explicit PowerShell artifact collector remains
an override. A green legacy Windows job with failed tests in its log is not
passing qualification evidence.

Resident generation cases in the existing Search unit/feature matrix cover
ordered COW ranges, writer progress with an old read view, body ownership after
deletion, retained key/directory capacity, and old/new payload reads across
checkpoint replacement. The text-enabled case requires physical range reads,
checks old/new freshness, and checks final descriptor refund. The strict FD
fixture now verifies that an already pinned read succeeds at capacity while a
new generation open refuses with the typed cause and retries after release.
Storage's existing range-reader family independently replaces and removes the
pathname before the first captured read, retains digest rejection and checks
final clone release. These use the existing native Search/Storage CI lanes;
no local duplicate runtime execution or adapter lock/performance acceptance is
implied. Local replay filters are `resident_documents::`, `resident_snapshot::`
and `scan::reader::tests::captured_file_` in their owning Cargo packages.

The power-loss publication fixtures select actual temporary manifest writes by
filename prefix, preserving after-write, before/after-rename and torn/reordered
fault schedules for both ordinary and partitioned mutations. Validation scratch
written by later cleanup must not replace the observed publication boundary.
The partitioned initial-publication fixture explicitly builds legacy RaBitQ
content because its required-compression queries must exercise that codec after
every recovered publication. Its five cuts and empty/replacement states remain
unchanged; ordinary mutation/compaction fixtures retain the default graph.
The storage model unit family checks that this filter preserves path scope,
skip/last selection and pre-sync torn bytes despite later writes and barriers.
The branch-GC fixture checks balanced descriptor ownership after runtime closure
and uses reservation pressure to evict the model-owned idle file cache before
asserting return to the original native-root charge. Internal recovery/cleanup
may exceed the strict foreground target. Search-ancestry refusal/retry reserves
the remaining capacity after that root charge: this standalone writer synchronizes
ancestors serially and refuses with zero free slots. Unix retries with one;
Windows additionally refuses with one, refunds every charge and retries with
two because the model audits the retained root's full native identity through
a second counted handle. The completed writer retains only its spool beside
the original root anchor; the total descriptor limit and crash/reopen checks
are unchanged. Governed Consumer staging uses its separate captured-directory inventory.
These remain existing storage/root and native branch-power-loss CI families.

### Standalone Search writer I/O waves

The isolated `hawdb_search_io_wave_tests` and profile variants own
`out_of_core::generation_writer::tests::io_waves`: post-create refusal cleanup with no retained stage debt under one-slot Task/Wave reservations, original-governor contention
before native creation, cancellation (including the exact post-mkdir,
pre-return boundary in `spool::stage::tests`), zero-slot refusal, idle token release,
Task/Wave depth-one partition builds, same-governor streamed source/output
handoff, and nonflushing Drop/deferred cleanup with
fresh admitted retry. The mutation phase cases also cover occupied-slot
refusal before term-file creation, target hydration and unordered run creation;
cancellation retains the selected generation and refunds memory after cleanup.
They verify nonflushing unordered run Drop, fresh cleanup retry, and complete
owned/streamed/unordered updates under both one-slot Task and Wave reservations.
Existing prepared/FD cleanup fixtures explicitly declare
I/O capacity while preserving memory/FD limits and assertions. Replay with
`cargo test --locked -p hawdb-search --lib generation_writer` and
`--no-default-features`; the vector Consumer positive control also runs in the
normal default-feature Search target; its one-slot Task/Wave success controls
assert zero pending stages, retained cleanup metadata and disk debt before
fixture removal. The ignored `manual_bulk_input_admission_profile` measures
256 owned/streamed documents (about 8 MiB) with raw/governed controls, counts
original-governor wave acquisitions, includes final spool flush and excludes
artifact build/publication. Replay with `cargo test --locked -p hawdb-search
--lib manual_bulk_input_admission_profile -- --ignored --nocapture
--test-threads=1`; it has no throughput threshold and is not an extra CI job.
All nine feature selections, fixture scopes and timeouts remain unchanged;
only Bazel execution ownership is isolated. Native Cargo discovery is unchanged.
See [the admission contract](SEARCH_WRITER_IO_ADMISSION.md).

## CI benchmark smoke owners

Native numeric result delivery is covered by the executor `numeric::` family
and the facade's query-execution family. The deterministic native oracle covers
row, lending, owned-typed and columnar-morsel inputs, scalar/NULL values, output
ceilings, stop and error. Ownership cases verify source/literal pointer identity,
duplicate aliases, schema refusal, cancellation and panic cleanup. The existing
parallel resource-refusal case exercises both binding and native sinks. The
facade case checks compact owned parity, immediate native versus validated
compact callbacks, fail-closed row/payload limits and SKIP/LIMIT. The native
Runtime Platform lane selects these cases; the ignored long campaign remains
local-only. Report-value tests include the native projection counter.

The local-only `mixed_point_growth` probe additionally separates plain EXPLAIN,
EXPLAIN ANALYZE, no diagnostic, and their original combined sequence. Full and
minimal parameter maps isolate unused binding variants, with database-cache
counters for both timed phases. See `bindings/benchmarks/README.md`; these
manual controls do not enter CI or qualify latency on a contended host.

Plan-cache component regressions also cover omission of irrelevant bindings,
exact pagination variants and missing required parameters. The existing root
`plan_cache` family verifies rotating point values and unused bindings across
bound EXPLAIN/ANALYZE, including cache hit/miss counts and returned values.
Both remain in their ordinary existing crate/root CI owners; they are not
additional benchmark or fuzz jobs.

`//:hawdb_linux_ci_smoke_tests` includes correctness/protocol checks and
benchmark evidence. The following benchmark groups remain `exclusive`, so
Bazel executes them sequentially after ordinary tests in the invocation.
Do not remove isolation merely to reduce wall time: relative latency and RSS
measurements can become unreliable under competing fixtures.

| Target / group | What it checks | Current execution |
| --- | --- | --- |
| `optimizer_summary`, `optimizer_group_1`, `optimizer_group_3` smoke targets | Optimizer/report evidence plus join, aggregate, lookup, vectorization and storage/search benchmark protocols | Existing complete workloads through the repository test profile. |
| `hawdb_linux_ci_benchmark_<name>_smoke_test` | index_restart_cost, integrity_checksum, relational_index_access, relational_index_page_cache, relational_monotonic_append and relational_oltp_mix | Separate targets keep the original finite deadlines and exclusive isolation. |
| `hawdb_linux_ci_wal_group_commit_smoke_test` | Concurrent/single-writer commit behavior, group-sync counts, paired latency policy evidence and complete reopen/recovery | Four paired workloads, 11 rounds each. Fixed work, not a requested run duration. |
| Fixture, storage recovery, background maintenance, previous-wrapper and migration-gate smokes | Protocol shape, recovery, compatibility evidence and fail-closed readiness | Existing semantic gates are preserved. |

There are no CI-specific optimized benchmark wrappers or target-local
optimization flags. Benchmarks used by test smokes follow the same checked test
profile as other targets. To explicitly verify release behavior, use
`bazel test --config=release ...` or `bazel run --config=release ...`. The legacy
`hawdb_bench_relational_index_access_release` label is a compatibility alias;
it no longer changes compilation mode by itself.

## Repository-wide compilation profiles

Cargo loads `.cargo/config.toml` from the repository hierarchy, covering the root
workspace, independent tools and bindings. Run Cargo from
within the repository (including when using `--manifest-path`); callers outside
this directory hierarchy must explicitly supply the config. Published library
consumers still own their host application's profiles. External-consumer
measurements explicitly copy this config into their temporary host and record
its digest, so moving the host outside the repo does not silently lose the
selected release policy.

| Setting | Cargo dev | Cargo test / default Bazel | Cargo release/bench; explicit Bazel release verification |
| --- | --- | --- | --- |
| Optimization | 1 | 1 | 3 |
| Debug information | 0 | 0 | 0 |
| Codegen units | 256 | 16 | 1 |
| Cross-crate LTO | Disabled | Disabled | Thin |
| Debug assertions | Enabled | Enabled | Disabled |
| Integer overflow checks | Enabled | Enabled | Disabled |
| Symbol stripping | None | None | None |

Cargo incremental compilation remains enabled for dev/test and disabled for
release/bench. Bazel uses its action cache rather than Cargo incremental state.
Host build tools and platform linker/ABI requirements follow their toolchains;
they are not special optimization profiles for individual regression targets.
Bazel is primarily a test runner; release is an explicit regression-verification
profile, not a production artifact publishing path.

GitHub Actions jobs using `setup-bazel` enable Bazelisk downloads, repository
archives, disk action outputs and extracted external-repository caches. Disk
cache keys are scoped by workflow/job; the action also separates OS/architecture
and keeps disk/repository cache directories distinct. These caches are restored
and saved through GitHub Actions cache storage, without a Bazel remote cache.
Cached results remain cache reuse rather than new execution evidence; compare
restore/save overhead and cold/warm build costs before claiming a CI speedup.

The ignored executor regression
`observer::query::tests::query_observer_registration_without_debug_assertions`
is explicitly selected by `//crates/executor:hawdb_query_observer_release_tests`
under `--config=release` in the required Linux native-bindings job. Its target
is manual so the ordinary checked crate suite cannot run it in the wrong mode.
Its assertion remains intact; moving its execution does not waive coverage.
Tide gates on the `Bazel native bindings (ubuntu-24.04)` context: the current
[context policy](https://github.com/nowledge-co/test-infra/blob/5a7b3995d384ed4b3f3ba576fe6d06cd700f27e6/config/prow/cluster/config.yaml#L108)
marks only Windows native contracts optional for HawDB and does not skip unknown
contexts. Preserve this merge-gate ownership when changing workflow or Tide policy.

The policy follows the distinction illustrated by [TiKV's Cargo profiles](https://github.com/tikv/tikv/blob/master/Cargo.toml):
cheap development/test code generation with assertions, versus explicit optimized
release code generation. TiKV's dev/test optimization is 0; HawDB chooses 1 to
reduce measured unoptimized-loop overhead without the compile cost of level 2.
No per-package optimization exceptions are copied from TiKV.

## Recent slow-run evidence and interpretation

Complete PR #1145 BEP on 2026-10-21 recorded:

| Lane | Bazel elapsed | Notable executed targets |
| --- | --- | --- |
| [Root](https://prow.nowledge.co/view/gs/ci-cd-503413-prow-public/artifacts/native/pr-logs/pull/nowledge-co_hawdb/1145/pull-skein-bazel-test-root/2112766656664047616) | 1565.6s | Compaction 445.2/444.2s; WAL benchmark 376.1s; optimizer group 1 229.1s. Exclusive benchmark execution adds about 864s sequentially. |
| [Crates](https://prow.nowledge.co/view/gs/ci-cd-503413-prow-public/artifacts/native/pr-logs/pull/nowledge-co_hawdb/1145/pull-skein-bazel-test-crates/2112766656974426112) | About 1218s | FTS source-policy 637-655s; streamed lifecycle 433-455s; heavy unit profiles 420-590s. |
| [Dense analytics](https://prow.nowledge.co/view/gs/ci-cd-503413-prow-public/artifacts/native/pr-logs/pull/nowledge-co_hawdb/1145/pull-skein-bazel-test-analytics-dense/2112766656806653952) | 798.0s | Isolated RSS target 551.6s; TestRunner consumed about 551 CPU seconds, indicating actual computation rather than a timed sleep. |

The initial opt-level=2 experiment on macOS arm64 changed complete materialized
compaction from 71.947s to 16.756s and default source-policy from 89.424s to
11.275s. Its first optimized invocation cost about 171s versus 111s for the
baseline due to new compile actions. That target-specific implementation was
removed after adopting repository-wide profiles; those numbers are exploratory
evidence, not results of the final level-1 profile. Obtain final-head BEP to
judge execution savings together with cold-build cost.

The final uniform level-1 profile completed the same materialized compaction
case in 21.991s and default source-policy fixture in 15.920s. Both targets
executed, with local compilation concurrency limited to four after observing
host memory pressure. The first level-1 invocation cost about 126s including
new compilation versus about 111s for the original baseline; this remains
local evidence, not a remote CI speedup claim.

Bazel `long`/`eternal` timeouts are maximum allowed execution times. They do not
make tests run for that duration. Cache-hit BEP can retain the original result's
recorded test duration: check cached-result counts before interpreting it as
new execution. Compare exact source, runner, features, fixture size, execution
versus cache hits, cold build cost and required target inventory.

## Local fuzz and reproductions

- Shiro WAL-tail protocol v2: `wal_tail_oracle` in the existing manual
  `//tools/shiro:shiro_fast_tests` target now covers 64 seeds across both
  durability policies, checkpoint/residency choices and all eight cut classes.
  An additional 16-case payload matrix covers control characters, multibyte UTF-8,
  repeated and deterministic varied ASCII across both durability/residency modes
  and seven payload lengths around 32/64/128 KiB.
  Replay tests retain v1 payload bytes, validate v2 patterns, keep patterns during
  shrinking, and assert generator coverage of batch sizes and boundary lengths.
  `wal_tail_oracle::replay::tests` checks bounded case decoding, exact-signature
  shrink, recovery-stage error classification, distinct same-code causes,
  fixture I/O refusal, and mismatch/panic evidence retention; storage CLI tests cover exclusive
  action parsing. Replay with `cargo test --locked --manifest-path
  tools/shiro/Cargo.toml --lib wal_tail` and `--bin shiro-storage wal_actions`.
  The full matrix performs synchronized fixture I/O; first-build cost is separate
  from execution time. CLI case/replay/shrink commands and artifact ownership are
  in [Shiro's README](../tools/shiro/README.md#wal-recovery-cases-and-retained-evidence).
  No fixture/profile/timeout or CI lane is removed or added.

- Shiro: `make shiro-fuzz` runs one worker continuously until interrupted or an
  oracle fails; `SHIRO_SECONDS=30` adds a local time budget. Explicit `--cases`
  and `--case-index` support finite verification/replay. See
  [tools/shiro](../tools/shiro/README.md).
- The local Shiro library lane models compound SQL queries with nullable bags
  and bounded Rust graph traversal. It covers distinct and ALL set operations,
  recursive UNION over cycles, and recursive UNION ALL with path multiplicity.
  Replay with `cargo test --locked --manifest-path tools/shiro/Cargo.toml
  --lib compound_query_models` or a `keyless_bag` capability case.
- SQL maintenance and ranges: every Shiro case compares backfilled projection,
  grouped/global COUNT/SUM/BIGINT-and-TEXT extrema and indexed view reads with an
  unindexed reference after random INSERT/UPSERT/UPDATE/DELETE, commit, rollback,
  overflow rejection and clear/repopulation. It verifies pinned old snapshots
  and ordered composite ranges with inclusive/exclusive/equal/reversed/NULL
  bounds and residual filters. Local `//tools/shiro:shiro_fast_tests` owns the
  generator, positive campaign and corrupted-view negative controls; no CI
  ownership is added. `sql_maintenance_coverage` separates actual initial range
  plans from fallback plans. Replay with `--seed 7 --cases 32 --case-index 0`;
  the v4 campaign protocol rejects old resume reports. Cases rotate memory,
  file-backed Shadow and file-backed DemandPaged indexes. Disk cases compare
  full pre-close results/epochs after initial WAL replay, checkpoint reopen and
  checkpoint-plus-WAL recovery, then continue mutations; retained snapshots
  also cross checkpoint publication. Recovery reports prove the selected paths.
  The common-data-loss negative control prevents a jointly lost source and
  reference from passing. Original failing databases are retained; reduction
  scratch is cleaned. Replay indexes 1/2 for the disk modes. Source rows remain
  resident as required by materialized views; this is file recovery evidence,
  not out-of-core view support or crash/power-loss qualification.
- Local opt-in SQL query plan guidance compares typed results and executed
  access pattern novelty under equal guided and fixed query budgets.
  Replay with `cargo test --locked --manifest-path tools/shiro/Cargo.toml
  --lib plan_guidance` or `shiro qpg --seed 7 --cases 12`.
- MVCC: `make mvcc-fuzz` defaults to 30 seconds of local transaction histories.
  `MVCC_FUZZ_ARGS="--mode pessimistic"` instead runs two pessimistic
  transactions on worker threads and also checks lock waits, deadlock victims,
  snapshot refresh and serialization aborts for SQL and Cypher writes. Its
  twelve families include incremental disjoint SQL locks; an independent
  logical-key version map distinguishes overlapping changes from unrelated
  epochs while checking original snapshot reads and committed results.
  Generate editable cases, replay failures and shrink them before introducing a
  focused deterministic regression. See [tools/mvcc-fuzz](../tools/mvcc-fuzz/README.md).
- Local deterministic fuzz verification:
  `bazel test //tools/shiro:shiro_tests //tools/shiro:shiro_cli_tests //:hawdb_linux_ci_fuzz_smoke_test`.
- Typed function generation in the existing local Shiro library lane
  covers SQL text/binary byte lengths, nullable projections and filtered
  aggregates, and Cypher JSON and label results against typed host models.
  Replay with `cargo test --locked --manifest-path tools/shiro/Cargo.toml
  --lib generated_functions` or a `cypher_pipeline` capability case.
  Historical `//crates/fuzz:*` labels are compatibility wrappers only.
- Differential Query Execution in the local Shiro library lane compares
  result IDs and post-mutation state across SELECT, UPDATE and DELETE under
  nullable row predicates, with and without a composite secondary index.
  Replay with `cargo test --locked --manifest-path tools/shiro/Cargo.toml
  --lib differential_query_execution` or a `keyless_bag` capability case.
- A fuzz discovery belongs in CI as a small confirmed regression, not by adding
  the continuous tool or arbitrary duration-based exploration to CI.

The local Shiro library lane runs CODDTest coverage for constant uncorrelated
SQL `IN` and `NOT IN` on pinned snapshots, with an independent three-valued
model and exact folded SQL and parameters. Replay with `cargo test --locked
--manifest-path tools/shiro/Cargo.toml --lib coddtest` or a `keyless_bag`
capability case.

Python capsule destructor regressions (`cargo test --manifest-path bindings/python/Cargo.toml --lib destructor_tests`)
run locally and in the Python Bindings Cargo release-profile lane after wheel
construction. They cover a pending `PanicException` and a panicking release callback. No Rust unwind
may cross the C destructor; descriptors are still released and ordinary pending
Python exceptions restored.

Python `open` / `Database` / DB-API `connect` path checks (`bindings/python/tests/test_file.py` and
`test_memory.py`) run in `//bindings/python:hawdb_python_tests` and the Python
Bindings `pytest` step on Linux and Windows. The Windows wheel lane runs the
installed default/Pydantic suites and strict Clippy for the independent binding
workspace before release; optional Arrow/pandas consumer lanes remain on Linux.
Path cases cover missing parents, read-only refusal, regular files and
non-directory parents through absolute and relative paths, `":memory:"` and empty paths (including an
existing project as the current directory), with rejected opens leaving files
and directories intact. POSIX permission cases preserve the underlying error
and skip only when the user can bypass directory permissions. Native handles
retain absolute paths across `chdir`, preserve symlink spelling on POSIX, and
reopen persisted data. The parent check remains non-atomic with engine open.
Windows parent validation checks metadata because a regular-file ancestor can
surface as NotFound for the child. Preserve the requested absolute path in that
refusal and leave the existing file untouched. The release profile and feature
set match the existing Linux wheel lane.

The same Python binding family covers explicit `Database.checkpoint()` in
`test_file.py`: publication followed by read-only graph/SQL reopen, read-only,
open-write-transaction and closed-handle refusals, and an in-memory no-op.
`test_stubs.py` checks that the method's type-stub signature matches the native
binding. These cases use the existing `//bindings/python:hawdb_python_tests`
target and Python Bindings workflow lanes, with no profile or scheduling
changes. Replay `pytest tests/test_file.py -k checkpoint` and
`pytest tests/test_stubs.py` from `bindings/python` with the corresponding
installed wheel. Ref [#1455](https://github.com/nowledge-co/hawdb/issues/1455).

The same Python path family covers explicit `namespace_durability_anchor`
forwarding through `open`, `Database` and DB-API `connect`: graph/SQL commit,
writable/read-only reopen, string/PathLike boundaries, preservation of read
ceilings, invalid-anchor refusal before project creation, conflicting live
policy and refusal for in-memory opens. It uses the existing Bazel/Python
Bindings lanes and profiles; replay `pytest tests/test_file.py -k namespace_anchor`
and `pytest tests/test_dbapi.py -k namespace_anchor` from `bindings/python`
with the corresponding installed wheel. The Python workflow retains the tested
wheel by source SHA for manual host verification. CI's administrator process is
separate from a native ordinary-user process receipt; boundary existence alone
does not qualify physical power-loss persistence. Ref [#1255](https://github.com/nowledge-co/hawdb/issues/1255).

The `registered_consumer_embedded` cases in
`tests/support/embedded_consumer_coverage.rs` belong to `mvcc_staging_session`
and its existing `registered_consumer` native-platform selection. Both default
and minimal Bazel targets declare this helper in their `srcs`. They cover
#1171 one-operation private progress, cancellation/restart, complete pinned
rebuild comparison, prepared-drop/conflict recovery, original embedded owner
lifetime, and legacy full-residency/incremental interval compatibility.

The covered Consumer unit family also checks the exact retention boundary:
`registered_stationary_covered_retention_checks_complete_epoch_not_old_receipt`
accepts completed E at the resume floor after C expires, rejects E below the
floor, and preserves dependency rejection for a relevant post-E write. This is
part of the existing Search Consumer unit target; no new CI job is required.

## PostgreSQL 18.0 compatibility (manual)

| Family | Purpose and owner | Lane and known limits |
| --- | --- | --- |
| PostgreSQL regressions on HawDB alone | [`tests/pg-regress/tests/upstream_sql.rs`](../tests/pg-regress/tests/upstream_sql.rs), `make pg-regress-hawdb`; 33 unchanged upstream queries with exact source/output ranges and checked checksums | Manual Cargo integration test, `--no-default-features --test upstream_sql`. Covers column-left int8 comparisons, ungrouped HAVING, ordering by a non-projected input column, scalar and row membership including correlation and NULL/empty inputs, correlated EXISTS within OR, parenthesized derived tables, deep CTE name shadowing, and a recursive CTE sum. Two additional row-membership cases using unsupported CAST-to-int4 remain explicit exclusions, not passes. The EXISTS fixture retains all eleven logical rows with explicit TEMP/partition/series exclusions. Original output supplies integer, nullable integer and ASCII-word expected rows. Typed error mappings and fixture-only adaptations are explicit. Unselected syntax and ambiguous psql cells are not coverage. |
| PostgreSQL upstream SQL comparison | Same independent project, `make pg-regress`; Rust `libpq` reference client; typed rows, NULL, duplicate multiplicity, ordering and DML counts against a real 18.0 server | Optional manual path; pinned selected Boolean, int8, SELECT, subselect and WITH cases; unsupported source statements are not coverage. Stock expected files are provenance for this live-comparison CLI. |
| PostgreSQL isolation schedules | Same runner and embedded transaction worker; selected `simple-write-skew.spec` step permutations with explicit Serializable options and first-statement snapshot capture | Manual only; synchronous nonblocking steps. SSI victim/timing divergence is reported as a strict comparison mismatch, not proof of a HawDB isolation defect. Lock-wait scheduling, numeric fixtures and full PG equivalence remain outside this slice. |
| Harness negative controls | `cargo test --locked --manifest-path tests/pg-regress/Cargo.toml --all-targets --all-features` | Local comparator/provenance controls; no production CI registration. Independent Rust fmt/Clippy and actual PG 18.0 execution remain additional evidence. |

The pure Rust comparison CLI calls both the embedded library and Rust `libpq`
in-process. The additional embedded fixture has a manual Bazel binary target
`//tests/pg-regress:hawdb_pg_regress_worker`; no new crate is added to the library
workspace or package archive. The report records the source SHA/checksums,
working-tree state, first differing SQL, both observations and incomplete runs.

The stationary strict-capacity test also exercises detached reservation, native
construction and publication with the foreground descriptor target occupied;
no idle token may retain a descriptor reservation between those stages.

The same unit family covers unregister and competing reservation at Reserved,
Pending and Recorded native-birth states, busy unregister followed by successful
publication after registry-cache reload, and a scoped mapper that follows a
relationship to an out-of-scope label whose post-E mutation must invalidate
publication. Storage units check immutable reservation predecessors, missing
registration policy, and direct history pruning without staging compaction.

### Prepared query admission reuse

The runtime retained-memory tests cover fixed-reservation transfer, exact capacity,
shared process accounting, non-retryable self-wait refusal, and changed capacity.
`hawdb-runtime-tokio` tests cover single-CPU preparation/execution, queued future
drop and cancellation, and failed/panicking preparation. API runtime tests check
schema, branch and configuration revalidation and verify that a prepared object
does not retain a reader pin. Embedded template-cache tests require one lookup per
request, including disabled caches and non-deterministic bypasses. The
`HawDBPreparedAdmission` model and four negative controls cover the ownership
transition independently of query execution. Two manual reachability controls
also witness hard-refusal recovery after releasing preparation and a final
refusal when execution alone still exceeds capacity. The positive model remains
in the existing TLA suite; native capacity-band tests own Tokio waiter renewal.

## PR #1217 root CI scheduling

- `//:hawdb_unit_checkpoint_headroom_tests` retains the original headroom,
  relational live-overlay and two sustained WAL/delta pressure selections.
  `//:hawdb_unit_checkpoint_lifecycle_tests` owns the remaining
  `api::automatic_checkpoint::tests::` cases, including manual takeover,
  unattended/read handoff, planning/resource recovery, coalesced capture and
  shutdown. New lifecycle families inherit this second owner. Together the two
  disjoint partitions isolate the complete automatic-checkpoint namespace from
  general, without putting all 97 current cases under one deadline.
- Three slow lifecycle cases have their own targets so the family keeps headroom
  under the per-target 900 s limit ([#2372](https://github.com/nowledge-co/hawdb/issues/2372)):
  `//:hawdb_unit_checkpoint_lifecycle_sustained_tests` (`progress::default_facade_sustained_writes_checkpoint_beyond_default_operation_limit`) and
  `//:hawdb_unit_checkpoint_lifecycle_floor_tests` (`working_memory_floor::checkpoint_charges_stay_within_the_floor_and_row_envelope_from_1x_to_8x`,
  `working_memory_floor::budget_below_floor_refuses_retryably_then_recovers`). Both run single-threaded and exclusive; they are listed in the
  `checkpoint-lifecycle` required context in `nowledge-co/test-infra`.
- Both checkpoint targets are in `hawdb_unit_fast_tests` but excluded from the
  root job (`-//:...` in `nowledge-co/test-infra`) and run by their dedicated
  `Linux / checkpoint-*` contexts. They reuse the ordinary root executable and global checked profile,
  each with one libtest thread, Bazel `exclusive` and the unchanged 900-second
  deadline per invocation. The headroom aggregate now owns the two explicit
  targets documented above; the lifecycle target remains unsharded. Internal test-created concurrency remains intact. Automatic-checkpoint
  headroom CREATE failures retain the original success/refusal contract and phase,
  work-progress, wake/resource and libtest-concurrency diagnostics for
  [#1116](https://github.com/nowledge-co/hawdb/issues/1116); no caller retries or
  deadline changes. Isolation prevents phase/clock assertions from competing
  with unrelated unit cases and other actions in the same Bazel invocation;
  external node contention remains possible.
- The production five-second no-progress refusal, deliberate stalled-owner
  deadline tests, 320 acknowledged rows, checkpoint-count and reopen assertions
  are unchanged. No Busy retry, ignored assertion or production timing change
  is introduced. Native Cargo ownership is unchanged.
- The previous source-bound root run for #1217 (Prow
  `2113655888001634304`, head `7546e2d09`, base `8e9eab185`) completed all 68
  targets: 65 passed, two joined-read targets timed out at 300.154/300.316s and
  the general partition failed on `automatic checkpoint capacity`. The joined
  cases create synchronous durable fixtures and overlapped other tests and
  compilation. This is scheduling evidence, not proof of a WAL regression.
- Root presubmit also owns `//:mvcc_joined_read_shard_script_test` and
  `//:root_unit_partition_script_test`. They check complete/disjoint inventory
  ownership, nonempty execution, shard status signaling and native error
  propagation. Local replay uses the existing public joined-read labels or
  `bazel test //:hawdb_unit_checkpoint_headroom_tests //:hawdb_unit_checkpoint_lifecycle_tests`; no CI-only flags or
  special compiler profile are required. Final-head CI must establish runtime
  acceptance; target isolation alone is not a measured speedup.

The complete-family ownership closes a scheduling gap observed in
[PR #1492's root run](https://prow.nowledge.co/view/gs/ci-cd-503413-prow-public/artifacts/native/pr-logs/pull/nowledge-co_hawdb/1492/pull-skein-bazel-test-root/2117077993091239936),
head `0dc0983755b3e4941b554a8735291f10259b0bc5`, base
`f3e5ecd01514b2703bf2a00fffbaeb3d97ba9399`. General ran 2,161 cases and reported
17 automatic-owner failures: the unchanged 15-second waits expired in Preparing,
with continuing completed-unit progress and no operation failure in the retained
diagnostics. The partial selector had left these lifecycle cases in general.
The partition regression includes manual, handoff, planning-recovery and
coalesced-capture names, plus future nested and top-level lifecycle names. It
checks the separate owners, complete/disjoint inventory, empty-owner rejection
and status/argument propagation. No runtime
deadline, case assertion, compilation profile or retry changes. The diagnostics
do not establish corruption or every source of slow progress; external contention
remains possible. Complete current-head root execution, including both isolated
lanes, must qualify the mitigation under
https://github.com/nowledge-co/hawdb/issues/1499.

[PR #1502 review](https://github.com/nowledge-co/hawdb/pull/1502#issuecomment-6572313001)
showed why the complete namespace needs two owners: the original single-thread
97-case target passed in 832.8 seconds under its 900-second ceiling, while the
identical selector in #1500 timed out at 900.1 seconds. Restoring the original
headroom membership and giving the remaining lifecycle cases their own target
preserves isolation without increasing deadlines, relaxing assertions or adding
another root binary. Both target runtimes must be checked in current-head root
CI; the split alone does not establish runtime headroom.

PR #1277 scheduling evidence is bound to head `66920d194a` and base `84d5ed46e`.
The complete Prow BEP records one uncached failed Search text/background unit
attempt (197.851 seconds, 1,031 passed and one failed) and one uncached failed
root general attempt (191.404 seconds, 1,939 passed and two failed). Search
failed at its internal 20-second task deadline during preparation; the two
root sustained cases hit the five-second no-progress checkpoint capacity
refusal. These are internal refusals, not Bazel timeout ceilings. The existing
isolated checkpoint partition passed in the same root job (23.086 seconds).
The original logs and BEP remain available in the
[crate job](https://prow.nowledge.co/view/gs/ci-cd-503413-prow-public/artifacts/native/pr-logs/pull/nowledge-co_hawdb/1277/pull-skein-bazel-test-crates/2114716414920101888)
and [root job](https://prow.nowledge.co/view/gs/ci-cd-503413-prow-public/artifacts/native/pr-logs/pull/nowledge-co_hawdb/1277/pull-skein-bazel-test-root/2114716414613917696).
Contention is a scheduling hypothesis; final-head remote execution must still
establish whether isolation resolves these failures. No production deadline,
caller retry, fixture assertion or target timeout is changed.

## Bf-Tree MVCC adapter (manual experiment)

| Family | Purpose and owner | Lane and known limits |
| --- | --- | --- |
| Adapter correctness and recovery | [`experiments/bftree-mvcc`](../experiments/bftree-mvcc/README.md); `cargo test --locked --manifest-path experiments/bftree-mvcc/Cargo.toml --all-targets --all-features` | Manual independent workspace, no CI. Snapshot/atomic-pair visibility, conflict/rollback, binary-key model, page splits/history/ranges, deep-version filtered chunks and tombstones, exact inclusive snapshot seeks, Hybrid continuation past a tombstone before zero-byte extensions, native-returned-record/row budgets, bounds/ownership, exact retry and recovered receipt-backed sparse updates/deletion/reinsertion, uncertain/unwind and subprocess crash replay. Comparison-kernel differential tests cover binary ordering, 0–160-byte lengths, pointer offsets, every mismatch position, prefixes and random pairs; head/separator tests cover fixed previews and valid binary fences. Shuffled variable-length binary keys and deep histories exercise actual native inner levels, retained generations and late gap writes. The default dependency remains unpatched. Both ignored children are exercised by parent crash tests. Process exit alone does not qualify power-loss safety. |
| Bounded batch reads | Same independent workspace, `src/index/batch.rs` and adapter regressions; `bench-advanced <new-journal> <layout> 512 24 prefix64 keep` under the global release profile | Manual only. Input order/duplicates, missing/binary/prefix/max-length keys, old/current snapshots, dense cursor positioning and sparse/deep-history fallback, carried encoded targets, complete budget refusal and snapshot/collector races. Reports separate dense/sparse/missing/duplicate scalar/batch request tails and observable wrapper work; cursor starts are not exact native root-descent counts. Ownership regression retains an incidental descriptor copy across final-handle close/reopen, while active snapshots and the next owner remain exclusive. |
| Snapshot-safe collection/checkpoints | Same workspace, `src/adapter/maintenance.rs` and `maintenance/tests.rs`; `maintenance-demo <new-journal>` and `bench-advanced ... collect` | Manual only. Read/write leases, fixed-horizon bounded passes, released-lease cursor catch-up, retained anchors/tombstones, old-writer conflicts, generation publication, exact old receipts read by captured WAL ranges, full-prefix verification and suffix-only index replay. Injected errors and 15 subprocess exit/layout boundaries cover durable/partial deletion and checkpoint publication. Checksummed invalid metadata, lost unacknowledged tails, torn/zeroed writes and reordered full blocks fail closed without repairing evidence. Device/filesystem power-loss behavior remains unqualified. Receipt evidence consumes the unchanged bounded journal; collection does not reclaim disk capacity. |
| Compile-time storage selection | Same independent workspace, `cargo test --locked --manifest-path experiments/bftree-mvcc/Cargo.toml storage_backend` | Manual only. A test-only ordered map and Bf-Tree open the same versioned and hybrid journals in both directions, including checkpoint rebuilds, retained snapshots, bounded scans, batch reads, tombstones and collection replay. A backend deletion failure after a durable collection requires reopen and replay. |
| Layout comparison | Same workspace, `bench <new-directory> 16 2` and `bench <new-directory> 512 24` under the global release profile; [paired scan driver](../experiments/bftree-mvcc/measurements/scan-20261024/measure.py) also covers `2048 48` | Manual only. Rotated fresh-process versioned/hybrid/COW comparisons with identical synchronized journal; current/old read and write percentiles, prepare/sync versus index-installation phases, reopen, journal and RSS. Paired scan cohorts retain all controls, journal hashes and host/compiler observations. Memory working indexes; not a production engine or out-of-memory benchmark. |
| Bf-Tree comparison probe | [Manual prepare/build/measure drivers](../experiments/bftree-mvcc/simd/README.md), `bench-shaped` and [results](../experiments/bftree-mvcc/measurements/simd-20261024/README.md) | Manual only, outside CI and the production dependency graph. Checksum-verified temporary upstream/word/NEON dependency copies, strict adapter Clippy and dev/release MVCC tests, shape/layout smoke cases, rotated three-way comparisons of short/common-prefix/spread keys with COW controls and journal-byte equality. NEON measurements require an eligible ARM64 host. Cross-target kernel metadata checks do not qualify native Windows/Linux behavior. |
| Internal-key structural probes | [Manual structural drivers](../experiments/bftree-mvcc/structural/README.md), `prepare.py`, `build.py`, `measure.py` | Manual only, outside CI/production dependencies. Checksum/commit/lock/profile-bound temporary upstream/head/compact/combined copies, full adapter tests and strict Clippy in checked/release profiles. Separate diagnostic copies count actual pivot bytes, preview equality/fallbacks and retained generations through owned mutation-path summaries; instrumented timings never qualify performance. Five matched repetitions rotate layouts, key shapes and workloads with COW controls, exact normalized transaction equality, full raw reports and host/compiler observations. Read-only old-format audit is evidence normalization, not a database migration. |

The experiment is binary-only, unpublished and excluded from library archives.
See its README for independent formatting/Clippy and demo commands. Its journal
and Bf-Tree dependency do not change canonical storage or production test scope.


## Windows native contract ownership

The native workflow runs seventeen independent Bazel shards and a separate strict
Cargo Clippy job. The original `Windows native contracts` check requires every
result to pass. See [Windows native CI](WINDOWS_NATIVE_CI.md) for the complete
selection/profile/count matrix, cache policy, cold-build costs and local replay.
The daily/manual abandonment lane remains separate and requires eight passing
cases with the selected 1/2/4/8-thread setting. No fuzz campaign is added.

## Query identity encoding

The existing `//crates/query:hawdb_query_tests` / GitHub Actions crates lane owns published
`q1`/`t1` vectors, length-prefixed UTF-8/NUL framing, zero/max-u16 version headers,
lowercase hex, and ASCII-only language canonicalization across borrowed canonical
names, mixed ASCII case, Unicode whitespace and preserved non-ASCII case.
Replay: `cargo test --locked -p hawdb-query --lib`. These extend the existing
normalization family without changing its feature matrix, profile or lane.
The separate manual [encoding allocation experiment](benchmarks/query_identity_encoding_2026_10_27/README.md)
records source-bound constructor/retained-byte and admitted-host controls;
its probe is unpublished and is not registered in CI.

## Request-owned Cypher identity

The root general unit lane owns `api::tests::query_observability::query_identity`.
Its ordinary and concurrent cases cover read/write parameter rebinding, cache
hits and disabled caches, enabled/disabled summaries, recovery from failed
observation to successful completion, exact current-text hashes across equivalent query
spellings, telemetry, and summary/slow-log behavior after execution and planning
refusals. Counter deltas after the two equivalent-spelling requests prove the
ordinary and concurrent read hit, disabled-cache no-hit and SET bypass paths.
The same lane owns `api::query_runtime::tests::prepared_query_identity_rejects_mismatched_transfer_and_records_current_text`:
text mismatch leaves the prepared identity available, failed observation hashes
the current text through fallback, and a matching transfer consumes it once.
Replay: `cargo test --locked -p hawdb --lib query_identity`.
No profile, timeout, feature selection or execution lane changes. SQL, EXPLAIN
and deferred retained-cursor observation keep their existing owners. The manual
[allocation probes](benchmarks/query_identity_2026_10_27/README.md) record ordinary
and concurrent facade requests separately from admitted-host controls; no new
CI benchmark target is registered.

## Borrowed statement-summary completion

The existing `//crates/system-sql:hawdb_system_sql_tests` / GitHub Actions crates owner
covers borrowed versus owned completion, disabled capacity, first-sample
retention across text/language/kind changes, UTF-8 truncation, failure recovery,
FIFO eviction and saturating counters. Replay:
`cargo test --locked -p hawdb-system-sql --lib statement_summary_tests`.
The root general unit identity family above covers ordinary and concurrent
facade integration, including telemetry and slow logs when summaries are disabled.
No test profile, feature selection, timeout or execution lane changes.
The Cargo-only `statement_summary_allocations` example is a manual host-owned
allocation control; it compares current owned/borrowed inputs, separately from
historical whole-query producers, and is not registered in CI. Build with
`cargo build --locked --example statement_summary_allocations` and run
`target/debug/examples/statement_summary_allocations 1000`.
The [allocation record](benchmarks/statement_summary_2026_10_27/README.md)
retains complete facade/component samples and admitted-host negative controls.

## Strict append preparation

- Existing storage unit owner: `//crates/storage:hawdb_storage_tests`, discovered
  by the GitHub Actions crate presubmit suite on PRs. The weekly Storage Platform Cargo
  job additionally runs these library cases on macOS and Windows.
  `append_table::tests::preparation` covers mixed DDL/caller/generated batches,
  sparse metadata overlays, deep-history old/new partitions, checkpoint-state
  restoration and exact recovered sequence gaps, late rejection atomicity and
  retry without consumed sequence values. The tests are deterministic and use
  the global checked profile. Existing append admission/exhaustion and
  durability/concurrency cases remain additional coverage.
- Manual measurements: `cargo bench --locked -p hawdb-storage --bench
  strict_append_prepare` uses the global release profile. Both key modes,
  one/64 rows, zero/1024 unrelated tables and zero/1024 live batches; 257 measured
  preparations per release case with exact output/source validation. No CI or
  scheduled registration. See [workload, results and limits](STRICT_APPEND_PREPARE_BENCHMARK.md).
  These are preparation timings without WAL synchronization, not committed
  throughput or durable p99 measurements.

### Resident read leases

`HawDBResidentReadLease` covers atomic graph/projection capture after execution
admission, shared generation charges, refusal, release-before-refund and continued
publication while readers retain old generations. The storage-model CI suite owns
the positive model. Its manual-only `TornPair`, `UnchargedRead`, `PinnedWait` and
`EarlyRefund` controls must each violate the intended invariant. Native snapshot
and report tests above establish the host correspondence; the finite model does
not establish allocator capacity bounds or throughput.

The existing Mem `app_read_snapshot_tests` and `read_execution` runtime lanes
also cover detached candidate search, hydration and retrieval: resident and
out-of-core readers keep the old graph/projection pair while writer publication
and fresh public helpers advance; admission callbacks retire old publications,
accept data updates and reject changed I/O requirements. Retrieval checks zero
admitted working/result ceilings and a successful bounded control. Report
observation checks both `match_return` and `text_graph_search` event kinds and
preserves worker errors separately from a missing callback or timeout.

### Windows power-loss partitions

The weekly Branch Power Loss lane gives head, root, WAL-sync and manifest cuts
one Windows job per durability policy. Consumer
publication, Search projection publication, deletion/GC, abandonment and vector
recovery have required sibling selections, plus a disjoint core remainder.
Linux/macOS retain the full 52-case suite.
`scripts/branch-power-loss-shard.py` derives selected tests from
Cargo's actual discovery and rejects missing/new automatic families, duplicates,
empty partitions or an incomplete union. Each artifact records complete discovery,
all partition membership and the selected test names. Recorder and configuration
checks remain in every Windows job; all fault schedules, assertions, features,
checked-profile settings, `--test-threads=1` isolation and 120-minute job ceilings
are unchanged. This trades repeated build/setup cost for completing independent
fault groups before the job ceiling. Source `83eab403` run 39959116101 stopped
inside the automatic manifest case at 120 minutes; that is incomplete coverage,
not a 120-minute fuzz campaign. Source `60f8b596` again reached that ceiling after
starting 10 of 12 manifest configurations. The policy split retains all twelve;
runtime coverage also checks all 48 configurations across the four cut families
and positive completion summaries. Final-source runtime durations remain required.

At `ad4eaab5`, the separate Windows root and candidate-WAL-sync cases also
exceeded the unchanged 120-minute ceiling. Complete source-bound job logs show
roughly 15--18 minutes of compilation/setup before those cases; progress reached
8/12 and 11/12 configuration starts respectively, without a Rust completion
summary. These starts do not establish completed coverage. Root and WAL-sync now
follow the manifest policy split, retaining both boundaries and all three
successive generations in each policy fixture. The shared qualification body,
physical plans, assertions, compiler profile and job ceilings are unchanged.
Automatic Rust discovery grows from five to seven tests, and full power-loss
discovery from 49 to 51; the runtime validator still requires exactly the same
48 distinct configurations and positive completion summaries for every selected
automatic test. Missing/duplicate configuration and completion controls remain.

At `a9f9e0ef`, all six policy-specific manifest/root/WAL-sync selections completed,
but the remaining mixed-policy head case exceeded the same 120-minute ceiling
in run 40249469385. Native check annotations confirm the job timeout; its partial
log contains 8/12 configuration starts and no Rust or automatic completion
summary. Starts are not completed coverage. Head now uses the same independent
policy fixtures, preserving both boundaries, all three successive generations,
the shared qualification body and every physical fault plan/assertion. Discovery
is eight automatic tests and 52 full power-loss tests, with exactly the same 48
configuration identities. Profiles, serial execution and job ceilings are
unchanged. Source-bound runtime completion remains required for both head jobs.

`//:power_loss_partition_script_test` and the platform job's preflight check
exercise actual selector output under simulated Windows default CRLF translation,
then interpret LF-delimited arguments as Bash does. Control files explicitly use
LF so filters and `--exact`/`--skip` reach libtest unchanged. The test also rejects
duplicate, missing, unexpected and empty discovery. It locates the selector through
Bazel runfiles when the test launcher is renamed, preserving direct Python usage.
Candidate `92681f67` exposed
this transport bug before the selected qualification cases could start; those
failed jobs are not recovery-test results.
Manual dispatch with `scope=power-loss` runs the same complete power-loss
platform matrix in a separate concurrency group, preserving an ongoing full run.
`scope=runtime` selects both runtime platforms in another independent group for
query/adapter changes. Partial runs do not qualify their skipped lanes.
Scheduled and default `scope=all` manual runs continue to include every lane.

### Parameterized PageRank persistence

`api::tests::pagerank` exercises score updates and clearing through bounded
parameterized Cypher in explicit transactions. The root general unit owner
retains first-duplicate input normalization, missing IDs, preservation of
projected entities without external IDs, null clearing, exact commit epochs,
one WAL batch and reopen values. Its input-normalization fixture validates the
whole input before opening a transaction, including invalid scores and labels;
it performs no graph reads or mutations. The old PageRank CRUD methods, helpers
and response/request DTOs are removed from test builds as well as production.
These runtime regressions remain CI-owned; local strict Clippy compiles them.


## Mem adapter concurrency qualification

The manual `mem_query_concurrency` Cargo/Bazel benchmark exercises the ordinary
Mem handle with multiple report writers and point, report or streaming readers.
It retains per-call intervals, acknowledgement observations, errors, actual
runtime CPU/cgroup limits and residency, and verifies successful writes after
reopen under default synchronous durability. Its optional sustained-reader mode
keeps readers active until every fixed-work writer finishes, with the original
reader iteration count as a minimum and a caller-enforced process timeout.
Fixed-work and sustained workloads are reported separately. The `qualification` feature adds
actual publication-owner wait/hold histograms, process-wide Rust allocation
requests and shared-runtime Cypher parse/preparation counters. The parser count
includes admission and unprepared execution; the planner count includes cache
lookup/binding and optimization on misses, including refused attempts. SQL and
standalone parser users are outside that observation boundary. Instrumented
timings are not ordinary release latency. See
[`MEM_QUERY_CONCURRENCY.md`](MEM_QUERY_CONCURRENCY.md) for identical baseline
porting, workload manifests, boundaries and missing acceptance evidence.

The existing root general `api::publication::` family owns histogram boundary,
completed-guard, failed-acquisition and unwind accounting tests. These are also
compiled without qualification instrumentation in the minimal library build;
only unit-test owners enable their counters automatically. No manual benchmark
or additional fuzz job is added to CI.


The native `process_memory_policy_contract` shared-reservation fixture refreshes
its synthetic RSS sample after both persistent handles finish opening, before
starting admission assertions. Slow Windows initialization must not accidentally
turn the reservation-accounting test into sample-expiry coverage; the dedicated
missing/unsupported/stale case retains its fail-closed assertions and zero-age
sample. No production freshness limit changes.


The root general `augmentation_jobs_lifecycle` and `augmentation_jobs_interrupt`
modules now execute bounded parameterized Cypher directly. Status eligibility is
in MATCH/WHERE, mutation is in SET or MERGE/ON CREATE, and multiple transitions
share an ordinary explicit transaction. Caller-only input normalization retains
duplicate input, empty-reason and finite-progress refusal coverage. Existing
missing/status-mismatch, no-op epoch/WAL and one-batch durable-reopen assertions
remain. The legacy CRUD adapters, storage scans and eight response/input DTOs
are removed. These fixtures remain in their existing CI owner; local smoke does
not replace those assertions.

The same root general owner retains `graph_meta`, `schema_migrations`,
`community_lifecycle`, `community_memberships` and `community_reads` through
ordinary bounded queries. Coverage includes MERGE creation versus existing
rows, sequential duplicate requests, read-your-own-writes, guarded updates,
missing endpoints, stable projected ordering, separate count/page statements,
plan-cache reuse, pinned reads, one-WAL-batch publication and exact reopen.
An additional existing-only schema-migration case requires unchanged epoch and
WAL bytes. Host-only ID/property/finite-value normalization retains refusal
coverage. Twelve database mutation adapters, the Mem entity-delete forwarding
method, two test read wrappers, their graph scans/response shaping and 48 DTOs
disappear; request helpers only attach parameters
and row/payload limits. The remaining business fixtures still need migration.


`knowledge_entity_batch_deletes` and the root Source/Skill/Thread deletion cases
use bounded parameterized IN predicates and DETACH DELETE directly. They retain
scoped nonmatches, duplicate input, missing IDs, projected-idless protection,
read-only refusal, incident-edge removal, unchanged unrelated nodes and one-batch
recovery. They no longer use generic entity-delete response DTOs or business
read helpers for their postconditions. Native CI retains the existing owners.

### Matched UNWIND relationship MERGE

The existing plan-cypher relationship-batch family also checks retained heap
ownership of the boxed command, nested mutation values and projection spare
capacity. The allocation-free scalar row marker adds no reachable heap. These
cases protect integration with the shared retained-plan admission contract.
Scalar row references use the same AST binding as read-only node-pattern
properties; both planner families and the root read/mutation regressions
protect their independent scope and lowering paths. Bare scalar row mutation
values remain limited to relationship MERGE; node CREATE/MERGE retain their
existing row-property-only binding and refuse unsupported scalar row values.

The existing root general owner (`//:hawdb_unit_general_tests`) runs
`api::tests::merge_relationships::matched_*`: exact projected member rows,
duplicate input multiplicity, missing/NULL/empty matches, ON CREATE retention,
all database/concurrent transaction result-budget refusals, full-batch input and
storage refusal, NULL relationship-property refusal, large endpoint fan-out
with pending property-subset matches, and embedded host count-guard rollback
followed by WAL reopen. The executor preflight family (`//crates/executor:hawdb_executor_unit_tests`)
counts one projected scan/index lookup per endpoint pattern, preserves
unlabelled all-node matching even with an empty named catalog label, and covers early
fan-out refusal before ID rewriting, empty pairs, host memory budgets and
cancellation. Storage's existing `id_in_mutation` family in
`//crates/storage:hawdb_storage_tests` retains the independent scan oracle and
checks ID-led property/label rechecks over 4,096 candidates and pending nodes.
The parser and plan-cypher crate owners retain the syntax and scope/refusal
checks. No carrier, feature matrix, timeout or CI lane is added. Local replay:
`cargo test --locked -p hawdb --lib api::tests::merge_relationships::matched_`
and `cargo test --locked -p hawdb-plan-cypher --lib relationship_merge_batch`.
See [the supported pipeline contract](CYPHER_DEFAULT_PIPELINE.md#bounded-relationship-mutation-input)
and [#1397](https://github.com/nowledge-co/hawdb/issues/1397).

### WAL record limit refusals

Commits over `max_wal_record_bytes` or `max_wal_batch_operations` fail with the
typed `HawDBError::WalRecordLimitExceeded` before anything is written
([#1797](https://github.com/nowledge-co/hawdb/issues/1797)). The root general
owner (`//:hawdb_unit_general_tests`) runs `api::tests::wal_record_limit`.
It checks the refusal on `Database` autocommit and transaction commit
(statements accepted, commit refused whole), concurrent autocommit and
optimistic/default transactions, and `EmbeddedStoreHandle::with_transaction`.
On each surface it confirms an unchanged commit epoch, that later writes and a
smaller value still commit, and that a reopen sees exactly the earlier commits.
It also covers the issue's ~16 MiB property under the default limit and the
typed batch-operation limit. The existing
`mutation_guards::wal_{batch_limit,record_byte_limit}_*` cases keep their
message checks. The binding owners pin the mapping:
- `bindings/ffi` `error_tests::wal_record_limit_is_delivered_as_its_own_kind`;
- `bindings/python` `errors::tests::wal_record_limit_is_a_non_retryable_execution_error_with_its_limit`.
No lane, feature matrix or timeout changes. Local replay:
`cargo test --locked -p hawdb --lib wal_record_limit`.
### Graph change commit epoch

The graph change commit epoch
([#1840](https://github.com/nowledge-co/hawdb/issues/1840)) is covered by the
root general owner, which runs `api::tests::graph_change_epoch`. It checks:
- relational DDL, rows and transactions leave the epoch unchanged;
- node, relationship-only, property, schema (node table, index) and delete
  commits advance it to their commit epoch;
- a reopen from a checkpoint taken after relational-only commits starts it at
  the checkpoint's commit epoch, so with no lost commits it never regresses,
  and WAL replay restores it exactly;
- pruning the search projection change log does not regress it;
- a guarded `ConcurrentDatabase` transaction commits despite a concurrent
  relational commit;
- a concurrent graph commit refuses that transaction with a typed, retryable
  `TransactionConflict` that writes nothing, and a retry succeeds; its key is
  the exported `GRAPH_CHANGE_COMMIT_EPOCH_CONFLICT_KEY` and
  `is_graph_change_conflict()` matches it;
- an unguarded transaction is unaffected, and a transaction's own graph writes
  do not count;
- append-only commits and an initial import without graph rows (import marker
  and relational rows only) leave it unchanged, and a clean reopen after that
  import never lowers it;
- after a forced group-commit durability barrier failure, the
  `ConcurrentDatabase` accessor and a transaction opened before the failure
  return the storage error, and a reopen reports it again;
- after a forced WAL apply failure, `Database` and `runtime_status` return the
  storage error, and a new `DatabaseTransaction` is refused;
- `EmbeddedStoreHandle` reports it in `runtime_status` and production status,
  supports compare-and-publish in `with_transaction`, and does not regress it
  across a clean reopen (no lost commits).

The readiness owner checks the JSON field. The checkpoint format is unchanged.

No lane, feature matrix or timeout changes. Local replay:
`cargo test --locked -p hawdb --lib graph_change_epoch`.

### Runtime admission refusals

Runtime governor refusals are the typed, non-poisoning
`HawDBError::RuntimeAdmissionRefused`
([#1815](https://github.com/nowledge-co/hawdb/issues/1815)). The root
general owner runs
`embedded_store::tests::resident_snapshot_admission_tests`. For each read that
pins the resident search projection, another owner holds the governor memory.
The tests check:
- with no memory left for the read's own request, the read is refused with
  `memory_saturated` and `retryable`, releases its admission, and succeeds
  once the memory is free, after which ordinary reads and writes continue;
- with memory left for the read's own request plus only half the published
  generation, the read is admitted without reserving the generation
  ([#1852](https://github.com/nowledge-co/hawdb/issues/1852));
- a bounded read held across a publication that replaces the generation
  charges the superseded generation, and the charge is released when the read
  ends.

The reads are typed search, document hydration, bounded read snapshots and a
`text_search`-seeded Cypher read. The search crate owner keeps the
`resident_snapshot` unit tests asserting the typed variant for a superseded
generation and the publication funding rules. The binding owners
pin the mapping:
- `bindings/ffi` `error_tests::runtime_admission_refusal_is_delivered_as_its_own_kind`;
- `bindings/python` `errors::tests::runtime_admission_refusal_is_a_retryable_execution_error_with_its_code`.

No lane, feature matrix or timeout changes. Local replay:
`cargo test --locked -p hawdb --lib resident_snapshot_admission`.

Refused local QoS background admissions are the same typed refusal
([#1926](https://github.com/nowledge-co/hawdb/issues/1926)). The QoS owner
`refusal::tests` (`//crates/qos:hawdb_qos_tests`) pins the mapping of every
`QosAdmissionCode` to `background_task_saturated`, the operation counts, and
which refusals are retryable: a deferral, and not a rejection or a request
larger than its limit. `background_disabled` maps to `CapabilityUnavailable`.
The root general owner `api::tests::qos_admission_refusals` drives every
`Database` background and scheduled-background entry point against a full
background state or scheduler. Each refusal must be retryable and leave the
handle unpoisoned and usable, and the same call must succeed once the capacity
is free. The existing per-family tests (`search_projection_*_facade`,
`external_content_artifacts`, `projected_graph_artifacts`, `schema_indexes`,
`background_maintenance`, `canonical_snapshot`, `graph_analytics`) and the
search-crate `tests::*_uses_qos_admission`/`*_defers_when_scheduler_is_full`
assert the typed variant with exact counts. The automatic checkpoint owner's
`denied_governor_recovers_without_another_write_or_host_checkpoint` checks the
typed governor denial. No lane, feature matrix or timeout changes. Local
replay: `cargo test --locked -p hawdb-qos --lib refusal`,
`cargo test --locked -p hawdb --all-features --lib qos_admission_refusals`.

### Typed task stops everywhere

Every producer reports a stopped runtime task as
`HawDBError::RuntimeTaskStopped`
([#1850](https://github.com/nowledge-co/hawdb/issues/1850)).
`//:typed_task_stops_test` runs `scripts/check-typed-task-stops.py` over the
production sources of the root, core, executor, search, relational, storage,
analytics, runtime-tokio and vector-projection crates. It fails on:
- a task check, started work unit or admitted allocation/processing operation
  whose `map_err` builds `Admission`, `Execution` or `Storage`;
- a named `CheckpointWorkError` conversion helper that does not preserve
  `stop_reason()`;
- a `Stopped(..)` or `Cancelled(..)` arm (bound name, `_`, `..` or struct
  pattern) whose body builds `Admission`, `Execution` or `Storage`, even from a prebuilt
  message.

`Storage` is allowed only through an explicit allowlist, which is empty today.
Since [#1857](https://github.com/nowledge-co/hawdb/issues/1857) the scan also
fails on:
- a point-free conversion of a task check that is not known to keep the stop
  typed;
- a `map_err` closure, typed or not, that formats its error into
  `Execution`/`Storage` without `HawDBError::or_stop`;
- a `Work(..)` arm that builds text.

Each exception sits in a commented allowlist with its reason. The scan blanks
whole `#[cfg(test)]` items (modules, functions, impls, types, `use`, `const`,
`static`) to their exact extent anywhere in a file. A `#[cfg(test)]` on a
field, statement or match arm blanks nothing, so it cannot hide the production
code that follows. Extents are measured with comments and the contents of
string, raw-string, byte and char literals masked out (lifetimes and loop
labels are not literals). Matches inside comments or literals are ignored.
Files declared as `#[cfg(test)] mod name;` (with or without `#[path]`) are
skipped.
`//:typed_task_stops_script_test` holds the scan's negative and positive
controls. They cover:
- multi-line closures and `to_string`;
- qualified and specially named work-error helpers, started work units and
  admitted allocation contexts;
- wildcard, rest and struct arms;
- a block arm that must not leak into the next arm;
- the `Storage` allowlist;
- skipped test files and trailing test modules. The checker also runs as the `typed-task-stops` prek hook. The
existing cancellation tests in search, executor, relational, storage and the
embedded runtime assert the typed variant. Local replay:
`python3 scripts/check-typed-task-stops.py` and
`python3 scripts/check-typed-task-stops.test.py`.

Storage cancellation sweeps for append tables, relational codecs, index
shadows, overflow roots and row-page roots cancel every observed CPU and I/O
unit and assert the internal `Stopped(reason)` variant before the public
`RuntimeTaskStopped` conversion. Publication sweeps additionally assert that a
pre-rename stop leaves authority unchanged, while a stop after the first
durable rename reports `PublishOutcomeUnknown`, retains an immutable artifact
prefix and can be resolved by reopen/retry. The focused row-page helper test
`publisher::checkpoint::post_rename_stop_tests::a_stop_after_the_rename_reports_publish_outcome_unknown`
guards the lost-reply conversion itself; the exhaustive publisher tests guard
state retention across later artifacts. These remain in the existing
`//crates/storage:hawdb_storage_tests` owner and lane. Ref
[#1856](https://github.com/nowledge-co/hawdb/issues/1856).

### Write transaction deadlines and cancellation

Write transactions under a caller `RuntimeTaskContext`
([#1821](https://github.com/nowledge-co/hawdb/issues/1821)). The root general
owner runs `embedded_store::tests::write_task_context_tests`. It checks:
- an already-cancelled or expired context is refused before admission, and the
  callback never runs;
- a deadline, and separately a cancellation, ends a wait for another writer's
  lock long before the lock timeout, while the lock holder commits undisturbed;
- a stop between statements, or after the last statement before commit, rolls
  everything back;
- a cancellation raised inside the commit, after its last task check (a test
  hook), does not interrupt it;
- after each stop the handle accepts writes and holds no admitted memory.

Every stop is the typed `HawDBError::RuntimeTaskStopped`. The binding owners pin
the mapping:
- `bindings/ffi` `error_tests::runtime_task_stop_is_delivered_as_its_own_kind`;
- `bindings/python` `errors::tests::runtime_task_stop_is_a_task_stopped_error_with_its_reason`.

No lane, feature matrix or timeout changes. Local replay:
`cargo test --locked -p hawdb --lib write_task_context`.

### Search projection staleness markers

Host-requested search projection markers
([#1809](https://github.com/nowledge-co/hawdb/issues/1809)). The root
general owner runs `embedded_store::tests::search_marker_tests`.
- On a resident projection, it marks both flags twice and checks the reasons.
  It covers idempotence, distinct full-reindex reasons and the latest
  metadata-repair reason, as reported by the returned freshness and by
  `runtime_status`. The markers survive a reopen, and a `ShadowReadOnly`
  handle reports them but refuses to write with the typed `HawDBError::ReadOnly`.
- With incremental out-of-core maintenance, the same marking survives a
  reopen, graph writes continue while marked, and a full rebuild into a new
  directory reopens unmarked.
- Empty, whitespace, multi-line, padded and over-long reasons are refused with
  `Semantic` before anything is written. So is a handle without a projection.

No lane, feature matrix or timeout changes. Local replay:
`cargo test --locked -p hawdb --lib search_marker`.

### Missing search projection refusals

A missing search projection is a non-poisoning `Semantic` refusal, not
`Storage` damage ([#1927](https://github.com/nowledge-co/hawdb/issues/1927)).
The root general owner runs
`embedded_store::tests::missing_search_projection_tests`. On a handle opened
without a projection, candidate search, knowledge retrieval, document
hydration, sampled recall validation and cleanup retry refuse with `Semantic`.
The handle is not poisoned and keeps serving graph reads and writes. An
incremental handle whose re-attach fails (its durable selector removed) keeps
serving its previous reader and reports the failure in `runtime_status()`
([#2117](https://github.com/nowledge-co/hawdb/issues/2117)).

No lane, feature matrix or timeout changes. Local replay:
`cargo test --locked -p hawdb --lib missing_search_projection`.

### Mutation RETURN

Kùzu-compatible `RETURN` after a mutation clause ([#1789](https://github.com/nowledge-co/hawdb/issues/1789), [#1794](https://github.com/nowledge-co/hawdb/issues/1794), [#1793](https://github.com/nowledge-co/hawdb/issues/1793)).
The root general owner (`//:hawdb_unit_general_tests`) runs
`api::tests::mutation_returns`: node and relationship `CREATE ... RETURN` over
properties, whole entities, expressions, aliases and `count(*)`/`count(var)`;
declared property `DEFAULT`s in the returned values; one row per matched pair,
no row and no write when MATCH finds nothing; refusals of unbound variables and
result modifiers with no write; output row/payload refusals that leave no
partial write on `Database`, explicit and concurrent transactions and
concurrent autocommit; transaction visibility and rollback; and WAL reopen.
Comma-separated independent node creation is covered by the
[node-list CREATE family](test-index/cypher-create-node-lists.md) (#2120).
`mutation_returns::delete` covers `DELETE`/`DETACH DELETE ... RETURN`: the
guarded orphan-entity cleanup returning `e.id` only for a match, `count(*)`
over several deleted rows and `0` without a match, deleted nodes returned
exactly as a prior read saw them (including a creation `DEFAULT`), relationship
delete returning the relationship and endpoints, refused shapes and a refused
connected `DELETE` that delete nothing, the same budget surfaces, transaction
reads of earlier statements with rollback, and WAL reopen.
`mutation_returns::budgets` checks that exceeding `max_result_rows` or
`max_result_payload_bytes` with RETURN rows is a typed
`ResourceBudgetExceeded` with no write on every surface, while a count stays
within a one-row result limit; for a relationship MERGE the refused statement
creates nothing and applies no ON MATCH update.
`set_and_unwind_merge_return_limits_are_typed_on_every_execution_surface`
([#1800](https://github.com/nowledge-co/hawdb/issues/1800)) extends these
checks to `SET ... RETURN` (single-pattern, and row-evaluated with `WITH` and
`ORDER BY`), to `UNWIND` relationship `MERGE ... RETURN`, and to `SET ...
RETURN` payload refusals; a `count(*)` stays one row. The `mutation_guards`
SET RETURN payload cases also assert the typed variant.
`mutation_returns::merge` covers node `MERGE ... RETURN` (created then
matched, ON CREATE/ON MATCH/following SET, `count(*)`, a creation `DEFAULT`),
relationship `MERGE ... ON CREATE SET ... ON MATCH SET ... RETURN` incrementing
only on match (with and without RETURN, a new match key not touched), the Mem
label-assignment shape with `LIMIT 1` staying idempotent, `SKIP`/`LIMIT`
selecting rows while every row is merged, refused shapes (float increment,
missing relationship variable, ON MATCH after UNWIND, ORDER BY, DISTINCT,
unbound variable, following SET) with no write, WAL reopen of ON MATCH state,
transactions, and budget refusals that apply no ON MATCH update on every
surface.
The cypher crate owns `create_followed_by_return_parses_as_a_pipeline`
(statement routing, unchanged plain CREATE/DDL forms) and plan-cypher owns
`create_return_binds_created_variables_to_summary_columns` (summary-column
bindings, count mode, refused shapes) and
`delete_return_binds_deleted_entities_from_the_pre_statement_state` and
`merge_return_and_relationship_on_match_bind_to_the_merge_command`; the
cypher crate also owns `merge_followed_by_return_parses_as_a_pipeline`. The
frozen plan corpora expect the empty `on_match_assignments` slot of
`MergeMatchedRelationship` without rewriting their records. The executor dispatch fixture covers the
`MutationReturn` operator. No carrier, feature matrix, timeout or CI lane is
added. Local replay: `cargo test --locked -p hawdb --lib mutation_returns`,
`cargo test --locked -p hawdb-cypher create_followed_by_return` and
`cargo test --locked -p hawdb-plan-cypher create_return` and `... delete_return`. See
[the pipeline contract](CYPHER_DEFAULT_PIPELINE.md#mutation-return).

### Property mutation query fixtures

The property mutation cases in `src/api/tests.rs` and
`src/api/tests/knowledge_property_batch_mutations.rs` now use ordinary bounded
Cypher (five rows / 4 KiB per statement), fixed property names and explicit
transactions for batch writes. Input normalization only checks that a requested
assignment exists. Filtering and id matching stay in Cypher. Coverage preserves
invalid syntax, missing/filtered targets, idless protection, no-op epochs,
read-only refusal, exact changed/unchanged values and one-batch WAL/reopen.
The existing `//:hawdb_unit_general_tests` partition in the root GitHub Actions lane
owns execution; local lint compiles the cases but does not replace runtime
results.

Memory dedup-review fixtures use the same bounded request boundary, parameterized
IN matching and one explicit transaction/WAL batch. The root API lane retains
duplicate/missing/idless, empty-id and integer/string timestamp replay coverage.

Memory metadata fixtures retain omitted-timestamp versus explicit-timestamp
behavior, first-input duplicate precedence, missing/idless targets and durable
one-batch replay through fixed bounded SET statements in the same root API lane.

Memory content fixtures assert all 13 fields after a bounded parameterized SET,
first-input duplicate precedence, missing/idless protection and one-batch reopen.
Host input validation retains empty-id/unit/extraction and finite numeric checks.
The general root partition owns these migrated cases.

Memory access fixtures preserve repeated-touch increments, optional click/dwell
fields, negative-dwell refusal and one-batch replay using arithmetic SET
statements. Missing targets return no rows; host normalization does no graph
aggregation. The general root partition owns these migrated cases.

The memory decay refresh fixtures retain first-input deduplication, missing and
idless target protection, optional-confidence preservation, finite-number input
validation, exact values and one-batch reopen through bounded Cypher. Their
execution remains in the existing root API partition.

Lifecycle fixture corrections retain the original root cases: MERGE statements
are followed by bounded identity/value reads inside the same explicit
transaction; ordinary CREATE/DELETE statements use before/after state and
committed delete counts rather than expecting immediate projected rows.
Community summary presence and ordering use existing CASE predicates. The
fixtures retain identity, idempotence, no-op epoch/WAL and reopen assertions.

Normalized-space move fixtures use fixed Thread/Memory statements with
CASE-normalized source predicates, target exclusions and identity-property
matching. They preserve duplicate/missing/filtered targets, unchanged storage
identities, optional timestamps, retry no-op epochs, invalid property syntax and
one-batch WAL/reopen in the existing root API partition.
## License hook and subprocess lease handshake

- `scripts/check-license-headers.test.py` is a pinned-HawkEye fixture
  check for full/SPDX forms, Python/Shell shebangs, excluded/unsupported files,
  Go line headers/build constraints, MoonBit sources/interfaces/manifests,
  exact-name `pkg.generated.mbti` exclusions at root and nested paths while
  similarly named `.mbt` sources and other `.mbti` files remain checked,
  generated output/dependency exclusions, historical benchmark evidence,
  mixed valid/invalid batches, wrong owners/licenses and byte preservation.
  The staged-file hook uses the same HawkEye rules for both header templates.
  `.github/workflows/license-headers.yml` runs these fixtures and the full-tree
  wrapper audit on pull requests to `main` and pushes to `main`; the same
  fixtures can also run locally with pinned HawkEye on PATH.
- `//crates/storage:hawdb_storage_tests` owns the cross-process directory lease
  case `ownership::tests::rejects_lease_held_by_another_process`. The child keeps
  the lease until a parent pipe notification, avoiding its former ten-second
  self-expiry under CPU contention. Parent exit closes the pipe; the ordinary
  finite test deadline remains the outer bound. Native Cargo/Windows ownership
  lanes retain the same exclusion assertion.

## Native Go shared-library runfiles

`//bindings/go:hawdb_go_tests` resolves the single runtime file exposed by
`//bindings/ffi:hawdb_ffi_runtime`. The projection reuses the existing Rust
cdylib output and preserves its runtime runfiles; it creates no compilation or
copy action. The original `//bindings/ffi:hawdb_ffi` still provides the complete
linker outputs, including the Windows `.dll.lib` import library. Passing that
multi-file target to `rlocationpath` fails Windows analysis before Go executes.
Existing Go TestMain resolves the path through the runfiles API (including
Windows manifests) and actual bindings tests exercise dynamic loading on all
three native CI platforms. Windows uses the bindings feature profile and fresh
Go test results; the Unix native binding jobs retain their existing profile.

The native feature inventory audit also requires the independent telemetry
Bazel spec and lock to match the workspace Cargo.lock package version, source
and checksum. Update them together when upgrading the optional dependency.

### Memory lifecycle and evolution queries

`api::tests::memory_lifecycle` retains the ten lifecycle/latest/EVOLVES cases
previously in the root API module, owned by the same root general GitHub Actions partition.
Bounded parameterized SET/CREATE statements and explicit transactions preserve
first-input duplicate handling, scoped nonmatches, missing/idless endpoints,
exact property values, commit epochs and one-batch WAL/reopen. Input-only
validation covers empty identifiers/state/relation and non-finite confidence
before any database effect. The three database mutation adapters, twelve DTOs
and final two Mem business forwarding methods are removed. Transaction and
maintenance admission remain independent typed capabilities.

### Skill lifecycle and source queries

`api::tests::skill_lifecycle` retains eleven runtime cases from the root API
module in the general GitHub Actions partition. Fixed bounded SET statements cover usage,
optional success rate, metadata and lifecycle field groups. MATCH/MERGE/ON CREATE
keeps source relationships idempotent, including stable identities/timestamps
and unchanged WAL/epoch on retry or missing endpoints. Explicit transactions
retain the single WAL batch and exact durable-reopen checks. Input normalization
checks identifiers, lifecycle fields, nonnegative use count and finite bounded
success rates. Four business adapters and fourteen DTOs are removed; their
obsolete compile-only Skill DTO re-export identity assertion is removed too.

### Thread lifecycle and cleanup queries

`api::tests::thread_lifecycle` moves fifteen existing runtime cases from the root
API module into the same general GitHub Actions owner. Fixed bounded queries preserve
optional metadata timestamps, first-input duplicate handling, message counts
with newer-timestamp protection, repeated CONTAINS edges versus distinct deleted
messages, compaction endpoint/idless protection and exact/cascade identity
selection. Predicates and graph traversal remain in Cypher. Explicit transactions
and bounded reads verify affected counts, no-op epochs, unchanged survivors,
single WAL batches and exact reopen. Five business methods, fifteen DTOs, their
graph-inspection helpers and four old test read wrappers are removed.

### Label lifecycle and transfer queries

`api::tests::label_lifecycle` retains twelve root general cases through ordinary
bounded parameterized requests. Fixed SET/DELETE statements cover omitted
fields, duplicate input, missing/idless targets, exact/all label deletion and
surviving endpoints. Transfer candidates are selected, filtered and deduplicated
by Cypher; the host only binds each selected identity into an exact MERGE within
the same explicit transaction. Coverage preserves duplicate source edges,
space refusal, protected idless memories, existing relationship identity and
properties, retry no-op epoch/WAL, single-batch recovery and exact reopen. Four
business methods, twelve DTOs and their graph-scan helpers are removed. The
entity-label read fixture migration is described below.

### Entity label read queries

`api::tests::entity_labels` retains four existing root general cases using one
public read transaction and bounded parameterized requests. Separate entity
lookup and label pages distinguish a missing entity from a found entity with
no labels; Cypher owns ordering, projection and LIMIT. The same pinned reader
preserves three cache hits on repeat, future-property projections and stable
epochs. Malformed label/property syntax and empty normalized identities refuse
without WAL changes. Two business read wrappers, their handwritten result
shaping and eight DTOs are removed, completing removal of the test-only
lifecycle DTO module. Runtime execution remains in the root general CI owner.

### Source lifecycle and metadata queries

`api::tests::source_lifecycle` retains six root general runtime cases through
fixed bounded requests. Cypher predicates enforce current lifecycle state and
external identity; optional chunk assignments use a separate statement. Host
normalization validates identifiers, states and nonnegative chunk counts and
retains first-input duplicates without graph inspection. Assertions preserve
filtered/missing statement rows, empty commit output for SET RETURN, idless
protection, omitted fields, timestamps, one WAL batch and exact durable reopen. Two business methods and eight mutation DTOs
are removed. Source count, parsed/revision and label adapters remain separate
migration work.

### Source parsed metadata queries

`api::tests::source_parsed_metadata` retains three root general cases with bounded
parameterized SET statements. Base parsing fields and optional detail/path
assignments remain separate statements in one explicit transaction. The cases
preserve full versus omitted fields, empty file paths, missing/idless targets,
first-input duplicates, exact timestamps/content, validation before WAL and
one-batch durable reopen. One business adapter, four DTOs and the assignment
factory disappear; no executor feature or runtime test ownership changes.
Invalid-input coverage compares against the captured initial epoch, which may
include persistent bootstrap work.

### Source revision edge queries

`api::tests::source_revisions` retains three root general cases using bounded
parameterized endpoint reads and CREATE statements. Missing and idless source
identities create no relationship; ordinary explicit-transaction CREATE returns
no provisional rows, and commit/readback verifies the exact edge count and
properties. Input rejection preserves WAL/epoch, while two valid creates retain
one WAL batch and exact endpoints, timestamps and default properties on reopen.
One business adapter, four DTOs and its relationship-request factory are removed.

### Parsed Source creation queries

`api::tests::source_parsed_create` retains three root general cases through fixed
bounded MERGE/ON CREATE statements. Existing identities and repeated batch input
preserve original nodes/properties; three source formats retain exact input and
default fields. Pure input validation rejects missing fields, negative size and
nonpositive version before WAL changes. Explicit transactions preserve one WAL
batch, creation flags and complete durable-reopen contents. One business method,
four DTOs and the typed entity-create factory are removed.

### Source label relationship queries

`api::tests::source_labels` retains six root general cases through bounded
parameterized MERGE/ON CREATE and DELETE. Exact endpoint predicates protect
missing/idless sources and labels; repeated/existing associations retain
relationship identity and original properties. Staged pair reads, commit counts
and exact readback cover selection and survivors. Invalid inputs leave WAL and
epoch unchanged; both write families preserve one batch and durable reopen,
including retained endpoint nodes. Two business methods and eight DTOs are
removed with their typed relationship factories and validators.

### Source memory-count queries

`api::tests::source_memory_count` retains three root general cases with bounded
point calculations followed by fixed SET in the same explicit transaction.
Cypher computes increments and floor decrements; the host only binds computed
values. Repeated inputs observe earlier staged counts, NULL starts at zero and
missing identities produce no candidate. A nonnumeric stored count refuses its
query while prior staged changes remain committable. Invalid input preserves
WAL/epoch; two source updates retain one batch and exact reopen. One business
method, four DTOs and the graph-side aggregation helpers are removed.
Arithmetic stays in WITH/RETURN stages outside CASE branches, with a numeric
operand check before clamping. Increment clamps the base to `i64::MAX - delta`
before addition; decrement clamps the base to zero before adding its negative
delta and floors the result, preserving MAX/MIN boundary coverage.

### Source-reference cleanup queries

`api::tests::source_reference` retains its five root general cases. The three
mutation cases now use bounded parameterized CREATE/DELETE and candidate reads,
removing the cleanup adapter, three DTOs and three generic create-fixture calls.
Selection stays in Cypher; committed counts and exact survivor identities cover
reference isolation and retained nodes. Empty/whitespace references refuse
before WAL changes; setup-close/reopen-cleanup preserves one delete batch and
exact durable recovery. Existing pinned read/cache and delete-guard cases stay
in the same module and CI owner.

### Crystal source association queries

`api::tests::crystal_source` retains two root general cases through fixed bounded
MERGE and same-transaction reads. The cases preserve numeric finite input checks,
missing endpoints, exact relationship identity/properties, create versus retry
outcomes, unchanged epoch/WAL on retry and one-batch durable reopen. Two DTOs
and the business mutation adapter are removed without changing the CI owner.

### Entity creation and update queries

`api::tests::entity_writes` retains thirteen root general scenarios using bounded
fixed MERGE, SET and exact projections. The tests distinguish ON CREATE from ON
MATCH, preserve existing identity and properties, deduplicate batch inputs, reject
invalid syntax/identity before WAL, refuse read-only mutations and retain one
transaction batch with exact reopen values. The idless case exercises the
external-id predicate on an update; internal projected identifiers cannot select
that mutation. Four adapters, ten DTOs and dynamic statement factories disappear.
The obsolete compile-only identity assertion for the removed entity-create DTO
is removed separately from the thirteen runtime scenarios.

### Relationship deletion queries

`api::tests::{knowledge_relationship_deletes,knowledge_relationship_batch_deletes}`
retain six autocommit and seven explicit-transaction scenarios through fixed
bounded DELETE and projection queries. Endpoint/property/scope predicates stay
in Cypher; missing endpoints, preserved nodes, partial scope matches, read-only
refusal, invalid syntax before WAL and one-batch reopen remain covered. The
idless fixture retains a real edge to prove an internal projected identifier
cannot delete it. Four mutation adapters, seven DTOs and the dynamic deletion
statement builder are removed. The obsolete compile-only identity assertion for
the deleted DTO disappears separately; runtime root general ownership is unchanged.

### Relationship property update queries

`api::tests::knowledge_relationship_updates` retains nine root general scenarios
through bounded SET and projection queries. Relationship properties and source
scopes remain Cypher predicates; exact assignments, missing/idless endpoints,
filtered no-ops, invalid/empty SET, read-only refusal and one-batch durable reopen
remain covered. The idless case includes a real relationship whose weight must
remain unchanged. Four adapters, seven DTOs and their dynamic SET builder are
removed; non-returning SET results are verified through commit and readback.

### Relationship creation and merge queries

`api::tests::{knowledge_relationship_create_upserts,knowledge_relationship_batch_creates}`
retain ten and six root general cases through bounded CREATE/MERGE and fixed
readback. The cases preserve exact endpoint/property values, missing/idless
protection, source/target scope predicates, repeated MERGE identity/properties,
read-only refusal and one-batch durable reopen. Four fixture calls in two existing
storage-recovery/statistics cases also use bounded CREATE; their out-of-core,
checkpoint, cache/spill and exact-statistics assertions retain their CI owners.
The last eight business mutation methods and fourteen DTOs are removed, along
with the test-only analytics DTO module and handwritten mutation graph inspection.
Read adapter migration and final runtime qualification remain separate work.

### Entity and property query fixtures

The four entity-read cases and six former root batch/property cases now share
`src/api/tests/knowledge_entity_reads.rs`. Scope predicates and property
projection execute in fixed parameterized statements. Separate candidate and
visible phases share one snapshot and explicit cumulative output budgets;
caller-slot shaping does not filter or traverse the graph. Cache cases inspect
the snapshot cache (one template per statement), including separate exact and
scoped templates. Missing identities, filtered identities, null properties,
request order and exclusion of unselected payloads remain covered.

The entity-detail case moves from the removed legacy lookup helper into that
module, retaining exact distinct-neighbor and relationship counts. Its obsolete
malformed legacy-DTO decoder unit is removed with the decoder. The navigation
cases retain missing-identity and idless-node coverage through explicit external
or internal identity queries; the implicit facade fallback is removed. Two
existing out-of-core cases retain checkpointed entity/property reads and digest
corruption refusal. These cases remain in the existing root general CI lane.
Six read extension methods, eleven DTOs and the test-only mutation DTO module
are removed; fourteen other read wrappers still require migration.

### Crystal query fixtures

Nine existing root cases move to `src/api/tests/crystal_reads.rs`. Fixed queries
own key ranking, cursor predicates, limits, community grouping, distinct source
counts, visibility ordering and default-value projections. Detail/page counts
use separate statements on one snapshot with a cumulative row/payload budget.
Invalid key/cursor combinations and empty/null community scopes remain caller
validation. Cache assertions account for separate count/page templates and the
snapshot cache. All field, path-multiplicity, pagination and read-only epoch
checks remain in the root general CI lane. The three legacy wrappers, twelve
DTOs and host-side graph-result sorting/truncation helpers are removed.

### Community query fixtures

The existing two visibility and four memory cases retain their files and root
general CI owner. Visibility uses a bounded optional match and separate entity
count, preserving entities without memories, label isolation, default latest
flags, deterministic ordering and two-template cache reuse. Memory reads use
fixed mentioned/ranked/direct statements with query-owned scope/unit/crystal
predicates, distinct entity aggregation, ordered entity IDs and bounded output.
The main three-phase case shares one snapshot and cumulative budget. Mixed
sources remain separate named phases rather than a host-side graph merge.
All existing field, missing/default, rank, invalid input and cache assertions
remain query fixtures. Shared scope validation only normalizes caller input.
Two read wrappers, ten DTOs and their handwritten join/filter/sort helpers are
removed; navigation wrappers remain for the next migration.

### Induced-edge query fixtures

The two existing induced-edge cases move from `knowledge_navigation.rs` to
`induced_edge_reads.rs` under the same root general CI owner. Parameterized
identity, edge-count and ordered-page statements share an immutable snapshot
and explicit cumulative row/payload budget. Queries own endpoint membership,
strength/confidence/default selection, sorting and LIMIT. Caller missing-slot
shaping only consumes selected identity rows. Exact endpoints/types/strengths,
outside-node exclusion, total count independent of page size, repeat-cache hits
and invalid empty input remain covered. One wrapper, three DTOs and the legacy
host-side graph filtering/sorting helpers are removed.

### Relationship read query fixtures

Three existing navigation cases move to `relationship_reads.rs`. Separate seed,
scope and bounded relationship-page queries retain caller order, missing and
filtered seed distinctions, edge properties, unknown relationship-type empty
results and snapshot cache reuse. The scoped phases share one snapshot and
cumulative row/payload budget. The unknown-type fixture now asserts an existing
seed plus an empty edge query rather than the deleted facade's synthetic zero
seed counters. An existing out-of-core case additionally checks both exact edge
types and targets before checkpoint. The same root general CI lane owns these
cases. Two wrappers, four DTOs and legacy empty-group synthesis are removed;
shared traversal internals remain until neighbor/path/subgraph migration.

### Neighbor and dense navigation query fixtures

Five existing navigation cases move to `neighbor_reads.rs`, retaining explicit
internal identity for idless nodes, one/two-hop edge identities and properties,
incoming/outgoing matching, unknown types, normalized scope, missing seeds,
LIMIT 0 and deterministic limited pages with cache reuse. Fixed hop statements
replace the old host traversal; the main traversal phases share a cumulative
snapshot budget. An empty unknown-type result remains valid after the delivered
row quota is consumed. Fixture creation now uses ordinary queries.

The dense fixture still creates exactly the dense-adjacency threshold and
checks the physical group's layout, node, degree and untyped group enumeration.
Typed/untyped ordinary profiled reads return every exact relationship and target
under explicit output limits; distinct-neighbor count plus the seed retain the
subgraph cardinality check. The deleted facade's reason DTO/string fields are
not claimed as ordinary query-report fields. Existing out-of-core checkpoint
and reopen neighbor reads now use fixed statements, including exact target and
weight checks. These cases remain in the root general CI lane. Two wrappers,
three DTOs, their traversal helpers and one obsolete compile-only DTO re-export
identity assertion are removed; path/subgraph fixtures remain to migrate.

### Crystal key-ranking parser regression

`crystal_key_ranking_preserves_exact_prefix_and_contains_order` exercises both
Crystal projections with a Unicode key and conflicting importance/lexical
orders. It keeps exact matches before prefixes before contains matches, excludes
non-Crystals, and checks the cumulative six-row snapshot budget. Prefix ranking
uses `left(id, $key_chars) = $key` because `STARTS WITH` is a WHERE predicate,
not a supported CASE condition. The existing two failing Crystal CI fixtures
retain their result and cache assertions. The root general CI lane owns these
ordinary-query runtime checks.

### Final path and subgraph query fixtures

All six path/subgraph runtime cases in `knowledge_navigation.rs` now execute
fixed parameterized statements. Endpoint identity, one/two-hop paths, both
edge types, wrong direction, unknown types, source/target scopes, LIMIT 0,
zero allowed hops, missing endpoints and snapshot cache reuse remain covered.
Node pages use bounded zero-to-two-hop expansion; edge pages restrict both
endpoints to the query-selected node IDs. Host code only passes those selected
IDs to the next statement. The main path/subgraph phases share cumulative
snapshot budgets and assert exact identities, relationship types/properties
and commit epochs. All fixture creation uses ordinary queries.

These are bounded query fixtures, not a replacement generic BFS adapter.
Retired facade diagnostics and synthetic unknown-type node counts are removed;
an explicit seed lookup still distinguishes an existing seed from an empty
relationship result. Four wrappers, their request/output/diagnostic models,
legacy traversal/decoding/filter helpers, the test-support trait and both
re-export modules are removed. The obsolete contracts and facade fallback-enum encoding
units are removed with their enum; all six graph runtime cases remain in the root
general CI lane. Production retrieval retains its outgoing/incoming dense
adjacency reports using the existing storage directions directly.

The final navigation fixtures use scalar CASE comparisons for parameterized hop
bounds. Bare WHERE parameter predicates support equality/null checks, not ordered
comparisons. Bidirectional one/two-hop checks use fixed one-hop edges per pattern.
These syntax repairs retain
all exact-result, missing-endpoint, zero-hop and exhausted-budget assertions.

### Query-first concurrency review regressions

PR #1194 review repairs extend the existing root, search and Tokio test owners;
no execution lane, profile, timeout or discovery filter changes. Root autocommit
coverage pins a data writer before execution, publishes a new graph label, then
checks catalog/data preservation through checkpoint and reopen; UUID predicate
locks use the storage column type, and constraint/configuration changes reject
stale preparation. Embedded and Tokio cases cover execution that fits capacity
only after retained preparation is released. Search cases cover admitted lazy
resident RaBitQ reuse and refusal before allocation. Mem incremental maintenance
retains its reader/configuration after a descriptor refusal and retries on the
same handle. Query profiles count delivered SKIP/LIMIT rows once. Migrated route
fixtures execute repeated MERGE and missing/NULL assignments; parameter-only
normalization tests are named explicitly and are not database coverage.

These regressions run in the existing required Cargo/Bazel root/crate CI suites.
Local-only verification remains the Shiro regression/smoke targets and the short
MVCC campaign documented above.

The query-first review regressions also cover Mem report/stream admission when
execution fits but retained preparation does not, and route qualification
statements that exceed explicit row or payload ceilings. These live in
`src/embedded_store/read_execution.rs` and `src/graph_route_evidence_tests.rs` under
the existing root library test targets.

### Pinned full-scan input cost

The optimizer relational unit target (`//crates/optimizer-relational:hawdb_optimizer_relational_tests`;
`cargo test --locked -p hawdb-optimizer-relational --lib`) owns candidate-cap
independence, snapshot-size monotonicity, selective covering-index selection,
and unchanged point/default-context controls. These are checked-profile unit
cases in the existing crate lane; no fixture, feature matrix, timeout or
execution lane changes. See [the cost model](OPTIMIZER_COST_MODEL.md).

The proposed [cost qualification protocol](specs/OPTIMIZER_COST_QUALIFICATION_SPEC.md)
and [development plan](OPTIMIZER_COST_QUALIFICATION_PLAN.md) describe future
candidate-plan latency, cardinality diagnosis and coefficient-validation
coverage. The manual workload prerequisite now has concrete owners:

- `//tools/query-workloads:legacy_tests`: 2,160 frozen Cypher/SQL records from
  `37c0c50ec` (campaign v6, including scalar regex), protecting original seed/index and oracle-input mappings.
- `//tools/query-workloads:query_workloads_tests`: bounded, typed recursive
  SQL generation, deterministic replay and supported syntax combinations;
  independently enumerated directed CE populations, NULL counts and join
  multiplicities (64/128 rows, 77 cases), plus the 20-case compressed graph
  statistics inventory and complete-read query skeleton controls.
- `//tools/query-lab:query_lab_tests`: template/recursive execution on identical
  fixtures, complete typed replay with NULL/multiplicity, parse/output-refusal
  negative controls, setup failure denominators and frozen same-snapshot cost
  sampling (three warmups/fifteen measurements). These small fixtures use the
  ordinary checked profile; release baselines are explicit manual commands.
  CE controls additionally cover directed fixture truth and replay, zero/partial
  observation accounting, missing/failed case denominators, duplicate/foreign
  evidence refusal, A/A pairing and injected estimate/result/access changes.
  They validate diagnostic classification, not a global Q-error performance gate.
  The graph adapter also checks frozen fixture counts, same-execution
  cost/operator evidence, pinned replay and refusal of early-stop skeletons.
  The phase-1 cost proof executes ordinary, TopN and Sort-plus-Limit plans on
  one pinned Cypher snapshot, compares complete ordered results and retains raw
  costs, immutable policy identity, physical properties, cardinality estimates
  statistics decisions, complete fingerprints and bounded work usage. Fresh
  equal per-candidate deadline/work scopes remain constrained by one cumulative
  campaign context; the root regression reverses candidate order at the exact
  individual work allowance and proves all three complete while the campaign is
  charged for their sum. Replay rejects stale fingerprints and duplicate,
  missing or over-limit inventories. The phase-1 report protocol explicitly
  excludes source/build attestation, timing and regret, which remain unavailable.
  Root `api::tests::optimizer_proofs` also owns automatic batch-clock sharing,
  clock-function/parameter-map parity, caller-pin preservation, reversed replay
  and stale-clock refusal under the existing CI root lane. Shiro's existing
  optimizer qualification tests cover unpinned candidate clock sharing,
  deterministic clock replay, named-plan
  controls and error-versus-agreement classification. Its generated
  `temporal_case` family now checks seeded-clock candidate results against an
  independent NULL/duplicate/pagination model, including per-row timezone
  reads and empty input; editable capability replay retains the seed and clock
  derivation. Replay: `cargo test --locked --manifest-path tools/shiro/Cargo.toml
  --lib temporal_candidate_models` and `--lib clock_reading_variants`.
  No existing case mapping, feature, profile, timeout or lane is removed.

  The local Shiro optimizer qualification lane also checks generated
  bounded-order cases with ties, NULLs, pagination and empty inputs. It
  verifies the two forced physical pagination operators on one pinned
  snapshot and rejects duplicate or swapped plans even when ordered results
  agree and the baseline comparisons show diversity.
  Replay with `cargo test --locked --manifest-path tools/shiro/Cargo.toml
  --lib generated_bounded_order` or `shiro qualify bounded-order --seed 7
  --case-index 1`.

All three are included in local `//tools/shiro:shiro_tests`; no ordinary CI,
schedule, profile override or performance gate is added. Cargo replay uses
`cargo test --locked --manifest-path tools/query-workloads/Cargo.toml` and
`cargo test --locked --manifest-path tools/query-lab/Cargo.toml --all-targets`.
See [query-lab](../tools/query-lab/README.md) for frozen manifests, exact CLI
replay, cooperative-budget limits and the unqualified ordinary-plan baseline.
Existing Shiro oracle suites and CLI controls remain intact. Candidate-plan
qualification across all four families and coefficient promotion remain pending.

`cost_measurement::tests` additionally owns the separate paired bounded-order
diagnostic: bounded manifests, explicit unsupported-family inventory, complete
typed result/snapshot/identity parity across the 3-warmup/15-sample schedule,
NULL/duplicates, offset/wide output and empty results, equal-plan deduplication,
reliable inversion controls and refusal of missing/failed/zero-duration regret.
The existing embedded qualification entry point exposes preparation and
execution/materialization durations without changing ordinary query execution.
Replay with `cargo test --locked --manifest-path tools/query-lab/Cargo.toml
cost_measurement -- --test-threads=1`. Actual performance uses the repository
release profile and Cargo's compiled source receipt through `cost-measure`;
Bazel/checked runs remain correctness controls. See the query-lab README for
the bounded cohorts and unimplemented adapters. No CI lane or timeout changes.


## Embedded architecture ownership (#1222)

- `//:hawdb_storage_language_boundary_test` checks both normal Bazel dependency
  paths from storage to Cypher syntax and plans; Cargo metadata checks the same
  normal closure. It belongs to the existing root unit suite.
- Existing storage units own `canonical::node_label_cursor` and
  `store::projection_full_source::tests`: complete label synopses, absent labels,
  sparse IDs in scoped and whole-database sources, overlapping labels, pinned
  checkpoint/delta/tombstone membership,
  cancellation, corruption and sticky budget/IO/memory refusals. Existing
  checkpoint accumulator cut/retry tests also cover resumable label inventory.
  Label Bloom cardinality cases compare one and 4,096 propertyless nodes with
  one or three distinct labels in ordinary and admitted flushes, including
  persisted descriptor round trips. Repeated labels retain the original memory
  allocation. A distinct-label insertion case cancels at every work-unit cut
  across two bounded shift blocks, then resumes without duplicate keys or leaks.
  Descriptor admission is checked before both matching and Bloom-negative
  decisions with cold and warm serving caches. Resident batches retain one
  pinned COW iterator per step and check cancellation between every delivered row.
- Existing default/minimal `hawdb_mvcc_staging_session` targets own the four
  `registered_consumer_defin` cases: canonical version/scope identity, graph/SQL
  catch-up and complete rebuild equality, target-version refusal/reopen, original
  owner retention, cancellation and conflict. No fixture or deadline is reduced.
- Ordinary query regression tests migrated on main in PR #1194 stay in their
  existing root partitions. Splitting API/embedded-owner implementations into
  private responsibility modules preserves their public facade identity and
  ordinary query execution; no captured-response replacement corpus is added.
- The manual storage `projection_label_source` and root `consumer_publication`
  benches report scan work/time and foreground latency/successful watermarks.
  The optional capture-before-writers schedule uses bounded setup handshakes
  outside measured transaction/preparation/construction intervals; it adds no
  rate limiter and changes no progress threshold. See the [source-bound
  controls](benchmarks/architecture_2026_10_24/README.md). No fuzz lane is added.


PR #1240 descriptor-admission follow-up retains the existing storage owner.
The label cursor reuses admitted checkpoint descriptor traversal; three new Rust
cases cover cold/warm serving caches and Bloom-positive/negative decisions under
tiny and exhausted concrete memory. They also check memory-before-IO refusal,
no denied descriptor progress, no shared-reader poison, prompt pruned-lease
release and selected descriptor/payload ownership after task closure. Original
production reproductions fail the new admission oracles; corrected cursor tests
and affected checkpoint/source tests pass. No target, fixture budget, timeout or
CI/fuzz lane is weakened.

## Owned SQL/PGQ token PEG

The existing `//crates/sql-syntax:hawdb_sql_syntax_tests` target owns the token
PEG engine regressions: ordered choice, successful and failed packrat reuse,
lookahead diagnostics, long invalid token text, invalid grammar rejection,
charged token-adjacency checks with capture rollback, memo reuse and Unicode
source-token boundaries,
linear malformed recursion,
fatal work/storage/depth budgets, independent language-depth admission through
memo reuse, capture rollback, and exact entry/edge accounting across direct,
small, dense and sparse memo storage. A sparse oracle checks adaptive storage
through forward visits, backward completion, holes, replacement and density
changes; dense tables retain at most four logical slots per occupied entry
and convert to sparse storage at most once. Lexical atoms finish without a
continuation frame while retaining the same logical work/depth checks. The existing
`postgres_pgq_tests` and `postgres_select_pgq_tests` targets own syntax ASTs,
pure PEG expression/graph rules, separate aggregate/SELECT DISTINCT admission,
independent exact 128-level expression and graph nesting (including their combination on the ordinary test thread), aliases,
joins, byte spans and composed GRAPH_TABLE rejection. All use the ordinary
checked profile and existing SQL syntax CI lanes.

`//crates/sql:hawdb_sql_tests` retains the frozen production/owned frontend
corpus and PGQ binder/lowering tests. It must preserve the recorded acceptance
and rejection codes, including the explicitly reviewed SELECT-family promotion
changes. All supported SQL families now use PEG, including DDL/DML,
materialized views and branches; production and test builds have no upstream
SQL parser dependency. Frozen Debug-AST SHA-256 fixtures preserve all 1,009 SQL
inventory outcomes and both Cypher public entries for 1,427 queries (2,854
records), exported from main `0f611b6dec` and independently rechecked against
`9c355e9a46`. Accepted hashes include source locations. The recorded 11
SELECT-family Semantic-to-Parse changes remain part of the frozen outcome
contract. The 102-case literal/contributing-span baseline and a new 489-case
generated SELECT/DDL/DML baseline were exported independently from main
`9c355e9a46`; the latter includes the generated `:=` rejection, all three comment
prefixes, empty SELECT/VALUES/storage forms, qualified aliases, mutation
predicates and unsupported statements. Never refresh these from the candidate. A main-only target directory, never
used by the candidate, independently recompiled `9c355e9a46` and re-exported all
1,608 SQL and 2,854 Cypher records with zero differences.

The additional 522-case `frontend_main_1474_peg_baseline_v1.jsonl` is exported
from an independent `f3e5ecd01514b2703bf2a00fffbaeb3d97ba9399` build. It covers
PostgreSQL integer/float/varying-character aliases and modifier refusal classes,
implicit INSERT columns, and parenthesized scalar/aggregate arguments. Six
explicit source-linked replacements promote INTEGER and implicit INSERT
columns from the unchanged 489-case historical fixture; each replacement
asserts the previous outcome and complete new AST hash. The new fixture and
three parser behavior tests run in the existing SQL test target; its fixture
glob includes the data without another target or CI lane.

The direct VALUES-literal PEG production keeps the active composite-lock
workload's 5,001 five-column rows inside the existing PEG step/node/memo caps.
It supports numeric, negative numeric, string, parameter, boolean and null
literals, with a delimiter lookahead before selecting that production. Other
expressions still match the full expression grammar and retain semantic
refusals. The parser regression uses all six literal families; the unchanged
`composite_lock_tests::sparse_discovery_work_budget_escalates_without_refusing_valid_statements`
remains the storage-level owner for the real workload. Baseline benchmarks
and oracle exports must use a separate Cargo target directory from the
candidate, including all transitive local crates; a shared target can reuse
another worktree's artifacts. Earlier shared-target timings are invalid.

The clause diagnostic campaign preserves 59 CREATE/15 INSERT condition cases,
1,816 priority pairs and 9,216 SQL sources through parse and prepare. Priority
conditions now exercise owned rejection metadata used by the CST lowerer;
foreign AST-field injection is retired along with that parser. Source tests
cover unsupported aliases, mutation OUTPUT, multi-table INSERT and ordering.
Oversized INSERT/DDL regressions preserve acceptance of large literals/comments;
oversized SELECT/EXPLAIN still fail closed at the existing input-byte cap.
The frozen 1,102-keyword admission inventory and explicit token/work tests
preserve conservative execution admission with the shared lexer. Existing root
SQL/materialized-view tests own query results, plans, parameters, caching,
joins, aggregates, vector execution and mutations. Existing branch SQL tests
own PEG lifecycle selectors, revision/request-key admission and page bounds.
Local Shiro parser campaigns and
`//crates/sql-syntax:hawdb_sql_alias_boundary_fuzz_tests` remain manual/local.
The ignored `parser::owned::tests::parser_timing_diagnostic` is a manual
production SELECT parser comparison, run with `cargo test --locked --release
-p hawdb-sql parser::owned::tests::parser_timing_diagnostic -- --exact --ignored
--nocapture`. It checks the eight independently exported main Debug-IR fingerprints first
and emits nine PEG samples per unchanged shape (discard the first). Compare
with a separate baseline revision using identical iteration counts: 2,000 short
queries and 100 wide queries. It covers short queries, vector calls, rejection,
and 500-column ASCII/UTF-8 projections; it is not a CI timing gate.
`cargo bench --locked -p hawdb-sql-syntax --bench frontend` is a manual parser-only
release benchmark; `-- --shapes` adds wide projections, many joins and rejected
inputs. It emits nine samples after grammar warmup and is not a CI timing gate.
See [SQL PEG parser](SQL_PEG_PARSER.md) for the matcher/transformer boundary,
budget accounting and explicit production-routing limitations.

### Unsupported storage format classification (#1260)

Existing storage unit ownership covers relational/append codec version refusal,
unknown materialized-view expression tags, and checksum precedence for slice,
streaming-file, and cooperatively controlled checkpoint reads. Core tests preserve
typed causes through nested I/O wrappers. The existing `branch_project_open`
integration owner covers public branch admission, Mem startup, doctor planning,
automatic/interrupted repair refusal, canonical checkpoint schemas, full-checkpoint
versions/features, and byte-for-byte file preservation. Python error tests keep compatibility refusal separate from integrity
errors. No CI lane or fuzz target is added.

Focused replays: `cargo test --locked -p hawdb-storage compatibility_tests`,
`cargo test --locked -p hawdb-storage append_wal_versions`, and
`cargo test --locked -p hawdb --test branch_project_open storage_format`.

Newer-than-supported headers (#1901) extend the same owners. Storage units
`relational::row_page::publication::tests::newer_row_page_manifest_is_unsupported_not_corrupt`
and `wal::frame::tests::newer_wal_header_is_unsupported_format_not_corruption`
pin that `SKRPGM06`/`SKRPGM99` and `SKWALB02`/`SKWALB99` are typed
`UnsupportedVersion` refusals (whatever the rest of the header holds), while
version 0, non-digit versions and other prefixes stay corruption.
`branch_project_open` `storage_format::newer_row_page_manifest_is_unsupported_format_not_corruption`
and `storage_format::newer_wal_file_header_is_unsupported_format_without_repair`
assert the public `HawDBError::UnsupportedStorageFormat` from strict and
torn-tail-repair opens (writable and read-only), readiness and doctor
planning, with every database file byte-for-byte unchanged. No lane, fixture,
feature matrix or deadline changes. Replay with
`cargo test --locked -p hawdb-storage --lib newer_` and
`cargo test --locked -p hawdb --test branch_project_open newer_`.


### Full Cypher PEG continuation

`//crates/cypher:hawdb_cypher_tests` retains the existing pipeline and public
parser tests after deletion of the handwritten parser files. The independent
`migration_expressions_predicates_peg_baseline_v1.jsonl` adds 8,946 statement
and pipeline outcomes from main `9c355e9a46`, compiled in its main-only Cargo
target directory. Complete Debug-AST SHA-256 hashes include source spans;
rejections retain Parse/Semantic classes. These cases replace the old live
handwritten oracle for generated clauses, wrappers, Unicode truncations,
expressions and combined depth boundaries. Nine independently captured legacy
algorithm diagnostics remain exact-string assertions. The earlier 2,854 corpus
and 420 value/pattern/procedure records remain unchanged.

The shared engine has no native matcher API or AST value arena. Its
35 unit tests retain fatal budget propagation through alternatives, optional,
repeat and lookahead using real bounded PEG rules, and retain memoized subtree
identity/edges after capture rollback. Empty rules preserve zero-length source
spans. The adaptive-cache cases also retain pending/failed/matched state,
end positions, node identity and logical entry counts across forward/backward
visits, replacement and density changes with compact nonzero memo records.
These same sparse-oracle assertions cover one historical position in the local
rule slot, allocation on the third distinct position, the allocated history's
two inline records, vector growth, dense holes and permanent sparse conversion; all
logical entry counts, pending states, endpoints and node identities are retained.
The same assertions retain the original entry accounting when the direct slots
use the compiled grammar's existing 256-rule cap in a local array. Earlier native
qualification compares all 12,669 corpus records in cold/warmed worker threads
against the preceding heap-backed table: release passes at 128/256/512 KiB and
development passes at 256/512 KiB, with matching smaller-stack failures. This
is separate from WASM compiler checks and from the standard owner test profile.
Continuation-local results carry only match/mismatch; fatal resource errors
return directly from the matcher. The existing fatal-propagation cases retain
all original assertions across this representation change.
The compiled instruction matcher also fixes exact public work/depth/node/memo
boundaries for nested rule aliases, multi-token positive lookahead and cached
capture reuse. The admitted tree retains both named aliases and their spans.
SQL and Cypher share the same nongeneric CST grammar API.
Keyword-choice regression coverage fixes exact attempt charges, depth admission,
memo entry and capture counts, and diagnostic isolation across successful and
failed lookahead reuse. Named-rule call fusion keeps the alias and cached-capture
budget assertions unchanged. Manual comparison against the preceding PEG engine
retains 53,104 complete budget/CST/error records and 18,744 complete rendered
Cypher outcomes. An optimization-level-1 worker linked with ThinLTO against the
release library passes the latter corpus in cold/warmed native threads at
256/512 KiB; both versions abort at 128 KiB. This does not qualify WASM runtime
stack requirements or waive parser throughput and allocation gates.

Latest-main integration at `2ae7e88614` (#1411) adds bare row-bound values in
node patterns and classifies read-only UNWIND as a query pipeline. The PEG
value rule and selected-tree lowering retain both changes without restoring the
handwritten parser. All 12,220 earlier Cypher records were independently
re-exported from that main revision and matched the integrated candidate. The
older fixtures stay immutable: `migration_main_1411_peg_baseline_v1.jsonl`
records the eight intentional main transitions with their previous fingerprints,
plus 132 independently exported row-bound/CASE/context outcomes. Existing
#1411 parser and embedded query tests remain intact.

Main `9adbb166bf` (#1377) adds LOAD CSV, conversion functions and list-row
indexes. Its six parser tests remain unchanged. The new frozen
`migration_main_1377_load_csv_peg_baseline_v1.jsonl` contains 1,626 statement/
pipeline outcomes independently exported from that exact main revision, including
complete accepted AST/span hashes, nesting boundaries and rejection classes.
All 18,744 earlier outcomes are also independently re-exported and compared;
the combined 20,370 outcomes match the PEG integration. Existing fixtures and
their fingerprints remain unchanged. Four nonsemantic envelope/flag rules are
inlined to fit the added syntax within the original 256-rule cap. The ordinary
value, property-value and scalar-conversion grammars retain distinct admission
and recursion checks. The same Cypher Cargo/Bazel owner targets execute this
fixture; root `api::tests::load_csv` covers the embedded importer through PEG.
The ordinary-property diagnostic regression fixes the original error text for
invalid and missing values through both entry points. All 18,744 preceding
rendered outcomes remain exact after the explicit main change that adds LOAD
to the top-level dispatch keyword list. Conversion/index captures are admitted
only for those shapes, preserving ordinary value captures and memo accounting.
All 173 warmed allocation/refusal/wide/late-error/SQL probes retain non-increasing
calls, total requested bytes and peak live bytes versus PEG `04eb8ea1f7`.

The independent `migration_keyword_context_peg_baseline_v1.jsonl` adds 2,380
main `2ae7e88614` outcomes for keyword-named properties, all specialized
CASE families, including coalesced-difference floors, combined depth limits, row-binding refusals and scalar/SET/value
context differences. Dedicated PEG alternatives preserve specialized CASE on
`true`, `false`, `null` and `CASE` properties; they retain constant-value and
same-property admission. Scalar value-list lowering rejects reserved CASE row
bindings, and SET's ordinary-value branch preserves the CASE/COALESCE prefix
refusal. The compiled-rule cap stays 256; no resource budget is raised.

CST folding constructs owned identifier pairs and joined names directly, and
single predicates/comparisons return without allocating temporary predicate
vectors. Existing independent Debug-AST/error fixtures cover the resulting
ASTs, including comparison chains and nested boolean scopes. The shared VM and
memo storage remain unchanged by this allocation cleanup; no parser budget or
fixture is weakened. Parser allocation and throughput qualification remain open, separately from
the isolated analytics RSS regression.

The #1399 main continuation's matched-UNWIND assertion is retained in the
existing `parser/pipeline_tests.rs` owner after removing the legacy
`parser/pipeline.rs` implementation. Its scalar binding property must still
produce `ValueExpressionKind::Binding` through the PEG path; the main embedded
relationship-MERGE tests remain intact. This integration adds no parser fallback
or language-budget exception.

### Graph row-width and blocking-cost estimates

Existing optimizer-graph ownership covers `graph::costing::width::tests`,
`graph::costing::work::tests` and `graph::costing::tests_width`: pinned typed
schema, bounded distinct-domain width sampling, required-only decoding,
projection/graph ownership and alias scope, key-versus-body comparisons,
context-sensitive choices in memo/direct lowering, selected trace refresh,
metadata bounds and saturating row/cost arithmetic. Input estimates within the
OFFSET+LIMIT window use an equal ordering-work proxy and prefer TopN on ties in
both lowerings; greater-than-window controls retain comparison-aware choices.
Projection-fused pricing is pinned around the 64-MiB unit threshold and 2-MiB
facade threshold, where costing an unfused graph binding would invent spill.
Combined row-goal/width controls keep complete blocking comparison/spill work,
scale streaming decode work, and preserve the caller's memory hint for bounded
ordered-versus-Sort/TopN competitors in both memo and direct lowering.
Root `order_by_expressions` keeps the five-row exact-page control, including
its cheaper property Sort+Limit choice, and retains strict property/computed-key
TopN assertions with 64 additional low-ranked rows. Small and bulk cases share
complete expected-page assertions.
Asymmetric hash-join
inputs pin right-build retention and spill; one-to-three-hop traversal controls
keep opaque graph contributions visible in `proxy_fields`. Joint grouping and
width costing share the incoming alias scope: correlated key counts change the
spill estimate while an INT alias shadowing TEXT keeps its scalar width. The existing
`//:hawdb_linux_ci_optimizer_summary_smoke_test` pins the corresponding
comparison/decode costs for all seven affected graph workloads, retaining exact
row/cost, decision, fingerprint and repeated-planning assertions.
Core schema snapshot tests
cover table-qualified descriptor iteration, deletion and old snapshot identity.
The joint-NDV small-budget control retains all 400 source rows and the original
40-row window (TopN), and adds a 19-row window to keep Sort+Limit transfer
admission covered under the same 2-MiB query budget.
Root `api::tests::width_costing` checks complete NULL/tied output, pinned reads,
warm templates, small budgets and checkpoint/reopen in all residency modes.
A correlated-filter regression estimates at most 19 rows but consumes all 256
matches, returns the exact offset/tied page on cold and warm calls, and verifies
TopN stays within its 256-KiB blocking allowance without spill or leaked admission.
`query_observability::order_by_limit_uses_top_n_and_preserves_stable_order`
retains a selective TopN fixture under comparison-aware costing. Executor
`transform::tests::limit_admission` verifies selected-window transfers, skipped
payload, exhausted offsets and exact/one-byte-deficit admission; the same narrow
kernel regression is independently carried by the joint-NDV change. Replay:

```console
cargo test --locked -p hawdb-core --lib schema::snapshot_tests
cargo test --locked -p hawdb-optimizer-graph --lib
cargo test --locked -p hawdb-executor --lib transform
cargo test --locked -p hawdb --lib -- width_costing order_by_limit_uses_top_n_and_preserves_stable_order
```

The opt-in `width_cost_planning` release benchmark is manual, with bounded CLI
inputs, exact complete output checks, explicit row/payload budgets, cache and
spill/admission counters. No default target, profile, resource limit or CI lane
is changed. Read [the cost contract](QUERY_WIDTH_COSTS.md) before interpreting
logical width/CPU/IO units as measurements.

The source-bound [macOS ARM experiment](benchmarks/width_costs_macos_2026_10_31/README.md)
contains 19 cells, 114 processes and 684 fully checked calls, including narrow,
TEXT/STRING/vector, arrival order/native ordering, small/full K, three blocking
budgets, width-proxy misses and persistent residency controls. It shows gains
when TopN removes measured spill and records neutral/adverse outcomes explicitly;
it is not a CI performance gate or a bound on actual heap allocation.

### Temporal syntax on the owned Cypher PEG (#1382)

The existing Cypher Bazel owner retains all eight temporal parser tests and the
planner retains its temporal cases. The frontend removes no earlier fixture:
`migration_main_1382_temporal_peg_baseline_v1.jsonl` adds 386 fingerprinted main
transitions, 5,354 new outcomes and nine exact rendered diagnostics exported from
independently compiled main `ceb8db250c`. Complete Debug-AST hashes include spans.
The 17,888-record paired campaign covers both statement and pipeline entries,
constructors/namespaced calls, scalar/value maps, arithmetic precedence, unary
operators, generalized postfixes, contextual names, CASE/list combinations and
mixed nesting boundaries. Earlier main transition fingerprints stay checked.
The statement/pipeline behavior changes originate in main; prior oracles remain
immutable. Selected PEG captures lower directly into the corresponding static
value or per-row scalar AST, including generic CASE forms when specialization's
constant/reference checks fail. The handwritten temporal parser stays deleted.

Five unweighted CST container rules are inlined to accommodate the temporal and
scalar grammar within the unchanged 256-rule cap. Existing weighted rules and
their limits remain; the new value-call/map guards and scalar folding retain
bounded recursion. Map keys remain unique, scalar-map entries retain source order,
value maps remain ordered by key, and named-call/property adjacency follows main.
Native embedded temporal tests cover construction, parameters, arithmetic,
components, cached clocks, persistence, index seeks and out-of-core reopen.

### Boolean predicates and row-dependent UNWIND on PEG (#1428)

The Cypher owner retains main's boolean-composition and bounded UNWIND parser
regressions through the PEG driver. The immutable
`migration_main_1428_boolean_unwind_peg_baseline_v1.jsonl` adds 856 statement and
pipeline outcomes exported from independently built main `bb30c40fe2`. Together
with the temporal cohort, all 18,744 complete AST/span/rejection outcomes match.
Earlier fixtures remain unchanged. Bare boolean/null scalar predicates lower to
an equality against synthetic true; numeric/string/function operands still
require a predicate operator. Row-bound UNWIND sources remain syntax, with scope,
list types, multiplicity and payload admission checked by binding/execution.
No handwritten parser, extra named rule or increased grammar/resource cap is
introduced. Embedded row-bound, multi-WITH and shortest-path tests from main
remain under their existing root test owners.


## Unpublished public checkpoint contracts (#1501)

`crates/test-contracts` owns external manual-checkpoint and WAL-recovery
contracts through the same facade APIs and recovery oracle as before. One
engine-linked default `rust_test` contains all 11 original cases; its separate
minimal carrier preserves those five manual-checkpoint cases and the six WAL
cases available under the former Cargo minimal configuration. The shared
fixture owns a fresh directory for each case and removes only that directory.
The lightweight `fixture_tests` case proves independent data and cleanup even
when two live fixtures use the same label.

The required `//:hawdb_unit_tests` root suite owns both contract carriers.
`//:hawdb_linux_ci_smoke_tests` and the legacy WAL label refer to the same default
carrier, so aggregate expansion compiles/runs it once per invocation. The three
old public Bazel labels remain single-member `test_suite` wrappers. The actual
contract targets are marked `manual` to avoid duplicate implicit discovery, and
run with `exclusive`, one libtest thread, the ordinary checked profile and their original 300s ceilings.
The crate presubmit owns only the fixture unit test. No CI job is added; the
private automatic-checkpoint lifecycle/pause-hook tests remain in the root
unit binary. Their complete namespace uses the existing isolated checkpoint
owner, with unchanged deadline contracts.

`publish = false`, a Bazel `testonly` fixture library and explicit facade archive
exclusion keep the helper outside production artifacts. `publish-crates.sh`
refuses a publishable `hawdb-test-contracts` package or any normal/build edge to
it; the existing script regression covers both refusals and allowed dev edges.
Verify the actual publication order and facade archive as well as Cargo's
production dependency closure. This is test ownership/build consolidation;
measure cold/incremental compilation and actual execution separately before
claiming a CI speedup.

### Shared identity and plan-cache normalization (#1375)

The existing `hawdb-query` owner checks that the combined constructor matches
both standalone APIs, including mixed language casing and whitespace, repeated
and distinct parameter names, literals, quotes, invalid text and Unicode. The
existing digest/hash framing vectors and capacity checks remain unchanged.
`cargo test --locked -p hawdb --lib api::plan_cache::tests` retains cache admission,
parameter binding byte limits, capability/cancellation checks, statistics
isolation and WAL replay coverage. `in_memory_portable` and minimal WASM strict
Clippy cover the embedded facade. No new crate or CI job is introduced.

### Manual search and durable-write component profiles (#1669)

`examples/component_profiles.rs` is a manual release-only driver over existing
public search and concurrent-database APIs. Search rotates candidate selection,
selected-ID hydration and combined calls on a pinned synthetic generation,
asserting all score/rank fields, IDs and hydrated content. Writes verify complete
rows before checkpoint and after reopen under default strict durability while
recording preparation/commit and existing overlapping coordinator metrics.
The example's inline checks and bounded argument refusals are its local owner.
Two manual example regressions prove that repeated ranking calls receive
independent work/cancellation state and renewed absolute deadlines, covering
both preflight and measured-call helper ownership. Replay with
`cargo test --locked --example component_profiles -- --test-threads=1`.
Ordinary CI compiles the example but does not run performance campaigns. Replay and
measurement limits are in [component profiles](COMPONENT_PROFILES.md). No new
test lane, feature, target-local profile, timeout or production dependency.

### Property DEFAULT values (#1683)

`api::tests::property_defaults` in the existing `cargo test --locked -p hawdb
--lib` owner covers the Kùzu semantics table end to end for node and
relationship tables (absent → default; literal NULL, NULL parameter,
`MERGE ... ON CREATE SET p = NULL` and a later `SET p = NULL` → NULL), with the
stored explicit NULL checked in the node map and re-read after WAL replay and
after a checkpoint. It also covers explicit transactions, `UNWIND ... CREATE`,
`GraphStore::import_graph_snapshot_rows` rows with and without the key,
literal round trips (`[]`, `'{}'`, negative integers, nested lists) through
reopen and checkpoint, `TYPE ANY DEFAULT` with later writes of other types,
DDL-time rejection (type/NOT NULL mismatch, NULL, parameters, temporal
constructors, `current_timestamp()` on a `STRING` column),
`current_timestamp()` as one millisecond-truncated `INT` epoch-nanosecond
value per transaction that compares and sorts with an explicit
`current_timestamp()` written in the same transaction,
backfill of a non-empty table through bounded maintenance with records created
during `BACKFILL`, a reopen between bounded batches, a torn final backfill
batch that reopens resumable, one backfill instant for a `current_timestamp()`
default across bounded runs, `Database::property_schemas` across reopen, and
`tests/fixtures/pre_1683_property_descriptors` (written by main `d5ebd79b8`,
descriptors in a checkpoint and the WAL tail) reopening with no property defaults through the v3/v2 schema reader. The binary WAL codec sample set adds defaulted
`CreateProperty` ops (op code 29). No new lane, feature or fixture format;
replay with `cargo test --locked -p hawdb --lib property_defaults`.

## Logical dump and persistent format version (#1655)

Specification: [LOGICAL_DUMP.md](LOGICAL_DUMP.md).

- `tests/logical_dump.rs` (Bazel `//:hawdb_logical_dump_tests`, in the
  required `//:hawdb_unit_tests` suite; Cargo
  `cargo test --locked -p hawdb --test logical_dump`) is the public embedded
  API owner. It covers:
  - round-trip equality on a persistent database with every relational scalar
    type, Unicode/CJK/emoji text, the full `i64` range, NaN/±Inf/-0.0,
    binary with NUL and newline bytes, decimals, vectors, timestamps, column
    defaults, composite keys, a keyless table with duplicate rows, quoted
    identifiers, a self-referencing foreign key whose children precede their
    parents in key order, and a typed graph with indexes and constraints.
    Equality is checked by query comparison and by `dump(import(dump(db)))`
    being byte-identical to `dump(db)`. Pages of 7 rows and files of 10
    records exercise keyset paging and file rotation.
  - snapshot consistency: a pinned read transaction exports while another
    thread commits inserts, an update, a delete and graph writes.
  - fail-closed export: strict append tables, materialized views (search
    indexes excepted), a VECTOR
    default, an open transaction and an existing destination. Nothing is
    published and no staging directory is left behind.
  - import atomicity: a flipped byte in the last relationship file (after
    every table and node was written to the unpublished target), a truncated
    table file, a missing data file, a missing manifest, a damaged schema, a
    path-escaping manifest entry and an existing destination. Each publishes
    nothing and leaves no staging directory. A stale staging directory from
    an interrupted earlier import is neither adopted nor removed.
  - `search_index_definitions_are_validated_and_never_dropped`: a
    `search_indexes` entry on a non-text or absent column, or reusing a table
    or search index name, fails `verify_logical_dump` and import with
    `StorageIntegrity`; a well-formed entry naming an
    analyzer this build does not implement verifies and is refused on import
    with `Semantic`. Nothing is published.
  - `search_index_round_trip_rebuilds_the_same_ranking`: a table with two
    search indexes (one quoted name), CJK, full-width and NULL text, updates
    and deletes is exported in 7-row pages; `schema.json` lists both
    definitions and no index relation; the import, created index-first and
    loaded in 7-row pages, has the same `pg_indexes` definitions and returns
    the same `(id, score)` rows from `text_search` for every query, keeps
    maintaining the index on a later insert, and re-exports byte-identically.
  - graph property DEFAULT metadata (#1683) in format 1:
    `graph_property_defaults_round_trip_and_apply_after_import` round-trips
    literal (`INT`, `LIST`, `FLOAT`) and `current_timestamp()` defaults on
    node and relationship properties, checks the `schema.json` spellings, that
    restored records keep their stored values (an explicit NULL is not
    replaced), that `dump(import(dump(db)))` stays byte-identical, and that a
    node and a relationship created after import without the property get
    the default (a fresh `current_timestamp()` instant).
    `backfilling_property_defaults_restore_or_refuse_explicitly` restores a
    literal default in `BACKFILL` with records lacking it, finishes that
    backfill by maintenance in the imported database, refuses with
    `Semantic` to export a `current_timestamp()` default still in `BACKFILL`
    (nothing published), and exports it once maintenance has made it public.
    `graph_property_defaults_are_validated_and_fail_closed` makes
    `verify_logical_dump` and import refuse, with `StorageIntegrity` and
    nothing published, a null default, a literal the type rejects,
    `current_timestamp()` on a `STRING` property or in `backfill`, an unknown
    default kind and an unknown value tag.
  - a newer `dump_format_version` is a typed `UnsupportedStorageFormat`
    refusal before any write (from `verify_logical_dump` too), and unknown
    manifest fields are ignored.
  - `verify_and_confirm_reconcile_a_published_dump`: `verify_logical_dump`
    reports the export's manifest SHA-256, versions and counts, every damage
    case above fails verification without writing, and
    `confirm_logical_dump_publication` is idempotent on an export and an
    import, changes no byte, and refuses a missing path or a file.
  - host system schema registries (#1975,
    `tests/logical_dump/system_schema.rs`, filter `system_schema::`):
    `dump_of_an_older_persistent_format_restores_installed_migrations` imports
    the checked-in dump that v0.37.0 (persistent format 5) wrote of two
    registries (`golden_v1_host_ledger/`; these bytes must never change) and
    checks the migration records, the owned tables' rows, keys, foreign key
    and covering index, that installed migrations do not run again and that a
    pending one does, and that SQL still cannot write the registry table.
    `same_format_round_trip_restores_installed_and_pending_migrations` covers
    eleven versions, import with and without registries, and a byte-identical
    re-export. `forged_or_corrupt_ledgers_are_refused_before_anything_is_written`
    rewrites the records and the table definition with consistent manifest
    hashes (19 record edits, 6 definition edits; `verify_logical_dump` and
    import refuse each and publish nothing), fails a host table after the
    records were restored, then imports at the same destination.
    `host_registries_decide_whether_restored_records_are_trusted` covers a
    drifted, short, missing, reserved and repeated registry, and a well-formed
    forgery that the registry refuses on import or on open. The record decoder
    is covered by the `hawdb-relational` unit
    `external_ledger_rows_must_be_ones_a_registry_upgrade_writes`, the
    fresh-target restriction by the root unit
    `ledger_restore_is_limited_to_a_fresh_database`, and the C ABI path by
    `host_system_schema_records_survive_export_and_import` in
    `bindings/ffi/src/dump_tests.rs`. No new lane or timeout.
  - the checked-in golden format 1 dump (`tests/logical_dump/golden_v1/`)
    imports with exact values. These bytes must never change. Regenerate a
    new golden version only with the `#[ignore]`d `write_golden_format_1_dump`
    and `HAWDB_GOLDEN_OUT=<dir>`.
  - `round_trip_from_incremental_relational_checkpoints_after_reopen`
    (#1737): two checkpoints and a WAL tail leave no `relational.N.hawdb`
    file; the reopened source (rows rebuilt from the row-page root) exports,
    the import (a growing import that checkpoints every 16 records) writes no
    full-row file, queries match, and the re-export is byte-identical.
  - a legacy store whose storage manifest declares `hawdb-storage-v0` is
    refused through the embedded open with
    `UnsupportedStorageFormat(UnsupportedVersion { "storage manifest", 0, 1 })`,
    changes nothing, and opens again once the version is restored.

  DDL dominates the cost (about 1.5 s per statement in the checked profile),
  so the damage cases share a one-table fixture. The round-trip case is the
  slowest, at about 35 s locally on an Apple M-series machine.
- `src/logical_dump/value.rs` unit tests (root unit binary,
  `logical_dump::value::tests`) cover base64 for every padding length and
  value round trips, including a map whose key is a tag name.
- `src/logical_dump/files/tests.rs` (root unit binary, general partition;
  `cargo test --locked -p hawdb --lib logical_dump::files`) owns publication
  through thread-local test hooks:
  `a_destination_created_immediately_before_publication_is_never_replaced`
  creates an empty directory, a populated directory, a file and (Unix) a
  symlink at the destination right before the no-replace move; each is left
  unchanged, nothing is published and no stage remains.
  `a_parent_sync_failure_after_the_move_is_an_unknown_outcome_that_reconciles`
  injects the post-move parent-directory sync failure, expects
  `PublishOutcomeUnknown` naming the destination with the complete result kept
  in place, and reconciles it with an injected-then-clean
  `confirm_publication`. The native no-replace syscalls themselves, including
  a destination created after the user-space existence check, are owned by
  `crates/storage` `file_io::rename_new::tests`
  (`a_target_created_after_the_check_is_not_replaced`).
- `crates/storage` `durable_manifest` tests and the two
  `rejects_unsupported_*_storage_version` store tests pin the typed storage
  manifest/checkpoint version refusal. `graph_recovery` keeps the Lightning
  empty-target import over the shared bounded `import_graph_rows_batch`.
- `bindings/ffi/src/dump_tests.rs` (`//bindings/ffi:hawdb_ffi_tests`;
  `cargo test --locked --manifest-path bindings/ffi/Cargo.toml dump`) covers
  the C ABI JSON reports and error kinds (`storage`, `semantic`,
  `invalid_argument`, `unsupported_storage_format`, `storage_integrity`), and
  `verify_and_confirm_reconcile_a_publication` covers `hawdb_verify_dump`
  (report equal to the export's, damage as `storage_integrity`) and the
  idempotent `hawdb_confirm_dump_publication`.
  `bindings/bun/tests/dump.test.ts` covers the Bun adapter, including handle
  revalidation after path conversion closes the database, `verifyDump` and
  `confirmDumpPublication`. It also covers indexed import, authoritative reopen,
  WAL writes, read-only fallback, writable upgrades and invalid options. The indexed
  and unindexed targets use independent dumps exported from in-memory sources. Run
  `HAWDB_LIBRARY=/path/to/library bun test tests/dump.test.ts` in `bindings/bun`.
  The C ABI open-options tests cover independent index and residency selection
  with `cargo test --locked --manifest-path bindings/ffi/Cargo.toml open_options`.
- `scripts/check-persistent-format.test.py` and
  `scripts/check-persistent-format.py` run in the `Persistent Format`
  workflow on every pull request. On a published release, the same workflow
  appends `Persistent format changed: yes|no (...)` to the release notes.

## Relational checkpoint write amplification (#1737)

Specification: [Checkpoints without the full-row file](specs/ROW_PAGE_AND_DEMAND_PAGED_INDEX_SPEC.md#checkpoints-without-the-full-row-file).
Checkpoints write only changed relational row-page and overflow generations
and no legacy `relational.N.hawdb` file; persistent format 6.

- Storage unit owner `store::relational_row_pages::tests::relational_checkpoint_writes`
  (`cargo test --locked -p hawdb-storage --lib relational_checkpoint_writes`):
  `row_root_decode_enforces_checkpoint_value_limits` proves reconstruction
  preserves the legacy decoder's exact `max_values` and per-value byte
  admission; `small_change_checkpoint_writes_relational_bytes_proportional_to_the_change`
  asserts a three-row checkpoint creates under a tenth of the full relational
  generation's bytes, and that doubling the table grows that cost by less than
  a tenth of the full state, then reopens in Auto, Materialized and
  OutOfCore/Shadow with every row and file-backed overflow segment;
  `cargo test --locked -p hawdb-storage --lib row_root_secondary_index` checks
  independent initialization on pinned snapshots, eager uniqueness and incremental
  writes before and after first access, in-place updates, WAL replay and subsequent
  deletes in the storage unit lane.
  `reopened_row_root_state_rebuilds_indexes_and_accepts_writes` checks unique
  index postings rebuilt from the row root, an update, a delete and a further
  checkpoint; `interrupted_incremental_relational_checkpoint_recovers_every_committed_row`
  reuses the `CheckpointPublishStage` failpoints (persisted, WAL prepared,
  manifest published); `legacy_full_row_checkpoint_reopens_and_moves_to_incremental_checkpoints`
  writes the pre-format-6 full-row layout with `legacy_relational_checkpoint_file` (under a v2
  storage manifest, so it is no downgrade path, #1976), reopens it
  with a WAL tail, and checks that overflow values stay readable in the same
  session after reclamation removes the old full-row file;
  `row_root_rebuild_and_overflow_rebind_keep_descriptor_exhaustion_typed`
  exhausts a 64-descriptor project budget and checks that row-root
  reconstruction and checkpoint overflow rebinding both return
  `FileDescriptors`, succeed once descriptors are released, and still report
  `Corruption` for an overflow extent missing from the root and a damaged row
  page.
- Storage unit owner `relational::codec::row_root::tests`
  (`cargo test --locked -p hawdb-storage --lib relational::codec::row_root`):
  `row_page_read_failures_keep_their_type` and
  `overflow_read_failures_keep_their_type` map every row-page and overflow
  read error variant and check that `FileDescriptors`, `UnsupportedFormat`
  and `Stopped` reach hosts as `HawDBError::FileDescriptors`,
  `UnsupportedStorageFormat` and `RuntimeTaskStopped`, while only checksum,
  missing-table, missing-extent and stale-generation mismatches become
  `Corruption`.
- Root unit owner `api::tests::relational_checkpoint_format`
  (`cargo test --locked -p hawdb --lib relational_checkpoint_format`) unpacks
  `tests/fixtures/format_2_relational_checkpoint.bundle`, written by HawDB
  0.33.0 (main `150ffe84d`: full-row checkpoint, overflow bodies, composite and
  foreign keys, a keyless table and a WAL tail). It opens it read-only and
  writable, checks values and constraints, checkpoints twice without writing a
  full-row file, and reopens.
- Root power-loss family `api::tests::power_loss::relational_checkpoint`
  (`cargo test --locked -p hawdb --features test-support --lib api::tests::power_loss::relational_checkpoint -- --test-threads=1`)
  cuts before and after the branch head and runtime manifest renames of an
  incremental relational checkpoint under both durability policies; every
  lost, reordered or isolated image recovers the covered or new epoch with
  every row and overflow value, a live unique index, and a further checkpoint
  without a full-row file. It falls in the Windows `remaining` partition.
- `api::tests::system_schema_registry::writable_metadata_only_transaction_checkpoints_rows_and_indexes`
  now expects a default-residency reopen of a metadata-only checkpoint to
  materialize its rows instead of refusing.

No new lane, profile, timeout or feature. Recorder images do not qualify
physical devices.

## Root cases gated on test-support (#1965)

Lanes that enable `test-support` (or the recorder under `cfg(test)`):

| Lane | Runs on | Scope |
| --- | --- | --- |
| `//crates/storage:hawdb_storage_tests` | required GitHub Actions crates | Storage recorder, image engine and `RetirementPause` under `cfg(test)`; no root case |
| `//:hawdb_unit_test_support_tests` | required GitHub Actions root | Every root unit case absent from the default binary, except as below |
| Windows Bazel shards (`facade_all` profile) | required Windows contracts | Selected families only: WAL tail, Consumer reclamation, incremental vector, `registered_stationary`; not the #1959 or leftover cases |
| Weekly Platform CI, branch power-loss | weekly/manual Linux and Windows, manual macOS | Complete `api::tests::power_loss` matrix with all features |
| Windows abandonment GC qualification | manual | `api::tests::power_loss::branch_abandonment` |
| Workspace Clippy (`prek`, Windows) | commit hook, required Windows contracts | Compiles the gated cases, runs none |

`//:hawdb_unit_test_support_binary` builds `//:hawdb_unit_test_binary` in the
`facade_test_support` feature profile, the features of `cargo test -p hawdb
--features test-support --lib`. `scripts/run-root-test-support.sh` selects the
difference between the two inventories, so a new gated case needs no
registration, and fails if the #1959 or leftover cases are missing. Of
`api::tests::power_loss`, it keeps `checkpoint_leftovers` and
`checkpoint_temporaries`; the other families keep their weekly owner. That
prefix rule also leaves out
`api::tests::power_loss::interrupted_admission_alias_mount_keeps_authoritative_schema_and_data`
without naming it; it runs in the weekly power-loss lane
([`power-loss-checkpoint-alias-and-direct-link-cuts`](test-index/power-loss-checkpoint-alias-and-direct-link-cuts.md)).

Local x86-64 run, 6 jobs, default Bazel profile: 34 cases in 21 s (`long`
ceiling, 900 s). The first build of the profile recompiles all 331 actions of
the root test graph, 275 s beside 309 s for the default binary; Bazel does not
share outputs between configurations. No compilation parameter differs.

Replay with `bazel test //:hawdb_unit_test_support_tests`.
`//:root_test_support_script_test` covers the selection and its refusals.

## Leftover publication candidates (#1979)

- Storage unit owner (`cargo test --locked -p hawdb-storage --lib`, no feature):
  `branch_head::tests::publication_skips_a_crashed_process_candidate` occupies
  earlier-version and reused-PID candidate names; the publication succeeds at
  the first attempt and a failed one removes only its own file.
  `durability::tests::candidate_creation_skips_and_keeps_names_it_does_not_own`
  covers the helper shared with catalog, identity and object staging files.
- Root power-loss family `api::tests::power_loss::checkpoint_leftovers`
  (`cargo test --locked -p hawdb --features test-support --lib api::tests::power_loss::checkpoint_leftovers`)
  complements `checkpoint_temporaries` (#1974): it cuts a manual, an automatic
  and a child-branch checkpoint after every file creation, and a manual and an
  automatic one before every rename, and requires all 13 exclusively created
  kinds among the cuts. Manual creation cuts are recovered as a killed process
  by each of `Database`, `EmbeddedStoreHandle` (main branch) and the automatic
  owner; the other schedules rotate them. Every cut is also recovered as a
  power loss by `Database`: the first checkpoint must succeed and a
  further reopen must read every row. It runs in the required
  `//:hawdb_unit_test_support_tests` lane (#1965) and falls in the Windows
  `remaining` partition.
- The automatic schedules wait for as long as the owner's state, counters or
  work units keep changing, not for a fixed time (#1985): 60 s without any
  change is a stall, and 300 s bounds an owner that changes without finishing.
  `a_stalled_automatic_owner_is_reported_without_waiting_for_the_total_limit`
  parks the owner before its handoff and requires the stall report, then
  success after release; `only_a_changing_owner_state_counts_as_progress`
  drives both bounds with explicit times.

No new profile, timeout or feature. Recorder images do not qualify
physical devices.

## Relational row-root checkpoint compatibility

Root unit owner `api::tests::relational_checkpoint_layout_refusal`
(`cargo test --locked -p hawdb --lib relational_checkpoint_layout_refusal`)
writes a current-format default-configuration checkpoint (one `docs` table,
20 rows, no full-row file and no persistent index generation) and checks all
24 residency, index and read-only configurations:
18 reconstruct and read every exact `(id, body)` row; the six `Authoritative`
configurations retain the typed `UnsupportedStorageFormat` /
`RELATIONAL_CHECKPOINT_LAYOUT_FORMAT` refusal for the absent persistent index
generation. Every open, successful or refused, leaves all durable bytes
unchanged (lock files and the disposable branch `runtime/` mount excluded).
`newer_row_root_layout_with_index_generation_opens_out_of_core_authoritative`
writes a Shadow then `OutOfCore` + `Authoritative` checkpoint (binding a
relational index generation) and checks read-only and writable authoritative
opens with every row, primary-key enforcement, insert/checkpoint/reopen and a
complete default-mode read of the same checkpoint.
`legacy_partial_index_v4_reopens_and_preserves_membership` and
`legacy_covering_index_v5_reopens_and_upgrades_after_checkpoint` reopen the
`partial_index_v4` and `covering_index_v5` fixtures.
`v2_row_root_with_named_index_reopens_read_only_and_writable` unpacks the
`17499379f` v2-writer fixture
`tests/fixtures/row_root_shadow_named_index_v2.bundle.zst`, whose `docs` table
declares `docs_body_idx`. It verifies that the legacy full-index schema digest
matches both the row root and its bound index generation through read-only
authoritative open, indexed lookup, writable checkpoint, and reopen.
`v3_wal_replays_standalone_create_index_after_checkpoint` opens a bundle written
by `761d5b3ed` with one standalone CREATE INDEX WAL record after a checkpoint.
It checks the replay boundary, recovered named index, and its resident postings.
`api::tests::system_schema_registry::writable_metadata_only_transaction_checkpoints_rows_and_indexes`
checks default resident reconstruction of an `OutOfCore` + `Authoritative`
checkpoint reopened with defaults. FFI
`error_tests::newer_relational_checkpoint_layout_reports_unsupported_storage_format`
continues to check the `unsupported_storage_format` kind mapping.
No fixture, configuration, lane, profile, feature or timeout was removed.

## Batched system schema registries (#1942)

Root unit owner `api::tests::system_schema_registry`
(`cargo test --locked -p hawdb --lib batched_system_schema`).
`batched_system_schema_registries_publish_one_commit_and_no_checkpoint`
applies six owners, each creating an empty table and an index on it, with
`Database::apply_schema_migration_registries`. It requires one commit epoch and,
since #1942 defers the schema checkpoint of empty tables, no canonical row
checkpoint (an unchanged row-page generation); two owners applied one at a
time cost none either, and a current batch neither commits nor checkpoints.
The first row inserted into a new table advances the generation by exactly
one step and later inserts by none; indexed reads serve the rows across a
reopen.
`batched_system_schema_registries_index_existing_rows_and_skip_current_owners`
indexes an existing non-empty table in the same batch and applies only the
pending owners of a partly current batch.
`failed_batched_system_schema_registry_publishes_no_owner` fails one owner's
DDL and checks that no owner advances; duplicate and engine-owner claims are
rejected before any write.
`batched_system_schema_crash_recovers_every_owner_or_none` kills a child
process at each commit and checkpoint failpoint and requires every owner or
none after reopen, usable recovered indexes and an idempotent reapply.
`api::tests::power_loss::batched_system_schema_registries_are_whole_or_absent_across_power_loss`
requires that the batch commit publishes no checkpoint, then cuts the
checkpoint that the first rows in the new tables run, which carries the
deferred schema, at the branch-head replacement under every publication fault
plan, in `Materialized` and `OutOfCore` residency with both durability
policies. Images before that checkpoint hold the batch only in the WAL (lost
only when unsynchronized under `SyncOnCheckpoint`), and every image keeps the
batch and the rows committed after it whole or absent. Fsync counts are measured with a local profiling harness,
not in CI. No new lane, fixture, feature or timeout.

## Deferred schema checkpoints for empty tables (#1942)

A commit whose schema change rewrites only empty tables (new tables, and
indexes or columns on empty tables) leaves its canonical row checkpoint to the
next ordinary one, or to the first commit that writes a row to such a table,
when rows are resident and relational indexes are materialized. Storage owner
`//crates/storage:hawdb_storage_tests`:
`store::relational_row_pages::tests::empty_table_schema_checkpoint_waits_and_stays_incremental_across_commits`
keeps the checkpoint waiting across another table's inserts, a graph commit,
a second new table and an index on it; the first row in a new table ends the
wait. The checkpoint keeps the untouched tables' page descriptors, holds every
insert made to the other table while it waited (a rewrite plan that drops them
fails this test) and every deferred schema; an index on a non-empty table and
a whole-snapshot replacement do not wait; a reopen recovers rows and indexes.
Root unit owner `//:hawdb_unit_general_tests`:
`api::tests::relational_row_dirty_budget::empty_table_ddl_waits_and_indexing_existing_rows_checkpoints`
checks through SQL that `CREATE TABLE`, `CREATE INDEX` and `ADD COLUMN` on an
empty table, and later writes to another table, leave the durable checkpoint
epoch unchanged; that the first row in the new table, creating and filling a
table in one transaction, and indexing a non-empty table each checkpoint in
their commit; and that a reopen keeps every row.
`empty_table_ddl_checkpoints_when_indexes_are_persistent` keeps the commit
checkpoint with `Shadow` indexes and reopens out of core.
`api::tests::system_schema_registry::deferred_system_schema_survives_a_process_crash_and_replay`
kills a child process after three deferred registries and a row in another
table (schema only in the WAL), and inside the checkpoint that the first rows
in the new tables run (during publication and after its manifest); read-only
replay serves every recovered row, writable reopen publishes the replayed
schema and accepts new rows across a second reopen. Fixtures that relied on a
DDL commit's own checkpoint (`relational_live_overlay::create_order_line`,
`graph_bundle_integrity`, `operation_retry`, `concurrent_transactions`
WAL group commit, two `branch_lifecycle` SQL branch tests,
`storage_recovery` overflow backup and `object_reclamation_tests`) now
checkpoint explicitly after their setup DDL. Replay
with `cargo test --locked -p hawdb-storage --lib empty_table_schema_checkpoint`
and `cargo test --locked -p hawdb --lib empty_table_ddl deferred_system_schema`.
`api::automatic_checkpoint::tests::relational_live_overlay::live_overlay_drains_publish_a_deferred_schema_checkpoint`
defers the schema checkpoint of an empty table and its index, then rewrites
every row of another table until live-overlay pressure drains twice: a drain
must publish the deferred schema, writers may retry a bounded capacity refusal,
and every row, the new table, its index and a reopen stay correct.
`capacity_refusal_with_a_deferred_schema_checkpoint_retries_after_the_drain`
parks the owner at capacity pressure while the schema waits: the refused update
appends no WAL and grows no overlay, the schema still waits, the released
automatic drain publishes the schema without a host checkpoint, and the same
update then succeeds and a reopen keeps both tables. A rewrite plan that drops the other table's changes, or a commit
that captures them without the live envelope, fails both tests. Replay with
`cargo test --locked -p hawdb --lib deferred_schema_checkpoint`.
The fsync counts in the pull request come from a local release harness under
`strace`, not CI. No new lane, fixture, feature or timeout.

## Pending system schema on read-only handles (#1950)

Root unit owner `api::tests::system_schema_registry`
(`cargo test --locked -p hawdb --lib system_schema_registry`).
`read_only_database_rejects_pending_application_system_schema_upgrade` and
`read_only_open_reports_a_pending_engine_system_schema` require the typed
`SchemaMigrationRequired` with its owner and versions for a host registry
and for an engine registry missing from a store written without the facade, the
unchanged message text, and a usable handle or store afterwards.
`system_schema_status_reports_every_owner_without_writing` compares the status
query with the upgrade refusal on writable, `Materialized` and `OutOfCore`
read-only, and in-memory handles. Error kinds are owned by the existing C ABI
(`error_tests`), Python (`errors::tests`) and MoonBit native unit tests. No new
lane, fixture, feature or timeout.


### Query-local posting reuse and multi-term merge (#1940)

`lexical_projection::tests::posting_cache` and `posting_merge` stay in the
existing Search feature matrix (`//crates/search:hawdb_search_tests`,
`full-text-search`). The 1,024-document fixture spans many physical blocks and
covers identical score bits, top-k ties and full match counts, independent
single-term score accumulation, filtered hits, cache release at the former
exact working budget, reader/checksum identity and cancellation on a cache hit.
No feature, lane, timeout or fixture-size increase is applied to existing cases.
The manual `crates/search/examples/bm25_query_profile.rs` driver compares complete
ScoresOnly queries on the same deterministic generation, including sparse and
dense multi-term queries, repeated terms, Chinese, metadata filters and offsets.
Build both revisions under the repository release profile with
`cargo build --locked -p hawdb-search --release --example bm25_query_profile`;
create a new fixture with `bm25_query_profile build NEW_ROOT 16384 4096`, then
import an ID-sorted BEIR corpus with
`bm25_query_profile import NEW_ROOT CORPUS_JSONL SEGMENT_ROWS`, then
send JSON lines containing `query` and optional `scope`/`offset` to
`bm25_query_profile worker ROOT`. Compare every hit ID, rank, score bit and total
before interpreting interleaved warm-query latency. This is manual measurement,
not a CI performance gate; opening/building and serialization are outside timing.

### Manual performance evidence (#1940 / #1942)

The source-bound paired comparison is in
[BM25 and namespace measurements](benchmarks/pr1952/README.md). Synthetic
Search covers 13 request shapes; SciFact covers all 300 test queries. The
manual `compare.py` driver freezes/hashes executables and verifies complete
query outputs before accepting timing receipts. This adds no CI lane or profile.

The directory-barrier implementation was withdrawn from PR #1952 because its
checkpoint p99 non-regression was not qualified. Its complete historical small
and bulk distributions remain in the report, including adverse tails. The
manual `crates/storage/examples/checkpoint_namespace_profile.rs` driver uses
ordinary embedded `GraphStore::checkpoint` with strict default durability and
checks every node before/after and after reopen. Build with
`cargo build --locked -p hawdb-storage --release --example checkpoint_namespace_profile`;
run `checkpoint_namespace_profile NEW_PARENT_DIRECTORY`, sending JSON lines
with `rows`, optional `precheckpoint` and `branch`. This manual graph-only probe
adds no Storage regression cases or CI lane and does not qualify device power
loss, relational/DDL registry startup or transaction throughput.

## Carried graph bundles (issue 1641)

Integrity follow-up: https://github.com/nowledge-co/hawdb/issues/1955.
`api::tests::graph_bundle_integrity` runs in the existing general root group.
It damages populated canonical records, property spill, property projection,
adjacency descriptors, canonical manifests, retained relational row pages and
overflow extents while preserving file length, inode and modification time.
Each fixture first proves its exact selected-root binding survives an unchanged
checkpoint. Publication must refuse with `StorageIntegrity`, leave the selected
head byte-for-byte unchanged, poison the handle and invalidate an independent
captured SQL snapshot. Manifest and row families may refuse at an earlier
independent binding check; their coverage does not imply they reach the new
prior-root lookup. The common closure planner compares its existing streamed
digest against the selected sealed root's sorted binding for an already-bound
path, adding no payload scan. Fresh generation paths remain eligible.
The automatic owner operation-retry tests additionally hold an admitted SQL
snapshot across a carried manifest or payload mismatch and require refusal
after the worker reports the error. Existing private WAL I/O and preparation
I/O guards retain non-poisoning retries. Candidate bootstrap uses detached
poison flags; on an integrity failure it rechecks selected-root bindings with
checkpoint work accounting, preserving shared readers only after verifying the selected source intact.
A stopped or refused diagnostic leaves integrity unresolved and fails closed. This failure-only diagnostic can scan the selected
closure; ordinary successful carry adds no payload scan. Storage preparation
state tests use an admitted branch and a damaged private candidate to prove
verified source readers stay usable, then cancel the source diagnostic and
require shared invalidation for unresolved integrity.
Storage artifact-binding tests distinguish physical length/CRC/SHA mismatches
(`StorageIntegrity`) from format/budget admission refusals (`Storage`). No
profile, timeout, feature matrix or CI lane changes.

The existing storage unit owner (`//crates/storage:hawdb_storage_tests`)
includes `store::graph_checkpoint::graph_bundle_tests` and the v2 manifest
codec guards. They cover complete payload/descriptor carry, byte/inode identity,
including checksum-valid rejection of published v2 manifests whose graph
generation and source epoch are both `none`, with explicit G=C, empty initial
and legacy v1 positive controls. They also cover
relational DDL/writes, backup/restore/scrub, graph WAL replay, direct graph
Catalog changes, post-reopen carry, projection-debt status and candidate cancellation/catch-up. The original inline
`store::tests` functions are mechanically included from
`store/tests/graph_store_cases_{1,2}.rs` in their original namespace; their test
inventory and execution owner are unchanged.

The root unit owner covers `api::tests::read_transactions::read_transaction_retains_carried_graph_base_until_release`
(real out-of-core C!=G reader, four checkpoints, graph mutation, graph-only
retention and release) and `store_facade_tests::derived_repair_tests::carried_graph_repair*`
(checksum-bound quarantine and interrupted repair before/after head publication).
The existing power-loss discovery/sharding owner includes
`api::tests::power_loss::graph_bundle_carry` under both durability policies;
it materializes the existing complete lost/torn/reordered publication plans
around both head-rename boundaries and acknowledgement. No profile, timeout,
feature matrix or new CI lane is introduced.

Existing reader/cohort tests compare checkpoint C and graph G independently in
both Materialized and OutOfCore modes, including queued cancellation, failed
writer retirement and concurrent final fork drop. A graph bundle that is still
current remains retained after reader release; reclamation checks first advance
the graph and its preceding checkpoint. Corruption fixtures explicitly dirty
the graph when they require an uncached fresh bundle, and target manifest G.
These cases remain in the general, concurrent, recovery and analytics-core-general
root partitions; replay the four owners with
`bazel test //:hawdb_unit_general_tests //:hawdb_unit_concurrent_tests //:hawdb_unit_recovery_tests //:hawdb_unit_analytics_core_general_tests`.

The full storage TLA suite owns `HawDBGraphBundleCarry` and its six negative controls plus a
carried-suffix reachability control; see [scope and refinement argument](GRAPH_BUNDLE_CARRY.md). Replay
with `cargo test --locked -p hawdb-storage --lib -- graph_bundle durable_manifest`,
`cargo test --locked -p hawdb --all-features --lib -- read_transaction_retains_carried_graph carried_graph_repair graph_bundle_carry`,
and the model/evidence/mutant commands in `docs/tla/README.md`. These bounded
fixtures do not qualify physical devices, Windows namespace behavior or LDBC/TPC-C throughput.


### Independent adjacency checkpoint origin

Issue: https://github.com/nowledge-co/hawdb/issues/1960.
[Design and boundaries](INCREMENTAL_GRAPH_CHECKPOINT.md).
The existing `//crates/storage:hawdb_storage_tests` owner includes the
`store::graph_checkpoint::graph_bundle_tests` independent-adjacency cases:
Materialized/OutOfCore repeated node-property updates, exact carried bytes,
reopen/backup/restore/scrub, relationship-property invalidation, reader-owned
adjacency retention independent of canonical files, release/reclamation and
captured candidate relationship suffix replay, one-epoch mixed node-property
and relational transaction replay, and Catalog/nondefault configuration refusal.
Manifest codec guards cover v3
independent origins, legacy uniform origins, future-version refusal and the
common checkpoint replay boundary. The existing general root integrity family
`api::tests::graph_bundle_integrity` now damages a descriptor carried across
node-property checkpoints with A<G, requiring unchanged head, poisoned owner
and invalidated captured reader. The existing general root read-transaction owner additionally pins an A<G
snapshot across four relationship-property rebuilds, compares actual Cypher
traversal rows with its original values, and verifies family-specific retention
and release. Existing interrupted derived-repair fixtures
quarantine and resume A<G sources on both sides of head publication. The existing
power-loss carry fixture starts from populated A<G roots and retains the full
lost/torn/reordered plan inventory under both durability policies. Existing test lanes, profiles, timeouts and
feature matrices are unchanged. Replay through the owning targets, or the
storage Cargo `graph_bundle_tests` / `durable_manifest::tests` filters.

Manual benchmark (not CI):
`cargo bench --locked -p hawdb-storage --bench graph_checkpoint_carry -- <new-root> <nodes> <edges> <rounds> <carry|rebuild>`.
Two untimed warmups precede measured synchronized OutOfCore checkpoints. JSONL
includes checkpoint duration and newly written graph/adjacency bytes. Node-only
updates are paired with a relationship-property rebuild control; record
verification, scrub and reopen run outside timing. Report compilation separately
from execution and retain raw output. No first-build or remote CI speed claim
follows from this local manual benchmark.

The companion embedded API measurement includes immutable sealed-root closure
validation and publication:
`cargo run --locked --release --example graph_checkpoint_carry_bench -- <new-root> <nodes> <edges> <rounds> <carry|rebuild>`.
It disables background maintenance through typed runtime configuration to keep
checkpoint work inside explicit calls, and records synchronized mutation time
separately. It uses identical workload and warmup conventions through fixture
Cypher and the public `Database::checkpoint` API. Timed work excludes queries
and record assertions; output labels the API explicitly. Keep these results
separate from the low-level GraphStore measurement. Both default to
SyncOnEveryWrite and verify records, scrub and reopen outside timing.
The embedded example accepts `sync-every-write` or `sync-on-checkpoint` after
the required arguments, independently of pacing and profiling options. The
latter uses the existing typed durability policy: complete transaction WAL
writes reach the OS cache before acknowledgment, without per-commit sync.
Power loss may discard recent acknowledged writes; checkpoint/seal and branch
publication retain their durability barriers. Ready and result rows identify
the selected policy, which is also used for reopen. Compare modes on the same
binary and report mutation and checkpoint tails separately; these are different
durability guarantees, not an equivalent-durability performance improvement.
Use `checkpoint-every=N` (positive integer, default 1) to compare repeated
writes between barriers. Both warmups and the final measured write checkpoint;
otherwise checkpoints follow the measured-write interval. Rows explicitly mark
`checkpoint_performed`; skipped checkpoints have zero duration and new bytes
and must be excluded from checkpoint percentiles. Include every mutation in
write percentiles, including the first write after each checkpoint. Reopen also
verifies every final updated property value. Keep interval and policy identical
when comparing source revisions, and report both when comparing modes.

The same embedded example supports optional `step-node` / `step-relationship`
stdin pacing for immediate A/B and B/A operation pairs. Workers announce
`hawdb-checkpoint-pair-v1`, manifest version and background-maintenance state,
wait for `step` before each mutation/checkpoint, and wait for `finish` before
scrub/reopen. Initialize both fixtures before timing and allow only one active
worker. Record order and per-pair durations; keep full-run and paired evidence
separate. This remains manual-only and introduces no CI execution lane.

For manual Unix diagnosis, append `cpu-profile` after the step mode. Resource
snapshots outside both wall timers report process-wide user/system CPU, faults,
context switches and block counters. The existing typed telemetry sink supplies
cumulative WAL append/flush durations and bytes. Subtract before/after counters
per phase; process CPU includes all threads, and wall time minus CPU is not an
I/O-only measurement. Telemetry and sampling overhead make these diagnostic
runs distinct from ordinary acceptance measurements. Default runs install no
sink and retain their timing boundaries; durability and checkpoint-interval
fields are present independently of profiling.

The existing storage WAL binary unit owner also checks pre-encoded adjacency
impact for empty, node-only, mixed and relationship-property batches, together
with exact ordinary/prepared WAL byte parity. Its cached classification must
not change success-only publication or replay invalidation. The manual paired
benchmark remains the foreground-performance acceptance owner; a removed
operation scan alone does not establish an end-to-end improvement.

The storage immutable-root unit owner also covers object-store custody across
prepared handoff: already completed staging/kind ancestry barriers are retained,
while final object-directory synchronization and full content verification still
run. Directory fault injection distinguishes reuse from retargeting the public
object-store path; restored-stamp corruption must fail before changing the head.
Each refusal reopens the old head and replays the complete acknowledged writes.
This remains in the existing storage unit lane; no new timing CI is introduced.

Unix sealed-producer publication also has direct-link coverage in the same
immutable-object storage unit owner: source bytes are fully hashed and synced,
the installed link must match a held source inode, and the final object name
barrier cannot be skipped. No intermediate staging name is created. Unsupported
links retain copying and managed COW, while other platforms retain staging.
Source replacement with identical bytes/restored mtime refuses publication and
retains foreign link evidence. A focused PowerLossModel observation before and
after the target directory barrier checks lost names versus complete persisted
payloads; existing root lost/torn/reordered cases remain integration owners.

The same storage unit owner includes `read_view::generation_identity_tests`:
compact physical-origin representation must distinguish an absent checkpoint
from generation zero and retain independent canonical/adjacency pins. A 64-bit
compile-time size ceiling keeps the extra origin within the original 56-byte
published identity. Public optional getters and diagnostic Debug formatting
retain their previous semantics.

Source-bound measurements, complete raw operation pairs, foreground controls,
exploratory whole-run data and the remaining packed-identity acceptance gate
are recorded in [PR #1961 evidence](benchmarks/pr1961/README.md). Its reference
controller/analysis scripts remain manual developer artifacts; they add no CI
job, scheduled campaign or production dependency.

The [checkpoint synchronization investigation](benchmarks/pr1961/SYNC_INVESTIGATION.md)
also owns manual v3/v3 handoff/publication comparisons and bounded macOS arm64
per-call tracing. These are diagnostic artifacts outside CI. Traced timings and
the rejected immediate-write logger never replace ordinary performance gates;
complete raw pairs, compressed trace logs and ABI probe provenance are retained.

### WAL batch encoding buffers

The ordinary `//crates/storage:hawdb_storage_tests` owner covers record-local
operation/value buffer reuse, independent checkpoint-codec byte equality after
large-to-small payload transitions, and bounded native scalar-batch allocation
counts. Existing all-operation/value wire fixtures, invalid nesting, replay and
power-loss tests remain active. Scratch buffers above 64 KiB are released after
each frame; no process/thread cache or persisted format is added.

`cargo bench --locked -p hawdb-storage --bench wal_batch_encode -- <workload> <items> <rounds>`
builds the manual step-controlled encoding-only diagnostic. After readiness,
write one `step` per round plus two warmups to stdin, then `finish` after both
paired workers have completed timing. Workloads are `node`, `relationship`,
`large-small`, `list`, `map`, `temporal`, `temporal-list`, `temporal-map` and
`temporal-properties`. Collection workloads encode one operation with the
requested item count; other workloads encode that many operations. Readiness
reports both counts. The finish barrier prevents final-process cleanup from
overlapping the peer's last timed encoding. Its borrowed input setup,
wire roundtrip and complete byte checks remain outside its encode timer. This
is not synchronized commit throughput, query latency or tail acceptance. Keep
it outside CI; strict workspace all-target Clippy still checks its source.

[WAL encoding evidence](benchmarks/pr1961/WAL_ENCODING.md) retains the manual
encoding-only pair controller, shared-host ordinary query pairs and separately
instrumented 24/120-pair CPU/WAL/call diagnostics. These add no CI execution
lane. Keep the measured byte checks, large-first payload control, source hashes,
all unfavorable samples and compiler-idle acceptance blocker explicit.

### Recursive WAL collection buffers

The same `//crates/storage:hawdb_storage_tests` owner covers List/Map/property
entry scratch reuse. A frozen allocating container control checks complete wire
bytes and native allocation traffic: 4096 scalar elements or empty child containers must require at least
4096 control allocation requests, fewer than 64 optimized requests, and no
increase in total requested bytes. Counts are thread-local allocator requests,
not elapsed time, live memory or process RSS, and remain useful on a busy host.

Portable regressions cover empty containers, length-prefix transitions at
127/128 and 16383/16384, oversized payloads followed by recursive/small values,
independent checkpoint-codec equality and decode roundtrips. Scratch capacities
above 64 KiB are released after each element/entry; before encoding a nonempty recursive
child, preceding scalar capacity is released even below that cap. Empty child
containers keep the nonrecursive reuse path. No new CI
lane, persistent format or benchmark run is added. Compiler-idle full-query
performance acceptance remains separate from these allocation contracts.

The same unit owner covers direct fixed-width temporal payload encoding for all
five temporal kinds, including negative durations and offset/calendar edges.
A preallocated output with an existing prefix must encode without allocating
and preserve the former framed bytes; an empty output must allocate once for
the complete frame without intermediate payload growth. One- and 4096-value scalar batches,
Lists, Maps and node property records must use fewer than 64 allocations and
match the independent checkpoint encoder, prepared/ordinary bytes and decode
roundtrips. These bounds include output growth; they do not measure live memory.
The temporal payload codec, length prefix, default durability and recovery
boundaries remain unchanged. Manual `temporal*` workloads measure elapsed
encoding separately from the ordinary embedded query/checkpoint comparison.

## Native build cache and iOS packaging (#2234)

`bindings/swift/test_build_apple.py` runs in the existing Swift Apple workflow
before native compilation. It retains the device/both-simulator architecture,
canonical-header and static-link flag refusals, and covers declared Bazel
compiler diagnostics on a cache hit, exact artifact selection, missing/empty/
ambiguous outputs and unsupported platform refusal. Replay:
`python3 bindings/swift/test_build_apple.py`.

Node Bindings retains Node 22/24, installed npm and actual/ASAR Electron tests
against `//bindings/node:hawdb_node`. Native Release retains shared/static C
linking and Bun checks; Swift Apple retains device build and complete simulator
XCTest against all three release-profile Bazel slices. Cargo strict Clippy
remains independently owned; only Cargo downloads are cached. Build event JSON and iOS compiler
output artifacts distinguish first-build costs and cached actions; no test,
profile, timeout or architecture was removed to obtain cache hits.

`Native Cache Main` is a manually dispatched Intel `--config=prebuilt` compilation
owner that checks the release profile without a remote action cache; it does not publish
artifacts, run an extra test family, or replace downstream link acceptance.
It uses the existing 150-minute native-build ceiling, cancellation of superseded
main builds, one runner and no added retries. Its BEP records the added first-build
cost separately from PR execution and cache reuse. See the
[native cache policy](NATIVE_BUILD_CACHE.md). All branches use the same local
execution path without Google credentials or cache probes. Dependency caches
remain separate.

## Executor storage decoupling and real spill descriptor admission (#2313)

- `//:hawdb_unit_general_tests` (`executor::tests::spill_descriptors`): retains
  behavioral spill descriptor admission coverage against the real
  `hawdb_storage::file_descriptors::ProjectFileDescriptors` and production
  `FileOpenContext` `SpillIoBackend` adapter (`external_spill_descriptor_exhaustion_preserves_runs_and_retries_on_workers`,
  `shared_spill_directory_charges_each_queries_project`, and
  `project_spill_io_reserve_descriptors_transfers_inventory_and_boxed_handle_lifetime`).
  Covers pre-effect admission exhaustion, retry across a worker thread,
  reader/run lifetime pinning, cross-project isolation over a shared spill
  directory, and `reserve_descriptors` inventory transfer across boxed file
  handles. `//crates/executor:hawdb_executor_unit_tests` (`spill::tests`) keeps
  its storage-neutral `TestSpillDescriptors` unit tests as additional coverage.
  Replay: `cargo test --locked -p hawdb --lib executor::tests::spill_descriptors`.
- `//:hawdb_explain_public_api_compat_tests`
  (`tests/explain_public_api_compat.rs::graph_store_execution_adapter_satisfies_executor_store_contracts`):
  downstream external-crate compile guard verifying the supported migration
  from removed direct `GraphStore` impls to
  `hawdb::executor::store_adapter::GraphStoreExecutionAdapter` for
  `hawdb_executor::store::{GraphExecutionRead, GraphExecutionWrite}` and
  `ProjectFileDescriptors::spill_io_context()` -> `QueryMemoryLedger::with_file_descriptors`.
  Replay: `cargo test --locked -p hawdb --test explain_public_api_compat`.

Search projection syncs only at a checkpoint ([#2392](https://github.com/nowledge-co/hawdb/issues/2392))
uses the root `//:hawdb_unit_general_tests` owner (and the existing search and storage unit owners).
`hawdb-storage` `durability::deferred_scope_tests`: syncs under a registered root are skipped and
counted (publications = root syncs, bytes = file lengths) until `sync_tree`, a path outside every
scope is not deferred, scopes never overlap and deregister on drop. `hawdb-search`
`recovery_tests::synced_selector_protects_its_closure_in_cleanup_after_the_previous_one_is_gone`.
Root `embedded_store::tests::search_projection_checkpoint_sync_tests`: deferred publications are
counted until the checkpoint records the synced selector (equal to the active one); a default
(`PerPublish`) projection has no deferred state and its checkpoint is a no-op; a power-loss image
(files newer than the durable generation keep their names but lose their data, no clean marker)
recovers to the synced generation, reopens and holds exactly the documents the checkpoint covered,
and the same image without the synced selector is `Unrecoverable` (the pre-change outcome that sent
the host to a full rebuild); cleanup and reclaim keep every file of the synced generation across
compactions; the unsynced limits run a checkpoint inline; the change-log window never starts after
the last durable epoch under graph writes with a small window; a file or directory sync that fails during a
checkpoint (injected through `DeferredSyncScope::inject_sync_fault`) leaves the synced selector, the pending
counters and the covered epoch untouched, reports the error and leaves no temporary link, and the next
successful checkpoint advances the synced selector. The synced-generation contract (hawdb#2392 follow-up): the generation opened is durable at open, an
unsynced publication's generation is above the synced one, a checkpoint raises the synced generation to
at least the generation read after the publication, and after a power loss the document published at or
below the synced generation is present while the one above it is not; a `PerPublish` projection is
durable at its own generation. Checkpoint admission: with every Background I/O slot held by another
Background task (a device whose Background depth is one) the checkpoint is refused retryably with
`io_saturated` and the refusal count rises, and after `CHECKPOINT_STARVATION_REFUSALS` (3) refusals in a row
the next one is admitted in the Foreground pool and records the synced selector, while a checkpoint admitted
before that resets the count to zero; under Critical memory pressure every checkpoint is refused with
`memory_pressure` (more times than the escalation threshold), the count stays zero and nothing is recorded; an
escalated checkpoint is refused with `memory_pressure` when Critical pressure arrives after the threshold and
leaves the count unchanged; a checkpoint queued behind another Background waiter (`queued_ahead`) escalates
after the same number of refusals; a clean shutdown checkpoints and writes the marker while every
Background I/O slot is held and is refused under Critical pressure; a clean shutdown that meets a full Foreground pool (`foreground_task_saturated`) or held Foreground I/O (`io_saturated`) waits for it (bounded at 5 s) and checkpoints, and a final refusal (Critical memory pressure, returned at once) is counted by `search_projection_shutdown_checkpoint_refusals()` and recorded as the last error. Replay with
`cargo test --locked -p hawdb-storage --lib deferred_scope_tests`,
`cargo test --locked -p hawdb-search --lib synced_selector_protects` and
`cargo test --locked -p hawdb --all-features --lib search_projection_checkpoint_sync_tests`.

`relational_work_policy` (`src/api/tests/relational_work_policy.rs`, `crates/resource-profile/src/lib.rs`, `src/embedded/tests.rs`):
verifies the single-source typed `RelationalWorkPolicy` defaults (250,000 rows / 64 MiB shared-host, 25,000 rows / 8 MiB `MobileEmbedded`), `DatabaseConfig` and `StorageResourceProfileLimits` validation (rejecting unrepresentable `> isize::MAX` payload budgets before creating storage), atomic refusal in SQL staging and foreground `GraphStore` commits without partial publication, and WAL recovery independence under a tightened foreground policy (`ref #1332`). Replay with
`cargo test --locked -p hawdb-resource-profile --lib` and
`cargo test --locked --features test-support --lib -- relational_work_policy mobile_profile_uses_bounded_defaults`.
