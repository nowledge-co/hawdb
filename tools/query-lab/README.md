# Frozen query experiments

An independent, unpublished developer tool over the ordinary embedded HawDB
API. `query-workloads` owns pure generation; this tool owns frozen manifests,
execution, complete typed result retention and experiment reports. Shiro's
opt-in `sqlsmith` subcommand delegates to this same library. Production HawDB
has no dependency on either tool. All targets and campaigns are manual only.

## Compare template and recursive generation

Run from the repository root. Paths must be new; artifacts are never overwritten.

```console
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- freeze /tmp/smith.json 7 144 128
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- compare /tmp/smith.json /tmp/smith-report.json
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- replay /tmp/smith.json 3
```

The equivalent Shiro entry point is:

```console
cargo run --locked --manifest-path tools/shiro/Cargo.toml --bin shiro -- sqlsmith freeze /tmp/shiro-smith.json 7 144 128
cargo run --locked --manifest-path tools/shiro/Cargo.toml --bin shiro -- sqlsmith compare /tmp/shiro-smith.json /tmp/shiro-smith-report.json
```

`freeze` stores every DDL/insert/index statement, typed parameter, query,
generator mode, seed/index and budget. SHA-256 covers the canonical serialized
manifest. Loading verifies the digest and budgets; execution and replay do not
call generation. Tool users can edit a `Manifest` and call `Frozen::seal` to
create a new identity for a minimized case. The digest detects accidental
changes; it is not authentication for untrusted SQL. Use an isolated developer
process and known manifests.

Both modes execute against one materialized fixture and pinned snapshot.
Reports retain every cell, including generation refusals, parse/bind failures,
unsupported capabilities, runtime errors, resource refusals, timeouts, panics
and unexecuted cells. Invalid setup censors all cells and retains its error.
The denominator is the entire frozen inventory. Syntax combinations count only
completed executions. Access-shape diversity uses executed operator/access
profiles; these do not identify every physical operator. No failed query is
counted as successful coverage.

Errors are replayed using the exact stored setup, SQL and parameters in a fresh
database while the campaign budget remains. Failure replay rate is reproduced
signatures divided by all failed cells; it is null when there are no failures.
Repeated result equality retains schema, scalar types, NULLs and multiplicity;
ordered outputs retain order and bags are canonically sorted. This experiment
measures executable coverage and repeatability. It has no independent result
oracle, so successful execution does not prove semantic correctness. Shiro's
existing TLP/NoREC/metamorphic/plan oracles remain unchanged and separate.

## Cardinality diagnostics

Freeze a separate 77-case directed inventory, execute it through the same
snapshot/budget/replay path, and analyze one validation observation per cell:

```console
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- freeze-ce /tmp/ce.json 7 128
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- ce-run /tmp/ce.json /tmp/ce-base-run.json
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- ce-report /tmp/ce.json /tmp/ce-base-run.json /tmp/ce-base-report.json
```

`freeze-ce` accepts 64 or 128 rows per populated table. Its versioned manifest
retains stable case IDs, cohort/family labels and independently enumerated
expected result counts. It freezes typed parameters, complete setup and budgets
before execution, just like SQLsmith. Existing SQLsmith manifest hashes remain
unchanged. `ce-report` also accepts existing SQLsmith/cost run records; those
cases have no independent expected-result count. Repeated warmup/measurement
rounds never multiply the CE sample weight.
Later failed or unexecuted rounds censor that case's CE metrics rather than
silently accepting its initial successful observation.

Each report retains all frozen cases and physical access/join observations.
Query-result counts are checked against fixture truth separately from CE.
Estimated/actual counts are compared only at the same operator output boundary,
with complete consumption. A residual predicate or aggregate without its own
profile is not measured merely because its input scan has a profile.
Missing observations, failed setup/execution, result-count mismatches, missing
operator evidence, uninvoked operators and partial consumption remain visible.
The independent oracle checks counts, not the complete semantics of result values.

For positive counts, Q-error is `max(estimated / actual, actual / estimated)`;
signed bias is `log2(estimated) - log2(actual)`. Zero/zero, zero actual and zero
estimate are separate cohorts without smoothed Q-errors. An estimate of one on
empty output is counted explicitly; it is compatible with a minimum-one floor
but does not prove that provenance. Percentiles use nearest rank, report null
for empty positive cohorts, and include p50/p90/p95/p99/max. Reports retain
under/overestimation counts, cohort/family/operator breakdowns and the ten worst
positive pairs. A large Q-error is diagnostic evidence, not a correctness or
performance failure by itself.

Run the candidate binary against **the same frozen manifest** into a new raw
run file, then compare the two source-bound observations:

```console
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- ce-diff /tmp/ce.json /tmp/ce-base-run.json /tmp/ce-candidate-run.json /tmp/ce-diff.json
```

The comparison refuses foreign manifest identities and malformed/duplicate
operator evidence. It retains the complete case inventory, including cases
missing from one run. Complete typed results, executed access shapes and operator
identities must agree before pairing. Changed actual counts and partial/absent
observations are not scored as CE regressions. Paired Q-error distributions use
the same positive pairs on both sides; zero-case changes are separate. Each
input's canonical run-record digest and environment are retained. Checkout
observations still do not attest the compiled engine: retain source revision,
build configuration and binary with each run.

Access shape is not a complete physical fingerprint, and these diagnostics do
not re-cost plans, inject actual cardinalities, change statistics or establish
plan regret. `ce-diff` returns success for a well-formed diagnostic even if it
reports regressions or unpaired cases; inspect the comparison counts. `ce-report`
returns failure when a frozen case lacks valid result/operator evidence while
still writing its diagnostic artifact. All artifacts remain outside Git.

## Compressed graph statistics

The graph adapter freezes 20 indexed/unindexed cases with hot/cold equality,
numeric ranges, missing properties, duplicate IN values and not-equal. Fixture
rows are bounded to 64..=1024. The manifest includes `frontend: cypher`; legacy
SQL manifests omit this default field and preserve their canonical hashes.

```console
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- freeze-graph-stats /tmp/graph-stats.json 42 128
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- ce-run /tmp/graph-stats.json /tmp/graph-stats-run.json
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- ce-report /tmp/graph-stats.json /tmp/graph-stats-run.json /tmp/graph-stats-ce.json
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- cost-check /tmp/graph-stats.json /tmp/graph-stats-cost-check.json
```

Graph observations use the embedded qualification API: plan, raw cost and actual
operator outputs belong to the same execution on a pinned snapshot. Each call
bypasses the physical cache. Only successful whitelisted no-LIMIT/no-existence
queries establish complete child consumption; missing/uninvoked counters remain
unobserved. Frozen counts check fixture truth independently from estimates.
Graph evidence includes the complete selected tree fingerprint, statistics
decisions and whole-call latency. Stage timings and allocator peaks remain null;
CE IDs are native graph ordinals plus one to preserve the common nonzero ID
contract; `native_ordinal` retains the exact graph identity in raw evidence.
RSS fields are optional process observations, not per-query allocation peaks.
`cost` runs the same rounds in release mode. This measures selected-plan
observations, not candidate regret or an automatically fitted cost policy.
See [the distribution contract](../../docs/COMPRESSED_HISTOGRAMS.md).

## Bounded Sort/TopN candidate proof

Phase 1 of the optimizer cost qualification protocol has one fixed Cypher
correctness proof. It creates a 64-row duplicate-key fixture, executes the
ordinary, TopN and Sort-plus-Limit candidates on one pinned snapshot, compares
complete ordered typed results and writes a new report:

```console
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- cost-proof /tmp/cost-proof.json
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- cost-proof-replay /tmp/cost-proof.json
```

The report uses the deliberately narrower
`hawdb-optimizer-cost-qualification-phase1-v1` protocol and retains the typed
parameter, fixture digest, ordered candidate inventory, complete physical
fingerprints, physical properties, raw cost components, immutable
coefficient-policy identity, operator cardinality estimates, statistics
decisions, failures, per-attempt work and full results. A shared campaign
deadline/work limit encloses fresh equal per-candidate deadline/work scopes;
output and memory limits are also recorded. Replay binds every candidate to its
retained fingerprint and refuses stale, duplicate, missing or over-limit
inventories. Reports are never overwritten.

This proof intentionally records no timing sample and makes no fastest-plan,
regret, source/build attestation or coefficient-promotion claim. In particular,
it is not the complete `hawdb-optimizer-cost-qualification-v1` measurement
protocol. It proves the legal candidate and correctness-evidence path needed by
the later source-bound four-family runner.

## Frozen cost baseline

`freeze-cost` invokes the same generator with 32 nodes, depth four, at most two
relations, 16 output rows and 64 KiB payload. Defaults use 24 cases per mode and
1,024 fixture rows. The ordinary `freeze` profile uses 96 nodes, depth six,
three relations, 64 output rows and 256 KiB payload. Typed callers can provide
other validated `Limits` without changing engine policy.

```console
cargo run --locked --manifest-path tools/query-lab/Cargo.toml -- freeze-cost /tmp/cost.json 42 24 1024
cargo run --locked --release --manifest-path tools/query-lab/Cargo.toml -- cost /tmp/cost.json /tmp/cost-report.json
```

One validation, three warmups and fifteen measurements execute per cell, on the
same snapshot with no intervening mutation. A separate frozen schedule seed
shuffles each round. Each measurement must match validation's complete typed
result and executed access shape. Failed cells retain all later attempts as
`not_run`; incomplete sampling has no median. `cost-check` exercises exactly
this protocol under the checked profile; `cost` refuses checked builds.
Compilation and fixture setup are outside query timings. Raw samples include
parse/bind/plan/execute, complete profiled-call latency, available cost components,
operator rows, storage counters and tracked blocking memory. Timing includes
query preparation and owned output, but excludes host report serialization.
Results describe warmed materialized data; no cold/device-cache claim is made.

This implements workload reuse, ordinary-plan baseline collection and the fixed
Cypher Sort/TopN phase-1 proof, **not** the complete
[optimizer cost qualification protocol](../../docs/specs/OPTIMIZER_COST_QUALIFICATION_SPEC.md).
The SQL adapter still has no candidate selector or complete physical fingerprint;
no adapter provides four-family paired timing, regret or a fitted coefficient
change. SQL from different generator modes is never treated as alternative plans
of the same query. Missing cost, allocator/RSS and complete-plan evidence remains
null. Full scan/index, covering and ordered-index qualification remains in the
development plan.

## Bounds and evidence

Defaults: 5 seconds per query, 120 seconds per campaign including setup/replay,
10 million work units per query (a separate shared setup budget), 256 MiB
query memory and strict output row/payload caps. The frozen intermediate-row
budget separately reserves for dimension rescans and unfavorable join orders:
`clamp((rows + 8) * 8^(max_relations - 1) * max_relations, 1024, 100000000)`.
It is an admission ceiling, not an output-size estimate. Manifest limits cap cases at 512 per
mode, fixture rows at 100,000 and serialized input at 64 MiB. After 32 MiB of
retained observation payload, later attempts are refused; the final admitted
observation and all omitted-cell records remain. Metadata/report serialization
is outside engine query budgets. Raw reports and progress logs belong outside
Git. These runtime deadlines are cooperative, not process isolation or a hard
wall-clock guarantee. Run an external process timeout for untrusted experiments.

Before each query the CLI flushes its replay address to
`REPORT.progress.jsonl`. An abort, external timeout or crash leaves that address
for `replay`; an incomplete log is not a successful campaign. Panic stops use of
the current fixture. Process crashes cannot be caught by the Rust runner.

Environment records distinguish observed checkout state from compiled-engine
provenance. Retain the binary, build command, source commit and uncommitted diff
with a measurement report; a runtime `git rev-parse` alone cannot attest which
engine was compiled. Compare profiles and feature sets explicitly: standalone
query-lab uses HawDB without default features, while Cargo Shiro unifies its features. The Bazel query-lab target explicitly
uses `hawdb_minimal`, including when called from the Shiro binary.
Do not claim a performance improvement from these diagnostic baseline samples.

Manual controls:

```console
cargo test --locked --manifest-path tools/query-lab/Cargo.toml --all-targets
cargo fmt --manifest-path tools/query-lab/Cargo.toml -- --check
cargo clippy --locked --manifest-path tools/query-lab/Cargo.toml --all-targets -- -D warnings
bazel test //tools/shiro:shiro_tests //tools/shiro:shiro_cli_tests //:hawdb_linux_ci_fuzz_smoke_test
```

`//tools/query-lab:query_lab_tests` owns fixed-fixture validity, exact replay,
NULL/multiplicity, negative parse/output-refusal controls, setup censoring,
frozen cost sampling and the bounded candidate proof/refusal cases. It is
selected only by the manual Shiro test suite.

## Paired bounded-order measurements

The separate `hawdb-bounded-order-paired-measurement-v1` protocol adds a
manual diagnostic campaign for the current Cypher candidate adapter. Freeze
the manifest before measuring:

```console
cargo run --locked --release --manifest-path tools/query-lab/Cargo.toml -- cost-measure-freeze /tmp/order-manifest.json 4096
cargo run --locked --release --manifest-path tools/query-lab/Cargo.toml -- cost-measure /tmp/order-manifest.json /tmp/order-report.json
```

`cost-measure-check` runs the same result/scheduling controls without a
performance claim. The manifest bounds rows (64..32768), cases (8), warmups
(3), repetitions (15..30), payload width (1024 bytes), work and deadline.
Three default cells exercise broad duplicate/NULL keys, selective wide rows
with an offset, and empty output. All output is totally ordered by key/id.

Each cell retains one read snapshot. An initial untimed round freezes the
ordinary, TopN and Sort-plus-Limit identities, followed by three warmups and
fifteen rotated, serial paired rounds. Expected complete fingerprints guard
every repeat. Complete typed results are compared each time; the report keeps
one full result, avoiding repeated payload retention. Candidate results share
the existing bounded batch-result budget and are released between rounds.
The campaign records every scheduled cell/attempt, including setup failure,
batch refusal and unrun remainder. A batch error does not invent individual
timings for the candidates whose evidence the engine could not return.

The embedded qualification output separates preparation from admitted
execution plus complete result materialization. JSON conversion, comparison,
bootstrap analysis and fixture setup are outside those execution timings.
Reports retain raw samples, costs, operator outputs, work, ledger peaks,
available RSS observations and explicit unavailable input/probe/device-I/O
counters. Below-LIMIT operator outputs are not full-input cardinalities.

Cargo builds embed a Git revision and SHA-256 of repository Rust/Cargo/C/header
inputs, including untracked source, and the runner hashes its executable.
The receipt does not hash external registry contents; preserve lockfiles,
toolchain, build command and binary. Bazel correctness tools lack that Cargo
receipt and cannot claim a measurement run. Runtime checkout state remains a
separate observation. These manual receipts do not change production builds.

Within each query, equal fingerprints are deduplicated. The report retains
observed median regret, 5% practical ties and paired 95% bootstrap intervals
(2000 resamples with the manifest seed), and flags reliable cost inversions.
Failed, missing, unequal or zero-duration samples cannot yield regret. Fifteen
samples make no stable p99 claim. Observed-cardinality re-costing remains
unavailable: output counters alone cannot reconstruct input/probe work.

This is the first measured family, not the complete four-family protocol.
The report explicitly lists unsupported access, coverage and ordered-index
selectors, SQL, fresh-handle and OutOfCore adapters. Keep those gaps in the
denominator; no coefficient fitting or default policy change is included.

## Initial local evidence (2026-11-04 UTC)

Engine base: `612d010d4188fda6c6d9dca7c03a7ce82dd288d0`; tool changes are in
this delivery. Rust 1.97.1, Linux x86_64, ordinary repository profiles. With
144 cases per mode and the same 128-row fixture, the checked-profile comparison
produced the following completed-execution coverage:

| Seed | Template / recursive completed | Syntax combinations | Executed access shapes |
| --- | --- | --- | --- |
| 0 | 144 / 144 | 5 / 91 | 5 / 8 |
| 7 | 144 / 144 | 5 / 103 | 6 / 8 |
| 42 | 144 / 144 | 5 / 99 | 6 / 6 |

All 864 queries completed. Nine selected CLI replays retained identical complete
typed output. There were no natural failures, so the observed failure-replay
rate is null; dedicated missing-column and output-refusal controls reproduce
failures without treating them as agreement. The initial 2,160-record v5 extraction inventory remained unchanged. After
synchronizing main, the committed inventory is independently frozen from
`37c0c50ec` (campaign v6), preserving its scalar-regex shape and rewrite mapping. Eight query-lab controls cover frozen inputs, repeated-result
and access-shape drift, NULL/bag multiplicity, setup failure and refusal.

The constrained seed-42/24-cases/1,024-rows checked-profile cost replay completed
all 912 attempts across 48 cells, including all 15 samples per cell. These are
functional sampling controls, not latency evidence. An earlier pilot exposed an
undersized input-row budget; the explicit intermediate-row budget above fixes
that prerequisite without weakening the output bound. Its refused pilot is not
counted as successful sampling.

The initial release prerequisite build took 1,153 seconds; the final relink took
296 seconds while other required local checks were compiling. These are build
wall times, not query timings or evidence of a CI speedup. Raw manifests,
reports, progress streams and build/test logs remain outside Git.

After the build/test processes stopped, the release replay of the same frozen
48-cell cost manifest completed all 912 attempts. All complete typed outputs
matched the checked run; the snapshot epoch remained fixed. Campaign wall time
was 1.242 seconds, fixture setup 0.0377 seconds and the sum of the 720 measured
query-call durations 0.610 seconds. These are warm, materialized diagnostic
samples on this host, not a speedup, candidate comparison or qualification gate.

The required manual Bazel command reported 101/101 targets green (99 executed,
two cached); final-source confirmation reused those results. Shiro's actual
`sqlsmith` CLI completed its freeze/compare control. Independent tool formatting
and strict Clippy passed, as did the root formatting check and package/dependency
exclusion checks. The separate MVCC local habit completed 1,612 cases in 30.007
seconds after its compilation.

## Elastic query latency probe

`elastic-query-probe` is a manual fresh-process driver over the embedded Tokio
query path. The default binary and features of this workspace are unchanged.
Build with `--features bench-runtime` for the fixed-only baseline, or with
`--features elastic-memory` for candidate fixed/elastic comparisons. The former
contains no references to experimental APIs and can be copied onto the baseline.
Use identical lockfiles, compiler, profile and workload inputs for comparisons.

```console
cargo run --locked --release --manifest-path tools/query-lab/Cargo.toml --features elastic-memory --bin elastic-query-probe -- manifest.json /tmp/new-probe-db fixed
```

The manifest has `setup` and `queries` arrays of Cypher strings, positive
`concurrency`, `iterations`, `timeout_ms`, `blocking_bytes`, `pool_bytes`,
`initial_bytes`, `hard_bytes`, and one independently established
`expected_sha256` per query. Digests cover compact JSON with `columns` and ordered
`rows`; each row maps column names to `query_workloads::typed_value_json` values.
Use deterministic ORDER BY clauses. Duplicate rows, types and NULLs are retained.
A mismatch emits its complete actual typed result and fails the process. Errors
remain samples and never count as successful queries. Setup errors fail before
sampling. The new database directory and failure artifacts are retained.

Workers synchronize once before sampling, then rotate through the query list.
Each latency includes runtime dispatch, preparation, admission and full query
execution. Typed result hashing and fixture setup are outside that timer.
Hashing between requests affects offered load. The phase wall/CPU counters include
result normalization and sample construction; they are not engine-exclusive
throughput or CPU. These samples alone do not establish a complete qualification.
The report records source/manifest digests and all per-query samples. A campaign
controller must retain stdout, stderr, exit status, binary hash and environment,
including on failure. No CI job invokes this tool.

Candidate modes additionally accept `v2-benefit`, `v2-graph`, `v2-cache` and
`v2-full`. Benefit mode uses one-second freshness, five-second aging and maximum
weight four. Cache attachment uses a 4 KiB floor and 64 KiB reclaim batch; graph
mode enables only the existing exact external-state capability. Setup ends with
a checkpoint in every mode. Both fixed and elastic use `hard_bytes` as the
configured query ceiling and `pool_bytes` as the governor memory limit; elastic
adds its bounded pool within that same governor. Host pressure may further
restrict admission. Tuned-fixed comparisons use an explicitly identified input
manifest with the chosen blocking budget, preserving the same hard/global limits.

`docs/benchmarks/elastic-query-memory/generate_query_probe.py` generates a new
manifest directory for scan/filter, full sort, TopN, distinct, aggregate,
equality join and a cyclic graph with one exact directed shortest path. Expected
results are derived directly from integer fixture construction, not from an
engine execution. Width, row count, concurrency and iterations are explicit.
This initial corpus does not yet cover every pressure/storage/data axis in the
specification. The three-row CLI contract fixture checks all six execution modes
and negative error/mismatch/path-refusal receipts via `check_query_probe.py`.

Optional `warmup_iterations` defaults to zero; generated manifests use two.
Warmup samples and failures remain in the receipt with `warmup: true`. All workers
finish warmup before the measured phase starts. Analysis must exclude warmup
samples from latency percentiles while still checking their result/error status.


Resource counters start after all workers finish warmup and stop before worker
teardown. The report retains raw before/after POSIX process CPU, block-operation
and context-switch counters on macOS/Linux; other platforms report null. Subtract
CPU counters for phase CPU. Divide successful non-warmup sample count by phase
wall time for throughput **including validation and receipt construction**.
Failures remain in the denominator and must be reported separately. OS block
operations do not establish physical byte counts or completed durability barriers.
`peak_rss_bytes` is the process lifetime high-water mark, including fixture setup,
not a resettable query-phase peak. Raw counters are retained for independent audit.

Build `--features elastic-memory,bench-allocations` in a separate diagnostic pass
for requested live allocation sizes, phase peak, allocation count and bytes.
Counters span all Rust worker allocations, including benchmark receipts; they
exclude allocator metadata and native allocations outside Rust's global allocator.
Keep these instrumented timings separate from ordinary latency gates. The root
library allocator and all production binaries remain unchanged. Heap and RSS are
not query-ledger memory. The report identifies whether instrumentation is enabled.

Optional `diagnostics: true` selects the existing observed elastic API, retaining
queue/reclaim durations, grant/ledger peaks, refusal/recovery counters and logical
spill summaries, including failed-query summaries. Use it in a separate diagnostic
pass; fixed mode refuses this option because it has no equivalent observed API.
Missing completed execution profiles remain null. Operator replay/repartition
counts are not merge-pass counts, and logical spill bytes are not physical IO.

`worker_queries` optionally assigns one query index to each worker, with its
length equal to concurrency. The generated `mixed` workload uses one persistent
large-sort worker plus short scan/filter workers; it does not accidentally rotate
all workers into the large query. Empty/omitted mapping retains round-robin query
selection. All samples retain their actual query index for per-query tail analysis.

Resource snapshots also retain OS-attributed disk bytes from macOS
`proc_pid_rusage(RUSAGE_INFO_V2)` or Linux `/proc/self/io`, including Linux cancelled
writes as a separate counter. These process counters can include background work
and deferred writes; they do not prove device durability or isolate spill files.
Unavailable counters retain an explicit error and null data. macOS additionally
reports resident bytes at each boundary, distinct from lifetime peak RSS.

Successful result hashing streams canonical typed JSON into SHA-256, retaining
scratch for one row's keys and one typed value instead of duplicating the entire
result. Only mismatches materialize the full diagnostic JSON. Each request thread
records its own validation CPU using `CLOCK_THREAD_CPUTIME_ID` on macOS/Linux.
Subtract the sum for measured samples from process-phase CPU for
`cpu_excluding_validation_us_per_query`; never subtract wall time, since other
runtime workers can execute concurrently with validation. Result destruction
occurs after that thread CPU sample and remains in adjusted CPU. Clock failures
remain explicit; adjusted CPU is absent if any counter is unavailable. This
estimate still includes dispatch, request construction, bookkeeping and background
runtime work. The campaign reports both raw and adjusted CPU, with original inputs.

The generator accepts explicit `--blocking-bytes`, `--pool-bytes`, `--hard-bytes`
and `--initial-bytes` so default, tuned-fixed, near-ceiling and spill cases retain
identifiable limits. `--shape nested` adds nested lists/NULLs; `--shape skew`
concentrates seven eighths of rows in one group with tied sort keys. The additional
three-way equality join uses an independent integer identity oracle. Graph
`--graph-topology fanout` includes high-degree layers, a cycle and a duplicate
parallel relationship with a deterministic first path; `cycle` remains the deep
path case. Graph setup uses an ID index for fixture/end-point lookup. Other query
families retain their unindexed scan paths. These generators do not widen engine
hard limits or claim that arbitrary deep paths must complete.

For actual segment-cache qualification, set the manual manifest's
`storage_residency` to `out_of_core` and optionally set positive
`segment_cache_capacity_bytes`. Defaults remain unchanged. `storage_before_warmup`,
`storage_before`, and `storage_after` contain actual residency and cache counters;
these snapshots run outside the measured interval while workers are parked.
Use counter deltas to establish cache access. Do not infer out-of-core execution
from a `v2-cache` label or interpret these counters as physical disk bytes.

The manual query probe retains typed resource refusals separately from query
errors. Its nonzero exit and `all_results_match: false` remain authoritative.
`measure_queries.py --allow-resource-refusals` explicitly permits recording
those outcomes and continuing other modes; it never accepts arbitrary errors,
semantic mismatches, cancellation, queue expiry or CPU/I/O admission failures.
An affected run records completed/refused attempts, including warmups, and has
no throughput/latency comparison. Unchanged manifests and independent result
digests still validate every completed query. The default remains fail-fast.
Classifier controls cover typed budget units/boundaries and misleading error
wording; controller controls cover explicit opt-in, mixed outcomes, warmup
refusals and timing exclusion. These are manual-only harness checks.
