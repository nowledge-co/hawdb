# Experimental elastic-memory measurement receipt

Status: diagnostic measurements, **not a performance acceptance pass**.

The driver writes each completed sample atomically, including the exact command,
raw stdout/stderr, binary hashes and host platform. A failed or interrupted child
retains its in-progress command and partial output; completed samples remain in
the receipt. Missing, duplicate or wrong-scenario metrics fail the campaign.
The receipt does not imply performance acceptance or sufficient p99 coverage.
It also reports per-scenario paired-round percentile bootstrap intervals for
changes in median worker time, process wall time and child CPU time. The method
uses 2,000 resamples and seed 42, retaining the same round indices in both modes;
warmups are excluded. CPU includes child startup, as before. Intervals are
diagnostic estimates, not tail-latency evidence or simultaneous confidence across
the complete matrix; no aggregate pass is inferred from them.
Replay the manual receipt-integrity controls without launching workloads:

```sh
python3 -B -m unittest discover -s docs/benchmarks/elastic-query-memory -p test_measure.py
```

## Follow-up: resident sort and permit growth

Implemented three bounded changes:

1. When all demands fit, skip the coordinator's water-level binary search.
   Contended allocation retains max-min targets and an independent round-robin
   model checks the results.
2. Reuse the binding payload size for resident Sort/TopN source release and
   output admission. No per-row cache, row-layout growth or budget relaxation.
3. Grow an existing elastic permit in place. Backends that do not implement the
   defaulted optional method keep the reserve-and-merge fallback. Refusal keeps
   the prior lease intact, and result ownership still survives execution closure.

In the 8,192-row probe, total measured allocations changed from 82,533 to 82,363:
**elastic overhead decreased from 171 allocations to one**, relative to 82,362
fixed-mode allocations. This is a reduction in permit allocation overhead, not
an assertion that all query allocations fell by 99%. Measured heap growth stayed
12,757,594 bytes elastic / 12,757,578 fixed; ledger peak stayed 5,677,488 bytes,
with zero spill and unchanged result checksums.

### Timing correction and final measurements

The original `elapsed_us` timer includes barrier release, worker wakeup
and the main thread being scheduled after join. On this busy machine it reached
11–23 ms even though the small workload itself took tens of microseconds.
Both the baseline and candidate probes now additionally time the actual worker's
`stream_sort_batches` call, after the start barrier. The original wall metric is
retained; no old samples are relabeled as worker measurements. In a multiworker
scenario the additional metric is the maximum worker duration.

Final comparison: baseline engine `68afda32edfb62b7af14da7072766c5f32d780bc`,
identical scenario/timer adaptations, pinned toolchain and global release profile;
80 alternating fresh-process samples per mode after two warmups. Builds and tests
were not run concurrently with measurement. Incremental probe builds took
34.15 seconds candidate and 11.49 seconds baseline.

| In-memory metric, median | Baseline fixed | Candidate fixed | Candidate elastic |
| --- | ---: | ---: | ---: |
| Worker execution (microseconds) | 8,342.5 | 8,286.0 | 8,362.0 |
| Original wall interval (microseconds) | 22,284.5 | 21,426.5 | 21,226.0 |
| Child CPU including startup (microseconds) | 11,658.0 | 11,878.0 | 11,958.5 |
| Allocations during execution | 82,362 | 82,362 | 82,363 |

Worker medians: candidate fixed -0.68% versus baseline; candidate elastic +0.23%
versus baseline and +0.92% versus candidate fixed. Paired bootstrap of 80 rounds
(2,000 resamples, seed 42) gives a 95% interval of [-2.15%, +4.38%] for the last
comparison. That interval crosses the 3% gate: **no general latency/throughput
improvement or full performance acceptance is claimed**. These data establish the
allocation reduction and bound this particular diagnostic, not mixed-query p99,
RSS, graph workload coverage, or V1/V2 production qualification.

The earlier same-day uncorrected trials are retained as
`.context/elastic-memory/retarget-comparison.json`,
`.context/elastic-memory/sort-sizing-comparison.json`, and
`.context/elastic-memory/sort-final-comparison.json`. They showed timing variance
and do not independently establish a speedup. The old prototype executable was
preserved at `.context/elastic-memory/spill_resource_probe-before-retarget`.
Use `--include-baseline-elastic` only with a baseline supporting `--elastic`.

Final raw receipt: `.context/elastic-memory/worker-timed-comparison.json`.
Replay with the common driver and both adapted probes:

```sh
python3 docs/benchmarks/elastic-query-memory/measure.py \
  --baseline /path/to/baseline/target/release/examples/spill_resource_probe \
  --candidate target/release/examples/spill_resource_probe \
  --output .context/elastic-memory/worker-timed-replay.json \
  --scenario in-memory --scenario small --iterations 80
```

Follow-up native verification: 21 QoS cases, 32 ledger cases, 19 sort cases
(one manual campaign remains ignored), 13 pipeline cases, and 3 public portable
cases passed. `cargo fmt --all -- --check`, full workspace/all-target/all-feature
strict Clippy, minimal WASM strict Clippy, and `git diff --check` passed on
these changes. WASM evidence is compilation-only. Replays use the
commands below plus the sort/pipeline commands in the linked family. The optional
permit-growth trait method and sized transfer are covered without removing any
existing regression cases.

See [resident sort output contracts](../../test-index/in-memory-sort-output.md).
Public binding signatures, persistent formats, fixed defaults and error codes
remain unchanged. The new permit trait method is defaulted and source-compatible;
no C ABI layout or symbol changes are introduced. This is a source assessment,
not a claim that every binding platform ran.

## Initial measurement: sources and method

- Baseline: `68afda32edfb62b7af14da7072766c5f32d780bc`.
- Candidate: uncommitted elastic-memory changes based on that revision.
- Platform: macOS 27.2.1, arm64; pinned Rust 1.99.1.
- Both executables use the repository's global Cargo release profile and locked dependencies.
- Baseline engine is unchanged. Its probe has only the identical `in-memory`
  scenario added: `(1, 8192, 128, 16 * 1024 * 1024)`.
- Two warmups and twenty measured fresh processes per mode/scenario; baseline,
  candidate fixed, and candidate elastic order rotates each iteration. Processes
  run serially; the concurrent scenario itself has four workers.
- Execution elapsed time excludes process setup; child CPU includes setup.
  Heap growth is counting-allocator evidence, not RSS. Admission is outside the
  execution timer. This is an executor sort probe, not an end-to-end graph benchmark.
- First release builds: candidate 74 seconds, baseline 70 seconds. These are
  local build costs, not remote CI estimates.

## Median execution time (microseconds)

| Scenario | Baseline | Candidate fixed | Candidate elastic | Elastic vs fixed |
| --- | ---: | ---: | ---: | ---: |
| small | 401.0 | 451.5 | 403.0 | -10.74% |
| in-memory | 10,890.0 | 10,817.0 | 10,985.0 | +1.55% |
| wide | 114,379.0 | 131,946.0 | 120,298.5 | -8.83% |
| many | 310,922.0 | 294,132.0 | 303,939.0 | +3.33% |
| concurrent | 287,027.5 | 263,849.5 | 273,298.0 | +3.58% |

All measured modes returned the same per-scenario checksum. Ledger peaks and
logical spill bytes/runs were identical. The in-memory scenario did not spill:
ledger peak 5,677,488 bytes; measured heap growth 12,757,578 bytes fixed and
12,757,594 elastic; 82,362 versus 82,533 allocations. The difference between heap
and ledger is a reminder that the domain is not a process-memory cap.

These medians do not establish the spec's regression gates: baseline/default
ratios vary substantially, small samples cannot qualify p99, and another
40-sample in-memory run observed +5.04% elastic versus candidate fixed.
Do not select the most favorable run as evidence of a pass. Full query workloads,
mixed small-query tails, pressured contention, graph state, and statistical
repeatability remain open. Keep the API experimental and fixed mode default.

## Replay

Build both trees separately, using the baseline revision above and its one-line
probe adaptation. Do not run compilation concurrently with measurements.

```sh
cargo build --locked --release -p hawdb-executor --example spill_resource_probe
python3 docs/benchmarks/elastic-query-memory/measure.py \
  --baseline /path/to/baseline/target/release/examples/spill_resource_probe \
  --candidate target/release/examples/spill_resource_probe \
  --output .context/elastic-memory/replay.json --iterations 20
```

The original full receipt is local at
`.context/elastic-memory/final-matrix.json` (330 records including warmups).
The driver saves raw samples, binary hashes and partial failure evidence.
Binary identities for that receipt:

- `hawdb-elastic-baseline-68afda32`: `de3971a2525e1bdba6ca22145ed8c26e058085694515dc645a7727e3deadccfd`
- `skein`: `c46d33aa9db5c1eaa27e81ef208c63d26ad92bc18a31b646cb9ec5a7e0a499a3`

## Validation scope

Focused contracts cover pool ownership, cancellation, no overcommit, ledger
transfers, retained results, and real Cypher sorting/cyclic expansion. See the
[test family](../../test-index/elastic-query-memory.md) for owning lanes and
commands. Native/WASM compilation and focused tests do not qualify every binding
or establish browser runtime, full V1, or V2 acceptance.

## Local validation receipt

Working-tree checks on the candidate described above:

| Command | Result |
| --- | --- |
| `cargo test --locked -p hawdb-qos elastic_memory::tests -- --test-threads=1` | 19 passed |
| `cargo test --locked -p hawdb-executor memory_ledger --lib` | 32 passed, including 24 unchanged ledger tests |
| `cargo test --locked -p hawdb --test in_memory_portable experimental_elastic -- --test-threads=1` | 3 passed |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings` | Passed |
| `git diff --check` | Passed |
| Manual MVCC command below | 71,402 cases passed in 30,000 ms; first build 91 seconds |

Minimal browser-target strict Clippy also passed with the pinned compiler's
archiver. This checks compilation, not browser execution:

```sh
env CC_wasm32_unknown_unknown=clang \
  AR_wasm32_unknown_unknown=/Users/hawkingrei/.rustup/toolchains/1.99.1-aarch64-apple-darwin/lib/rustlib/aarch64-apple-darwin/bin/llvm-ar \
  cargo clippy --locked -p hawdb --no-default-features \
  --target wasm32-unknown-unknown --lib --test in_memory_portable -- -D warnings
cargo run --locked --manifest-path tools/mvcc-fuzz/Cargo.toml -- run --seconds 30 --explain
```

The required routine Bazel command did **not** pass:

```sh
bazel test //tools/shiro:shiro_tests //tools/shiro:shiro_cli_tests //:hawdb_linux_ci_fuzz_smoke_test
bazel test //crates/storage:hawdb_storage_graph_constraints_fuzz_tests
```

The first command expanded to 101 tests: 10 passed, one failed to build, and 90
were skipped. The isolated replay reproduced 21 E0433 errors for unresolved
`zstd` references in storage compression and its tests. No storage source,
manifest, lock, or Bazel configuration is changed by this implementation.
Follow-up diagnosis: those commands omitted the existing test-only fixture
flag documented in `docs/test-index/compression-backend.md`. The corrected
isolated command passed (103.666 seconds including build, 1.5 seconds test):

```sh
bazel test --//:compression_test_support=true //crates/storage:hawdb_storage_graph_constraints_fuzz_tests
```

This resolves the reproduced missing-`zstd` build error without changing production
dependencies or `.bazelrc`. It does not establish that all 101 targets passed;
the complete routine suite has not been replayed with the corrected flag.
The first isolated attempt was blocked by sandbox output-base permissions; the
permitted replay reached and reproduced the compiler errors. Diagnostics are
local at `.context/elastic-memory/bazel-storage-fuzz.log`; MVCC output is at
`.context/elastic-memory/mvcc-fuzz.log`. No remote CI, commit, or PR is claimed.

## End-to-end query campaign tooling

The independent `tools/query-lab` binary `elastic-query-probe` runs fixed,
V1 and individually selected V2 policies through the same embedded Tokio query
path. `generate_query_probe.py` supplies exact independent typed expectations for
an initial directed corpus. See `tools/query-lab/README.md` for resource and
normalization boundaries, including the separate allocation-instrumented build.

```sh
python3 -B docs/benchmarks/elastic-query-memory/generate_query_probe.py \
  /tmp/new-query-manifests --rows 8192 --width 128 --iterations 1000
python3 -B docs/benchmarks/elastic-query-memory/measure_queries.py \
  --baseline /path/to/baseline/elastic-query-probe \
  --candidate /path/to/candidate/elastic-query-probe \
  --manifest /tmp/new-query-manifests/sort.json \
  --output /tmp/new-query-campaign --rounds 10
```

The controller rotates mode order across at least ten fresh-process rounds,
executes processes sequentially, and atomically retains completed and failed
receipts. Exact commands, binary/input hashes, raw stdout/stderr and timeout
output survive interruption. Existing output directories are refused; fixtures
remain for investigation. No compilation may run alongside a performance campaign.

`complete` means every requested process returned matching results, not that
performance gates passed. Comparisons retain paired-round bootstrap intervals
for phase throughput/CPU, lifetime RSS and each query's latency percentiles.
A per-run p99 floor of 1,000 measured samples is reported separately; smaller
inventories are diagnostic. Allocation-instrumented runs produce raw evidence
but are excluded from timing comparisons. Analyze representative cells against
the specification's thresholds; no global average or automatic default enablement.
Refusals, errors and unavailable resource metrics never become successful samples.
The initial directed corpus is not the full pressure/storage/data matrix.

Observed query receipts additionally distinguish `completed_compaction_passes`
from `interrupted_compaction_passes`. These count intermediate levels in shared
pairwise and encoded-sort compaction; parallel waves within a level count once.
They exclude final output replay and graph-index maintenance. Do not interpret
created runs, interrupted levels or these limited counters as total physical I/O
passes. They are available only when the observed elastic path is selected.

`spill_attribution` retains at most eight static operator labels plus an explicit
`overflow` bucket. Byte/run totals appear only once each shared tracker and all
its children settle; pass counters can appear earlier. Compare final bucket sums
with aggregate events, preserving overflow. Labels aggregate categories rather
than plan-node IDs and do not identify the cause of terminal query failure.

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
wording; controller controls cover explicit opt-in, mixed outcomes, warmup
refusals and timing exclusion. These are manual-only harness checks.

For an optimization ablation, `--baseline-mode elastic` compares the previous
elastic implementation with the candidate's selected modes. The default remains
`fixed`. The receipt records `baseline_mode`, exact commands and original probe
modes; it never relabels an elastic execution as fixed. Baseline comparisons must
be interpreted using that field; current-candidate `fixed` comparisons retain
their ordinary meaning. Keep the Rust harness and workload identical.

Manual sensitivity studies may set `elastic_quantum_bytes` in the manifest.
The default is 4,096 bytes. Elastic reports include the selected grant
quantum; fixed reports use null. Compare identical workloads and hard limits
at each setting, and report the setting when interpreting CPU, unused credit
and pressure behavior. The cache owner's initial target is independent.

For pressure cells, `fixture_setup_pool_bytes` can admit fixture initialization
and its checkpoint under a larger ceiling. The probe closes that engine and
reopens the same persistent fixture under `pool_bytes` before warmup. Both
budgets are recorded, and the controller requires the requested measured
governor budget. This also gives each mode a cold database cache boundary.
An elastic query's explicit `hard_bytes` must fit within `pool_bytes`.
For tuned fixed comparisons, `max_read_result_payload_bytes` and
`batch_payload_bytes` set the same explicit output and batch ceilings in
both modes. The output ceiling must admit the whole expected result. Keep
the default-ceiling outcome as its own comparison.

Set `max_spill_runs` to a positive run limit when comparing external graph
or blocking workloads with a tuned spill quota. Both policies use the same
limit and report the effective value. Preserve the default-quota result as
a separate compatibility case.

Before sealing each binary, run `check_source_receipt.py BINARY WORKTREE`.
It independently hashes the requested Git worktree and verifies the binary's
`--build-receipt` revision, canonical source root and source digest. A mismatch
refuses qualification. Run immediately after building and preserve the result;
a later edited checkout cannot requalify an older sealed binary. The Cargo build
script reads its runtime manifest directory so shared-target build-script reuse
does not stamp a different worktree into a binary. Binaries predating this control
require separate source verification and cannot pass this new check.

### External graph fanout

Use the release probe built with the elastic-memory feature. Start in this
directory with an absolute path to the probe in `bin`. The setup batches 64
bridges per statement while preserving ascending edge order, a back edge and
a parallel edge. It creates 8,192 nodes and 16,382 relationships. The expected
two-hop path visits IDs 0, 1 and 8191. Four workers issue three requests each
with no warmup. This is a resource and correctness control only.

```sh
dest=$(mktemp -d)
python3 -B - "$dest" <<'PY'
import json
from pathlib import Path
import sys
from generate_query_probe import generate

dest = Path(sys.argv[1])
graph = generate(8192, 16, 4, 3, graph_topology="batched-fanout")["graph"]
graph.update(warmup_iterations=0, blocking_bytes=128 << 10,
             pool_bytes=128 << 20, hard_bytes=32 << 20, initial_bytes=4096,
             fixture_setup_pool_bytes=256 << 20, batch_payload_bytes=256 << 10,
             max_read_result_payload_bytes=1 << 20, elastic_quantum_bytes=16384,
             diagnostics=True)
for name in ("default", "tuned"):
    if name == "tuned":
        graph["max_spill_runs"] = 512
    (dest / f"{name}.json").write_text(json.dumps(graph) + "\n")
PY
for name in default tuned; do
    "$bin" "$dest/$name.json" "$dest/$name-db" v2-graph > "$dest/$name.stdout"
done
```

Check the digest of every completed sample, typed refusals, the recorded
run limit, logical spill bytes, operator peak and retained charges. Keep
default and tuned results separate. A run-quota refusal is not a latency
sample. A larger result or graph can still exhaust the configured limits.
