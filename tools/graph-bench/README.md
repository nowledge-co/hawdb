# Graph benchmark laboratory

Manual, unpublished Rust binary using the embedded HawDB facade. It runs a
read-only friendship subset and synthetic supernode queries on persistent
stores. No external service, CI registration or workload download is required.
See [planned integrations](ROADMAP.md) for P1 and P2.

## Replay

From the repository root, use the pinned toolchain and normal Cargo profiles.
Set GRAPH_BENCH_REVISION at build time to identify the binary or keep its
revision separately. If CARGO_TARGET_DIR is set, adjust the binary path.

```powershell
$env:GRAPH_BENCH_REVISION = git rev-parse HEAD
cargo build --locked --release --manifest-path tools/graph-bench/Cargo.toml
$exe = "./tools/graph-bench/target/release/graph-bench.exe"
& $exe freeze snb snb-input
& $exe freeze supernode hub-input 1000
& $exe run snb-input snb-run 3
& $exe run hub-input before 3
# Replay with a second build on the same host and frozen input.
& $exe run hub-input after 3
& $exe diff before after
& $exe diff before after --json
```

Use new directories. Inputs contain normalized CSVs plus manifest.json with
data digest, ordered queries, parameters and expected integer rows. Run checks
the manifest against regenerated cases before import. Keep trusted local
inputs unchanged during replay. Outputs retain the database and manifest,
raw samples in report.json or a failure marker for execution errors.
The tool never replaces an existing directory. Comparison reads only saved
reports and manifests. It checks the manifest digest, profile, platform,
storage mode, round count, case order, sample coverage and every returned row.
A zero baseline yields n/a or JSON null. Matching platform labels cannot check
hardware, background load or binary provenance.

## Inputs and scope

- `freeze supernode NEW_INPUT DEGREE` builds one star of 10 to 1,000,000
  outgoing KNOWS edges. Compare degree, ordered first ten, last ten via keyset
  pagination and an empty page. Sweep degrees by freezing a separate input
  per size. Compare revisions within one size. Larger stars need more memory.
- `freeze snb NEW_INPUT` generates a small deterministic graph including ties,
  a diamond and an isolated vertex. The queries cover undirected degree,
  IS3-derived friend IDs and creation times ordered by newest then ID (limit
  20), and IC13-derived shortest distance up to six edges. No path within the
  bound means zero rows. A separate adjacency list and breadth-first search
  compute expected results. This is a derived diagnostic subset, without the
  full SNB schema, updates, scheduling or official LDBC scoring.
- `freeze snb NEW_INPUT DATAGEN_DIR START_ID END_ID` uses HawDB's SNB v1
  shard discovery on local plain pipe-delimited Person and KNOWS files.
  Person starts with id. KNOWS uses Person.id|Person.id|creationDate with
  integer timestamps and one edge per friendship. Use distinct existing IDs.
  Only IDs and edge dates survive projection. Names are generated. Input
  validation holds adjacency in memory outside the measured phases.

For a small external example, use the [pinned LDBC vanilla fixture](https://github.com/ldbc/ldbc_snb_interactive_v1_impls/tree/11db98cc2ba14c33492f6c0c34e68c8be7e22e5f/cypher/test-data/vanilla/dynamic).
Put person_0_0.csv and person_knows_person_0_0.csv in a local directory named
vanilla. No upstream data is bundled.

```console
graph-bench freeze snb official-input vanilla 4398046511333 96
graph-bench run official-input official-run 3
```

## How to interpret results

Bulk import includes the offline checkpoint. Each case in every round opens
a separate read-only handle with strict recovery, out-of-core storage and a
16 MiB segment cache. Time open separately, then run exactly the same
parameterized read twice on that handle. First and warm times include opening
a read transaction and materializing the bounded query. Correctness checks
and adjacency counter reads are outside the timer. Each read is capped at
21 rows and 64 KiB. Reopen does not flush the OS cache. Adjacency bytes, descriptor storage bytes and decoded adjacency record
counts are engine diagnostics, not total physical disk traffic. A zero
counter need not mean zero I/O.

Choose 1 to 1000 rounds. Import time is a single observation. For other
series, p50/p95/p99 are nearest ranks across rounds, in nanoseconds, bytes or records.
With few rounds tail percentiles often equal the maximum. Short smoke runs
verify behavior only. Run release binaries under comparable load, alternate
build order and keep raw receipts for performance claims.

## Checks

```console
cargo fmt --manifest-path tools/graph-bench/Cargo.toml -- --check
cargo clippy --locked --manifest-path tools/graph-bench/Cargo.toml --all-targets -- -D warnings
cargo test --locked --manifest-path tools/graph-bench/Cargo.toml --all-targets
```
