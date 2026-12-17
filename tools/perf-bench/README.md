# hawdb-perf-bench

Self-contained single-thread automated performance benchmark for HawDB (`CompactDeduplicated` default layout, `MostSelective` lexical query term policy, `PerPublish` and `AtCheckpoint + BatchPublish` write paths).

## CI Entrypoint

```bash
tools/perf-bench/run-ci.sh
```

Environment variables:
- `ARTIFACTS`: output root (default `./artifacts`). Writes:
  - `${ARTIFACTS}/hawdb-perf/result.json`
  - `${ARTIFACTS}/junit-hawdb-perf.xml`
- `HAWDB_PERF_SCALE`: `1k`, `10k` (default), or `100k`
- `HAWDB_PERF_ROUNDS`: measured rounds per run (default `3`)
- `HAWDB_PERF_IDLE_SECS`: idle dwell seconds (default `5`)
- `HAWDB_PERF_SEED`: optional u64 deterministic seed (decimal or `0x`-prefixed hex; omitted by default so `hawdb-perf-bench` uses its built-in default `5206538594899939397` / `0x48415744425f5045`)
- `CARGO_BUILD_JOBS`: optional Cargo `-j` job count

Both burst write modes (`PerPublish` and `AtCheckpoint + BatchPublish`) execute the same per-operation durable graph WAL `fsync` (`CREATE (:Memory ...)`) followed by `apply_search_projection_delta_and_checkpoint`, giving apples-to-apples end-to-end write latency and disk-plane parity.

`--workdir` sets the parent directory under which the runner atomically creates and cleans up an exclusive `.hawdb-perf-run-*` subdirectory per run without touching pre-existing sibling directories.

## Direct Usage

```bash
cargo run --manifest-path tools/perf-bench/Cargo.toml --release -- \
  --scale 10k --rounds 3 \
  --json-out ./artifacts/hawdb-perf/result.json \
  --junit-out ./artifacts/junit-hawdb-perf.xml
```
