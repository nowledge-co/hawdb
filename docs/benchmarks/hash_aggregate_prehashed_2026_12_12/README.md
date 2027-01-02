# Relational aggregate prehashed bucket experiment

## Change and scope

Baseline revision: `042aa0228`. The candidate changes only the in-memory
relational aggregate bucket index to use its already-computed `u64` hash
directly. Full structural keys still use a fresh `RandomState` per aggregate;
full-key comparisons, collision buckets, result ordering, accounting and the
spill fallback remain in place. There is no new dependency, public API or
persisted-format change. The pinned Rust 1.99.1 standard HashMap already uses
hashbrown 0.17.1; this experiment does not replace that table.

Candidate `crates/relational/src/query/aggregate.rs` SHA-256:
`745f0fb95839ac1dd6446f515c347cf72396267d2e2c5659e6117009c277e861`.

## Environment and protocol

- macOS 27.2.1 (26B131), arm64, Rust 1.99.1.
- Repository-wide Cargo bench profile: opt-level 3, one codegen unit, thin LTO,
  overflow checks and debug assertions off. No target-specific overrides.
- Baseline first build: 1m 59s. Candidate incremental rebuild: 31.08s.
- Existing `relational_group_by` benchmark: 20,000 rows; each process warms each
  query once and averages 10 grouped or 15 ungrouped executions. Timings include
  statement compilation, execution and result digest construction; fixture
  creation is outside each reported query timer.
- Two warm process pairs precede each campaign. Measured campaigns contain
  21 and 41 process pairs, with baseline/candidate order alternating per pair.
- Processes run serially, with no concurrent test or build campaign launched
  by this session. Other host activity is uncontrolled.
- Every candidate digest must equal the baseline digest for the same workload.
  The complete samples and executable SHA-256 values are in the JSON files.

The existing benchmark label `group_by_512_groups_20k_rows_having` overstates
its fixture cardinality: category and region are correlated, yielding 64
distinct compound keys. This experiment preserves the original fixture and
labels; it does not claim 512 independent groups or high-cardinality coverage.

## Results

Negative duration changes indicate improvement. Paired changes are medians
of candidate/baseline ratios within each neighboring process pair.

| Workload | 21-pair change | 41-pair change | 41-pair faster pairs |
| --- | ---: | ---: | ---: |
| GROUP BY category | -3.18% | -3.12% | 27/41 |
| Compound GROUP BY with HAVING | -2.66% | -2.34% | 29/41 |
| Ungrouped aggregate control | -1.67% | -0.20% | 22/41 |

Unpaired medians are noisy and must also be retained:

| Workload | 21 pairs, baseline/candidate ms | 41 pairs, baseline/candidate ms |
| --- | ---: | ---: |
| GROUP BY category | 4.283 / 4.221 | 4.848 / 5.005 |
| Compound GROUP BY with HAVING | 4.939 / 4.791 | 5.538 / 5.648 |
| Ungrouped control | 4.224 / 4.234 | 4.858 / 4.972 |

In the second campaign, normalizing each grouped pair's ratio by that pair's
ungrouped-control ratio gives median changes of -1.98% and -1.52%. The first
campaign's normalized changes are -1.11% and +0.01%, so the smaller experiment
alone does not separate the compound-query effect from host noise.

The repeatable paired direction supports a small local optimization; it does
not establish a production latency guarantee, p99 improvement, memory savings,
remote CI speedup, or a benefit from replacing std with an external hashbrown
dependency. Larger gains require another source-backed experiment.

## Replay

Build the baseline at `042aa0228` and the candidate with the same compiler,
features and global profile. Preserve each executable before rebuilding the
other revision; never time compilation as query execution. The exact build
command for both is:

```sh
cargo bench --locked -p hawdb-relational --bench relational_group_by
```

Copy the emitted benchmark executables to a scratch directory as `baseline`
and `candidate`, then run the archived driver:

```sh
python3 docs/benchmarks/hash_aggregate_prehashed_2026_12_12/compare.py --binary-dir /private/tmp/hawdb-aggregate-042aa0228 --rounds 21 --output /private/tmp/comparison-21.json
python3 docs/benchmarks/hash_aggregate_prehashed_2026_12_12/compare.py --binary-dir /private/tmp/hawdb-aggregate-042aa0228 --rounds 41 --output /private/tmp/comparison-41.json
```

Correctness ownership and exact replay remain in
[`relational-in-memory-hash-aggregate.md`](../../test-index/relational-in-memory-hash-aggregate.md).

## Validation scope

- Focused aggregate test output: 5 passed, 0 failed, including forced collisions,
  spill parity, NULL ordering, deferred-error boundaries, and memory refusal.
  The first test-profile build took 1m 40s; test execution took 0.02s.
- Affected-crate strict Clippy output: success (18.93s).
- Workspace formatting and test-index checks: success.

```sh
cargo test --locked -p hawdb-relational --lib -- query::aggregate::hash_aggregate_tests
cargo clippy --locked -p hawdb-relational --all-targets --all-features -- -D warnings
cargo fmt --all -- --check
python3 scripts/check-test-index.py
```

Before committing, workspace formatting and the complete workspace strict
Clippy check also succeeded (40.85s for Clippy):

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
```

These are local checks, not remote CI qualification.

The required additional Bazel command was attempted with the repository's
default configuration:

```sh
bazel test //tools/shiro:shiro_tests //tools/shiro:shiro_cli_tests //:hawdb_linux_ci_fuzz_smoke_test
```

It exited 1 during storage fuzz compilation: `E0433`, unresolved `zstd` in
`crates/storage/src/compression/context.rs`, `compression/native.rs` and test
fixtures. The final summary reports 8 passing tests, 1 build failure and 92
skipped tests (6 executed, with additional cached passes). This does not qualify
the complete Shiro/fuzz suite. No Bazel configuration or storage dependencies
were changed for this aggregate optimization. The complete log is retained at
`/private/tmp/hawdb-aggregate-042aa0228/bazel-fuzz.log`.

The required separate manual MVCC campaign reported `PASS`, 78,116 complete
cases in 30,000 ms, after a 1m 04s independent-tool build:

```sh
cargo run --locked --manifest-path tools/mvcc-fuzz/Cargo.toml -- run --seconds 30 --explain
```

Its scope is MVCC conflict/rollback behavior, not grouped-query semantics; it
does not replace the blocked Shiro/fuzz suite. Its complete output is retained
at `/private/tmp/hawdb-aggregate-042aa0228/mvcc-fuzz.log`.
