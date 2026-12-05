# Executor Operator Fast Paths

Owner: `crates/executor/src/batch/tests/operator_fast_paths.rs`, `crates/relational/src/predicate/streaming.rs`
Lane: `//:hawdb_executor_unit_tests`, `//:hawdb_relational_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib batch::tests::operator_fast_paths && cargo test --locked -p hawdb-relational --lib predicate::streaming::tests`

## Purpose & Failure Modes

Verifies the executor and streaming predicate hot-path optimizations for `#2208`:

- `FilterExec` over `IndexNode*Seek` and `NodeProjectionScanExec` pushes `PreparedPredicate` into the leaf scan so rejected rows release their source memory grants immediately without degrading output to 1-row batches.
- `ProjectExec` unique-output-name fast path avoids per-row `BTreeMap` and `O(C^2)` claiming while preserving duplicate source-column aliasing and duplicate output-name fallback semantics.
- `AggregateExec` partial aggregation updates fixed-size (`COUNT`/`SUM`/`AVG`) states in place with a single hash lookup and reuses scratch state vectors for variable-size (`MIN`/`MAX`) aggregates.
- `DistinctExec` probes duplicates by borrowed binding reference without cloning keys on duplicates while preserving producer order.
- `PreparedPredicate` (`PropertyIn`/`IdIn` hash sets for `> 8` elements, ASCII fast path + Unicode fallback in `PropertyListContainsLower`, pre-resolved catalog IDs in `RelationshipExists`) and relational `ConstInSet` preserve exact three-valued `NULL` semantics.

## Scope

- Default-feature unit tests in `hawdb-executor` (`batch::tests::operator_fast_paths`) and `hawdb-relational` (`predicate::streaming::tests`).
- Production benchmark replay: `cargo bench --locked -p hawdb-executor --bench executor_operator_hotpaths`.
