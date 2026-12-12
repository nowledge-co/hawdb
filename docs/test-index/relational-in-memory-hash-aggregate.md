# Relational In-Memory Hash Aggregation Tests

Owner: `crates/relational/src/query/aggregate/hash_aggregate_tests.rs` (`hawdb-relational`)
Lane: default unit tests (`hawdb-relational --lib`)
Replay: `cargo test --locked -p hawdb-relational --lib -- query::aggregate::hash_aggregate_tests`

## Scope and failure modes

- Verifies row-for-row and order-for-order parity (including `NULLS LAST` group-key ordering, multi-column `GROUP BY`, `HAVING`, `COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT col)`, `SUM`, `MIN`, `MAX`, `LIMIT`, and `OFFSET`) between the admitted single-pass in-memory hash aggregation path (`InMemoryHashAggregate`) and the spill-backed `SortExec` (`ExternalTopN`) fallback path (#2206).
- Verifies empty-table `GROUP BY` behavior and direct single-group ungrouped aggregate execution without `BTreeMap` double-lookups.
- Verifies that a single group exceeding `blocking_operator_bytes` continues to fail with `RelationalAggregateExec state exceeds blocking_operator_bytes`.
- Forces identical precomputed hashes across table growth and verifies full-key equality for distinct values, types, key arities, and NULLs; bucket hashing must not merge unrelated groups.

Manual performance evidence and the paired replay driver are recorded in
[`hash_aggregate_prehashed_2026_12_12`](../benchmarks/hash_aggregate_prehashed_2026_12_12/README.md).
