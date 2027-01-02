# OwnedNodeBatch single-lease permit tracking on resident scans (#2341/#1615)

Owner: `scan::owned::tests::resident_batch_lease_holds_permits_until_flush_shrinks_filtered_and_falls_back` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- scan::owned::tests::resident_batch_lease_holds_permits_until_flush_shrinks_filtered_and_falls_back`

Protects `OwnedNodeBatch`'s single stack-owned `QueryMemoryLease` used on the
resident full-node scan fast path instead of boxing one
`QueryGraphReadAllocation` per row (and lazily initializing the fallback
`AdmittedVec<Box<dyn GraphReadAllocation>>` only on out-of-core or work-limit
paths).

Verifies that accepted rows' source permits remain held across `emit` and are
released only after `flush()` returns, rejected rows and predicate errors shrink
their pending lease immediately, budgets below one row refuse cleanly with zero
leak, tight budgets flush before growing, and work-limit tasks preserve exact
output through the boxed fallback path. No lane, profile, or persistent format
changes.
