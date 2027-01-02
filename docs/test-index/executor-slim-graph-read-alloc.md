# Three-tier slim boxing in `admit_graph_read` (`crates/executor/src/store.rs`)

Owner: `store::lease_tests::admit_graph_read_uses_three_tier_slim_boxing_and_preserves_contracts` (`hawdb-executor`)
Lane: `//crates/executor:hawdb_executor_unit_tests` (existing executor unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- store::lease_tests::admit_graph_read_uses_three_tier_slim_boxing_and_preserves_contracts`

Previously, `admit_graph_read` unconditionally boxed
`QueryGraphReadAllocation`, which embeds `Option<RuntimeTaskContext>` (seven
`Arc` handles plus `Option<Instant>`) and `Option<Arc<QueryMemoryAccount>>`
inline (~208 bytes per call on 64-bit) even when both were `None`. On
`cypher_1hop_prop`, this accounted for 20.2% of sampled allocations (~334 KiB
per query).

This change adds three-tier allocation selection inside `admit_graph_read`
without changing any public API or cancellation/retention contract:
1. `(None, None)`: returns `Box<QueryMemoryLease>` (32 bytes on 64-bit, -84.6%).
   `QueryMemoryLease`'s `GraphReadAllocation::grow(0)` now short-circuits to
   `Ok(())` without locking the ledger, matching `QueryGraphReadAllocation`.
2. `(None, Some(retained_state))`: returns `Box<RetainedGraphReadAllocation>`
   (40 bytes on 64-bit, -80.8%), keeping `retain_state()` atomic and idempotent
   by clearing `Option<Arc<QueryMemoryAccount>>` after transfer.
3. `(Some(task_context), retained_state)`: keeps `Box<QueryGraphReadAllocation>`
   unchanged so `grow()` and `retain_state()` continue checking cancellation.

The regression test verifies relative and 64-bit exact sizes, `grow(0)` /
`grow(n)` / over-budget preservation, atomic & idempotent `retain_state()`
ledger transfer, drop release to zero, and cancellation checkpoint fidelity on
the `Some(task_context)` tier.

No lane, profile, or persistent format changes.
