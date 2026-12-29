# PlanCache Shared `Arc<PhysicalPlan>`

Owner: `src/api/plan_cache/tests.rs`
Lane: `//:hawdb_unit_general_tests`
Replay: `cargo test --locked -p hawdb --lib api::plan_cache::`

## Purpose & Failure Modes

Verifies that slotless `PlanCache` hits (and non-regex misses) share an immutable
`Arc<PhysicalPlan>` without deep-cloning while keeping parameterized slots,
`EXPLAIN ANALYZE` operator cardinality observers, and weighted cache accounting
isolated and exact (`ref #2341`, `ref #1615`):

- `api::plan_cache::tests::arc_physical_plan_shares_slotless_hits_isolates_slots_explain_analyze_and_accounting`:
  - Slotless miss and repeated hits return the exact same `Arc::ptr_eq`.
  - Concurrent read-only execution and repeated serial `EXPLAIN ANALYZE` over the shared `Arc<PhysicalPlan>` produce identical isolated `operator_cardinality_profiles`.
  - Parameterized queries with slots return distinct `Arc` instances and never taint cached templates or sibling executions.
  - Weighted `PlanCache` byte accounting remains positive while populated and resets cleanly to `0` on `clear()`.

## Scope

- Default-feature unit tests in `hawdb`.
