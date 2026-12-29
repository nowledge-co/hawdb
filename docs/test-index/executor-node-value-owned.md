# Zero-clone `node_value_owned` / `relationship_value_owned` in `ProjectExec` and `GroupKeyValue::into_value`

Owner: `project_defers_dead_unique_graph_variable_and_guards_aliases_cow_and_retry` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests` (existing executor unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- project_defers_dead_unique_graph_variable_and_guards_aliases_cow_and_retry`

`node_value` / `relationship_value` (`crates/executor/src/expression/value.rs`) previously
cloned `record.properties` even when the caller held the sole `Arc<NodeRecord>` /
`Arc<RelRecord>` (e.g., `GroupKeyValue::into_value` and `ProjectExec` projecting a dead
`ProjectionExpression::Variable` slot). On `ordered_distinct_slots` (`hawdb#2341`/`#1615`),
`node_value` accounted for `2,880 allocs / 200,650 B` (`41.5%` of all allocations).

This change adds `node_value_owned`, `relationship_value_owned`, and
`relationship_value_arc_owned` (moving `properties` via `Arc::try_unwrap` when unique and
falling back to `properties.clone()` when shared), adds `GraphSlots::take_shared` (no struct
layout change), reuses the owned helpers in `GroupKeyValue::into_value`, and defers single-use
dead `ProjectionExpression::Variable` slots in `ProjectExec` until after
`would_exceed_payload` emit-retry and `reserve_row_before_allocation` (charging exact
`working` and `projected` bytes bidirectionally).

The regression test covers:
1. Exclusive `Arc<NodeRecord>` and `OneInline` `RelRecord` move `properties` without cloning
   (asserting identical `BTreeMap` entry buffer pointers or values, and `working` ledger
   returns to `0`).
2. Shared `Arc<NodeRecord>` (`strong_count == 2`) safely falls back to cloning `properties`
   without mutating the other reference.
3. Same variable projected under multiple aliases (`RETURN n AS a, n AS b`) disables
   deferred `take_shared` and produces identical maps for both aliases.
4. `would_exceed_payload` emit-retry across 2 rows keeps `n` intact on row 2 while still
   projecting `n.pid` and `n`.
5. `GroupKeyValue::into_value` unwraps unique `Node` / `Relationship` records and falls back
   cleanly when shared.

No lane, profile, public API, `wasm32` layout, or persistent format changes.
