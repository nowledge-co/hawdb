# Skip `binding.values[p]` across `WITH p -> {Sort/Filter/Limit/TopN}* -> Project`

Owner: `skip_sort_project_node_values_guards_whitelist_shadow_and_sort_memory` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests` (existing executor unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- skip_sort_project_node_values_guards_whitelist_shadow_and_sort_memory`

When an inner `ProjectExec` passes a graph slot through as `Variable(p) AS p` while
retaining `binding.nodes[p]`, and an enclosing `ProjectExec` separated only by
`{SortExec, FilterExec, LimitExec, TopNExec}` reads `p` via `Column(p)` (as lowered by
`normalize/order.rs:34`), HawDB previously materialized `node_value(p)` at the inner
`ProjectExec` and double-buffered `binding.values[p]` alongside `binding.nodes[p]` through
`SortExec` / `TopNExec` and spill files.

`mark_skip_sort_project_node_values` (`crates/executor/src/plan_analysis.rs`) reuses the
existing `project_skip_slot_values` map with `SlotValueAnnotation::{Skip, Rewrite, Both}`
(zero extra `HashMap` field on `PlanMemoryAnnotations`, so zero overhead on unaffected
queries). It marks the inner `ProjectExec` with `Skip` and the outer `ProjectExec` (plus any
intervening `SortExec` / `TopNExec` using plain `SortKey::Expression(ColumnProperty(p, prop))`)
with `Rewrite`. `active_rewrite_project_items` and `active_rewrite_sort_items` borrow the
active annotation without cloning its `BTreeSet`; `batch/transforms.rs` rewrites matching outer
`Column(p)` / plain `ColumnProperty(p, prop)` to `Variable(p)` / `Property(p, prop)`, and
`batch/blocking.rs` rewrites matching `SortKey::Expression(ColumnProperty(p, prop))` to
`SortKey::Property(p, prop)`. Synthetic map keys (`_id`, `labels`, `source_id`, `target_id`,
`type`) are excluded so `binding_property` remains byte-identical to `node_value` map lookup
(zero overlap with `transform.rs` / `expression/*` / `graph_slots.rs`). Once combined with
`take_shared` + `node_value_owned` (`#2929`), the outer `Variable(p)` moves `node.properties`
without cloning.

The regression test verifies:
1. `WITH p -> SortExec(Property) -> Project(Column(p))` annotates both inner skip and outer
   slot-value rewrite.
1b. `WITH p -> SortExec(Expression(ColumnProperty(p, grp)), Expression(ColumnProperty(p, id))) -> Project(ColumnProperty(p, grp), Column(p))`
    (the exact `ordered_distinct_slots` physical plan) annotates inner skip plus rewrite on
    both `SortExec` and outer `ProjectExec`.
2. `WITH p -> SortExec(Property) -> TopNExec -> Project(Column(p))` (no `deferred_hydration`)
   annotates both sides and preserves output rows.
3. Disallowed cases leave both annotations empty: `SortKey::Column("p")`, `FilterExec`
   reading `Column("p")`, intervening `DistinctExec`, synthetic `ColumnProperty("p", "_id")`,
   nested `Lower(ColumnProperty("p", "grp"))`, and shadowable input (`AggregateExec` /
   `GraphMatchExec` / `ProjectExec` emitting `p`).
4. `SortExec` / spill round-trip preserves full `binding.nodes` without `binding.values[p]`,
   and rewritten `Variable("p")` preserves `Value::Null` on `OPTIONAL MATCH` null rows.

No lane, profile, public API, `wasm32` layout, or persistent format changes.
