# Budgeted strong TargetNodeCache for bounded expand (#2341/#1615/#2163)

Owner: `traversal::target_node_cache_tests::target_node_cache_retains_strong_within_budget_and_degrades_to_weak` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- target_node_cache_tests`

## Covered invariants

- First visits store `Weak<NodeRecord>` without locking the ledger (expired `Weak` slots stay as zero-byte seen-once markers), so 0-revisit expansions reserve zero strong memory; second visits promote to `Strong` and reuse cached records across streaming drops within `TARGET_NODE_CACHE_LIMIT` and budget caps.
- Tight account budgets and lowered elastic `working_memory_target` soft limits (including at full cache capacity) silently demote existing strong entries to `Weak<NodeRecord>` and store new entries as `Weak`, returning correct results without failing the query.
- Dropping `TargetNodeCache` releases all strong references and `QueryMemoryLease` reservations so `ledger.snapshot().used_bytes == 0`.
- Full-cache boundary (`TARGET_NODE_CACHE_LIMIT`) refuses extra entries cleanly without exceeding the cap.
