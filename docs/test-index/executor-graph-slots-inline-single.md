# Inline single-slot storage in `GraphSlots` and shared `Arc<str>` key reuse

Owner: `binding::graph_slots::tests::one_inline_single_slot_cow_zero_clone_and_accounting` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests` (existing executor unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- binding::graph_slots::tests::one_inline_single_slot`

Transient edge bindings in `graph_match.rs` previously called
`row.relationships.insert(variable.clone(), edge)` (`360x / 23,040 B` across 120 edges on
`gm_hash_join_basic` and `gm_hash_join_residual`), and full-node scan loops in
`scan/owned.rs` and `batch/scan.rs` repeatedly allocated `Arc::from(variable)` via
`node_binding` / `single_node_binding` (`240x / 5,760 B` on `gm_hash_join_basic`,
`gm_hash_join_residual`, and `ordered_distinct_slots`).

`SlotStorage::OneInline(Arc<str>, T)` stores a single slot inline (`72 B` for both
`NodeRecord` and `RelRecord`, matching `Three([Slot<T>; 3])` with zero size growth to
`SlotStorage` and keeping `GraphSlots<()>` a thin pointer). `insert_inline_shared` uses
`OneInline` for transient relationship bindings in `graph_match.rs` (caching `Arc<str>`
keys outside the hop loop), while `singleton_shared` intentionally retains
`SlotStorage::One` so scanned nodes expanded via `build_slot_slice` never trigger
`OneInline -> Two` promotion clones (`gm_hash_join_basic` regressed by `+1,200` promotion
allocs when `singleton_shared` used `OneInline`). `scan/owned.rs` and `batch/scan.rs` cache
`Arc<str>` node keys outside scan loops and call `node_binding_shared` /
`single_node_binding_shared`.

The regression test verifies:
1. `insert_inline_shared` unique in-place overwrite, shared CoW replace, and zero-clone
   unique `remove` / `into_iter` / `discard`.
2. `get_shared` vs `get_shared_cloned` contract and `retain_keys` clearing.
3. Target-aware comparison against the pre-`OneInline` baseline enum (`size_of == baseline`
   on 64-bit targets) and compile-time + runtime verification that retained backing bytes
   for `NodeRecord` and `RelRecord` stay within `graph_slot_memory_bytes(1..=4)` across
   all targets (including 32-bit `wasm32`).
4. `singleton_shared` retains `SlotStorage::One` so fanout expansion shares `Arc<NodeRecord>`.

No lane, profile, or persistent format changes.
