# Pool expanded `OneInlinePlus1` and `OneResidentPlus1` graph slots (#2341/#1615/#2163)

Owner: `binding::graph_slots::tests::graph_slot_pair_pool_reuses_expand_plus1_drops_payload_and_respects_retainers` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- graph_slot_pair_pool_reuses_expand_plus1`

## Covered invariants

- `GraphSlotPairPool` recycles uniquely owned (`Arc::get_mut`) `SlotStorage::OneInlinePlus1` and `SlotStorage::OneResidentPlus1` `Arc` shells emitted by `AdjacencyExpandExec` (`scan.rs` + `batch/scan.rs`), keeping `size_of::<SlotStorage<NodeRecord>>() == 80 B` and `graph_slot_memory_bytes(n)` unchanged.
- `reclaim_batch` immediately resets reclaimed `OneInlinePlus1` / `OneResidentPlus1` shells to `SlotStorage::Heap(Box::new([]))` so the idle pool retains zero owned node or resident payload bytes, and `clear()` drops all pooled shells on operator exit.
- When a downstream consumer holds a strong or `Weak` reference to an emitted slot, `Arc::get_mut` refuses reuse, the pool drops its handle and disables itself without mutating the retained binding.
