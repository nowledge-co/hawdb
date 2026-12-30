# Executor `GraphSlotPairPool` Regression Tests (`ref #2341`)

Owner: `crates/executor/src/binding/graph_slots.rs` (`binding::graph_slots::tests`)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- binding::graph_slots::tests::pair_resident_pool_reuses_unique_arc_and_detaches_retained_handles`

- `binding::graph_slots::tests::pair_resident_pool_reuses_unique_arc_and_detaches_retained_handles`
  Locks 64-bit size bounds (`GraphSlots<NodeRecord> == 8 B`, `SlotStorage<NodeRecord> == 80 B`), verifies exact `Arc` pointer reuse across non-retaining batches (including reversed key order), confirms `Arc::get_mut` drops retained strong/weak handles without mutating them and disables the pool when zero entries are reclaimed, and checks independent allocation thereafter.
