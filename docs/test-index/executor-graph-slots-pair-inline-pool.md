# PairInline Arc pooling in GraphSlotPairPool (#2341/#1615/#2163)

Owner: `binding::graph_slots::tests::graph_slot_pair_pool_reuses_pair_inline_drops_payload_and_respects_retainers` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- binding::graph_slots::tests::graph_slot_pair_pool_reuses_pair_inline_drops_payload_and_respects_retainers`

Protects `GraphSlotPairPool` and `GraphSlots::extend_shared_pooled` when
recycling uniquely owned `PairInline` `Arc<SlotStorage<T>>` shells across
non-retaining `HashJoinExec` batches.

Verifies that:
- `reclaim_batch` resets reclaimed `PairInline` shells to
  `SlotStorage::Heap(Box::new([]))` so inner `OneInline` node/relationship
  payloads drop immediately with zero retained heap data;
- subsequent `(OneInline, OneInline)` joins (including reversed key order)
  reuse the exact same `Arc` allocation;
- retained downstream clones and `Weak` references force clean fallback and
  disable pooling without mutating retained bindings;
- `SlotStorage<NodeRecord>` remains 80 B on 64-bit targets.

No lane, profile, or persistent format changes.
