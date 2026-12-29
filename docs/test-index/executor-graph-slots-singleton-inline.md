# Single-allocation GraphSlots::singleton_shared with inline-backed fanout (#2341/#1615)

Owner: `binding::graph_slots::tests::singleton_shared_reuses_key_arc_and_matches_singleton`, `binding::graph_slots::tests::inline_backed_fanout_join_alias_and_retain_avoid_cloning_records`, `expression::key::tests::group_key_memory_bytes_accounts_for_inline_shared_record_container_and_key` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- binding::graph_slots::tests expression::key::tests`

Protects `GraphSlots::singleton_shared` using `SlotStorage::OneInline` (one
heap allocation instead of two per scanned row) together with `PairInline`,
`OneInlinePlus1`, `OneInlinePlus2`, `PairInlinePlus1`, `PairInlinePlus2`,
`OneInlinePlusHeap`, and `SharedGraphRecord` so 1-hop/2-hop fanout, hash-join
`extend_shared`, same-name group keys, and `retain_keys` share the `OneInline`
base with zero record clones, zero `SlotStorage` size growth (`80 B` on 64-bit),
and truthful retained-memory accounting across 64-bit and 32-bit (`wasm32`)
targets.

Verifies exact key `Arc` reuse, `OneInline` storage, zero-clone `extend_shared`
(`PairInline` / `PairInlinePlus1`), zero-clone 1-hop/2-hop fanout
(`OneInlinePlus1`/`OneInlinePlus2`), zero-clone same-name `GROUP BY` insertion
plus flat `One` fallback when aliasing (so no hidden original key escapes
accounting), exact `SharedGraphRecord::retained_overhead_bytes()` accounting in
`group_key_value_memory_bytes`, zero-clone `retain_keys` shrinking, and
`slot_storage_retained_upper_bound <= graph_slot_memory_bytes` for `1..=8`.
No lane, profile, or persistent format changes.
