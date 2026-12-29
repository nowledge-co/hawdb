# Single-allocation GraphSlots::singleton_shared with inline-backed fanout (#2341/#1615)

Owner: `binding::graph_slots::tests::singleton_shared_reuses_key_arc_and_matches_singleton`, `binding::graph_slots::tests::inline_backed_fanout_join_alias_and_retain_avoid_cloning_records` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- binding::graph_slots::tests`

Protects `GraphSlots::singleton_shared` using `SlotStorage::OneInline` (one
heap allocation instead of two per scanned row) together with
`AliasedInline`, `PairInline`, `OneInlinePlus1`, `OneInlinePlus2`, and
`SharedGraphRecord` so 1-hop/2-hop fanout, hash-join `extend_shared`, aliased
group keys, and `retain_keys` share the `OneInline` base with zero record
clones and zero `SlotStorage` size growth (`80 B` on 64-bit).

Verifies exact key `Arc` reuse, `OneInline` storage, zero-clone `extend_shared`
(`PairInline`), zero-clone 1-hop/2-hop fanout (`OneInlinePlus1`/`OneInlinePlus2`),
zero-clone aliased `GROUP BY` insertion (`AliasedInline`), zero-clone
`retain_keys` shrinking, and `size_of::<GraphSlots<()>>() == size_of::<usize>()`.
No lane, profile, or persistent format changes.
