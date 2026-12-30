# Hybrid chunked arena + contiguous duplicate buckets in `crates/relational/src/query/join_hash.rs`

Owner: `query::join_hash::in_memory_tests::chunked_build_row_arena_layout_niche_and_duplicate_insertion_order` (`hawdb-relational`)
Lane: `//crates/relational:hawdb_relational_tests` (existing relational unit lane)
Replay: `cargo test --locked -p hawdb-relational --lib -- query::join_hash`

Previously, every unique build-side bucket in `InMemoryHashJoinBuild` stored
`rows: Vec<(BoundRow<'a>, usize)>` plus `vec_capacity_charge: usize`. On
`sql_left_join_multi`, `prepare_bucket_row_vec` accounted for `50.4%` of
sampled allocations (`112 B` per unique key) even though most keys matched
only one row, and each bucket carried a `24 B` `Vec` header plus `8 B`
capacity charge inside the `HashMap` slot.

A pure arena-linked list across chunks eliminated the per-key allocations but
added pointer-chasing across chunks on duplicate-heavy probe loops. This change
combines both strengths:
- Single-row buckets (`row_tag == SINGLE_ROW_TAG`) store their row in a
  progressive capped chunked arena (`BuildRowArena<'a>` with chunk sizes
  `[4, 4, 8, 16, 32, 64, 64, ...]`), avoiding per-key heap allocations and
  allocating 704 slots (`0.6%` slack) across 15 inner chunks for 700 rows.
- Duplicate keys (`>= 2` rows, `row_tag == DUP_VEC_TAG`) promote into
  contiguous `Vec<(BoundRow<'a>, usize)>` buffers stored in `dup_buckets` for
  sequential cache-friendly probe scans.
- `BuildRowEntry<'a>` is sized identically to `(BoundRow<'a>, usize)` using
  `Option<BoundRow<'a>>`'s `Vec` niche and sharing the `usize` word between
  `row_payload_charge` (occupied) and the intrusive freelist link (vacated);
  when `live_len` drops to `0`, all arena chunks and charges are released
  immediately so pure-duplicate joins retain zero dead arena space.
- Both `KeyedBuildBucket` (`64 B -> 40 B`) and `HashJoinSlot` (`72 B -> 40 B`)
  shrink on 64-bit targets via enum niche packing, and `u32::MAX` overflow
  guards transition cleanly to spill.
- During `spill_build_to_admitted`, every row payload charge is released on
  drop while `dup_buckets` vector capacities, `dup_buckets_outer_charge`,
  `rows_capacity_charge` (outer `chunks` `Vec` + every inner chunk), and
  `table_capacity_charge` remain live until dropped, returning
  `tracker.used_bytes` to `0`.

The regression tests verify 64-bit `Option<BoundRow<'_>>` niche zero-bloat,
`BuildRowEntry` parity with `(BoundRow, usize)`, `KeyedBuildBucket` (`40 B`)
and `HashJoinSlot` (`40 B`) sizes, exhaustive chunk mapping for `0..1024`,
`704`-slot / `15`-chunk sizing at 700 rows, immediate empty-arena release on
promotion, strict duplicate-key insertion order (unit and end-to-end SQL
including a `<= 8`-row build table), arena + `dup_buckets` + `HashMap`
capacity accounting and zero-leak spill drain, and the `u32::MAX` overflow
guard.

No lane, profile, or persistent format changes.
