# Retain native `BTreeMap` in `DistinctEntry` when within budget

Owner: `blocking::distinct::tests::owned_distinct_entries_retain_maps_account_honestly_and_fallback_compact` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests` (existing executor unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- blocking::distinct:: blocking::hash_oracle::seeded_hash_distinct`

`DistinctEntry::from_binding` previously stripped every incoming `binding.values`
`BTreeMap<String, Value>` into a `Vec<Value>`, and `into_binding` rebuilt a brand-new
`BTreeMap` and cloned every column-name `String` on output (`960x / 179,040 B` on
`ordered_distinct_slots` and `240x / 44,760 B` on `distinct_unsorted`, `hawdb#2341`).

`DistinctEntry` now stores `DistinctValues::{Owned(BTreeMap<String, Value>), Compact(Vec<Value>)}`:
- Before any spill, when `owned_distinct_entry_bytes(&binding)` (based on `binding_memory_bytes`,
  charging full `BTreeMap` key+node overhead) fits without triggering a spill, the native
  `BTreeMap` is moved in and moved straight back out with zero allocations and zero column-name
  clones.
- Under tight budgets, spill pressure, or after a spill has started, entries automatically fall
  back to `Compact(Vec<Value>)` with `compact_distinct_entry_bytes`, preserving exact spill
  packing and every existing tight-budget threshold.

The regression verifies that `owned_bytes > compact_bytes`, both representations preserve exact
column sets and ordering, `DistinctOperator` charges exact retained bytes and releases back to
zero on finish, and a tight budget that only fits `Compact` succeeds without spilling.

No lane, profile, or persistent format changes.
