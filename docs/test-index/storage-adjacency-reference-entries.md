# Adjacency entries reference the canonical relationship (#2161)

Owner: `canonical_adjacency::tests::legacy_inline_and_reference_entries_read_alike`; `api::tests::read_transactions::read_transaction_keeps_edge_properties_of_its_snapshot_across_checkpoints`; `api::tests::read_transactions::legacy_inline_adjacency_store_upgrades_through_mixed_checkpoints` (`test-support`)
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane); `//:hawdb_unit_general_tests` (existing root lane); `//:hawdb_unit_test_support_tests` (existing test-support lane)
Replay: `cargo test --locked -p hawdb-storage --lib legacy_inline_and_reference_entries_read_alike`; `cargo test --locked -p hawdb --lib read_transaction_keeps_edge_properties_of_its_snapshot_across_checkpoints`; `cargo test --locked -p hawdb --features test-support --lib legacy_inline_adjacency_store_upgrades_through_mixed_checkpoints`

Checkpointed adjacency entries no longer copy the full relationship record
into both directions. Each entry keeps its 20 fixed bytes (direction,
endpoint, type, neighbor, relationship id) and an empty payload; readers
already resolve an empty payload as `CanonicalAdjacencyEntry::CanonicalReference`
through the reader's canonical snapshot. Entries written by earlier releases
keep their inline payload and still decode as before. The on-disk format and
its version are unchanged.

`legacy_inline_and_reference_entries_read_alike` writes the same
relationships once with inline payloads (the writer's test-only legacy mode)
and once without. The legacy artifact yields inline records with their
properties, the new one canonical references; both yield the same
relationship ids in the same order and the same key-only scan (relationship
and neighbor ids), and the new artifact is smaller.

`read_transaction_keeps_edge_properties_of_its_snapshot_across_checkpoints`
opens a read transaction, then updates edge properties and checkpoints twice:
the transaction keeps reading the old properties in both directions until it
ends, and a new transaction reads the new ones. The out-of-core case
`read_transaction_retains_independent_adjacency_origin_until_release` (existing)
covers the reader keeping its adjacency and canonical origin.

`legacy_inline_adjacency_store_upgrades_through_mixed_checkpoints` builds a
store whose first adjacency generation carries inline payloads
(`hawdb_storage::canonical_adjacency::LEGACY_INLINE_PAYLOADS_FOR_TEST`, on
for that checkpoint only), reopens it with the new writer, adds, updates and
deletes edges on the same hub, reads, checkpoints and reopens. It compares
the reads before the upgrade checkpoint (legacy generation plus new changes)
and after the reopen with a control store built without the flag, and
requires the legacy generation to be larger and the rewritten generation to
match the control's size. The flag is process-wide while set; another test
checkpointing at that moment writes the legacy shape, which reads the same.
