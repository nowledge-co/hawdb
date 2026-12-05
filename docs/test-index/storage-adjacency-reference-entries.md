# Adjacency entries reference the canonical relationship (#2161)

Owner: `canonical_adjacency::tests::legacy_inline_and_reference_entries_read_alike`; `store::tests::adjacency_reference_resolves_are_charged_to_adjacency_reads`; `store::tests::deprecated_scan_endpoint_control_across_reference_entry_checkpoint`; `api::tests::read_transactions::read_transaction_keeps_edge_properties_of_its_snapshot_across_checkpoints`; `api::tests::read_transactions::legacy_inline_adjacency_store_upgrades_through_mixed_checkpoints` (`test-support`)
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane); `//:hawdb_unit_general_tests` (existing root lane); `//:hawdb_unit_test_support_tests` (existing test-support lane)
Replay: `cargo test --locked -p hawdb-storage --lib legacy_inline_and_reference_entries_read_alike`; `cargo test --locked -p hawdb-storage --lib adjacency_reference_resolves_are_charged_to_adjacency_reads`; `cargo test --locked -p hawdb-storage --lib deprecated_scan_endpoint_control_across_reference_entry_checkpoint`; `cargo test --locked -p hawdb --lib read_transaction_keeps_edge_properties_of_its_snapshot_across_checkpoints`; `cargo test --locked -p hawdb --features test-support --lib legacy_inline_adjacency_store_upgrades_through_mixed_checkpoints`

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

A reader that needs the relationship record resolves a reference entry with
a canonical relationship lookup, and charges it to the adjacency read report
of the traversed direction: `CanonicalAdjacencyReadReport` and
`GraphIndexReadMetricsSnapshot` count the lookups
(`adjacency_canonical_resolves`) and their canonical segment plus descriptor
bytes, cache hits and misses (`adjacency_canonical_resolve_bytes_read`,
`adjacency_canonical_resolve_cache_hits`,
`adjacency_canonical_resolve_cache_misses`). They stay separate from the
class's `bytes_read`, `cache_hits` and `cache_misses`, which describe the
adjacency index itself and feed graph-index qualification; bytes count the
canonical segment touched per lookup, cache hit or not, as adjacency block
bytes do. The resource profile reports them under
`persistent_graph_index_reads.adjacency`.
`adjacency_reference_resolves_are_charged_to_adjacency_reads` checkpoints a
hub with 64 property-carrying edges into an out-of-core store and requires
the record reads (`visit_adjacent_relationships_owned` outgoing, the ordered
`try_visit_ordered_adjacent_relationships_owned` incoming from every leaf) to
report 64 resolves with nonzero bytes under the right class only (class
bytes unchanged by them), and the
key-only reads (`visit_ordered_adjacency_entries_with_allocation` and the
projected ordered read Cypher expansions use, which reads records by id
afterwards) to decode every entry and report no resolves.

`read_transaction_keeps_edge_properties_of_its_snapshot_across_checkpoints`
opens a read transaction, then updates edge properties and checkpoints twice:
the transaction keeps reading the old properties in both directions until it
ends, and a new transaction reads the new ones. The out-of-core case
`read_transaction_retains_independent_adjacency_origin_until_release` (existing)
covers the reader keeping its adjacency and canonical origin.

`legacy_inline_adjacency_store_upgrades_through_mixed_checkpoints` builds a
store whose first adjacency generation carries inline payloads: the
test-support store option `GraphStore::set_legacy_inline_adjacency_payloads`
is turned on for that one database handle's first checkpoint and off right
after, so no other database in the process is affected. It reopens the
store with the new writer, adds, updates and deletes edges on the same hub,
reads, checkpoints and reopens. It compares the reads before the upgrade
checkpoint (legacy generation plus new changes) and after the reopen with a
control store built without the option, and requires the legacy generation
to be larger and the rewritten generation to match the control's size. The
option and the writer's legacy mode exist only in `test` and `test-support`
builds; release builds always write empty payloads.

Breaking since 0.44.0: the public, deprecated
`CanonicalAdjacencyReader::scan_endpoint_control` hands its consumer only
inline records and has no canonical reader to resolve references. On a
generation written by the new writer it ends the scan at the first reference
entry with `CanonicalAdjacencyError::Source`, naming the relationship id,
`scan_endpoint_entries_control` and `CanonicalSegmentReader::get_relationship`
(the migration path), and leaves the reader unpoisoned. Removal is planned
for the next minor release.
`deprecated_scan_endpoint_control_across_reference_entry_checkpoint` pins
this. It checkpoints an out-of-core store with five property-carrying edges
on one hub in the legacy inline shape and reopens it; the deprecated scan
returns exactly the records `visit_adjacent_relationships_owned` returns, in
order. Then an unrelated edge and an ordinary checkpoint rewrite the
adjacency generation. After a reopen the deprecated scan returns that error
and no records, the reader is not poisoned, and the migration path (entry
scan plus canonical lookups from the same store generation) yields only
reference entries that resolve to the same records in the same order.
`legacy_inline_and_reference_entries_read_alike` covers the same contract on
bare artifacts.
