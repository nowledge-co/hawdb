# Checkpoint block generation manifest binding (#2020)

Owner: `checkpoint_block_manifest::tests`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib checkpoint_block_manifest`

The immutable generation manifest binding for block-based canonical
checkpoints records the generation, source commit epoch, the block table
identity (which also carries the ordered key-range-to-block descriptor in
Phase 1) and the strictly increasing set of spill namespaces referenced by
those blocks. Tests cover empty and non-empty round trips, table kind/version/length/entry
alignment, the derived block count, empty, unsorted, duplicate and over-count
spill namespaces, the manifest byte limit, corrupt
magic/version/reserved/truncation/trailing/digest encodings, object identity,
and publish/read/reuse through the immutable object store. They also cover the
checked binding path: an empty table digest is rejected at construction and in
a correctly rehashed encoding, `from_table` derives the sorted namespace
closure from the table, and `verify_table` rejects a manifest with a missing,
extra or mismatched namespace or the wrong table identity. A failure means a
future durable manifest could select an unreadable table, a mismatched spill
closure or a corrupt generation binding. The binding is not selected by
production checkpoint writing or reads; Phase 1B integration remains in #2020.
