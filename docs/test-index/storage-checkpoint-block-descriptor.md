# Checkpoint block paged descriptor (#2020)

Owner: `checkpoint_block_descriptor::tests`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib checkpoint_block_descriptor`

The descriptor builds per-kind root, directory and leaf pages from the v2 block
table. The root binds the block kind and table identity, directory pages list
leaf pages, and leaf entries map inclusive first/last record-key ranges to
block references. Tests cover every table entry across multiple leaf pages
after a store reopen, the 16,385-entry directory boundary, gaps that must miss,
wrong-kind requests, empty descriptors, the root's table binding with two
same-kind tables and the keyless `validate_binding` path, complete descriptor
page closure verification, and missing or corrupt closure pages, missing and corrupt page objects, oversized roots rejected
before reading, parent/child range disagreement at root-directory and
directory-leaf levels, tampered magic/version/page type/block kind/reserved
bytes/counts/digests, truncation, trailing bytes and re-signed unordered key
ranges. A point lookup reads the root, one directory page and one leaf page; it
never reads the table or every page. The descriptor is not bound by the durable
manifest or used by the read path yet; Phase 1B integration remains in #2020.
