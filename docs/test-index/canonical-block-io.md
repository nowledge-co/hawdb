# Canonical block record I/O (#2020)

Owner: `canonical_block::tests`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib canonical_block`

The writer encodes canonical node and relationship records with inline values,
streams them through the block planner and publishes a complete generation.
The reader resolves a point key through the paged descriptor and decodes one
block, or streams table blocks in key order. Tests compare point reads and
full node/relationship scans against the monolithic canonical segment reader
for the same records, reopen the object store, and require missing or corrupt
blocks to fail closed. A spill namespace is rejected because block payloads
currently encode values inline rather than bare spill IDs. This is the
storage-layer read/write path; the opt-in GraphStore activation and its broader
recovery/backup coverage are owned by
[`storage-checkpoint-block-activation.md`](storage-checkpoint-block-activation.md).
