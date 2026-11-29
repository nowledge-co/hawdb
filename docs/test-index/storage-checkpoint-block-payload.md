# Checkpoint block payload framing (#2020)

Owner: `checkpoint_block_payload::tests`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib checkpoint_block_payload`

The codec frames canonical record payloads inside an immutable checkpoint
block as `key | length | payload` records, matching canonical segment framing.
Tests protect strictly increasing keys, exact declared record counts, empty
record rejection, truncated prefixes and bodies, trailing bytes, zero-length
records, the block payload size ceiling and `u64::MAX` record keys. A failure
means a block reader could accept a payload that does not exactly fill its
declared block, so these are corruption-boundary tests rather than performance
tests. The codec is not yet connected to checkpoint publication or manifest
selection; Phase 1B read/write integration remains in #2020.
