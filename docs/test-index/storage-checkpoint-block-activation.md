# Checkpoint block activation (#2020)

Owner: `canonical::block_writer::tests`, `store::block_checkpoint_tests`, `checkpoint_block_publication::tests`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane); mutation campaign is the manual `//crates/storage:hawdb_storage_checkpoint_block_mutation_fuzz_tests` target
Replay: `cargo test --locked -p hawdb-storage --lib block_checkpoint`; `cargo test --locked -p hawdb-storage --lib block_writer`; `cargo test --locked -p hawdb-storage --lib block_publication_faults`; `cargo test --locked -p hawdb-storage --lib checkpoint_block_generation_mutation_campaign -- --ignored`

`CheckpointBlockMode::Block` selects the canonical block layout for new
generations; a generation bound to a block manifest keeps that layout on
reopen even when the default configuration selects the monolithic layout.
Records are grouped into stable 1024-key buckets, split by the block target
size, published as immutable checkpoint blocks, and described by the existing
paged canonical descriptor tree plus the block table/descriptor/manifest
objects. Point reads, scans, checkpoint cursors and deep scrub reconstruct the
canonical segment from each block. A one-record update reuses every unchanged
stable bucket: the store test counts exactly one new block object across two
generations.

Coverage:

- differential point/scan reads against the monolithic canonical reader;
- a Mem-shaped fixture (100,000 nodes, 1,300-byte bodies): a 1,000-node
  update publishes one new block (76,200 bytes) against 98 full-generation
  blocks / 133,710,976 bytes;
- reopen, second checkpoint, format-version admission and deep scrub;
- backup, restore and post-restore reopen with the block closure copied;
- branch create/write/checkpoint/reopen through the project and branch object
  namespaces, including the first-checkpoint copy into branch objects;
- failpoints after block, table, descriptor page and generation-manifest
  publication, each verified to leave the previous complete generation;
- bounded automatic reclamation with a zero block-metadata budget: the complete
  block closure is retained, an unrelated orphan is reclaimed, and no
  descriptor or table read occurs;
- cancellation during a block flush: the accumulated records survive, the
  retry publishes them, and reopen returns every original record;
- first-record pruning after both a bucket and a size boundary, including
  unique label/property filters and reopen;
- oversized node/relationship properties that require property spill fall back
  to the monolithic layout and checkpoint successfully;
- a deterministic mutation campaign over the block, table, descriptor page,
  generation manifest and closure objects, including truncation/extension
  refusal for every decoder.

The block layout is opt-in during activation. The default remains the
monolithic canonical artifact until spill-artifact closure binding and the
Mem-shaped qualification fixture are complete. Development databases created
by the block layout require recreation; logical dump remains the
cross-version transfer path.
