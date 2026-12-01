# Checkpoint block stable bucket planning (#2020)

Owner: `checkpoint_block_plan::tests`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib checkpoint_block_plan`

The planner assigns canonical node and relationship records to stable
`record key / bucket width` ID buckets, splits an oversized bucket into
contiguous part ordinals and encodes each part through the block, payload and
block-table codecs. `CheckpointBlockPlanner` yields finished blocks to the
caller and retains only the in-flight part, while `plan_blocks` collects a
complete plan for tests and small inputs. Tests protect bucket boundaries
(including `u64::MAX`), part contiguity and sizes, the actual first and last
record key recorded for each part, soft-target handling for one large record, the hard block maximum, spill-namespace binding, empty input,
unsupported block kinds, non-increasing keys and empty record payloads shared
with the payload codec. They also pin the COW property that changing one bucket
keeps every other bucket's content identity unchanged, and that streaming
consumes one lookahead record rather than the complete input while the
in-flight payload stays below the block target. A failure means a local
checkpoint update could silently rewrite unrelated blocks, accept a record the
block decoder rejects, or buffer the complete encoded data set. Planning is not
yet connected to checkpoint publication; Phase 1B read/write integration
remains in #2020.
