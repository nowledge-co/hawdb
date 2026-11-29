# Checkpoint working-memory floor (#2081)

One checkpoint charges a fixed amount of working memory to the runtime
governor, independent of store size, plus charges that grow with the
relational rows changed since the last checkpoint. The fixed part is
`hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`; the automatic checkpoint owner
admits it up front for every round.

## Derivation

The constant is computed from configuration, not measured. With the default
`CanonicalSegmentConfig` (4 MiB target segment, 16 MiB maximum record) and
`PropertySpillConfig` (1 MiB spill block) it is 18,998,176 bytes:

| Term | Formula | Default bytes | Charged by |
|---|---|---|---|
| Segment record buffer | 3 x `target_segment_bytes` | 12,582,912 | `accumulator/record_push.rs` capacity copy (old + doubled new) and the encoded record payload (`record.rs`) |
| Key arrays | 2 arrays x 2 (doubling) x 8 B x ceil(target / 36 B) | 3,728,288 | endpoint keys (`record_push.rs` phases 4-5), node label/property bloom keys (`node_properties.rs`) |
| Descriptor-tree page | `DEFAULT_GRAPH_DESCRIPTOR_PAGE_BYTES` | 524,288 | descriptor tree builder during segment flush |
| Bloom filters | 4 x `BLOOM_MAX_WORDS` x 8 B | 524,288 | `checkpoint_flush.rs` |
| Descriptor value | `DEFAULT_GRAPH_DESCRIPTOR_VALUE_BYTES` | 458,752 | pending segment descriptor |
| Spill block | `PropertySpillConfig::target_block_bytes` | 1,048,576 | `property_spill.rs` pending block |
| Owner charge | `OWNER_MEMORY_BYTES` | 65,536 | `try_admit_incremental_maintenance_with_floor` |
| Planning charge | `PLANNING_MEMORY_BYTES` | 65,536 | planning admission (ends before the owner admission; counted conservatively) |

The canonical terms are `CanonicalCheckpointWriterFloor`
(`crates/storage/src/canonical/checkpoint_floor.rs`). Excluded and bounded
separately: a single record larger than the target segment (payload plus an
exactly sized buffer, at most `2 x max_record_bytes` = 32 MiB by default), a
spilled value larger than the spill block, and node bloom keys of nodes
averaging under 18 encoded bytes per (label, property) pair.

## Charges by source (measured)

`api::automatic_checkpoint::tests::working_memory_floor` attributes every
permit of one automatic checkpoint to the stage that reserved it (peak live
bytes; 4 KiB nodes, 1 KiB rows; 1x = 6,686 nodes and 2,048 changed rows):

| Source | Scaling | 1x peak | 8x peak |
|---|---|---|---|
| Writer records | fixed | 6,374,088 | 6,374,088 |
| Writer keys | fixed | 25,648 | 25,648 |
| Writer metadata (flush, descriptor, bloom, manifest) | fixed | 2,920 | 2,920 |
| Other writer state (dictionary, spill) | fixed | 33,056 | 33,056 |
| Projection, artifacts, row publication, bootstrap | fixed | 17,661 | 1,019 |
| Row capture | proportional to rows | 786,432 | 4,227,172 |
| Row planner | proportional to rows | 262,144 | 2,097,152 |
| Governor-charged peak (owner + controller) | | 6,493,720 | 6,493,528 |

The row sources are bounded by the #2065 capture envelope instead of the
floor: each `CheckpointMemoryCharge` is capped at
`checkpoint_capture_limits(..).max_bytes` (128 MiB by default), so their sum
stays within twice it. The relational stage runs after the canonical writer
released its buffers, so the governor peak is the larger of the two stages.

## Uncharged heap (measured)

`measure_uncharged_checkpoint_heap` (ignored; run alone) counts the process
heap allocated during one automatic checkpoint against the live governor
charges at every allocation, per stage:

| Stage | Max uncharged at 1x | Max uncharged at 8x | Why it is not charged |
|---|---|---|---|
| Row publication (row pages, overflow) | 348,902 | 1,873,101 | row-page encoding buffers; within the row-page dirty-byte budget; follow-up |
| Artifacts (adjacency, property projection, append) | 237,698 | 1,234,910 | builders sort within their own `memory_budget_bytes` (32 MiB) outside the governor; follow-up |
| Writer metadata | 101,534 | 487,469 | file write buffers and per-segment descriptor bookkeeping |
| Projection | 449,540 | 12,689 | in-memory graph projection of a materialized store |
| Writer records/keys/other | 62,472 | 163,701 | per-segment descriptor list growing with segment count |
| Bootstrap (mount) | 167,557 | 141,892 | mount bookkeeping |
| Whole checkpoint | heap 6,487,072 vs charged 6,493,720 | heap 6,588,173 vs charged 6,493,528 | uncharged stages run while the writer buffers are released |

## Admission

The automatic owner admits the floor up front with its owner charge
(`RuntimeGovernor::try_admit_incremental_maintenance_with_floor`); allocations
draw on it before charging the governor, so other work cannot crowd out a
started round's first 18.1 MiB. It refuses a round before planning, with a
non-retryable `MemorySaturated` denial and `capacity_below_checkpoint_floor`,
when the governor's memory capacity is below the floor; a writer that would
wait for drain headroom then fails at once. A refusal within capacity is
retryable and the owner backs off. The unused floor returns once the
candidate is published or parked.

Explicit checkpoints, settle, backup and compaction are not admitted on this
base; their admission (#2077) should reserve the same constant up front and
refuse immediately, not retryable, when it exceeds the capacity.
