# Checkpoint block publication (#2020)

Owner: `checkpoint_block_publication::tests`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib checkpoint_block_publication`

Publication streams a planned canonical block set through the immutable object
store into one shared entry budget, keeps only the compact table entries in
memory, and publishes the ordered `CheckpointBlockTable` object after every
referenced block has been stored and synchronized. Tests cover publishing node
and relationship blocks into one ordered generation table, stored block/table
identity and decodability, byte-identical reuse on republish, empty tables,
rejection of an out-of-order mixed-kind table, planner-error propagation,
missing block objects, header disagreement for kind/bounds/record count/spill
namespace, payload key-range disagreement, swapped blocks with mismatched part
ordinals, complete generation publication (table, descriptors and manifest)
before and after a store reopen, empty generations, byte-identical object
reuse, refusal of a generation whose blocks name an unverified spill
namespace, and complete generation-closure verification (including every referenced data
block and the returned block identities), missing/corrupt page, block, table
or manifest rejection, and refusal of a syntactically valid generation with an
unverified spill closure, and reclamation retaining the complete closure
through a direct block-manifest root or a durable-manifest binding, a combined
node/relationship entry budget, and early refusal of the next block before the
entry limit is exceeded. Plan publication is transactional for the shared
budget: an error after one or more blocks were published rolls the partial
entries back, so only complete plans can reach table publication and a retry
cannot duplicate a published prefix. A failure means a generation could bind a missing,
corrupt, wrong-header, wrong-key-range or unordered block table, exceed the table entry budget
after publishing unreferenced objects, or report reuse for different bytes.
Publication now composes a complete generation object set, but the durable
checkpoint manifest does not select it and no writer calls it yet; durable
selection, root closure and reader integration remain in #2020.
