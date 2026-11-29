# Checkpoint selection never lowers the known-durable epoch (#2066)

Owner: hawdb_storage::store::graph_checkpoint_candidate::resume_tests::selected_candidate_keeps_the_synced_suffix_known_durable
Lane: `//crates/storage:hawdb_storage_tests` (existing required storage lane)
Replay: `cargo test --locked -p hawdb-storage --lib selected_candidate_keeps_the_synced_suffix_known_durable`

A checkpoint candidate replays the source's WAL suffix into its own active WAL
and syncs it before selection, so the suffix's commits are durable in the
candidate's generation. Adoption used to reset the known-durable epoch to the
checkpoint's commit epoch, so `RequireKnownDurable` projection publications
were refused as `SourceNotDurable` right after a background checkpoint. The
test makes every source commit known-durable, catches the candidate up and
publishes it, then asserts: the candidate and the adopted runtime both report
the source's commit epoch as known-durable; no selection lowered it
(`GraphStore::known_durable_epoch_regressions`, also a debug assertion in
`inherit_live_checkpoint_ownership`); the adopted runtime's active WAL is the
synced file; and recovery reopens from that WAL with every commit present.
It fails without the fix (the candidate reports the checkpoint epoch).
