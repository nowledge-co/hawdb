# Search epoch admission during compaction

Owner: `embedded_store::tests::search_compaction_2098_tests` and `embedded_store::tests::search_projection_checkpoint_sync_tests`
Lane: `Linux / root` via `//:hawdb_unit_general_tests` with background maintenance
Replay: `cargo test --locked -p hawdb --all-features --lib -- issue_2379_ search_projection_checkpoint_sync_tests search_epoch_advance_tests --test-threads=1`

The #2379 concurrent reader and writer regression pins a four-CPU budget
(one background task). Post-write metadata sync must still advance the
projection during compaction. A held permit checks foreground fallback,
the 64 KiB charge, critical pressure refusal and return to background.
Checkpoint starvation cases reserve the full background I/O depth with a
single holder under an eight-CPU budget so task saturation cannot mask the
expected I/O refusal. These cases include bounded admission waits.
