# Bounded CheckpointBytes record-body reuse in canonical checkpoint writer (#2161)

Owner: `canonical::checkpoint_writer::record::tests::reused_record_body_buffer_recycles_within_cap_and_drops_oversized` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- canonical::checkpoint_writer::record::tests::reused_record_body_buffer_recycles_within_cap_and_drops_oversized`

Protects bounded reuse of the admitted `CheckpointBytes` record-body buffer
across consecutive records in `canonical::checkpoint_writer::record` and
`state.rs` (`MAX_REUSED_RECORD_BODY_BYTES = 4 KiB`), dropping oversized buffers
immediately on recycle, dropping smaller buffers before reserving larger ones,
dropping retained buffers on `RecordTooLarge` / overflow errors, and releasing
any retained buffer on `finish_with_work_context`.

Verifies:
- Byte-identical encoded output across small, medium, and oversized records.
- Exact pointer/capacity reuse for records fitting within the retained buffer.
- Immediate drop of oversized buffers (`> 4 KiB`) and on `RecordTooLarge` or
  `release_reused_output`, leaving `admitted_memory_bytes == 0`.
No lane, profile, or persistent format changes.