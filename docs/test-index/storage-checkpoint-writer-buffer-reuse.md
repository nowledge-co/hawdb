# Reuse bounded checkpoint writer buffers and classify failure slots (#2161)

Owner: `background::checkpoint::tests::classify_reuses_failure_slot_and_preserves_first_error_isolation` (hawdb-storage); `canonical::checkpoint_writer::record::tests::planning_reuses_bounded_buffers_handles_empty_key_and_releases_oversized_key` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- classify_reuses_failure_slot planning_reuses_bounded_buffers`

Protects bounded scratch reuse in the canonical checkpoint writer (`Planning`,
`Accumulator::property_scratch`, and `CheckpointText`) and the bounded 4-slot
`FailureSlotPool` in `CheckpointWorkContext::classify`.

Verifies:
- Sequential `classify` calls reuse a single `Arc<Mutex<Option<CheckpointWorkError>>>`
  slot while isolating first-failure propagation across nested scopes and never
  recycling a slot held by an escaped context clone.
- Canonical record planning reuses `previous_property`, `current_property`, and
  `ids: Vec<u32>` with byte-identical output (including empty-string property
  keys `""`), releases buffers exceeding `MAX_REUSED_PROPERTY_KEY_BYTES` /
  `MAX_REUSED_PROPERTY_IDS` before releasing their memory permits, and returns
  governor usage to `0` on drop.
No lane, profile, or persistent format changes.
