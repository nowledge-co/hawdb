# Reuse bounded WAL encoding and framing scratch buffers (#2161)

Owner: `wal::binary::tests::encode_binary_wal_into_matches_allocating_and_clears_prior_bytes` (hawdb-storage); `wal::frame::tests::frame_binary_wal_record_into_matches_and_reuses_capacity` (hawdb-storage); `store::durable::wal::tests::wal_scratch_retains_within_cap_and_drops_oversized_buffers` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- encode_binary_wal_into_matches frame_binary_wal_record_into_matches wal_scratch_retains_within_cap`

Protects bounded scratch reuse in binary WAL encoding (`encode_binary_wal_single_into` /
`encode_binary_wal_batch_into`), fragment framing (`frame_binary_wal_record_into`),
and `DurableStore`'s capped (`MAX_RETAINED_WAL_SCRATCH_BYTES = 2 MiB`) scratch slots.

Verifies:
- `*_into` helpers clear prior contents, reuse existing capacity without
  reallocating, and emit byte-identical output across block boundaries and
  multi-fragment payloads (`FULL`/`FIRST`/`MIDDLE`/`LAST`).
- `restore_wal_scratch` retains buffers `<= 2 MiB` (cleared) and immediately
  drops buffers exceeding `2 MiB` so oversized operations never pin RSS.
No lane, profile, or persistent format changes.
