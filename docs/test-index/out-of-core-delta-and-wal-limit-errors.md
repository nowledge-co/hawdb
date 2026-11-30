# Out-of-core delta and WAL byte-limit refusals are typed (#2093)

Owner: api::tests::out_of_core_delta_and_wal_limit_errors; hawdb_core::error::out_of_core_delta_limit_tests; hawdb_core::error::code_tests; hawdb_storage::store::graph_recovery::checkpoint_delta_tests; hawdb_storage::pressure::tests::defer_bytes_is_the_first_size_that_is_not_admitted; hawdb_ffi::error_tests::out_of_core_delta_and_wal_limits_carry_their_sizes; hawdb_python::errors::tests::delta_and_wal_limit_refusals_expose_their_sizes
Lane: `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb --lib out_of_core_delta_and_wal_limit_errors`; `cargo test --locked -p hawdb-core out_of_core_delta_limit`; `cargo test --locked -p hawdb-storage --lib checkpoint_units_wal_replay_delta_estimation`; `cargo test --locked -p hawdb-storage --lib defer_bytes_is_the_first_size`; `(cd bindings/ffi && cargo test --locked out_of_core_delta_and_wal_limits)`; `(cd bindings/python && cargo test --locked delta_and_wal_limit_refusals)`

An out-of-core graph mutation refused by delta admission is
`HawDBError::OutOfCoreDeltaLimitExceeded` (code
`out_of_core_delta_limit_exceeded`) carrying `OutOfCoreDeltaLimitError`
(`cause` over the limit or deferred by storage pressure, `current_bytes`,
`mutation_bytes`, `projected_bytes`, `limit_bytes`), and a write refused
because the WAL reached `max_wal_bytes` is `HawDBError::WalLimitExceeded`
(code `wal_limit_exceeded`) carrying `WalLimitError` (same shape with
`append_bytes`). Both replace `Storage` strings, display exactly the text
they replaced, never poison the handle, and are retryable exactly when the
engine computed that the same write is admitted after a checkpoint
(`fits_after_checkpoint`: below the storage-pressure deferral threshold on an
empty delta or fresh WAL; never for a WAL replay refusal at open or inside a
checkpoint, whose remedy is reopening with a larger limit).
`StoragePressureSnapshot` reports those thresholds as `delta_defer_bytes` and
`wal_defer_bytes`; the unit test proves the byte threshold is exactly where
evaluation stops admitting, and API tests land writes exactly at and one byte
below each threshold (deferred / admitted), including writes between the
threshold and the limit that stay refused after a checkpoint. The API tests cover the over-limit refusal (fields
match `live_overlay_report`, `storage_pressure_snapshot` and
`storage_residency_report`; nothing written; the same mutation succeeds after
a checkpoint), a mutation larger than the limit (not retryable, refused again
after a checkpoint), the deterministic storage-pressure deferral, the WAL
hard limit through `ConcurrentDatabase` (retry after a checkpoint succeeds)
and a single WAL append larger than the limit. The storage test covers the
ordinary and cooperative checkpoint WAL replay estimates, which refuse with
the same typed error.
