# The typed storage-writes-fenced error and its binding mapping (#2217)

Owner: hawdb_core::error::writes_fenced_tests; hawdb_core::error::code_tests; hawdb_ffi::error_tests::storage_writes_fenced_carries_its_reason_without_a_path; hawdb_python::errors::tests::storage_writes_fenced_exposes_its_reason
Lane: `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb-core writes_fenced`; `cargo test --locked -p hawdb-core code_tests`; `(cd bindings/ffi && cargo test --locked storage_writes_fenced)`; `(cd bindings/python && cargo test --locked storage_writes_fenced)`

`HawDBError::StorageWritesFenced { reason, message }` (code
`storage_writes_fenced`, not retryable) is what a handle returns for writes
after a storage failure left its on-disk state uncertain; reads continue and a
reopen recovers from the published state. Its `StorageWritesFencedReason` is
`PublishOutcomeUnknown` (`publish_outcome_unknown`) or `SidecarPublishFailed`
(`sidecar_publish_failed`); every
later write on the fenced handle carries the reason of the failure that fenced
it. The core tests check the one shared code, non-retryability, the Display
text (`storage writes fenced (<reason>): <message>; close and reopen the
database`), the stable reason strings, and (through `code_tests`) that the
code appears exactly once in `HawDBError::all_codes()`. The FFI test checks
that the error JSON carries `kind`, `reason` and no `path` or `retryable` on
both the open and the embedded-query paths; the Python test checks
`StorageError` with `kind`, `code`, `reason`, no `path` and
`retryable == False`. These tests cover only the type and its plumbing, not
the storage paths that fence a handle.
