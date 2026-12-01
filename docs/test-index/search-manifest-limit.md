# Search manifest limit and refresh failure health (#2117)

Owner: `out_of_core::generation_writer::tests::manifest_limit`; `embedded_store::tests::search_manifest_limit_tests`; `embedded_store::tests::missing_search_projection_tests`; `error::code_tests::search_projection_rebuild_required_is_not_a_storage_error`
Lane: `//crates/search:hawdb_search_tests`, `//:hawdb_unit_general_tests` and `//crates/core:hawdb_core_tests` (existing required lanes)
Replay: `cargo test --locked -p hawdb-search --lib manifest_limit`; `cargo test --locked -p hawdb --lib search_manifest_limit_tests`; `cargo test --locked -p hawdb --lib missing_search_projection`; `cargo test --locked -p hawdb-core --lib search_projection_rebuild_required`

The out-of-core active manifest lists every segment and mutation run. Readers
admit at most `MAX_OUT_OF_CORE_MANIFEST_BYTES` (1 MiB, about 420 segments);
publication used to write it uncapped, so the publication that crossed the
limit succeeded and the next refresh failed with an untyped `Storage` error
and took search offline. The tests lower the limit for one projection
directory with the hidden `override_out_of_core_manifest_limit_for_tests`
guard, so a few segments reach it; other directories keep the production
limit.

The search-crate cases pin that a publication whose manifest would exceed the
limit is refused with the typed, non-retryable
`HawDBError::SearchProjectionRebuildRequired { reason: ManifestLimitExceeded }`
with nothing published (same manifest bytes, no stage left, previous
generation readable), and that a manifest already over the limit is the same
typed error on open, on `refresh_shared` (the old reader keeps serving) and
at the start of the next publication.

The embedded-facade cases pin that any refresh failure (an injected
`Storage` error through the `refresh_fault` test hook, or the typed limit
error) keeps the previous reader serving search, does not poison the handle
and is reported in `runtime_status().search_projection_refresh_failure`
(code, message, time, consecutive count, serving generation; JSON
`projection.refresh_failure`), cleared by the next successful refresh. A
store whose manifest is already over the limit refuses `open_with_options`
with the typed error; opening the graph alone,
`rebuild_out_of_core_search_projection` into a new directory, reopening on
it and catching up recovers search, including later writes. The missing
selector case now asserts that the reader keeps serving instead of the
#1927 detach. Bindings: `bindings/ffi` `error_tests` and `bindings/python`
`errors` tests cover the new code. No new lane, profile or timeout.
