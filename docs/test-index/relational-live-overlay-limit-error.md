# Live relational overlay limit refusals are typed (#2057)

Owner: api::automatic_checkpoint::tests::relational_live_overlay::large_commit; api::tests::relational_live_overlay_limit_error; hawdb_core::error::live_overlay_limit_tests; hawdb_core::error::code_tests; hawdb_storage::relational::row_page::live::tests; hawdb_storage::relational_index_view::tests::live_relational_index_overlay_fails_closed_at_its_cumulative_budget; hawdb_storage::store::relational_index_shadow::tests::authoritative_relational_indexes_gate_constraints_and_recover_live_commits; hawdb_ffi::error_tests::live_overlay_limit_exceeded_carries_its_limit
Lane: `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb --lib relational_live_overlay`; `cargo test --locked -p hawdb --lib relational_live_overlay_limit_error`; `cargo test --locked -p hawdb-core live_overlay_limit`; `cargo test --locked -p hawdb-storage --lib live`; `(cd bindings/ffi && cargo test --locked live_overlay_limit)`

A commit the bounded relational live overlay cannot hold is
`HawDBError::LiveOverlayLimitExceeded` (code `live_overlay_limit_exceeded`,
not retryable, does not poison the handle) carrying a `LiveOverlayLimitError`
(`overlay` row or index; `single_commit` true when no drain can make room,
false when the overlay's retained entries left none; commit, retained and
maximum entries and bytes), instead of a `Storage` string embedders had to
parse. Its Display is exactly `storage error: {message}`, and every test
asserts the rendered text byte for byte against the untyped format it
replaces. Covered refusal paths: the row overlay's never-fits and retained
admission (`RelationalLiveOverlayShortfall::classify`) and its capture limit
(`row_capture_limit_invalidated`), through the public API with a
whole-envelope commit, an autocommit UPDATE and a suspended or stopped
checkpoint owner; the index overlay's never-fits and retained admission
(unit), its retained refusal at authoritative publication and its capture
limit at authoritative constraint validation (store test with forced
limits), and the capture limit through the public API with an authoritative
out-of-core UPDATE whose index entries exceed 8 MiB. The drainable cases keep
returning retryable `BranchBusy` (existing large-commit tests). The large
commit tests are the slow part (about 100 s for the family).
