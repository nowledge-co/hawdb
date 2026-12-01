# Racing search publishers get retryable ProjectionBusy, never Storage

Owner: `out_of_core::generation_writer::delta::tests::racing_publisher_gets_retryable_projection_busy_and_retry_publishes` (hawdb-search); `out_of_core::publish_lease::tests` (hawdb-search); `out_of_core::root_registry::tests` (hawdb-search); `embedded_store::tests::search_publication_busy_tests`; `governed_writer_preserves_registered_consumer_and_releases_publication` (`tests/search_generation_context.rs`)
Lane: `//crates/search:hawdb_search_tests` (existing search unit lane); `//:hawdb_unit_general_tests` (existing required native general lane); `//:hawdb_search_generation_context_tests` (existing integration lane)
Replay: `cargo test --locked -p hawdb-search --lib racing_publisher`; `cargo test --locked -p hawdb-search --lib publish_lease`; `cargo test --locked -p hawdb-search --lib root_registry`; `cargo test --locked -p hawdb --lib search_publication_busy_tests`; `cargo test --locked --test search_generation_context governed_writer_preserves_registered_consumer`

Two publishers of one projection (for example a compaction and a vector delta
or catch-up) race for its publication lease. The loser used to get
`HawDBError::Storage("another search projection publication is active")`; Mem
treats an untyped `Storage` error as corruption and poisoned its runtime. Lease
contention, a source root held by another process, an initializing or retiring
root, and a reader racing a publication's source custody are now the typed,
retryable `ProjectionBusy` (`projection_busy`).

The search-crate race prepares a delta, holds the lease as the winning
publisher, and asserts the loser's `finish` returns `ProjectionBusy`
(`is_retryable()`), releases its memory, leaves no stage and an unchanged
manifest and file set, and that the same delta publishes once retried. The
embedded case (default `background-maintenance` feature) holds the publication
lock through a separate open file description while
`EmbeddedStoreHandle::compact_search_projection_segments_with_context` and
`apply_search_projection_delta_and_checkpoint` run: both are refused with
`ProjectionBusy`, the manifest and files are unchanged, the handle is not
poisoned and keeps serving search, and both succeed after the holder releases.
The lease, root-registry, consumer and integration cases assert the typed
variant instead of the old message text.
