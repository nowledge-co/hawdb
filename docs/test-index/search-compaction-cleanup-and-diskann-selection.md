# Search segment compaction cleans up under its permit and selects only merges that fit the DiskANN build bound (#2098)

Owner: `embedded_store::tests::search_compaction_2098_tests`; `out_of_core::generation_writer::tests::compaction::compaction_selects_only_merges_that_fit_the_diskann_build_bound` (hawdb-search); `out_of_core::generation_writer::tests::compaction::scheduled_compaction_reports_runs_skipped_for_the_vector_budget` (hawdb-search); `out_of_core::generation_writer::tests::compaction::mutation_compaction_planning_does_not_copy_retained_runs` (hawdb-search)
Lane: `//:hawdb_unit_general_tests` (existing required native general lane); `//crates/search:hawdb_search_tests` (existing search unit lane)
Replay: `cargo test --locked -p hawdb --lib issue_2098 -- --nocapture`; `cargo test --locked -p hawdb-search --lib compaction`; full size (opt-in, about an hour): `cargo test --locked --release -p hawdb --lib issue_2098_full_size -- --ignored --nocapture`

`EmbeddedStoreHandle::compact_search_projection_segments_with_context` used to
build without the host admission, so every compaction's generation cleanup
refused ("bound cleanup requires the originating admission") and reported
`retry_required` / `closure_unverified`; superseded generations stayed until
the next delta. It now runs under `SearchGenerationAdmission::from_permit` and
compacts the store's pinned reader instead of opening a second one.
`issue_2098_handle_compaction_reclaims_superseded_generations` (two
compactions over four level-0 segments, then reopen and a later delta) and
`issue_2098_handle_compaction_leaves_no_cleanup_retry` assert that the
compaction itself deletes the merged segments' generations and a planted
obsolete file, with no retry or pending files;
`issue_2098_direct_unbound_compaction_reclaims_superseded_generations` is the
unbound reference.

Selection admits a run only if its stored vectors fit
`DiskAnnIndex::build_memory_bound` for the build options and dimension,
shrinking a wider run to a fitting prefix, otherwise reporting
`NoEligibleSegments`. The search unit test covers a fitting pair chosen over
earlier pairs that do not fit, no merge when no prefix fits (work plan and
compaction agree), a three-segment run shrinking to its fitting pair, and
building the selected merges within a budget of exactly three 2-d vectors.
`issue_2098_diskann_bound_at_default_budget_and_mem_dimension` pins the bound
at the 128 MiB default and d = 1024 (30,775 vectors for the heap-copy build;
the selector now charges the mapped bound, `mapped_diskann_bound_at_default_budget_and_mem_dimension`:
556,902 vectors) and that the default 256 MiB reservation leaves the full budget
beside the lexical build memory.
`issue_2098_scaled_compaction_of_full_segments_fits_diskann_budget` (512-vector
1024-d deltas, budget = bound(768)) merges once and then stops with
`NoEligibleSegments` instead of being refused on every call. The full-size
variant (8192-vector deltas, default options) stays ignored because it takes
about an hour. `scheduled_compaction_reports_runs_skipped_for_the_vector_budget` (search)
and the scaled test pin `skipped_for_vector_budget` (blocked > 0, idle 0); the
search test also pins that a blocked round counts as unfinished
(`consecutive_unfinished_rounds` 1, 2) and that a round with nothing to merge,
or a completed merge, resets it to 0; and
the selection test pins the cap by the task's memory reservation and that a
shrunk run promotes. `issue_2098_crowded_governor_refuses_compaction_before_building_and_later_succeeds`
crowds the governor below the 256 MiB reservation: the call is refused with a
retryable `RuntimeAdmissionRefused` before anything is selected, built or
written, and succeeds once memory frees.
`issue_2098_store_lock_wait_honours_the_compaction_deadline` holds the store
write lock past a 300 ms task deadline: the compaction stops with
`RuntimeTaskStopped(DeadlineExceeded)` at the deadline with nothing built.
The planning allocation test also guards that the work plan
resolves the bound without copying build options.
