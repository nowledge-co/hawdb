# Search segment count and manifest stay bounded under sustained single-document deltas (#2116)

Owner: `out_of_core::generation_writer::tests::segment_growth` (hawdb-search); `embedded_store::tests::search_compaction_2098_tests::issue_2098_crowded_governor_refuses_compaction_before_building_and_later_succeeds` (hawdb); `out_of_core::generation_writer::tests::compaction::compaction_promotes_only_complete_same_level_runs` (hawdb-search); `out_of_core::generation_writer::tests::compaction::compaction_selects_only_merges_that_fit_the_diskann_build_bound` (hawdb-search)
Lane: `//crates/search:hawdb_search_tests` (existing search unit lane); `//:hawdb_unit_general_tests` and `//:hawdb_unit_test_support_tests` (the 2098 case)
Replay: `cargo test --locked -p hawdb-search --lib segment_growth -- --nocapture`; `cargo test --locked -p hawdb-search --lib generation_writer::tests::compaction`; measurement (opt-in): `cargo test --locked -p hawdb-search --lib measure_first_tick_on_mems_backlog -- --ignored --nocapture`

Mem replays one single-document delta (one level-0 segment) per transaction,
40 to 100 a minute, and runs at most 16 merges per 30 s tick with the default
policy (fan-in 2). Pairwise merges remove one segment each, so the count grew
until the active manifest crossed its 1 MiB read cap and publication refused
with `SearchProjectionRebuildRequired`. Normal selection now folds the longest
same-level window (up to `max_merge_segments`, 64 by default); the
`compaction` cases that pin pair order use `with_max_merge_segments(2)`.

The `segment_growth` cases, all on real roots with tiny 2-d documents unless
noted (one in five deltas updates an earlier document, so mutation runs are
published and rewritten):

- `sustained_single_document_deltas_keep_segments_and_manifest_bounded`:
  1,500 deltas, one merge attempt per three; at most 40 segments and a
  manifest below 128 KiB throughout (origin/main: 41 segments after 59
  deltas).
- `mem_cadence_keeps_the_manifest_far_below_its_read_cap`: 120 ticks (one
  hour) of 20 to 50 deltas and up to 16 merges each; manifest below 1/8 of the
  cap after every tick, at most 16 segments in the last 12 ticks and at most
  32 mutation runs (runs are folded once 16 accumulate). origin/main crossed
  the cap at tick 22.
- `existing_level_one_backlog_converges_without_rebuild`: a manifest rewritten
  to 260 level-1 plus 41 level-0 segments converges under the same cadence
  (decreasing every tick until at most 16, then staying there).
- `compaction_of_only_retracted_documents_publishes_no_empty_segment`: the
  removed range is not replaced, retractions are absorbed, documents and the
  next segment ID stay correct.
- `modelled_day_of_mem_cadence_stays_bounded_with_and_without_the_vector_bound`:
  the production selector (`compaction::choose`) over a modelled manifest for
  24 hours of Mem's cadence, a 120-a-tick spike, and a 30,775-vector DiskANN
  bound (d = 1024 at 128 MiB). Runs in milliseconds.
- `diskann_terminal_segments_stay_bounded_by_the_data_at_1024_dimensions`:
  1024-d vectors with a DiskANN budget for six; no refused merge, and the
  count stays within `max(15, 2N/6 + 1)`.

- `stopped_merges_leave_no_output_and_shrink_until_they_complete`: a test
  hook cancels any attempt that copies more than ten documents (the same
  per-document checkpoint a deadline trips). A stopped merge leaves the
  manifest, the root's files and the stage count unchanged; the next attempts
  select smaller windows, and the 48-segment backlog falls every tick (to 8)
  although three segments arrive per tick, then stays within the work bound.
- `merge_window_fits_the_memory_reservation`: with a reservation for four
  sources beside the lexical build memory the window holds four (never fewer
  than two), and that merge builds within the reservation.
- `folding_mutation_runs_without_a_target_preserves_visibility`: 16
  delete-only runs folded by a merge whose range holds no target leave the
  retractions, document count, digest and found/missing documents unchanged.
- `measure_first_tick_on_mems_backlog` (ignored, about 25 s): the first
  16-merge tick on Mem's backlog shape with 1024-d Memory documents; about 6 s
  measured, below Mem's 30 s deadline.

`embedded_store::tests::search_compaction_2098_tests::issue_2098_crowded_governor_refuses_compaction_before_building_and_later_succeeds`
holds `suspend_automatic_checkpoint_for_test()` for its crowded phase and
sizes the crowd only once the governor is idle with unchanged admitted
memory: the automatic checkpoint owner (including, since #2124, the release
of a caught-up tail's charge at adoption) could otherwise free memory after
the crowd was sized. It checks the premise right before the call, also
refuses the default policy's wider window, and drops the suspension before
the retry that succeeds. Replayed 20 times in a row beside a parallel
`embedded_store` run, with and without `test-support`.

The real-root cases take about 3.5 minutes together on 8 test threads
(`mem_cadence` and `sustained` dominate).
