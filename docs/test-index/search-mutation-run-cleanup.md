# Mutation-run files are reclaimed only by their own manifest references and never while being published (#2116)

Owner: `out_of_core::generation_writer::tests::mutation_run_cleanup` (hawdb-search); `generation_cleanup::tests::mutation_runs_are_judged_by_their_own_references` (hawdb-search)
Lane: `//crates/search:hawdb_search_tests` (existing search unit lane)
Replay: `cargo test --locked -p hawdb-search --lib mutation_run_cleanup -- --nocapture`; `cargo test --locked -p hawdb-search --lib mutation_runs_are_judged_by_their_own_references`

Generation cleanup used one retained set for content segments and mutation
runs. A run dropped from the manifest by a compaction that rewrites the
mutation closure stayed on disk while a content segment of the same
generation was active (Mem's load test: 307 such files). Mutation runs are
now their own cleanup family, retained by the manifest's `mutation_runs`.
Deleting files is irreversible, so the family pins the safety side:

- `unreferenced_mutation_runs_are_reclaimed_and_referenced_runs_survive_a_crash`:
  the dropped run is deleted although its generation's content segment stays
  (fails on the shared-retention code); a planted next-generation run (a crash
  after linking, before the head) breaks neither reopen nor later
  publications and does not leak; every referenced run survives.
- `runs_newer_than_the_published_manifest_are_never_cleanup_candidates`: runs
  planted beyond the current generation survive two publications and a full
  explicit pass.
- `cleanup_during_an_unpublished_compaction_deletes_nothing`: from the
  `AFTER_CONTENT_INSTALL` hook (content of the next generation linked, head
  not written), an explicit pass defers under the publication exclusion and
  deletes nothing; the installed files are then published.
- `cleanup_racing_publications_never_deletes_a_live_run`: a thread running
  cleanup passes back to back while the test thread publishes 150 deltas
  (one in five an update) and rewriting compactions, retrying publications
  refused by the exclusion; after every publication the closure opens with
  every referenced run present, and every 25 publications all documents
  return their latest revision. A stress loop, not a deterministic schedule;
  the invariant is checked at every publication.
- The candidate-rule unit test: a run is judged by `retained_mutation_runs`
  only, the previous, current and newer generations are never candidates,
  and an unverified closure deletes nothing.
