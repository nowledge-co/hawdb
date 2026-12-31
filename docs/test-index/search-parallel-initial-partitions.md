# Parallel Out-of-Core Initial Search Partition Builds (#3079)

Owner: `hawdb-search` (`out_of_core::generation_writer::tests::initial`)
Lane: unit (`hawdb-search` `out_of_core::generation_writer::tests::initial`) and manual release benchmark (`parallel_initial_release_benchmark`)
Replay: `CARGO_INCREMENTAL=0 cargo test --locked -p hawdb-search --lib out_of_core::generation_writer::tests::initial`

- Purpose: Verify `SearchOutOfCoreGenerationWriter` and `SearchOutOfCoreUnorderedReplacementWriter::prepare_publication()` build disjoint initial partitions in parallel up to `RuntimeTaskContext::admitted_parallelism()` with per-worker reused `analyzer_workspace::Workspace`, single-pass ordered manifest assembly, dynamic bisect rescheduling, tight-memory concurrency throttling, cancellation cleanup, and identical `documents_digest` / strict-reopen / query results across worker counts (`1`, `4`, `8`).
- Release benchmark replay (manual, ignored in ordinary suites): `CARGO_INCREMENTAL=0 cargo test --release --locked -p hawdb-search --lib parallel_initial_release_benchmark -- --ignored --nocapture`.
- Feature scope: default + `vector-search` features on native hosts; zero on-disk format or manifest schema changes.
