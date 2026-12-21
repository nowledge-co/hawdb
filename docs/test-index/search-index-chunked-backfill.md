# SQL search index chunked resumable backfill (#1654)

Owner: `api::tests::search_indexes::search_index_chunked_backfill_read_only_refuses_writes_without_advancing`; `api::tests::search_indexes::search_index_chunked_backfill_handles_oversized_corpus_beyond_single_tx_budget`; `api::tests::search_indexes::search_index_deferred_backfill_handles_live_writes_crash_resume_and_drop`; `api::tests::search_indexes::search_index_chunked_backfill_validates_zero_limits_and_refuses_oversized_first_row`; `api::tests::search_indexes::search_index_pending_checkpoint_retires_wal_gates_older_readers_and_resumes_to_parity`; `api::tests::search_indexes::search_index_chunked_backfill_authoritative_out_of_core_maintains_live_writes_and_completes`; `relational::codec::compatibility_tests::search_index_deferred_and_chunked_backfill_wal_writes_round_trip`; `relational::codec::compatibility_tests::search_index_pending_backfill_checkpoint_uses_pending_layout_until_completion`
Lane: `//crates/storage:hawdb_storage_tests`; `//:hawdb_unit_general_tests` (required storage and root suites)
Replay: `cargo test --locked -p hawdb-storage --lib compatibility_tests::search_index`; `cargo test --locked --lib search_indexes::search_index_chunked_backfill`; `cargo test --locked --lib search_indexes::search_index_deferred_backfill`; `cargo test --locked --lib search_indexes::search_index_pending_checkpoint`

Protects deferred SQL search index creation (`CreateSearchIndexDeferred`),
bounded resumable backfill chunks (`BackfillSearchIndexChunk` + `KIND_BACKFILL`
cursor), live-write cursor gating (`key <= cursor` maintained synchronously,
`key > cursor` deferred), and `text_search(...)` refusal while backfill is
incomplete.

A strict read-only reopen must reject deferred creation, full creation and
chunk advancement without changing the epoch, schema or cursor. Sparse
authoritative staging rejects creation and resume while maintaining live
writes. A writable materialized reopen resumes at the saved cursor.

Also guards:
- Pending checkpoints persist `SEARCH_INDEX_PENDING_BACKFILL_LAYOUT_TAG` (tag 5)
  so older readers refuse incomplete checkpoints even after backfill WAL is
  retired, and final chunk completion atomically removes the cursor and flips
  the schema layout back to `SEARCH_INDEX_LAYOUT_TAG` (tag 3).
- `create_search_index_chunked` validates non-zero `chunk_rows` and
  `chunk_work_units` before committing deferred DDL, candidate preparation
  streams under `max_work_units` without pre-cloning `max_rows + 1` keys, and an
  oversized first document is refused without advancing the cursor and succeeds
  when retried with a larger budget.

No new lane, profile, or timeout override is added.
