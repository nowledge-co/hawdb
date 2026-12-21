# SQL search index INCLUDE filter columns and WAND pre-filter pushdown (#1654)

Owner: `api::tests::search_indexes::scan::search_index_include_filter_columns_pre_filter_wand_and_persist`; `api::tests::search_indexes::scan::search_index_include_filter_keys_respect_blocking_memory_budget`; `api::tests::search_indexes::scan::search_index_include_filter_high_cardinality_in_list_uses_ordered_union_and_accounts_work`; `api::tests::search_indexes::scan::search_index_include_filter_mixed_numeric_equality_stays_residual_and_matches_plain`; `api::tests::search_indexes::scan::search_index_include_filter_authoritative_out_of_core_maintains_and_reopens`; `api::tests::search_indexes::scan::search_index_include_filter_write_path_admits_zero_heavy_bytea_before_allocating`; `api::tests::search_indexes::scan::search_index_include_filter_chunked_resumable_backfill_persists_and_matches_plain`; `bm25::tests::block_max_wand_pre_filter_matches_oracle_bit_for_bit_and_skips_unmatched_pivots`; `relational::codec::compatibility_tests::search_index_filtered_layout_4_round_trips_and_refuses_unknown_or_empty_filter_list`; `relational::codec::compatibility_tests::search_index_pending_backfill_checkpoint_uses_pending_layout_until_completion`; `relational::materialized_view::search_index::tests::document_filter_keys_admits_zero_heavy_bytea_before_allocating`; `logical_dump::search_index_include_filter_columns_round_trip_through_logical_dump`
Lane: `//crates/sql:hawdb_sql_tests`; `//crates/executor:hawdb_executor_tests`; `//crates/storage:hawdb_storage_tests`; `//crates/relational:hawdb_relational_tests`; `//:hawdb_search_indexes_tests`; `//:hawdb_logical_dump_tests` (in `ci/skein-bazel-test-crates` and `ci/skein-bazel-test-search`)
Replay: `cargo test --locked -p hawdb-sql search_index`; `cargo test --locked -p hawdb-executor --lib bm25::tests::block_max_wand_pre_filter`; `cargo test --locked -p hawdb-storage --lib search_index_filtered_layout_4`; `cargo test --locked -p hawdb-storage --lib document_filter_keys_admits_zero_heavy_bytea_before_allocating`; `cargo test --locked --lib search_indexes::scan::search_index_include_filter`; `cargo test --locked --test logical_dump search_index_include_filter`

Protects `CREATE SEARCH INDEX ... INCLUDE (col1, ...)` (Layout 4 coexisting with
unchanged Layout 3), in-index filter posting maintenance (`KIND_FILTER` /
`KIND_FILTER_BOUNDS`), `pg_indexes` and `logical_dump` round-tripping, and
`Bm25IndexScan` WAND pre-filter pushdown (`=`, `IN`, `IS NULL`, conjunctions,
residual `WHERE`, and reject-all zero-block short-circuit).

Also guards query- and write-resource invariants:
- Filter key materialization is deferred until after `QueryMemoryLedger`
  creation, borrows keys during dictionary lookups so missing `IN` values retain
  zero key bytes, deduplicates repeated single-value conjuncts, and fails
  deterministically under a small `blocking_operator_bytes` budget (including
  `EXPLAIN ANALYZE` and empty corpora).
- Wide `IN` lists execute through an ordered min-heap `FilterDisjunction::Union`
  with linear cursor probes (`O(N)` probes vs `O(N^2)`), per-probe cancellation
  checkpoints, and candidate work admission (`max_candidate_work`).
- Write-side filter key extraction (`document_filter_keys`) computes exact
  encoded lengths and charges `MaintenanceBudget` before allocating or encoding
  key buffers, refusing zero-heavy `BYTEA` payloads early without transient
  over-allocation or partial source/index mutation.

No new lane, profile, or timeout override is added.
