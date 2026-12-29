# Hybrid search execution diagnostics and SQL text_search EXPLAIN ANALYZE (#2962)

Owner: `hawdb-search` (`candidate_evidence::diagnostics::tests`), `api::tests::hybrid_diagnostics`, and `tools/perf-bench` (`hybrid` unit tests and `hybrid-bench` CLI).
Lane: `//crates/search:hawdb_search_tests`, `//:hawdb_unit_general_tests`, and manual `tools/perf-bench` (`cargo test --locked --manifest-path tools/perf-bench/Cargo.toml`).
Replay: `cargo test --locked -p hawdb-search --lib hybrid_diagnostics_report_exact_vector_text_and_underfill_fields`, `cargo test --locked -p hawdb --lib hybrid_diagnostics`, and `cargo test --locked --manifest-path tools/perf-bench/Cargo.toml`.

Verifies `HybridExecutionDiagnostics` (chosen vector/text paths, estimated vs actual eligible rows, underfill, distance evaluations, postings visited, physical/hydration bytes, peak admitted memory, and fallback reasons), enriched SQL `text_search` `EXPLAIN ANALYZE` diagnostics (`SelectionExec`, `SearchHydrationExec`, `Bm25IndexScan`), and the seeded Mem-modeled hybrid benchmark + exhaustive/RRF oracles + external SQLite eligible-ID fixture.
