# SQL Syntax Shared Memo Table Pool (#2341)

Owner: `crates/sql-syntax/src/peg/memo.rs::tests::shared_table_handles_dense_promotion_demotion_overflow_and_exact_len`; `crates/sql-syntax/src/peg/memo.rs::tests::adaptive_storage_matches_sparse_oracle_through_density_changes`; `crates/sql-syntax/src/peg/memo.rs::tests::forward_cache_preserves_pending_backwards_and_replaced_entries`
Lane: `//crates/sql-syntax:all` (reused by `//crates/cypher:all`)
Replay: `cargo test -p hawdb-sql-syntax --all-targets`; `cargo test -p hawdb-cypher --all-targets`

Covers `MemoTable` inline-to-hash spill, dense promotion at 9 entries, dense growth, permanent demotion on gap or backwards visits, packed-key overflow (`usize::MAX - 1`, `usize::MAX`), overwrites across all tiers, exact `MemoTable::len()` accounting against `limits.memo_entries`, and the `MAX_OLDER_SCAN_FOR_PROMOTION` sparse-fallback guard.
