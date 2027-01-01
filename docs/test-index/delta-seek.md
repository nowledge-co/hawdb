# Verified row delta seeks (#1440)

Owner: `crates/storage/src/relational/row_page/delta/tests.rs` and `delta/reader.rs`
Lane: Existing native hawdb-storage unit suite, ordinary checked profile.
Replay: `cargo test --locked -p hawdb-storage --lib relational::row_page::delta`

Check a published run with gaps and a deletion. Require a single full validation pass for the cold hit. Check both descriptor passes in cold byte accounting and one open file on cold and adjacent hits. Verify that a single multi-point batch reuses one run handle across hits, gaps, tombstones and a backwards seek. Bound warm probes and require an adjacent hit to visit a single entry. Check inclusive and exclusive range starts after point lookup. Corrupt the last row after a successful lookup and require a sticky refusal. Existing governed lookup, publication and recovery controls stay in the same storage suite.

No external fixture, new CI lane, or timeout change. The separate manual
OLTP workload is documented in [the laboratory README](../../tools/oltp/README.md).

Cold validation also covers payloads spanning the scan window and a larger
direct read. A counting positioned reader verifies that small keys followed by
rows below, at and above the window size return identical bytes and request
each payload byte only once, as charged by the cold lookup report.

The native HawDB unit suite checks pinned SQL rows after WAL
recovery in both materialized and out-of-core modes across update and checkpoint.

Owner: `src/api/tests/read_transactions.rs`
Lane: Existing native hawdb unit suite.
Replay: `cargo test --locked -p hawdb --lib recovered_sql_rows_stay_pinned`

Exercise 16 pooled runs at the 32-entry buffering threshold with two open files and a 16-source cap. Assert zero retained scan-window capacity across evictions.
