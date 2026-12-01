# Pinned read transaction caller context

Owner: `embedded_store::app_read_snapshot_tests::user_read_transaction_context`
Lane: Existing root `mem` unit partition; default and all-feature native library tests.
Replay: `cargo test --locked -p hawdb --lib user_read_transaction_context -- --test-threads=1`

Checks stopped admission before the callback, inherited cancellation between
pages, refusal of a stopped host result, caller-error preservation and permit
release. One-row pages retain one view while another writer commits; the
configured one-row statement ceiling still rejects a two-row result. The
context-free writer/read concurrency guard remains a compatibility control.

These are context/snapshot API guards, not complete-corpus host performance
proof. No new binary, execution profile, fixture, timeout or CI lane is added.
