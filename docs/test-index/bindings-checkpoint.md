# Bindings Checkpoint API (#3086)

Owner: `hawdb_ffi::maintenance_tests` (bindings/ffi), `bindings/bun/tests/maintenance.test.ts`, `bindings/node/tests/database.test.mjs`
Lane: `//bindings/ffi:hawdb_ffi_tests`
Replay: `cargo test --locked --manifest-path bindings/ffi/Cargo.toml checkpoint_publishes_generation_noops_in_memory_and_refuses_readonly_or_tx`

Protects the `checkpoint()` bindings surface (`hawdb_checkpoint` in `bindings/ffi`,
`Database.checkpoint()` in `bindings/bun` and `bindings/node`) introduced for
Ducter F5 (`ref #3086`).

Verifies:
- Persistent databases publish a durable checkpoint generation and fold committed WAL state.
- In-memory handles return success (`true` / `undefined`) as a no-op.
- Read-only handles fail with `read_only`, open transactions fail with `transaction_open`, and closed or NULL handles fail cleanly.
- Optional symbol probing in `bindings/bun/src/native.ts` preserves compatibility with older native libraries.
