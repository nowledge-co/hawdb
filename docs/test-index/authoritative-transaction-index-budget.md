# Authoritative Relational Transaction Index Budgets (#3074)

Owner: `hawdb-storage` (`relational_index_view::tests`), `hawdb` (`api::tests::authoritative_transaction_index_budget`), `hawdb-ffi` (`transaction_tests`), and `bindings/bun` (`tests/transaction.test.ts`)
Lane: unit (`hawdb-storage`, `hawdb`, `hawdb-ffi`) and native Bun binding transaction lane (`bindings/bun/tests/transaction.test.ts`)
Replay: `CARGO_INCREMENTAL=0 cargo test --locked -p hawdb-storage --lib relational_index_view::tests && CARGO_INCREMENTAL=0 cargo test --locked -p hawdb --lib authoritative_transaction_index_budget && CARGO_INCREMENTAL=0 cargo test --locked --manifest-path bindings/ffi/Cargo.toml transaction_tests`

- Purpose: Regress the 4,096/4,097 cumulative authoritative index row-visit boundary, verify multi-statement bounded reads (`3 × 2,000` rows and 50 streams × `2,000` = `100,000` ordered events) on one pinned snapshot with concurrent-write isolation and read-your-own-writes, verify DML constraint probes (`INSERT`/unique/PK/FK) share statement-scoped admission paired with the transaction ledger on both sparse (`OutOfCore`) and resident (`Materialized`) paths, verify genuine budget exhaustion (`rows`, `pages`, `logical_bytes`, `file_bytes`) returns actionable scope/dimension/counter diagnostics with no partial results and clean rollback recovery, and verify cancellation stays typed.
- Design and defaults: [RELATIONAL_TRANSACTION_INDEX_BUDGET.md](../RELATIONAL_TRANSACTION_INDEX_BUDGET.md).
- Feature scope: storage ledger and facade `TransactionOptions` are portable across all targets including `wasm32-unknown-unknown`; persistent out-of-core imported database tests and C ABI FFI tests run on native hosts.
