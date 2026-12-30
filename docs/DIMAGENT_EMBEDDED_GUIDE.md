# DimAgent Rust Embedded Integration Guide & Gap Audit

This guide documents the library-first Rust embedding path for replacing DimAgent's `rusqlite` stack (`Mutex<rusqlite::Connection>`, FTS5, hand-rolled migration runner, and manual `.db` file copying) with HawDB.

The runnable reference template lives in [`examples/dimagent_embedded_hub.rs`](../examples/dimagent_embedded_hub.rs), and its automated contract tests live in [`src/api/tests/dimagent_embedded.rs`](../src/api/tests/dimagent_embedded.rs).

## 1. Side-by-Side Architecture Mapping

| DimAgent (`rusqlite`) pattern | HawDB Rust library-first replacement | Verified contract |
| --- | --- | --- |
| `Arc<Mutex<rusqlite::Connection>>` single-writer bottleneck | `Database::open(...)?.into_concurrent()` (`ConcurrentDatabase`) | Non-blocking MVCC snapshot readers (`begin_read_transaction()`) + concurrent writers (`begin_transaction(...)`) + optional `WalGroupCommitConfig`. |
| Hand-rolled `schema_version` / migration SQL runner | `SchemaMigrationRegistry` + `Database::apply_schema_migration_registry` | Contiguous versions from `1`, SHA-256 checksum verification before write, single atomic WAL transaction for all pending DDL + ledger rows. |
| SQLite append-only event table with `AUTOINCREMENT` | `CREATE TABLE ... WITH (storage_mode = 'strict_append', partition_key = '...', order_key = '...', generated_order = 'commit_sequence')` | Partitioned append-only storage with automatic monotonic commit-sequence allocation per partition under concurrent MVCC writers. |
| SQLite FTS5 virtual table + manual trigger sync | `CREATE SEARCH INDEX ... ON table (col) WITH (analyzer = 'cjk_ngram')` + `text_search(...)` | Engine-owned synchronous BM25 index maintenance with CJK + Latin tokenization; no host triggers or shadow tables required. |
| Manual `.db` file copy for event-replay / agent-experiment forks | `Database::create_branch(BranchCreateRequest { ... })` + `USE BRANCH ID $1` + `delete_branch` + `reclaim_branch_storage` | Power-loss-safe, idempotent copy-on-write branches sharing immutable checkpoints without duplicating cold data; isolated mutations never touch `main`. |
| `PRAGMA journal_mode=WAL` / `synchronous=NORMAL` | Default `DurabilityPolicy::SyncOnEveryWrite` (or explicit typed `SyncOnCheckpoint`) | Power-loss-safe commits by default across WAL, catalog, head, and branch boundaries. |
| `rusqlite::backup::Backup` / SQL dump | `Database::export_logical_dump` + `Database::import_logical_dump_with_schema_migrations` | Pinned snapshot export and no-replace atomic import with schema-registry validation (see verified `strict_append` boundary below). |

## 2. Recommended Embedding Pattern

1. **Startup & Migrations**: Open the project directory with `Database::open(&path)` (or `Database::open_with_config`), then apply your `SchemaMigrationRegistry` via `db.apply_schema_migration_registry(&registry)`.
2. **Runtime Concurrency**: Call `let db = Arc::new(db.into_concurrent());` and share `Arc<ConcurrentDatabase>` across worker threads or async handlers.
   - Inside Tokio services, bridge blocking `ConcurrentDatabase` calls with `tokio::task::spawn_blocking` (or use `HawDBTokioEmbedded` when using the admitted Cypher/runtime-governed query plane).
   - Use `db.begin_read_transaction()` for consistent multi-query reads without blocking concurrent writers.
   - Use `SqlSession::new(&mut db)` for concise single-handle transactional SQL (`session.transaction(|tx| ...)`).
3. **Event Hub vs Relational State**:
   - Store mutable session/message metadata in ordinary RowPage tables (with `PRIMARY KEY`, `FOREIGN KEY`, secondary indexes, and `CREATE SEARCH INDEX`).
   - Store high-volume append-only agent event streams in a `strict_append` table with `generated_order = 'commit_sequence'` (reads must target a partition with `WHERE <partition_key> = ... ORDER BY <order_key> ASC LIMIT <n>`).
4. **Speculative Replay / Branching**:
   - Call `db.checkpoint()?` before creating long-lived replay branches so cold pages are shared copy-on-write.
   - Always pass a deterministic `idempotency_key` in `BranchCreateRequest` so retries after an uncertain response converge on the same branch identity.
   - Reclaim storage after `delete_branch` with `reclaim_branch_storage(BranchReclamationLimits::default())`.

## 3. Verified Gaps & Active Follow-Ups

Auditing DimAgent's requirements against `main` identified the following concrete boundaries and follow-ups:

1. **Logical dump currently refuses `strict_append` tables** (verified in `tests/logical_dump.rs` and `src/api/tests/dimagent_embedded.rs`):
   - `export_logical_dump` fails closed with `HawDBError::Semantic` (`"strict append tables"`) if the database contains any `strict_append` table.
   - **Mitigation today**: Either keep `strict_append` event streams in a dedicated HawDB directory backed by checkpoint/branch/WAL durability while using `export_logical_dump` for relational state stores, or export event streams explicitly via application-level bounded queries until `strict_append` logical dump support is implemented.
2. **Control-plane operations live on `Database`, not `ConcurrentDatabase`**:
   - `apply_schema_migration_registry`, `create_branch`, `list_branches`, `describe_branch`, `delete_branch`, and `export_logical_dump` are exposed on `Database` rather than `ConcurrentDatabase`.
   - **Mitigation today**: Run startup migrations before calling `into_concurrent()`. For branch lifecycle management, perform branch creation/deletion through a control `Database` handle (remembering exclusive writable directory leases apply per branch).
3. **Structured JSON column types (`JSON` / `JSONB`)**:
   - HawDB supports PostgreSQL 18.0 JSON functions and extraction operators over JSON text payloads, while `JSON` and `JSONB` are not yet accepted as `CREATE TABLE` column data types (`TEXT` stores JSON payloads today).
4. **PostgreSQL 18.0 SQL parity items in companion PRs** (all targeting `main` directly):
   - `ALTER TABLE RENAME TO` / `RENAME COLUMN` / `DROP COLUMN` (PR `#2905`).
   - Composing `text_search()` and `vector_index_search()` with `JOIN`, `GROUP BY`, `HAVING`, `DISTINCT`, aggregates, and CTEs (PR `#2908`).
   - Window functions `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `LAG()`, `LEAD()` `OVER (...)` (PR `#2911`). New column names and column aliases matching `__hawdb_win_<digits>` are reserved. Existing columns remain readable and can be renamed with `ALTER TABLE ... RENAME COLUMN`.
   - `GENERATED { BY DEFAULT | ALWAYS } AS IDENTITY` and `BIGSERIAL`/`SERIAL` columns (PR `#2914`).

## 4. Verification Replay

```console
cargo run --locked --example dimagent_embedded_hub
cargo test --locked --lib dimagent_embedded
```
