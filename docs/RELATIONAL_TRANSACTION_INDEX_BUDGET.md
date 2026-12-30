# Authoritative Relational Index Read Budgets in Explicit Transactions (#3074)

## Overview

When `DatabaseConfig::relational_index_mode` is `RelationalIndexMode::Authoritative`, SQL queries and constraint checks read from persistent immutable B-tree index generations pinned at the transaction's snapshot epoch, merged with any transaction-private uncommitted write overlay.

Previously, `GraphStore::begin_authoritative_relational_transaction_index` initialized every explicit transaction's shared `AuthoritativeReadLedger` with `RelationalIndexReadLimits::default()` (`4,096` visited rows, `256` logical pages, `16 MiB` logical bytes, `16 MiB` physical file bytes), ignoring `DatabaseConfig`. Multi-statement reads on one pinned snapshot — including repeated reads of cached keys or reading 50 streams of 2,000 events (100,000 rows) — failed at the 4,097th cumulative index visit with a generic execution error.

## Autocommit vs. Explicit Transaction Accounting

Autocommit and explicit transactions maintain distinct, well-defined accounting scopes:

| Dimension | Autocommit (per-statement) | Explicit Transaction (default) | Explicit Transaction (`TransactionOptions`) |
| --- | --- | --- | --- |
| **Per-statement logical rows (`max_rows`)** | `DatabaseConfig::read_intermediate_row_limit()` (default unlimited; inherits `max_read_result_rows`) | `SELECT`: same per-statement `RelationalIndexReadContext` on every statement. **DML constraint probes**: finite `min(read_intermediate_row_limit, 4,096)` (default `4,096`) shared across all PK/unique/UPSERT/FK probes of one DML statement | Same per-statement limit, intersected with transaction cap |
| **Per-statement logical pages (`max_pages`)** | `max_intermediate_rows × 64` (includes cache hits) | `SELECT`: same per-statement limit. **DML constraint probes**: finite `min(max_rows × 64, 256)` (default `256`, includes cache hits) shared across all probes of one DML statement | Same per-statement limit, intersected with transaction cap |
| **Per-statement logical bytes (`max_bytes`)** | `max_pages × page_bytes` (includes cache hits) | `SELECT`: same per-statement limit. **DML constraint probes**: finite `min(max_pages × page_bytes, 16 MiB)` (default `16 MiB`, includes cache hits) shared across all probes of one DML statement | Same per-statement limit, intersected with transaction cap |
| **Transaction-wide logical traversal** | N/A (single statement) | Uncapped across statements by default (`NonZeroUsize::MAX`) so multi-statement snapshot scans are governed per-statement rather than capped at 4,096 cumulative visits | Explicitly bounded by caller-supplied `RelationalIndexReadLimits` (`max_rows`, `max_pages`, `max_bytes`) |
| **Physical index file I/O (`max_file_bytes`)** | `DatabaseConfig::max_relational_index_read_bytes` (default `16 MiB`) per statement | `DatabaseConfig::max_relational_index_read_bytes` (default `16 MiB`) enforced **both** per statement (for `SELECT` and DML constraint probes) and **cumulatively across the transaction** (cache hits charge `0` file bytes) | Caller-supplied `max_file_bytes` intersected with per-statement `max_relational_index_read_bytes` |
| **B-tree height (`max_tree_height`)** | `64` | `64` | Caller-supplied `max_tree_height` |
| **Uncommitted write overlay** | Single-commit `RelationalIndexChangeCaptureLimits` | Bounded by `DatabaseConfig::relational_index_live_limits` + `RelationalRowChangeCaptureLimits` | Unchanged |
| **Memory, hydration, output, cancellation** | `ExecutionMemoryConfig`, `RelationalHydrationBudget`, `max_read_result_rows`, `max_read_result_payload_bytes`, `RuntimeTaskContext` | Enforced on every statement inside the transaction | Unchanged |

## Host Controls

1. **Per-statement bounds (`DatabaseConfig`)**:
   - `max_read_result_rows`: caps output rows per statement (and intermediate rows unless `max_read_intermediate_rows` is set). Does **not** cap cumulative rows across distinct statements in one transaction.
   - `max_read_intermediate_rows`: caps scanned/joined intermediate rows and derived per-statement index traversal (`max_rows`, `max_pages`, `max_bytes`).
   - `max_read_result_payload_bytes`: caps output payload bytes per statement (default `64 MiB`).
   - `max_relational_index_read_bytes`: caps physical cold index file bytes fetched per statement (both `SELECT` queries and DML unique/PK/FK constraint probes) and (by default) cumulatively per explicit transaction (default `16 MiB`).
   - DML constraint probes (`INSERT`, `UPDATE`, `DELETE`, `UPSERT`, data-modifying CTEs) inside explicit transactions share one statement-scoped `RelationalIndexReadContext` (via `RelationalTransactionConstraintIndex`) paired with the transaction ledger across both sparse (`OutOfCore`) and resident (`Materialized`) staging paths, keeping finite logical guards (`256` pages / `4,096` rows / `16 MiB` logical bytes, tightened if `read_intermediate_row_limit` is smaller) and honoring `RuntimeTaskContext` cancellation. For data-modifying CTEs (`WITH ... AS (INSERT/UPDATE/DELETE ...) SELECT ...`), the statement ledger is shared across both CTE staging and the outer `SELECT` (while retaining the tighter DML-specific guards during staging) so a single CTE statement cannot reset its statement allowance before the outer query.
2. **Explicit per-transaction bounds (`TransactionOptions`)**:
   - `TransactionOptions::default().with_relational_index_read_limits(limits)` via `Database::begin_transaction_with_options`, `Database::begin_transaction_with_options_and_context`, or `HawDBEmbedded::begin_transaction_with_options`.
   - Use this when a host wants a hard cumulative transaction-wide ceiling on logical `rows`, `pages`, `logical_bytes`, or a tighter/wider physical `file_bytes` budget for a specific transaction.

## Actionable Budget-Exhaustion Diagnostics

When any authoritative index read hits a budget ceiling, HawDB fails closed with zero partial results and preserves the owning scope (`statement` vs. `transaction`), exhausted dimension (`rows`, `pages`, `logical_bytes`, or `file_bytes`), and counters (`requested`, `used`, `limit`):

```text
relational index read for events.events_stream exhausted admission after producing provisional row locators:
  authoritative relational index transaction rows budget exhausted (requested=1, used=4096, limit=4096)
```

After a mid-read budget refusal:
- No partial rows are returned to the caller.
- The failed transaction's read ledger closes conservatively until rollback.
- Rolling back discards staged state cleanly and leaves the database handle healthy for subsequent transactions.

## Peak Resource Costs & Snapshot Guarantees

- **Peak memory**: Streaming index probes retain only one statement's output/intermediate/hydration buffers (`ExecutionMemoryConfig`, `RelationalHydrationBudget`, `max_read_result_payload_bytes`) plus the shared fixed-size `segment_cache_capacity_bytes` (default `256 MiB`) and the bounded transaction write overlay (`relational_index_live_limits`). Reading 50 streams × 2,000 events (`100,000` rows) in one transaction does **not** accumulate previously returned statements' rows in memory.
- **Physical I/O**: Cached index pages charge `0` `file_bytes`; cold index fetches across the entire transaction stay bounded by `max_relational_index_read_bytes` (default `16 MiB`).
- **Snapshot isolation & read-your-writes**: Pinning one immutable `RelationalIndexReadView` at transaction begin guarantees all statements observe the same committed snapshot (isolating concurrent commits) while merging transaction-private writes.

## Compatibility

- All existing public struct layouts (`DatabaseConfig`, `RelationalIndexReadLimits`), C ABI symbols (`hawdb_begin_transaction`, `hawdb_transaction_query_sql`), and language binding signatures remain backward compatible.
- `TransactionOptions` is `#[non_exhaustive]` and strictly additive.
- `GraphStore::begin_authoritative_relational_transaction_index` retains its original signature and `RelationalIndexReadLimits::default()` behavior for direct storage-crate callers; `Database` / `HawDBEmbedded` / C ABI transactions call `begin_authoritative_relational_transaction_index_with_limits` with `DatabaseConfig`-derived limits.
