---
title: Read Budgets & Result Limits
description: How HawDB enforces session, host, intermediate-row, and payload-byte limits with fail-closed ReadBudgetExceeded errors.
---

# Read Budgets & Result Limits

HawDB enforces explicit row, payload-byte, and execution-memory budgets on reads and **fails closed** instead of silently truncating results. When a read exceeds a configured row or payload ceiling, HawDB returns `HawDBError::ReadBudgetExceeded(ReadBudgetError)` carrying `ReadBudgetResource::Rows` or `ReadBudgetResource::PayloadBytes` and the configured `limit`.

## Session-level row limits

`SessionConfig::max_result_rows` is an unsigned 64-bit per-session setting defaulting to **`0`** (no session row-count limit). Positive values bound each statement's **returned** rows (not intermediate rows scanned by an aggregate).

```rust
use hawdb::Database;

let mut database = Database::new();
let mut session = database.session();
assert_eq!(session.config().max_result_rows, 0);
session.set_max_result_rows(100_000);
// Execute bounded Cypher or SQL through this session.
session.set_max_result_rows(0); // disable session row-count ceiling

let mut sql = database.sql_session();
sql.set_max_result_rows(100_000);
// sql.query(...) and callback transactions inherit this setting.
```

- Session settings may **lower** a positive host ceiling (`DatabaseConfig::max_read_result_rows`), but cannot raise it.
- Changing a Cypher session while a transaction is active affects subsequent transactions, not the active one.
- This is a typed Rust setting (`SET max_result_rows` SQL syntax is not supported).
- On 32-bit targets (including `wasm32`), session values at or above `usize::MAX` impose no additional row-count bound; positive host ceilings and payload/memory budgets still apply.

## Zero-valued and `None` limits

Different layers distinguish "unlimited" from "admit zero rows":

| Boundary | Value | Meaning |
| --- | --- | --- |
| `SessionConfig::max_result_rows` | `0` | No session row-count ceiling |
| `DatabaseConfig::max_read_result_rows` | `Some(0)` or `None` | No host row-count ceiling |
| `DatabaseConfig::max_read_intermediate_rows` | `None` | Inherit the effective `max_read_result_rows` ceiling |
| `DatabaseConfig::max_read_intermediate_rows` | `Some(0)` | No relational intermediate-row ceiling |
| `QueryStreamOptions` / `ExecutionRequest` explicit max rows | `Some(0)` | Admit **zero** rows; a nonempty result fails before delivery |
| Cypher / SQL `LIMIT` | `0` | Produce an empty result |

## Payload-byte limits

- `DatabaseConfig::max_read_result_payload_bytes` defaults to **64 MiB** (`DEFAULT_MAX_READ_RESULT_PAYLOAD_BYTES`).
- Through `HawDBEmbedded`, the runtime governor also enforces a per-statement result budget (**16 MiB** on `SharedHost`, **2 MiB** on `MobileEmbedded` unless configured otherwise). Passing `None` on `DatabaseConfig` defers to that governor budget rather than making `HawDBEmbedded` unlimited.
- See the auto-generated [Query Limit & Truncation Inventory](/reference/query-limits/) and [Configuration Reference](/reference/configuration/) for every limit field and reviewed truncation symbol.

## Engineering reference

- [`docs/READ_RESULT_LIMITS.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/READ_RESULT_LIMITS.md)
