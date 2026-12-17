---
title: In-Process SQL Sessions
description: Use Database::sql_session() in Rust for parameterized PostgreSQL-dialect SQL, upserts, atomic callback transactions, provisional mutation counts, and cancellation.
---

# In-Process SQL Sessions

`Database::sql_session()` borrows an embedded `Database` for parameterized PostgreSQL-dialect SQL using HawDB's native parser, parameter binder, transaction workspace, configured read budgets, and durable commit path.

## Example

```rust
use hawdb::{Database, Value};

fn write_pages(database: &mut Database) -> hawdb::Result<()> {
    let mut session = database.sql_session();
    session.query("CREATE TABLE pages (id BIGINT PRIMARY KEY, body TEXT)", &[])?;

    session.transaction(|transaction| {
        let result = transaction.query(
            "INSERT INTO pages (id, body) VALUES ($1, $2), ($3, $4) \
             ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body",
            &[
                Value::Int(1),
                Value::String("first".into()),
                Value::Int(2),
                Value::String("second".into()),
            ],
        )?;
        assert_eq!(result.mutation.as_ref().unwrap().affected_rows, 2);
        assert!(result.output.rows.is_empty());

        transaction.query(
            "UPDATE pages SET body = $1 WHERE id = $2",
            &[Value::String("updated".into()), Value::Int(1)],
        )?;
        Ok(())
    })
}
```

## Single-statement queries

- `query(sql, params)` accepts **exactly one statement** with positional `$1`, `$2`, ... parameters and commits before returning.
- `SqlStatementResult` returns rows in `output.rows` and RowPage DML counts in `mutation.affected_rows` / `mutation.conflict_rows`.
- After an independent `query(...)` commits, `mutation.provisional` is `false`. Read, schema, and `strict_append` statements retain their native envelope and do not fabricate RowPage DML counts.

## Atomic callback transactions

`session.transaction(callback)` runs all callback statements on one `DatabaseTransaction` with **read-your-own-writes**:

- Mutation counts inside the callback are marked `provisional` until the enclosing `transaction(...)` call returns `Ok`. Returning a `SqlStatementResult` from the callback does not rewrite its provisional flag.
- **Abort-on-first-error:** The first failing statement immediately rolls back all prior staged writes and aborts the transaction scope. Catching the `Err` inside the callback does **not** allow the transaction to commit — subsequent statements and the final `transaction(...)` return the first error.
- A callback `Err` or panic drops the private workspace cleanly; the surrounding session and `Database` remain usable after an ordinary abort.
- **Lost-response semantics:** A failure after publication or a lost response may leave a complete committed operation. Do not infer rollback from a missing success response.

## Cooperative cancellation and deadlines

Use `SqlSession::new(database).with_task_context(&context)` to forward cooperative cancellation, deadlines, and resource-admission context into each native transaction (checked again right before handing off to commit).

## Engineering reference

- [`docs/SQL_SESSION.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/SQL_SESSION.md)
