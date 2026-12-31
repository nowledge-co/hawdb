# Embedded SQL batches and typed reads

Use a transaction for one atomic replacement. The batch input is an iterator
of parameter sets. Each set may be an array, a slice or a vector of values.

```rust
use hawdb::{ConcurrentDatabaseTransaction, Result, Value};

fn insert_chunks(tx: &mut ConcurrentDatabaseTransaction, items: &[(i64, String)]) -> Result<usize> {
    let mut insert = tx.prepare_sql("INSERT INTO chunks (id, body) VALUES ($1, $2)")?;
    insert.execute_many(items.iter().map(|(id, body)| {
        [Value::Int(*id), Value::String(body.clone())]
    }))
}
```

The prepared statement borrows its transaction and SQL string. It retains
the parsed template, never input values or a snapshot from another transaction.
Execution still checks cancellation, dependencies and locks for each binding.
The engine still stages each write individually and retains transaction state
until commit. Choose a bounded transaction size. There is no extra commit or
WAL boundary between parameter sets.

A successful batch reports the number of statements staged. A conflict
no-op also counts as a statement. Use single executions for RETURNING and
per-statement provisional outcomes. On a batch error the entire transaction
is aborted, including earlier statements. Propagate errors from the enclosing
transaction callback. Retry only under the existing transaction retry policy.

## Typed projections

```rust
use hawdb::{impl_from_row, EmbeddedReadSnapshot, Result, Value};

struct Header {
    id: String,
    latest: Option<bool>,
}
impl_from_row!(Header { id, latest });

fn headers(snapshot: &mut EmbeddedReadSnapshot<'_>, ids: Vec<Value>) -> Result<Vec<Header>> {
    snapshot.query_cypher_as(
        "MATCH (m:Memory) WHERE m.id IN $ids RETURN m.id AS id, m.is_latest AS latest",
        &std::collections::BTreeMap::from([("ids".into(), Value::List(ids))]),
        128,
    )
}
```

The snapshot helpers require the nowledge-integration feature. They execute
the ordinary bounded query before decoding. The returned owned Rust values
may allocate additional host memory. Use FromRow::collect_rows on existing
QueryRows when the caller also needs the original report. Bindings resolve
names once per result. A projected NULL maps to None for optional fields.
An absent column, wrong scalar type or NULL in a required field fails decoding.
