---
title: Quick Start
description: Install HawDB and run your first parameterized Cypher and PostgreSQL-dialect SQL queries in Rust or Python.
slug: /get-started
---

# Quick Start

This guide gets a persistent HawDB database running in your application process in a few minutes.

:::warning On-disk format compatibility
HawDB's on-disk format carries no backward-compatibility promise yet. Use [Logical Dump](/operations/storage-and-durability/#logical-dump-and-upgrades) to migrate data when the persistent format version changes.
:::

## Rust

HawDB targets **Rust 1.97.1+** (MSRV). Add the `hawdb` crate from crates.io:

```bash
cargo add hawdb
```

Create a program (matching `examples/open_database.rs` in the repository):

```rust
use hawdb::{Database, Value};
use std::collections::BTreeMap;

fn main() -> hawdb::Result<()> {
    let mut db = Database::open("./knowledge")?;

    let mut note = BTreeMap::new();
    note.insert("title".into(), Value::String("Graph foundations".into()));

    let mut tx = db.begin_transaction()?;
    tx.query_with_params(
        "CREATE (:Note {title: $title})-[:MENTIONS]->(:Entity {name: 'context layer'})",
        &note,
    )?;
    tx.commit()?;

    let found = db.query(
        "MATCH (note:Note)-[:MENTIONS]->(entity:Entity)
         RETURN note.title AS title, entity.name AS name
         ORDER BY title",
    )?;
    println!("{:?}", found.rows.get(0, "title"));
    Ok(())
}
```

Use `Database::new()` to open an in-memory database with the same API.

### Run PostgreSQL-dialect SQL on the same handle

```rust
db.query_sql(
    "CREATE TABLE events (
        stream_id TEXT NOT NULL,
        sequence BIGINT NOT NULL,
        payload BYTEA NOT NULL,
        PRIMARY KEY (stream_id, sequence)
    ) WITH (
        storage_mode = 'strict_append',
        partition_key = 'stream_id',
        order_key = 'sequence'
    )",
)?;
```

:::info Host-provided compression in Rust
Since `0.47.0`, the Rust crate includes no Zstd implementation. The snippet above only writes uncompressed WAL entries; before running checkpoints or compressed reads/writes, call `hawdb::compression::install_compression_backend` once at startup. Language bindings bundle their own adapter automatically. See [Build & Runtime](/operations/build-and-runtime/#host-provided-compression).
:::

## Python

Install from PyPI (CPython 3.11+):

```bash
python -m pip install hawdb
```

```python
import hawdb

db = hawdb.open("./knowledge")
db.execute("CREATE (s:Stock {code: $code})", {"code": "603122"})

result = db.execute("MATCH (s:Stock) RETURN s.code")
print(result.columns)     # ['s.code']
print(result.fetchall())  # [{'s.code': '603122'}]

db.execute_sql("SELECT 1")
db.close()
```

## Other languages

See [Language Bindings](/bindings/) for Bun (`@nowledge/hawdb-bun`), Node.js/Electron, Go (cgo-free), Swift 6 / iOS, C/C++ ABI, MoonBit, and WebAssembly.
