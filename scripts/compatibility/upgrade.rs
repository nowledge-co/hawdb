// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Compile this same public API consumer against the baseline and candidate.
use hawdb::{Database, Value};
use std::path::Path;

fn check(db: &mut Database, values: &[&str]) -> hawdb::Result<()> {
    let rows = db.query_sql("SELECT id, body FROM notes ORDER BY id")?.rows;
    assert_eq!(rows.len(), values.len());
    for (i, (row, expected)) in rows.iter().zip(values).enumerate() {
        assert_eq!(row["id"], Value::Int(i as i64 + 1));
        assert_eq!(row["body"], Value::String((*expected).into()));
    }
    Ok(())
}

fn upgrade(path: &Path) -> hawdb::Result<()> {
    let mut db = Database::open(path)?;
    check(&mut db, &["checkpoint", "wal"])?;
    db.query_sql("INSERT INTO notes VALUES (3, 'candidate')")?;
    db.checkpoint()?;
    drop(db);
    check(
        &mut Database::open(path)?,
        &["checkpoint", "wal", "candidate"],
    )
}

fn main() -> hawdb::Result<()> {
    let root = std::env::args_os().nth(2).expect("fixture directory");
    let root = Path::new(&root);
    let native = root.join("native");
    let dump = root.join("dump");
    match std::env::args().nth(1).as_deref() {
        Some("write") => {
            let mut db = Database::open(native)?;
            db.query_sql("CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)")?;
            db.query_sql("INSERT INTO notes VALUES (1, 'checkpoint')")?;
            db.checkpoint()?;
            db.query_sql("INSERT INTO notes VALUES (2, 'wal')")?;
            db.export_logical_dump(dump)?;
        }
        Some("read") => {
            upgrade(&native)?;
            let restored = root.join("restored");
            Database::import_logical_dump(dump, &restored)?;
            upgrade(&restored)?;
        }
        _ => panic!("expected write or read"),
    }
    Ok(())
}
