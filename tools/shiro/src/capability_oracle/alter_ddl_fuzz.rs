// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Differential fuzz oracle for PostgreSQL 18.0 `ALTER TABLE` schema evolution
//! (`ADD COLUMN`, `RENAME TO`, `RENAME COLUMN`, `DROP COLUMN [IF EXISTS]`),
//! checking HawDB against an independent in-memory relational model across
//! randomized DDL + DML sequences.

use hawdb::{Database, Value};
use std::collections::BTreeMap;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0xa076_1d64_78bd_642f)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn range(&mut self, bound: usize) -> usize {
        (self.next() as usize) % bound
    }
}

pub(crate) fn run_alter_ddl_differential_case(seed: u64) -> Result<(), String> {
    let mut rng = Rng::new(seed);
    let mut db = Database::new();

    let mut table_name = "tbl_0".to_owned();
    let mut pk_col = "id".to_owned();
    // Non-PK columns in declaration order: (col_name, is_bigint)
    let mut extra_cols: Vec<(String, bool)> =
        vec![("c0".to_owned(), true), ("c1".to_owned(), false)];
    // Reference rows: pk -> map(col_name -> Value)
    let mut rows: BTreeMap<i64, BTreeMap<String, Value>> = BTreeMap::new();
    let mut next_id = 1i64;
    let mut name_seq = 2usize;

    db.query_sql(&format!(
        "CREATE TABLE {table_name} ({pk_col} BIGINT PRIMARY KEY, c0 BIGINT, c1 TEXT)"
    ))
    .map_err(|e| format!("create table failed: {e}"))?;

    for step in 0..24 {
        match rng.range(6) {
            0 | 1 => {
                // INSERT a row
                let id = next_id;
                next_id += 1;
                let mut col_names = vec![pk_col.clone()];
                let mut params = vec![Value::Int(id)];
                let mut model_row = BTreeMap::new();
                model_row.insert(pk_col.clone(), Value::Int(id));
                for (col, is_int) in &extra_cols {
                    col_names.push(col.clone());
                    let val = if rng.range(5) == 0 {
                        Value::Null
                    } else if *is_int {
                        Value::Int((rng.next() as i64) % 1000)
                    } else {
                        Value::String(format!("v{}_{}", seed, rng.next() % 97))
                    };
                    model_row.insert(col.clone(), val.clone());
                    params.push(val);
                }
                let placeholders = (1..=params.len())
                    .map(|i| format!("${i}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!(
                    "INSERT INTO {table_name} ({}) VALUES ({placeholders})",
                    col_names.join(", ")
                );
                db.query_sql_with_params(&sql, &params)
                    .map_err(|e| format!("step {step} `{sql}` failed: {e}"))?;
                rows.insert(id, model_row);
            }
            2 => {
                // ADD COLUMN
                let new_col = format!("c{name_seq}");
                name_seq += 1;
                let is_int = rng.range(2) == 0;
                let (sql, fill) = if is_int {
                    let def = (rng.next() as i64) % 50;
                    (
                        format!(
                            "ALTER TABLE {table_name} ADD COLUMN {new_col} BIGINT DEFAULT {def}"
                        ),
                        Value::Int(def),
                    )
                } else {
                    (
                        format!("ALTER TABLE {table_name} ADD COLUMN {new_col} TEXT"),
                        Value::Null,
                    )
                };
                db.query_sql(&sql)
                    .map_err(|e| format!("step {step} `{sql}` failed: {e}"))?;
                extra_cols.push((new_col.clone(), is_int));
                for row in rows.values_mut() {
                    row.insert(new_col.clone(), fill.clone());
                }
            }
            3 => {
                // RENAME COLUMN (either PK or an extra column)
                let new_col = format!("r{name_seq}");
                name_seq += 1;
                let old_col = if extra_cols.is_empty() || rng.range(4) == 0 {
                    let old = pk_col.clone();
                    pk_col = new_col.clone();
                    old
                } else {
                    let idx = rng.range(extra_cols.len());
                    let old = extra_cols[idx].0.clone();
                    extra_cols[idx].0 = new_col.clone();
                    old
                };
                let sql = format!("ALTER TABLE {table_name} RENAME COLUMN {old_col} TO {new_col}");
                db.query_sql(&sql)
                    .map_err(|e| format!("step {step} `{sql}` failed: {e}"))?;
                for row in rows.values_mut() {
                    if let Some(val) = row.remove(&old_col) {
                        row.insert(new_col.clone(), val);
                    }
                }
            }
            4 => {
                // DROP COLUMN (non-PK; or IF EXISTS missing column)
                if extra_cols.is_empty() || rng.range(4) == 0 {
                    let sql = format!(
                        "ALTER TABLE {table_name} DROP COLUMN IF EXISTS nonexistent_{name_seq}"
                    );
                    db.query_sql(&sql)
                        .map_err(|e| format!("step {step} `{sql}` failed: {e}"))?;
                } else {
                    let idx = rng.range(extra_cols.len());
                    let (dropped, _) = extra_cols.remove(idx);
                    let sql = format!("ALTER TABLE {table_name} DROP COLUMN {dropped}");
                    db.query_sql(&sql)
                        .map_err(|e| format!("step {step} `{sql}` failed: {e}"))?;
                    for row in rows.values_mut() {
                        row.remove(&dropped);
                    }
                }
                // Verify dropping PK is always refused.
                let pk_drop = format!("ALTER TABLE {table_name} DROP COLUMN {pk_col}");
                if db.query_sql(&pk_drop).is_ok() {
                    return Err(format!("step {step}: `{pk_drop}` unexpectedly succeeded"));
                }
            }
            _ => {
                // RENAME TABLE
                let next_table = format!("tbl_{name_seq}");
                name_seq += 1;
                let sql = format!("ALTER TABLE {table_name} RENAME TO {next_table}");
                db.query_sql(&sql)
                    .map_err(|e| format!("step {step} `{sql}` failed: {e}"))?;
                let old_check = format!("SELECT {pk_col} FROM {table_name}");
                if db.query_sql(&old_check).is_ok() {
                    return Err(format!(
                        "step {step}: old table `{table_name}` still readable after RENAME TO"
                    ));
                }
                table_name = next_table;
            }
        }

        // Cross-check full table state against independent reference model.
        let mut select_cols = vec![pk_col.clone()];
        select_cols.extend(extra_cols.iter().map(|(c, _)| c.clone()));
        let query = format!(
            "SELECT {} FROM {table_name} ORDER BY {pk_col}",
            select_cols.join(", ")
        );
        let out = db
            .query_sql(&query)
            .map_err(|e| format!("step {step} verify `{query}` failed: {e}"))?;
        if out.rows.len() != rows.len() {
            return Err(format!(
                "step {step}: row count mismatch: actual={} expected={}",
                out.rows.len(),
                rows.len()
            ));
        }
        for (actual_row, (_, expected_map)) in out.rows.iter().zip(rows.iter()) {
            for col in &select_cols {
                let actual = actual_row.get(col.as_str()).cloned().unwrap_or(Value::Null);
                let expected = expected_map.get(col).cloned().unwrap_or(Value::Null);
                if actual != expected {
                    return Err(format!(
                        "step {step} `{query}` mismatch on col {col}: actual={actual:?} expected={expected:?}"
                    ));
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alter_table_differential_fuzz_matches_model_across_seeds() {
        for seed in 1..=32 {
            run_alter_ddl_differential_case(seed).unwrap();
        }
    }
}
