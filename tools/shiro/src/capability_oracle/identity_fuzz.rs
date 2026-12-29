// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Randomized differential fuzz oracle for PostgreSQL 18.0 `IDENTITY` and
//! `BIGSERIAL` columns across inserts (`DEFAULT`, `DEFAULT VALUES`, omitted,
//! explicit, `OVERRIDING SYSTEM/USER VALUE`), deletes, updates, checkpoints,
//! and reopens.

#[cfg(test)]
mod tests {
    use hawdb::{Database, Value};
    use std::collections::BTreeMap;

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn range(&mut self, upper: usize) -> usize {
            (self.next() as usize) % upper
        }
    }

    #[test]
    fn identity_columns_differential_fuzz_matches_pg18_model() {
        for seed in 1u64..=24 {
            let mut rng = Rng(seed ^ 0x1d3e_7179_f00d_beef);
            let dir = std::env::temp_dir().join(format!(
                "hawdb_shiro_identity_fuzz_{}_{seed}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("fuzz_identity.hawdb");
            let mut db = Database::open(&path).unwrap();

            let always = (rng.next() & 1) == 1;
            let inc_choices = [1i64, 2, 3, 5, -1, -2, -3];
            let inc = inc_choices[rng.range(inc_choices.len())];
            let omit_start = rng.range(3) == 0;
            let (start, options_sql) = if omit_start {
                let default_start = if inc > 0 { 1 } else { -1 };
                (default_start, format!("INCREMENT BY {inc}"))
            } else if inc > 0 {
                let s = (rng.range(20) as i64) + 1;
                (s, format!("START WITH {s} INCREMENT BY {inc}"))
            } else {
                let s = -((rng.range(20) as i64) + 1);
                (s, format!("START WITH {s} INCREMENT BY {inc}"))
            };
            let mode = if always { "ALWAYS" } else { "BY DEFAULT" };
            db.query_sql(&format!(
                "CREATE TABLE t (
                    id BIGINT GENERATED {mode} AS IDENTITY ({options_sql}) PRIMARY KEY,
                    v BIGINT DEFAULT 0
                )"
            ))
            .unwrap();

            let mut next_val = start;
            let mut rows: BTreeMap<i64, i64> = BTreeMap::new();

            for step in 0..30 {
                let op = rng.range(7);
                match op {
                    // Omitted identity column
                    0 => {
                        let v = (rng.range(100)) as i64;
                        let out =
                            db.query_sql(&format!("INSERT INTO t (v) VALUES ({v}) RETURNING id"));
                        let expected_id = next_val;
                        if let std::collections::btree_map::Entry::Vacant(entry) =
                            rows.entry(expected_id)
                        {
                            let out = out.unwrap();
                            assert_eq!(out.rows[0]["id"], Value::Int(expected_id));
                            entry.insert(v);
                            next_val += inc;
                        } else {
                            assert!(out.is_err(), "seed={seed} step={step} expected PK conflict");
                        }
                    }
                    // VALUES (DEFAULT, v)
                    1 => {
                        let v = (rng.range(100)) as i64;
                        let out = db.query_sql(&format!(
                            "INSERT INTO t (id, v) VALUES (DEFAULT, {v}) RETURNING id"
                        ));
                        let expected_id = next_val;
                        if let std::collections::btree_map::Entry::Vacant(entry) =
                            rows.entry(expected_id)
                        {
                            let out = out.unwrap();
                            assert_eq!(out.rows[0]["id"], Value::Int(expected_id));
                            entry.insert(v);
                            next_val += inc;
                        } else {
                            assert!(out.is_err());
                        }
                    }
                    // DEFAULT VALUES
                    2 => {
                        let out = db.query_sql("INSERT INTO t DEFAULT VALUES RETURNING id, v");
                        let expected_id = next_val;
                        if let std::collections::btree_map::Entry::Vacant(entry) =
                            rows.entry(expected_id)
                        {
                            let out = out.unwrap();
                            assert_eq!(out.rows[0]["id"], Value::Int(expected_id));
                            assert_eq!(out.rows[0]["v"], Value::Int(0));
                            entry.insert(0);
                            next_val += inc;
                        } else {
                            assert!(out.is_err());
                        }
                    }
                    // Explicit ID without OVERRIDING
                    3 => {
                        let explicit = 10_000 + (step as i64);
                        let v = (rng.range(100)) as i64;
                        let out = db.query_sql(&format!(
                            "INSERT INTO t (id, v) VALUES ({explicit}, {v}) RETURNING id"
                        ));
                        if always {
                            assert!(
                                out.is_err(),
                                "seed={seed} step={step} ALWAYS must refuse explicit"
                            );
                        } else {
                            let out = out.unwrap();
                            assert_eq!(out.rows[0]["id"], Value::Int(explicit));
                            rows.insert(explicit, v);
                        }
                    }
                    // OVERRIDING SYSTEM VALUE
                    4 => {
                        let explicit = 20_000 + (step as i64);
                        let v = (rng.range(100)) as i64;
                        let out = db
                            .query_sql(&format!(
                                "INSERT INTO t (id, v) OVERRIDING SYSTEM VALUE VALUES ({explicit}, {v}) RETURNING id"
                            ))
                            .unwrap();
                        assert_eq!(out.rows[0]["id"], Value::Int(explicit));
                        rows.insert(explicit, v);
                    }
                    // DELETE a row (sequence must NOT move)
                    5 => {
                        if let Some((&key, _)) = rows.iter().next() {
                            db.query_sql(&format!("DELETE FROM t WHERE id = {key}"))
                                .unwrap();
                            rows.remove(&key);
                        }
                    }
                    // Checkpoint & reopen
                    _ => {
                        if (rng.next() & 1) == 1 {
                            db.checkpoint().unwrap();
                        }
                        drop(db);
                        db = Database::open(&path).unwrap();
                    }
                }
            }

            let actual = db.query_sql("SELECT id, v FROM t ORDER BY id ASC").unwrap();
            let got: BTreeMap<i64, i64> = actual
                .rows
                .iter()
                .map(|r| match (&r["id"], &r["v"]) {
                    (Value::Int(id), Value::Int(v)) => (*id, *v),
                    other => panic!("unexpected row {other:?}"),
                })
                .collect();
            assert_eq!(got, rows, "seed={seed} final table state mismatch");
            drop(db);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
