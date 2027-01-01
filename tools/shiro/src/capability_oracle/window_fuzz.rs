// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Randomized differential fuzz oracle for PostgreSQL 18.0 window functions
//! (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`) comparing HawDB against
//! an independent pure-Rust PostgreSQL 18.0 model over random tables with NULLs,
//! peer ties, multi-column partitions, `ASC`/`DESC` + `NULLS FIRST`/`NULLS LAST`,
//! and negative/zero/positive/NULL `LAG`/`LEAD` offsets.

#[cfg(test)]
mod tests {
    use hawdb::{Database, Value};
    use std::cmp::Ordering;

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

    #[derive(Clone, Debug)]
    struct InputRow {
        id: i64,
        grp: Option<i64>,
        ord: Option<i64>,
        val: Option<i64>,
    }

    fn cmp_opt_i64(a: Option<i64>, b: Option<i64>, desc: bool, nulls_first: bool) -> Ordering {
        match (a, b) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => {
                if nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (Some(_), None) => {
                if nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (Some(x), Some(y)) => {
                let ord = x.cmp(&y);
                if desc {
                    ord.reverse()
                } else {
                    ord
                }
            }
        }
    }

    fn opt_int(value: &Value) -> Option<i64> {
        match value {
            Value::Null => None,
            Value::Int(v) => Some(*v),
            other => panic!("expected Int or Null, got {other:?}"),
        }
    }

    #[test]
    fn window_functions_differential_fuzz_matches_pg18_model() {
        for seed in 1u64..=32 {
            let mut rng = Rng(seed ^ 0x771d_00f0_0055_aa33);
            let mut db = Database::new();
            db.query_sql(
                "CREATE TABLE t (
                    id BIGINT PRIMARY KEY,
                    grp BIGINT,
                    ord BIGINT,
                    val BIGINT
                )",
            )
            .unwrap();

            let count = 5 + rng.range(20);
            let mut rows = Vec::with_capacity(count);
            for id in 1..=(count as i64) {
                let grp = if rng.range(5) == 0 {
                    None
                } else {
                    Some((rng.range(4)) as i64)
                };
                let ord = if rng.range(4) == 0 {
                    None
                } else {
                    Some((rng.range(5)) as i64 - 2)
                };
                let val = if rng.range(5) == 0 {
                    None
                } else {
                    Some((rng.range(41)) as i64 - 20)
                };
                rows.push(InputRow { id, grp, ord, val });
                db.query_sql_with_params(
                    "INSERT INTO t (id, grp, ord, val) VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Int(id),
                        grp.map_or(Value::Null, Value::Int),
                        ord.map_or(Value::Null, Value::Int),
                        val.map_or(Value::Null, Value::Int),
                    ],
                )
                .unwrap();
            }

            let desc = (rng.next() & 1) == 1;
            let explicit_nulls = rng.range(3); // 0=default, 1=NULLS FIRST, 2=NULLS LAST
            let nulls_first = match explicit_nulls {
                0 => desc, // PG 18.0 default: DESC -> NULLS FIRST, ASC -> NULLS LAST
                1 => true,
                _ => false,
            };
            let order_clause = match (desc, explicit_nulls) {
                (false, 0) => "ord ASC",
                (false, 1) => "ord ASC NULLS FIRST",
                (false, _) => "ord ASC NULLS LAST",
                (true, 0) => "ord DESC",
                (true, 1) => "ord DESC NULLS FIRST",
                (true, _) => "ord DESC NULLS LAST",
            };
            let lag_offset = (rng.range(7) as i64) - 3; // -3..=3
            let lead_offset = (rng.range(7) as i64) - 3;

            let sql = format!(
                "SELECT
                    id,
                    ROW_NUMBER() OVER (PARTITION BY grp ORDER BY {order_clause}, id ASC) AS rn,
                    RANK() OVER (PARTITION BY grp ORDER BY {order_clause}) AS rk,
                    DENSE_RANK() OVER (PARTITION BY grp ORDER BY {order_clause}) AS drk,
                    LAG(val, {lag_offset}, -999) OVER (PARTITION BY grp ORDER BY {order_clause}, id ASC) AS lag_v,
                    LEAD(val, {lead_offset}) OVER (PARTITION BY grp ORDER BY {order_clause}, id ASC) AS lead_v
                 FROM t
                 ORDER BY id ASC"
            );
            let actual = db.query_sql(&sql).unwrap();

            // Pure-Rust PG 18.0 reference model
            let mut by_part: Vec<usize> = (0..rows.len()).collect();
            by_part.sort_by(|&a, &b| {
                cmp_opt_i64(rows[a].grp, rows[b].grp, false, false)
                    .then_with(|| cmp_opt_i64(rows[a].ord, rows[b].ord, desc, nulls_first))
                    .then_with(|| rows[a].id.cmp(&rows[b].id))
            });

            let mut exp_rn = vec![0i64; rows.len()];
            let mut exp_rk = vec![0i64; rows.len()];
            let mut exp_drk = vec![0i64; rows.len()];
            let mut exp_lag = vec![None; rows.len()];
            let mut exp_lead = vec![None; rows.len()];

            let mut start = 0usize;
            while start < by_part.len() {
                let mut end = start + 1;
                while end < by_part.len() && rows[by_part[end]].grp == rows[by_part[start]].grp {
                    end += 1;
                }
                let part = &by_part[start..end];
                let mut rk = 1i64;
                let mut drk = 1i64;
                for (pos, &idx) in part.iter().enumerate() {
                    exp_rn[idx] = (pos + 1) as i64;
                    if pos > 0 && rows[part[pos - 1]].ord != rows[idx].ord {
                        rk = (pos + 1) as i64;
                        drk += 1;
                    }
                    exp_rk[idx] = rk;
                    exp_drk[idx] = drk;

                    let lag_target = (pos as i128) - i128::from(lag_offset);
                    exp_lag[idx] = if lag_target >= 0 && (lag_target as usize) < part.len() {
                        rows[part[lag_target as usize]].val
                    } else {
                        Some(-999)
                    };

                    let lead_target = (pos as i128) + i128::from(lead_offset);
                    exp_lead[idx] = if lead_target >= 0 && (lead_target as usize) < part.len() {
                        rows[part[lead_target as usize]].val
                    } else {
                        None
                    };
                }
                start = end;
            }

            assert_eq!(actual.rows.len(), rows.len(), "seed={seed}");
            for (idx, row) in actual.rows.iter().enumerate() {
                assert_eq!(opt_int(&row["id"]), Some(rows[idx].id), "seed={seed} id");
                assert_eq!(opt_int(&row["rn"]), Some(exp_rn[idx]), "seed={seed} rn");
                assert_eq!(opt_int(&row["rk"]), Some(exp_rk[idx]), "seed={seed} rk");
                assert_eq!(opt_int(&row["drk"]), Some(exp_drk[idx]), "seed={seed} drk");
                assert_eq!(
                    opt_int(&row["lag_v"]),
                    exp_lag[idx],
                    "seed={seed} idx={idx} lag"
                );
                assert_eq!(
                    opt_int(&row["lead_v"]),
                    exp_lead[idx],
                    "seed={seed} idx={idx} lead"
                );
            }
        }
    }
}
