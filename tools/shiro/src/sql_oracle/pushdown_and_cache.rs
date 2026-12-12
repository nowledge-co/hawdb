// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Differential fuzzing for HawDB's bound SQL plan cache, WHERE predicate pushdown,
//! compiled constant `IN` hash sets (`InConstSet`), and schema-evolution cache invalidation.

use super::extended::{query, Definition, Relation};
use super::*;
#[cfg(test)]
use hawdb::api::{Database, DatabaseConfig};

pub(super) const ORACLE_NAMES: &[&str] = &[
    "large_in_const_set",
    "large_not_in_const_set",
    "large_text_in_const_set",
    "join_large_in_const_set",
    "left_join_pushdown_safety",
    "three_way_left_join_pushdown",
];

pub(super) fn definitions(case: &SqlFuzzCase) -> Vec<Definition> {
    let base = (case.seed % 7) as i64;
    let inject_null = case.seed & 1 == 1;
    let int_in_params: Vec<Value> = (0..10)
        .map(|i| {
            if inject_null && i == ((case.seed / 2) % 10) as usize {
                Value::Null
            } else {
                Value::Int(base + (i as i64 % 6))
            }
        })
        .collect();
    let text_pool = [
        "alpha", "beta", "gamma", "delta", "alpha", "epsilon", "zeta", "eta", "theta", "iota",
    ];
    let text_in_params: Vec<Value> = (0..10)
        .map(|i| {
            if inject_null && i == ((case.seed / 3) % 10) as usize {
                Value::Null
            } else {
                Value::String(text_pool[(i + (case.seed as usize % 3)) % text_pool.len()].into())
            }
        })
        .collect();
    let bucket_cut = Value::Int((case.seed % 4) as i64);
    let priority_cut = Value::Int(((case.seed % 3) * 10) as i64);

    vec![
        // 1. >8-element BIGINT IN triggers StreamingPredicate::InConstSet::BigInt;
        //    compare against split 5+5 linear InList disjunction.
        Definition {
            name: "sql_large_in_const_set",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r \
                     WHERE r.score IN ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                    int_in_params.clone(),
                ),
                query(
                    "SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r \
                     WHERE r.score IN ($1, $2, $3, $4, $5) \
                        OR r.score IN ($6, $7, $8, $9, $10)",
                    int_in_params.clone(),
                ),
            ],
        },
        // 2. >8-element BIGINT NOT IN (with NULLs on odd seeds) vs conjunctive linear NOT IN.
        Definition {
            name: "sql_large_not_in_const_set",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r \
                     WHERE r.score NOT IN ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                    int_in_params.clone(),
                ),
                query(
                    "SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r \
                     WHERE r.score NOT IN ($1, $2, $3, $4, $5) \
                       AND r.score NOT IN ($6, $7, $8, $9, $10)",
                    int_in_params.clone(),
                ),
            ],
        },
        // 3. >8-element TEXT IN and NOT IN (StreamingPredicate::InConstSet::Text).
        Definition {
            name: "sql_large_text_in_const_set",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id, r.tag AS tag FROM sql_fuzz_rows AS r \
                     WHERE r.tag IN ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                    text_in_params.clone(),
                ),
                query(
                    "SELECT r.id AS id, r.tag AS tag FROM sql_fuzz_rows AS r \
                     WHERE r.tag IN ($1, $2, $3, $4, $5) \
                        OR r.tag IN ($6, $7, $8, $9, $10)",
                    text_in_params,
                ),
            ],
        },
        // 4. >8-element IN inside a multi-relation join (bind_multi + InConstSet).
        Definition {
            name: "sql_join_large_in_const_set",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id, g.priority AS priority \
                     FROM sql_fuzz_rows AS r \
                     INNER JOIN sql_fuzz_groups AS g ON g.id = r.group_id \
                     WHERE r.score IN ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                    int_in_params.clone(),
                ),
                query(
                    "SELECT r.id AS id, g.priority AS priority \
                     FROM sql_fuzz_rows AS r \
                     INNER JOIN sql_fuzz_groups AS g ON g.id = r.group_id \
                     WHERE r.score IN ($1, $2, $3, $4, $5) \
                        OR r.score IN ($6, $7, $8, $9, $10)",
                    int_in_params,
                ),
            ],
        },
        // 5. LEFT JOIN WHERE pushdown safety: single-table right-side NULL-preserving
        //    predicate must not be pushed below LEFT JOIN.
        Definition {
            name: "sql_left_join_pushdown_safety",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id, g.priority AS priority \
                     FROM sql_fuzz_rows AS r \
                     LEFT JOIN sql_fuzz_groups AS g ON g.id = r.group_id \
                     WHERE r.bucket >= $1 AND (g.priority IS NULL OR g.priority >= $2)",
                    vec![bucket_cut.clone(), priority_cut.clone()],
                ),
                query(
                    "WITH joined(id, bucket, priority) AS (\
                         SELECT r.id, r.bucket, g.priority \
                         FROM sql_fuzz_rows AS r \
                         LEFT JOIN sql_fuzz_groups AS g ON g.id = r.group_id\
                     ) \
                     SELECT id, priority FROM joined \
                     WHERE bucket >= $1 AND (priority IS NULL OR priority >= $2)",
                    vec![bucket_cut.clone(), priority_cut.clone()],
                ),
            ],
        },
        // 6. Nested 3-way LEFT JOIN pushdown safety across left, middle, and right leaves.
        Definition {
            name: "sql_three_way_left_join_pushdown",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id, g.priority AS priority, x.rank AS rank \
                     FROM sql_fuzz_rows AS r \
                     LEFT JOIN sql_fuzz_groups AS g ON g.id = r.group_id \
                     LEFT JOIN sql_fuzz_regions AS x ON x.id = g.region_id \
                     WHERE r.bucket >= $1 \
                       AND (g.priority IS NULL OR g.priority >= $2) \
                       AND (x.rank IS NULL OR x.rank >= $2)",
                    vec![bucket_cut.clone(), priority_cut.clone()],
                ),
                query(
                    "WITH joined(id, bucket, priority, rank) AS (\
                         SELECT r.id, r.bucket, g.priority, x.rank \
                         FROM sql_fuzz_rows AS r \
                         LEFT JOIN sql_fuzz_groups AS g ON g.id = r.group_id \
                         LEFT JOIN sql_fuzz_regions AS x ON x.id = g.region_id\
                     ) \
                     SELECT id, priority, rank FROM joined \
                     WHERE bucket >= $1 \
                       AND (priority IS NULL OR priority >= $2) \
                       AND (rank IS NULL OR rank >= $2)",
                    vec![bucket_cut, priority_cut],
                ),
            ],
        },
    ]
}

#[cfg(test)]
fn decimal_val(text: &str) -> Value {
    Value::Decimal(text.parse().expect("valid decimal literal"))
}

#[cfg(test)]
fn compare_cached_vs_uncached(
    phase: &str,
    cached: &mut Database,
    uncached: &mut Database,
    sql: &str,
    params: &[Value],
    ordered: bool,
) -> std::result::Result<(), String> {
    let left = cached.query_sql_with_params(sql, params);
    let right = uncached.query_sql_with_params(sql, params);
    match (left, right) {
        (Ok(left_out), Ok(right_out)) => {
            let left_rows = left_out.rows.into_rows();
            let right_rows = right_out.rows.into_rows();
            compare_rows(
                &left_rows,
                &right_rows,
                if ordered {
                    ResultSemantics::Ordered
                } else {
                    ResultSemantics::Bag
                },
            )
            .map_err(|detail| {
                format!(
                    "{phase}: cached vs uncached mismatch for `{sql}` params={params:?}: {detail}"
                )
            })
        }
        (Err(left_err), Err(right_err)) => {
            let left_class = error_class(&left_err);
            let right_class = error_class(&right_err);
            if left_class != right_class {
                Err(format!(
                    "{phase}: error class mismatch for `{sql}` params={params:?}: cached={left_class} ({left_err}) vs uncached={right_class} ({right_err})"
                ))
            } else {
                Ok(())
            }
        }
        (Ok(left_out), Err(right_err)) => Err(format!(
            "{phase}: cached succeeded ({} rows) while uncached failed ({right_err}) for `{sql}` params={params:?}",
            left_out.rows.len()
        )),
        (Err(left_err), Ok(right_out)) => Err(format!(
            "{phase}: cached failed ({left_err}) while uncached succeeded ({} rows) for `{sql}` params={params:?}",
            right_out.rows.len()
        )),
    }
}

/// Differential SQL plan-cache fuzzing: executes identical DDL/DML/query sequences
/// with changing parameter types, schema evolution, materialized views, indexes,
/// and transaction rollbacks on both a plan-cached database and an uncached database.
#[cfg(test)]
pub(crate) fn run_plan_cache_differential_case(seed: u64) -> std::result::Result<(), String> {
    let mut cached = Database::new_with_config(DatabaseConfig {
        max_plan_cache_entries: Some(64),
        ..DatabaseConfig::default()
    });
    let mut uncached = Database::new_with_config(DatabaseConfig {
        max_plan_cache_entries: Some(0),
        ..DatabaseConfig::default()
    });

    let ddl = [
        "CREATE TABLE items (id BIGINT PRIMARY KEY, bucket BIGINT NOT NULL, score BIGINT, amount DECIMAL(18, 2), tag TEXT)",
        "CREATE TABLE tags (name TEXT PRIMARY KEY, weight BIGINT)",
    ];
    for sql in ddl {
        compare_cached_vs_uncached("ddl", &mut cached, &mut uncached, sql, &[], false)?;
    }

    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x517c_c1b7_2722_0a95;
    let mut next = || {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };

    let tag_names = ["alpha", "beta", "alpha_1", "Alpha", "你好", ""];
    for (idx, name) in tag_names.iter().enumerate() {
        compare_cached_vs_uncached(
            "insert_tag",
            &mut cached,
            &mut uncached,
            "INSERT INTO tags VALUES ($1, $2)",
            &[
                Value::String((*name).into()),
                if idx == 0 {
                    Value::Null
                } else {
                    Value::Int((idx as i64) * 10)
                },
            ],
            false,
        )?;
    }

    let row_count = 16 + (next() % 16) as i64;
    for id in 0..row_count {
        let bucket = (next() % 4) as i64;
        let score = if next().is_multiple_of(4) {
            Value::Null
        } else {
            Value::Int((next() % 12) as i64 - 3)
        };
        let amount = if next().is_multiple_of(5) {
            Value::Null
        } else {
            let cents = (next() % 500) as i64 - 200;
            let sign = if cents < 0 { "-" } else { "" };
            let mag = cents.unsigned_abs();
            decimal_val(&format!("{sign}{}.{:02}", mag / 100, mag % 100))
        };
        let tag = if next().is_multiple_of(4) {
            Value::Null
        } else {
            Value::String(tag_names[(next() as usize) % tag_names.len()].into())
        };
        compare_cached_vs_uncached(
            "insert_item",
            &mut cached,
            &mut uncached,
            "INSERT INTO items VALUES ($1, $2, $3, $4, $5)",
            &[Value::Int(id), Value::Int(bucket), score, amount, tag],
            false,
        )?;
    }

    let select_all = "SELECT * FROM items ORDER BY id";
    let param_filter = "SELECT id, score, amount FROM items WHERE score >= $1 ORDER BY id";
    let decimal_filter = "SELECT id, amount FROM items WHERE amount >= $1 ORDER BY id";
    let decimal_arith = "SELECT id, amount + $1 AS adjusted FROM items ORDER BY id";
    let like_query = "SELECT id, tag FROM items WHERE tag LIKE $1 ORDER BY id";
    let ilike_query = "SELECT id, tag FROM items WHERE tag ILIKE $1 ORDER BY id";
    let in_query =
        "SELECT id FROM items WHERE score IN ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ORDER BY id";
    let not_in_query = "SELECT id FROM items WHERE score NOT IN ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ORDER BY id";
    let union_param = "SELECT id, score FROM items WHERE score >= $1 UNION ALL SELECT id, score FROM items WHERE score < $1 ORDER BY id";
    let grouped_mv =
        "SELECT bucket, COUNT(*) AS cnt, SUM(score) AS total FROM items GROUP BY bucket";

    // Phase 1: Warm cache and vary parameter types/scales on identical SQL strings.
    let run_query_suite = |tag: &str,
                           cached: &mut Database,
                           uncached: &mut Database|
     -> std::result::Result<(), String> {
        compare_cached_vs_uncached(
            &format!("{tag}:select_all"),
            cached,
            uncached,
            select_all,
            &[],
            true,
        )?;
        for p in [
            Value::Int(0),
            Value::Null,
            Value::Float(2.5),
            Value::Int(-10),
            Value::String("not-a-number".into()),
            Value::Bool(true),
            Value::Int(3),
        ] {
            compare_cached_vs_uncached(
                &format!("{tag}:param_filter"),
                cached,
                uncached,
                param_filter,
                std::slice::from_ref(&p),
                true,
            )?;
        }
        for p in [
            decimal_val("0.0"),
            decimal_val("0.0000"),
            decimal_val("-1.25"),
            Value::Int(1),
            Value::Null,
            Value::Float(0.5),
        ] {
            compare_cached_vs_uncached(
                &format!("{tag}:decimal_filter"),
                cached,
                uncached,
                decimal_filter,
                std::slice::from_ref(&p),
                true,
            )?;
            compare_cached_vs_uncached(
                &format!("{tag}:decimal_arith"),
                cached,
                uncached,
                decimal_arith,
                std::slice::from_ref(&p),
                true,
            )?;
        }
        for pat in [
            Value::String("alpha%".into()),
            Value::String("alpha\\_1".into()),
            Value::String("%好%".into()),
            Value::String("".into()),
            Value::Null,
            Value::Int(42),
        ] {
            compare_cached_vs_uncached(
                &format!("{tag}:like"),
                cached,
                uncached,
                like_query,
                std::slice::from_ref(&pat),
                true,
            )?;
            compare_cached_vs_uncached(
                &format!("{tag}:ilike"),
                cached,
                uncached,
                ilike_query,
                std::slice::from_ref(&pat),
                true,
            )?;
        }
        let in_no_null: Vec<Value> = (0..10).map(|i| Value::Int(i - 2)).collect();
        let mut in_with_null = in_no_null.clone();
        in_with_null[4] = Value::Null;
        let mut in_bad_type = in_no_null.clone();
        in_bad_type[7] = Value::String("bad".into());
        for params in [&in_no_null, &in_with_null, &in_bad_type] {
            compare_cached_vs_uncached(
                &format!("{tag}:in"),
                cached,
                uncached,
                in_query,
                params,
                true,
            )?;
            compare_cached_vs_uncached(
                &format!("{tag}:not_in"),
                cached,
                uncached,
                not_in_query,
                params,
                true,
            )?;
        }
        for p in [Value::Int(2), Value::Null, Value::Int(100)] {
            compare_cached_vs_uncached(
                &format!("{tag}:union_param"),
                cached,
                uncached,
                union_param,
                std::slice::from_ref(&p),
                true,
            )?;
        }
        compare_cached_vs_uncached(
            &format!("{tag}:grouped_mv"),
            cached,
            uncached,
            grouped_mv,
            &[],
            false,
        )?;
        Ok(())
    };

    run_query_suite("initial", &mut cached, &mut uncached)?;

    // Phase 2: Create secondary and covering indexes; re-run exact same SQL strings.
    for ddl in [
        "CREATE INDEX items_score_idx ON items (score)",
        "CREATE INDEX items_bucket_cover_idx ON items (bucket, score) INCLUDE (id, amount)",
    ] {
        compare_cached_vs_uncached("create_index", &mut cached, &mut uncached, ddl, &[], false)?;
    }
    run_query_suite("post_index", &mut cached, &mut uncached)?;

    // Phase 3: Create and then drop a materialized view; verify cached SELECTs pick up & drop MV rewrite.
    compare_cached_vs_uncached(
        "create_mv",
        &mut cached,
        &mut uncached,
        "CREATE MATERIALIZED VIEW mv_bucket_stats AS \
         SELECT bucket, COUNT(*) AS cnt, SUM(score) AS total FROM items GROUP BY bucket",
        &[],
        false,
    )?;
    run_query_suite("post_mv", &mut cached, &mut uncached)?;

    compare_cached_vs_uncached(
        "drop_mv",
        &mut cached,
        &mut uncached,
        "DROP MATERIALIZED VIEW mv_bucket_stats",
        &[],
        false,
    )?;
    run_query_suite("post_drop_mv", &mut cached, &mut uncached)?;

    // Phase 4: Uncommitted DDL inside a rolled-back transaction must not poison cached plans.
    {
        let mut tx_c = cached.begin_transaction().map_err(|e| e.to_string())?;
        let mut tx_u = uncached.begin_transaction().map_err(|e| e.to_string())?;
        let alter = "ALTER TABLE items ADD COLUMN temp_col TEXT DEFAULT 'temp'";
        let _ = tx_c.query_sql(alter).map_err(|e| e.to_string())?;
        let _ = tx_u.query_sql(alter).map_err(|e| e.to_string())?;
        let rc = tx_c
            .query_sql(select_all)
            .map_err(|e| e.to_string())?
            .rows
            .into_rows();
        let ru = tx_u
            .query_sql(select_all)
            .map_err(|e| e.to_string())?
            .rows
            .into_rows();
        compare_rows(&rc, &ru, ResultSemantics::Ordered)?;
        tx_c.rollback();
        tx_u.rollback();
    }
    run_query_suite("post_rollback_ddl", &mut cached, &mut uncached)?;

    // Phase 5: Committed ALTER TABLE ADD COLUMN with a different column type/name.
    compare_cached_vs_uncached(
        "alter_add_col",
        &mut cached,
        &mut uncached,
        "ALTER TABLE items ADD COLUMN extra_num BIGINT DEFAULT 99",
        &[],
        false,
    )?;
    run_query_suite("post_alter", &mut cached, &mut uncached)
}

/// Fuzzes `UNION ALL` / `UNION` / `INTERSECT` / `EXCEPT`, `IN (UNION ALL)`,
/// `LIKE`, `OCTET_LENGTH`, derived-table `ORDER BY`, and `JOIN` over large
/// overflow `TEXT`/`BYTEA` payloads (>8 KiB) and `TIMESTAMPTZ` across
/// `Memory`, file-backed `Shadow`, and file-backed `DemandPaged` storage with
/// WAL-tail and checkpoint reopens.
#[cfg(test)]
pub(crate) fn run_overflow_and_durable_union_all_case(
    seed: u64,
) -> std::result::Result<(), String> {
    use hawdb::RelationalIndexMode;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    static NONCE: AtomicU64 = AtomicU64::new(0);

    let big = |tag: usize| -> String {
        // > 8 KiB payload to exceed inline row-page storage and exercise overflow hydration.
        let prefix = "x".repeat(4200);
        let suffix = "y".repeat(4200);
        format!("{prefix}-needle-{tag}-{suffix}")
    };
    let payloads: Vec<Option<String>> = vec![
        Some(big(0)),
        Some(big(1)),
        Some(big(0)), // intentional duplicate overflow payload
        None,
        Some(big(2)),
        Some(big(1)),
        None,
        Some(big(3)),
    ];

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "shiro-overflow-union-{}-{nonce}-{}",
        std::process::id(),
        NONCE.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).map_err(|e| e.to_string())?;
    let _cleanup = scopeguard_dir(dir.clone());

    let disk_config = DatabaseConfig {
        storage_residency_mode: if seed & 2 == 0 {
            hawdb::StorageResidencyMode::OutOfCore
        } else {
            hawdb::StorageResidencyMode::Materialized
        },
        relational_index_mode: if seed & 1 == 0 {
            RelationalIndexMode::DemandPaged
        } else {
            RelationalIndexMode::Shadow
        },
        automatic_checkpoint_max_age: Duration::from_secs(3600),
        ..DatabaseConfig::default()
    };

    let mut mem_db = Database::new();
    let mut disk_db = Database::open_with_config(&dir, disk_config.clone())
        .map_err(|e| format!("open disk db: {e}"))?;

    let setup_ddls = [
        "CREATE TABLE docs (id BIGINT PRIMARY KEY, side BIGINT NOT NULL, payload TEXT, raw_bytes BYTEA, ts TIMESTAMPTZ(6))",
        "CREATE INDEX docs_side_idx ON docs (side)",
    ];
    for ddl in setup_ddls {
        mem_db.query_sql(ddl).map_err(|e| format!("mem ddl: {e}"))?;
        disk_db
            .query_sql(ddl)
            .map_err(|e| format!("disk ddl: {e}"))?;
    }

    let ts_literals = [
        "2026-01-01T00:00:00+02:00",
        "2025-12-31T22:00:00Z", // same UTC instant as index 0!
        "2026-01-01T00:00:01Z",
        "2026-01-01T01:00:00+01:00",
    ];
    for (idx, payload) in payloads.iter().enumerate() {
        let side = (idx % 2) as i64;
        let raw_bytes = payload
            .as_ref()
            .map(|p| Value::Binary(p.as_bytes().to_vec()))
            .unwrap_or(Value::Null);
        let ts_sql = if idx % 3 == 0 {
            "INSERT INTO docs VALUES ($1, $2, $3, $4, NULL)".to_string()
        } else {
            format!(
                "INSERT INTO docs VALUES ($1, $2, $3, $4, CAST('{}' AS TIMESTAMPTZ(6)))",
                ts_literals[(idx + (seed as usize)) % ts_literals.len()]
            )
        };
        let params = [
            Value::Int(idx as i64),
            Value::Int(side),
            payload
                .as_ref()
                .map_or(Value::Null, |p| Value::String(p.clone())),
            raw_bytes,
        ];
        mem_db
            .query_sql_with_params(&ts_sql, &params)
            .map_err(|e| format!("mem insert {idx}: {e}"))?;
        disk_db
            .query_sql_with_params(&ts_sql, &params)
            .map_err(|e| format!("disk insert {idx}: {e}"))?;
    }

    let queries: &[(&str, &str, bool)] = &[
        (
            "overflow_union_all",
            "SELECT id, payload FROM docs WHERE side = 0 \
             UNION ALL \
             SELECT id, payload FROM docs WHERE side = 1",
            false,
        ),
        (
            "overflow_union_dedup",
            "SELECT payload FROM docs WHERE side = 0 \
             UNION \
             SELECT payload FROM docs WHERE side = 1",
            false,
        ),
        (
            "overflow_intersect",
            "SELECT payload FROM docs WHERE side = 0 \
             INTERSECT \
             SELECT payload FROM docs WHERE side = 1",
            false,
        ),
        (
            "overflow_except_all",
            "SELECT payload FROM docs WHERE side = 0 \
             EXCEPT ALL \
             SELECT payload FROM docs WHERE side = 1",
            false,
        ),
        (
            "overflow_bytea_union",
            "SELECT raw_bytes FROM docs WHERE side = 0 \
             UNION \
             SELECT raw_bytes FROM docs WHERE side = 1",
            false,
        ),
        (
            "overflow_in_union_all",
            "SELECT id FROM docs \
             WHERE payload IN (\
                 SELECT payload FROM docs WHERE side = 0 \
                 UNION ALL \
                 SELECT payload FROM docs WHERE side = 1\
             ) ORDER BY id",
            true,
        ),
        (
            "overflow_like",
            "SELECT id FROM docs WHERE payload LIKE '%needle-1%' ORDER BY id",
            true,
        ),
        (
            "overflow_derived_order_by",
            "SELECT u.id AS id, OCTET_LENGTH(u.payload) AS len \
             FROM (SELECT id, payload FROM docs WHERE side = 0 \
                   UNION ALL \
                   SELECT id, payload FROM docs WHERE side = 1) AS u \
             ORDER BY u.payload ASC NULLS FIRST, u.id ASC LIMIT 5",
            true,
        ),
        (
            "overflow_join_union_all",
            "SELECT d1.id AS a, d2.id AS b \
             FROM docs AS d1 \
             INNER JOIN (\
                 SELECT id, payload FROM docs WHERE side = 1 \
                 UNION ALL \
                 SELECT id, payload FROM docs WHERE side = 0\
             ) AS d2 ON d1.payload = d2.payload",
            false,
        ),
        (
            "timestamptz_union_same_instant",
            "SELECT ts FROM docs WHERE side = 0 \
             UNION \
             SELECT ts FROM docs WHERE side = 1",
            false,
        ),
        (
            "timestamptz_union_distinct_equiv",
            "SELECT DISTINCT u.ts AS ts \
             FROM (SELECT ts FROM docs WHERE side = 0 \
                   UNION ALL \
                   SELECT ts FROM docs WHERE side = 1) AS u",
            false,
        ),
        (
            "timestamptz_large_in_const_set",
            "SELECT id FROM docs WHERE ts IN (\
                 CAST('2026-01-01T00:00:00+02:00' AS TIMESTAMPTZ(6)), \
                 CAST('2026-01-01T00:00:01Z' AS TIMESTAMPTZ(6)), \
                 CAST('2026-01-01T00:00:02Z' AS TIMESTAMPTZ(6)), \
                 CAST('2026-01-01T00:00:03Z' AS TIMESTAMPTZ(6)), \
                 CAST('2026-01-01T00:00:04Z' AS TIMESTAMPTZ(6)), \
                 CAST('2026-01-01T00:00:05Z' AS TIMESTAMPTZ(6)), \
                 CAST('2026-01-01T00:00:06Z' AS TIMESTAMPTZ(6)), \
                 CAST('2026-01-01T00:00:07Z' AS TIMESTAMPTZ(6)), \
                 CAST('2026-01-01T00:00:08Z' AS TIMESTAMPTZ(6)), \
                 CAST('2026-01-01T00:00:09Z' AS TIMESTAMPTZ(6))\
             ) ORDER BY id",
            true,
        ),
    ];

    let verify_all =
        |stage: &str, mem: &mut Database, disk: &mut Database| -> std::result::Result<(), String> {
            for &(name, sql, ordered) in queries {
                let m = mem
                    .query_sql(sql)
                    .map_err(|e| format!("{stage}:{name} mem failed: {e}"))?
                    .rows
                    .into_rows();
                let d = disk
                    .query_sql(sql)
                    .map_err(|e| format!("{stage}:{name} disk failed: {e}"))?
                    .rows
                    .into_rows();
                compare_rows(
                    &m,
                    &d,
                    if ordered {
                        ResultSemantics::Ordered
                    } else {
                        ResultSemantics::Bag
                    },
                )
                .map_err(|detail| format!("{stage}:{name}: mem vs disk mismatch: {detail}"))?;
            }
            // Also verify UNION == SELECT DISTINCT over UNION ALL for TIMESTAMPTZ same-instant.
            let u_rows = disk
                .query_sql(queries[9].1)
                .map_err(|e| format!("{stage}:tz_union: {e}"))?
                .rows
                .into_rows();
            let d_rows = disk
                .query_sql(queries[10].1)
                .map_err(|e| format!("{stage}:tz_distinct: {e}"))?
                .rows
                .into_rows();
            compare_rows(&u_rows, &d_rows, ResultSemantics::Bag)
                .map_err(|detail| format!("{stage}:tz UNION vs DISTINCT mismatch: {detail}"))?;
            Ok(())
        };

    // 1. Live WAL before reopen.
    verify_all("live_wal", &mut mem_db, &mut disk_db)?;

    // 2. Reopen from WAL tail.
    drop(disk_db);
    disk_db = Database::open_with_config(&dir, disk_config.clone())
        .map_err(|e| format!("wal reopen: {e}"))?;
    verify_all("wal_reopen", &mut mem_db, &mut disk_db)?;

    // 3. Checkpoint and reopen (overflow values now served from disk row/overflow pages!).
    disk_db
        .checkpoint()
        .map_err(|e| format!("checkpoint: {e}"))?;
    drop(disk_db);
    disk_db = Database::open_with_config(&dir, disk_config)
        .map_err(|e| format!("checkpoint reopen: {e}"))?;
    verify_all("checkpoint_reopen", &mut mem_db, &mut disk_db)
}

#[cfg(test)]
struct DirGuard(std::path::PathBuf);
#[cfg(test)]
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
#[cfg(test)]
fn scopeguard_dir(path: std::path::PathBuf) -> DirGuard {
    DirGuard(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overflow_and_timestamptz_union_all_survive_demand_paged_checkpoint_reopen() {
        for seed in [0, 1, 7, 42] {
            run_overflow_and_durable_union_all_case(seed).unwrap_or_else(|err| {
                panic!("overflow/durable UNION ALL failed for seed {seed}: {err}")
            });
        }
    }

    #[test]
    fn sql_plan_cache_differential_survives_rebind_indexes_mv_and_ddl_rollback() {
        for seed in [1, 7, 42, 137, 2026] {
            run_plan_cache_differential_case(seed).unwrap_or_else(|err| {
                panic!("plan cache differential failed for seed {seed}: {err}")
            });
        }
    }

    #[test]
    fn pushdown_and_large_in_oracles_cover_generated_cases() {
        for index in 0..12 {
            let case =
                generator::generate_sql_case(701 + index as u64, index, index.is_multiple_of(2));
            let report = extended::evaluate(&case);
            assert_eq!(report["success"], true, "{report:#}");
            let cases = report["cases"].as_array().unwrap();
            for name in ORACLE_NAMES {
                let full_name = format!("sql_{name}");
                assert!(
                    cases
                        .iter()
                        .any(|entry| entry["oracle"] == full_name && entry["success"] == true),
                    "missing or failed oracle {full_name}"
                );
            }
        }
    }
}
