// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL 18.0 window function integration tests (`ROW_NUMBER`, `RANK`,
//! `DENSE_RANK`, `LAG`, `LEAD` with `OVER ([PARTITION BY ...] [ORDER BY ...])`).

use super::*;

#[test]
fn window_ranking_functions_match_pg18_partitions_ties_and_null_order() {
    let mut db = Database::new();
    db.query_sql(
        "CREATE TABLE scores (
            id BIGINT PRIMARY KEY,
            grp TEXT,
            pts BIGINT
        )",
    )
    .unwrap();
    db.query_sql(
        "INSERT INTO scores (id, grp, pts) VALUES
            (1, 'a', 100),
            (2, 'a', 100),
            (3, 'a', 80),
            (4, 'a', NULL),
            (5, 'b', 50),
            (6, 'b', 50),
            (7, NULL, 10),
            (8, NULL, 20),
            (9, NULL, NULL)",
    )
    .unwrap();

    // Default DESC => NULLS FIRST in PostgreSQL 18.0; NULL partition groups NULLs together.
    let out = db
        .query_sql(
            "SELECT
                id,
                grp,
                pts,
                ROW_NUMBER() OVER (PARTITION BY grp ORDER BY pts DESC NULLS LAST, id ASC) AS rn,
                RANK() OVER (PARTITION BY grp ORDER BY pts DESC NULLS LAST) AS rk,
                DENSE_RANK() OVER (PARTITION BY grp ORDER BY pts DESC NULLS LAST) AS drk
             FROM scores
             ORDER BY grp ASC NULLS LAST, rn ASC",
        )
        .unwrap();
    type RankRow = (i64, Option<String>, Option<i64>, i64, i64, i64);
    let got: Vec<RankRow> = out
        .rows
        .iter()
        .map(|row| {
            let id = match &row["id"] {
                Value::Int(v) => *v,
                other => panic!("{other:?}"),
            };
            let grp = match &row["grp"] {
                Value::String(s) => Some(s.clone()),
                Value::Null => None,
                other => panic!("{other:?}"),
            };
            let pts = match &row["pts"] {
                Value::Int(v) => Some(*v),
                Value::Null => None,
                other => panic!("{other:?}"),
            };
            let rn = match &row["rn"] {
                Value::Int(v) => *v,
                other => panic!("{other:?}"),
            };
            let rk = match &row["rk"] {
                Value::Int(v) => *v,
                other => panic!("{other:?}"),
            };
            let drk = match &row["drk"] {
                Value::Int(v) => *v,
                other => panic!("{other:?}"),
            };
            (id, grp, pts, rn, rk, drk)
        })
        .collect();
    assert_eq!(
        got,
        vec![
            (1, Some("a".into()), Some(100), 1, 1, 1),
            (2, Some("a".into()), Some(100), 2, 1, 1),
            (3, Some("a".into()), Some(80), 3, 3, 2),
            (4, Some("a".into()), None, 4, 4, 3),
            (5, Some("b".into()), Some(50), 1, 1, 1),
            (6, Some("b".into()), Some(50), 2, 1, 1),
            (8, None, Some(20), 1, 1, 1),
            (7, None, Some(10), 2, 2, 2),
            (9, None, None, 3, 3, 3),
        ]
    );

    // Empty ORDER BY: all rows in partition are peers (RANK and DENSE_RANK are 1).
    let no_order = db
        .query_sql(
            "SELECT id, RANK() OVER (PARTITION BY grp), DENSE_RANK() OVER (PARTITION BY grp) \
             FROM scores ORDER BY id ASC",
        )
        .unwrap();
    assert_eq!(
        no_order.rows.schema().columns(),
        ["id", "rank", "dense_rank"].map(String::from)
    );
    for row in &no_order.rows {
        assert_eq!(row["rank"], Value::Int(1));
        assert_eq!(row["dense_rank"], Value::Int(1));
    }

    // Multiple NULL peers tie with each other in RANK/DENSE_RANK
    db.query_sql("INSERT INTO scores (id, grp, pts) VALUES (10, 'a', NULL)")
        .unwrap();
    let null_ties = db
        .query_sql(
            "SELECT id, RANK() OVER (ORDER BY pts DESC) AS rk, DENSE_RANK() OVER (ORDER BY pts DESC) AS drk \
             FROM scores WHERE grp = 'a' ORDER BY rk ASC, id ASC",
        )
        .unwrap();
    // DESC defaults to NULLS FIRST in PG 18.0: two NULLs tie at rk=1, drk=1, then 100s at rk=3, drk=2, then 80 at rk=5, drk=3
    let pairs: Vec<(i64, i64, i64)> = null_ties
        .rows
        .iter()
        .map(|row| {
            let (Value::Int(id), Value::Int(rk), Value::Int(drk)) =
                (&row["id"], &row["rk"], &row["drk"])
            else {
                panic!("unexpected row {row:?}");
            };
            (*id, *rk, *drk)
        })
        .collect();
    assert_eq!(
        pairs,
        vec![(4, 1, 1), (10, 1, 1), (1, 3, 2), (2, 3, 2), (3, 5, 3)]
    );
}

#[test]
fn window_lag_and_lead_offsets_defaults_expressions_and_cte() {
    let mut db = Database::new();
    db.query_sql(
        "CREATE TABLE series (
            id BIGINT PRIMARY KEY,
            grp TEXT NOT NULL,
            val BIGINT NOT NULL,
            price DOUBLE PRECISION NOT NULL
        )",
    )
    .unwrap();
    db.query_sql(
        "INSERT INTO series (id, grp, val, price) VALUES
            (1, 'x', 10, 1.5),
            (2, 'x', 25, 2.5),
            (3, 'x', 40, 4.0),
            (4, 'y', 5, 0.5),
            (5, 'y', 12, 1.25)",
    )
    .unwrap();

    // LAG/LEAD with 1, 2, 3 args, negative offset, zero offset, NULL offset, dynamic default, arithmetic
    let out = db
        .query_sql(
            "SELECT
                id,
                LAG(val) OVER (PARTITION BY grp ORDER BY id) AS lag1,
                LAG(val, 2, -id) OVER (PARTITION BY grp ORDER BY id) AS lag2_dyn,
                LAG(val, -1, 999) OVER (PARTITION BY grp ORDER BY id) AS lag_neg1,
                LEAD(val, 0, -1) OVER (PARTITION BY grp ORDER BY id) AS lead0,
                LEAD(val, CAST(NULL AS BIGINT), 77) OVER (PARTITION BY grp ORDER BY id) AS lead_null_off,
                val - LAG(val, 1, 0) OVER (PARTITION BY grp ORDER BY id) AS delta,
                LAG(price, 1, 0) OVER (PARTITION BY grp ORDER BY id) AS prev_price
             FROM series
             ORDER BY id ASC",
        )
        .unwrap();
    assert_eq!(out.rows.len(), 5);
    assert_eq!(out.rows[0]["lag1"], Value::Null);
    assert_eq!(out.rows[0]["lag2_dyn"], Value::Int(-1)); // default evaluated on current row (id=1)
    assert_eq!(out.rows[0]["lag_neg1"], Value::Int(25)); // negative LAG == LEAD(1)
    assert_eq!(out.rows[0]["lead0"], Value::Int(10));
    assert_eq!(out.rows[0]["lead_null_off"], Value::Null);
    assert_eq!(out.rows[0]["delta"], Value::Int(10));
    assert_eq!(out.rows[0]["prev_price"], Value::Float(0.0));

    assert_eq!(out.rows[2]["lag1"], Value::Int(25));
    assert_eq!(out.rows[2]["lag2_dyn"], Value::Int(10));
    assert_eq!(out.rows[2]["lag_neg1"], Value::Int(999));
    assert_eq!(out.rows[2]["delta"], Value::Int(15));
    assert_eq!(out.rows[2]["prev_price"], Value::Float(2.5));

    // Top-N per group via CTE + window function
    let top1 = db
        .query_sql(
            "WITH ranked AS (
                SELECT
                    id,
                    grp,
                    val,
                    ROW_NUMBER() OVER (PARTITION BY grp ORDER BY val DESC) AS rn
                FROM series
             )
             SELECT grp, id, val FROM ranked WHERE rn = 1 ORDER BY grp ASC",
        )
        .unwrap();
    assert_eq!(top1.rows.len(), 2);
    assert_eq!(top1.rows[0]["grp"], Value::String("x".into()));
    assert_eq!(top1.rows[0]["id"], Value::Int(3));
    assert_eq!(top1.rows[1]["grp"], Value::String("y".into()));
    assert_eq!(top1.rows[1]["id"], Value::Int(5));

    // Multiple different window specs in one SELECT + JOIN + DISTINCT + LIMIT/OFFSET
    db.query_sql("CREATE TABLE groups (name TEXT PRIMARY KEY, owner TEXT NOT NULL)")
        .unwrap();
    db.query_sql("INSERT INTO groups VALUES ('x', 'alice'), ('y', 'bob')")
        .unwrap();
    let joined = db
        .query_sql(
            "SELECT
                s.id,
                g.owner,
                ROW_NUMBER() OVER (PARTITION BY g.owner ORDER BY s.val DESC) AS owner_rn,
                ROW_NUMBER() OVER (ORDER BY s.id ASC) AS global_rn
             FROM series AS s
             JOIN groups AS g ON s.grp = g.name
             ORDER BY global_rn ASC
             LIMIT 2 OFFSET 1",
        )
        .unwrap();
    assert_eq!(joined.rows.len(), 2);
    assert_eq!(joined.rows[0]["id"], Value::Int(2));
    assert_eq!(joined.rows[0]["owner"], Value::String("alice".into()));
    assert_eq!(joined.rows[0]["owner_rn"], Value::Int(2));
    assert_eq!(joined.rows[0]["global_rn"], Value::Int(2));

    let distinct = db
        .query_sql(
            "SELECT DISTINCT RANK() OVER (PARTITION BY grp ORDER BY val DESC) AS rk \
             FROM series ORDER BY rk ASC",
        )
        .unwrap();
    let ranks: Vec<i64> = distinct
        .rows
        .iter()
        .map(|row| match &row["rk"] {
            Value::Int(v) => *v,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(ranks, vec![1, 2, 3]);

    // FROM-less window query
    let fromless = db
        .query_sql("SELECT ROW_NUMBER() OVER () AS rn, LAG(42, 1, -1) OVER () AS prev")
        .unwrap();
    assert_eq!(fromless.rows.len(), 1);
    assert_eq!(fromless.rows[0]["rn"], Value::Int(1));
    assert_eq!(fromless.rows[0]["prev"], Value::Int(-1));
}

#[test]
fn window_functions_explain_empty_table_and_pg18_rejection_guards() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT, val BIGINT)")
        .unwrap();

    // Empty table succeeds with 0 rows
    let empty = db
        .query_sql("SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM items")
        .unwrap();
    assert!(empty.rows.is_empty());

    // Empty table STILL rejects unknown columns and type mismatches
    assert!(db
        .query_sql("SELECT id, ROW_NUMBER() OVER (ORDER BY missing) AS rn FROM items")
        .is_err());
    assert!(db
        .query_sql("SELECT LAG(name, 1, 42) OVER (ORDER BY id) FROM items")
        .is_err());
    assert!(db
        .query_sql("SELECT LAG(val, 'one') OVER (ORDER BY id) FROM items")
        .is_err());

    // EXPLAIN and EXPLAIN ANALYZE
    db.query_sql("INSERT INTO items VALUES (1, 'a', 10), (2, 'b', 20)")
        .unwrap();
    let explain = db
        .query_sql(
            "EXPLAIN SELECT id, ROW_NUMBER() OVER (ORDER BY val DESC) AS rn FROM items ORDER BY rn ASC LIMIT 1",
        )
        .unwrap();
    assert!(explain.rows.iter().any(|row| {
        matches!(row.get("id"), Some(Value::String(id)) if id.contains("WindowExec"))
            && matches!(row.get("operator info"), Some(Value::String(info)) if info.contains("row_number"))
    }));
    let analyze = db
        .query_sql("EXPLAIN ANALYZE SELECT id, LAG(val) OVER (ORDER BY id) AS prev FROM items")
        .unwrap();
    assert!(analyze.rows.iter().any(|row| {
        matches!(row.get("execution info"), Some(Value::String(info)) if info.contains("input_rows=2"))
    }));
    assert!(db
        .query_sql("EXPLAIN SELECT ROW_NUMBER() OVER (ORDER BY bogus) FROM items")
        .is_err());

    // Strict PG 18.0 rejection cases
    for (sql, expected_substr) in [
        ("SELECT ROW_NUMBER() FROM items", "OVER"),
        ("SELECT RANK() FROM items", "OVER"),
        ("SELECT DENSE_RANK() FROM items", "OVER"),
        ("SELECT LAG(val) FROM items", "OVER"),
        ("SELECT LEAD(val) FROM items", "OVER"),
        ("SELECT ROW_NUMBER(1) OVER () FROM items", "0 arguments"),
        ("SELECT LAG() OVER () FROM items", "between 1 and 3"),
        (
            "SELECT LEAD(val, 1, 0, 9) OVER () FROM items",
            "between 1 and 3",
        ),
        (
            "SELECT id FROM items WHERE ROW_NUMBER() OVER () = 1",
            "window",
        ),
        (
            "SELECT id, LAG(ROW_NUMBER() OVER ()) OVER () FROM items",
            "nested",
        ),
        (
            "SELECT ROW_NUMBER() OVER (ORDER BY ROW_NUMBER() OVER ()) FROM items",
            "nested",
        ),
        (
            "SELECT ROW_NUMBER() FILTER (WHERE val > 0) OVER () FROM items",
            "FILTER",
        ),
        ("SELECT LAG(DISTINCT val) OVER () FROM items", "DISTINCT"),
        (
            "SELECT id, ROW_NUMBER() OVER () FROM items ORDER BY ROW_NUMBER() OVER ()",
            "column reference",
        ),
        (
            "SELECT id, ROW_NUMBER() OVER () FROM items GROUP BY id",
            "GROUP BY",
        ),
        (
            "SELECT id, ROW_NUMBER() OVER () FROM items FOR UPDATE",
            "FOR UPDATE",
        ),
    ] {
        let err = db.query_sql(sql).unwrap_err().to_string();
        assert!(
            err.to_ascii_lowercase()
                .contains(&expected_substr.to_ascii_lowercase()),
            "{sql}: expected '{expected_substr}' in '{err}'"
        );
    }
}

#[test]
fn lag_and_lead_evaluate_default_lazily_only_when_out_of_range() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE t (x BIGINT PRIMARY KEY, z BIGINT NOT NULL)")
        .unwrap();
    db.query_sql("INSERT INTO t VALUES (42, 0), (43, 0)")
        .unwrap();

    // Unused defaults with offset 0 must not trigger runtime division by zero.
    for sql in [
        "SELECT LAG(x, 0, 1 / z) OVER (ORDER BY x) AS v FROM t ORDER BY x",
        "SELECT LEAD(x, 0, 1 / z) OVER (ORDER BY x) AS v FROM t ORDER BY x",
    ] {
        let out = db.query_sql(sql).unwrap();
        assert_eq!(out.rows.len(), 2, "{sql}");
        assert_eq!(out.rows[0]["v"], Value::Int(42), "{sql}");
        assert_eq!(out.rows[1]["v"], Value::Int(43), "{sql}");
    }

    // Static type validation still rejects incompatible defaults even when offset = 0.
    assert!(db
        .query_sql("SELECT LAG(x, 0, 'bad') OVER (ORDER BY x) FROM t")
        .is_err());
    assert!(db
        .query_sql("SELECT LEAD(x, 0, 'bad') OVER (ORDER BY x) FROM t")
        .is_err());

    // Partial out-of-range: only the out-of-range row evaluates its default.
    db.query_sql("CREATE TABLE partial_lag (x BIGINT PRIMARY KEY, z BIGINT NOT NULL)")
        .unwrap();
    db.query_sql("INSERT INTO partial_lag VALUES (1, 2), (2, 0)")
        .unwrap();
    let lag_partial = db
        .query_sql("SELECT LAG(x, 1, 10 / z) OVER (ORDER BY x) AS v FROM partial_lag ORDER BY x")
        .unwrap();
    assert_eq!(lag_partial.rows[0]["v"], Value::Int(5));
    assert_eq!(lag_partial.rows[1]["v"], Value::Int(1));

    db.query_sql("CREATE TABLE partial_lead (x BIGINT PRIMARY KEY, z BIGINT NOT NULL)")
        .unwrap();
    db.query_sql("INSERT INTO partial_lead VALUES (1, 0), (2, 2)")
        .unwrap();
    let lead_partial = db
        .query_sql("SELECT LEAD(x, 1, 10 / z) OVER (ORDER BY x) AS v FROM partial_lead ORDER BY x")
        .unwrap();
    assert_eq!(lead_partial.rows[0]["v"], Value::Int(2));
    assert_eq!(lead_partial.rows[1]["v"], Value::Int(5));

    // Control: when the default IS needed on a row with z = 0, both LAG and LEAD must error.
    let lag_err = db
        .query_sql("SELECT LAG(x, 1, 1 / z) OVER (ORDER BY x) FROM t")
        .unwrap_err()
        .to_string();
    assert!(
        lag_err.to_ascii_lowercase().contains("zero"),
        "expected division by zero error for LAG, got: {lag_err}"
    );
    let lead_err = db
        .query_sql("SELECT LEAD(x, 1, 1 / z) OVER (ORDER BY x) FROM t")
        .unwrap_err()
        .to_string();
    assert!(
        lead_err.to_ascii_lowercase().contains("zero"),
        "expected division by zero error for LEAD, got: {lead_err}"
    );
}

#[test]
fn lag_and_lead_evaluate_value_lazily_on_target_row_and_skip_on_null_offset() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE t (x BIGINT PRIMARY KEY, z BIGINT NOT NULL)")
        .unwrap();
    db.query_sql("INSERT INTO t VALUES (1, 2), (2, 0)").unwrap();

    // Neither query targets row (2, 0) for argument 0; PG 18 returns (99, 5) and (5, 99).
    let lag_asc = db
        .query_sql("SELECT LAG(10 / z, 1, 99) OVER (ORDER BY x) AS v FROM t ORDER BY x")
        .unwrap();
    assert_eq!(
        lag_asc
            .rows
            .iter()
            .map(|r| r["v"].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int(99), Value::Int(5)]
    );

    let lead_desc = db
        .query_sql("SELECT LEAD(10 / z, 1, 99) OVER (ORDER BY x DESC) AS v FROM t ORDER BY x DESC")
        .unwrap();
    assert_eq!(
        lead_desc
            .rows
            .iter()
            .map(|r| r["v"].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int(5), Value::Int(99)]
    );

    // Controls: ascending LEAD and descending LAG DO target row (2, 0) and must error.
    for sql in [
        "SELECT LEAD(10 / z, 1, 99) OVER (ORDER BY x) FROM t ORDER BY x",
        "SELECT LAG(10 / z, 1, 99) OVER (ORDER BY x DESC) FROM t ORDER BY x DESC",
    ] {
        let err = db.query_sql(sql).unwrap_err().to_string();
        assert!(
            err.to_ascii_lowercase().contains("zero"),
            "{sql}: expected division by zero, got: {err}"
        );
    }

    // NULL offset evaluates neither argument 0 nor argument 2 (default).
    for sql in [
        "SELECT LAG(10 / z, CAST(NULL AS BIGINT), 1 / z) OVER (ORDER BY x) AS v FROM t ORDER BY x",
        "SELECT LEAD(10 / z, CAST(NULL AS BIGINT), 1 / z) OVER (ORDER BY x) AS v FROM t ORDER BY x",
    ] {
        let out = db.query_sql(sql).unwrap();
        assert_eq!(
            out.rows.iter().map(|r| r["v"].clone()).collect::<Vec<_>>(),
            vec![Value::Null, Value::Null],
            "{sql}"
        );
    }

    // Per-row dynamic NULL offset skips targeting row (2, 0) and skips evaluating default on NULL.
    db.query_sql("CREATE TABLE dyn_off (x BIGINT PRIMARY KEY, z BIGINT NOT NULL, off BIGINT)")
        .unwrap();
    db.query_sql("INSERT INTO dyn_off VALUES (1, 2, NULL), (2, 0, 1)")
        .unwrap();
    let dyn_lead = db
        .query_sql("SELECT LEAD(10 / z, off, 99) OVER (ORDER BY x) AS v FROM dyn_off ORDER BY x")
        .unwrap();
    assert_eq!(
        dyn_lead
            .rows
            .iter()
            .map(|r| r["v"].clone())
            .collect::<Vec<_>>(),
        vec![Value::Null, Value::Int(99)]
    );

    db.query_sql("CREATE TABLE dyn_off2 (x BIGINT PRIMARY KEY, z BIGINT NOT NULL, off BIGINT)")
        .unwrap();
    db.query_sql("INSERT INTO dyn_off2 VALUES (1, 2, 0), (2, 0, NULL)")
        .unwrap();
    let dyn_lead2 = db
        .query_sql(
            "SELECT LEAD(10 / z, off, 1 / z) OVER (ORDER BY x) AS v FROM dyn_off2 ORDER BY x",
        )
        .unwrap();
    assert_eq!(
        dyn_lead2
            .rows
            .iter()
            .map(|r| r["v"].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int(5), Value::Null]
    );

    // Static type validation is still enforced even when offset is NULL or rows are untargeted.
    assert!(db
        .query_sql("SELECT LAG(x, CAST(NULL AS BIGINT), 'bad') OVER (ORDER BY x) FROM t")
        .is_err());
    assert!(db
        .query_sql("SELECT LEAD(x, CAST(NULL AS BIGINT), 'bad') OVER (ORDER BY x) FROM t")
        .is_err());

    // Self-review regression: literal `1 / 0` in unused LAG/LEAD args or on an
    // empty table must not fail at bind time, while unknown columns still fail.
    let lit_lag = db
        .query_sql("SELECT LAG(x, 0, 1 / 0) OVER (ORDER BY x) AS v FROM t ORDER BY x")
        .unwrap();
    assert_eq!(lit_lag.rows[0]["v"], Value::Int(1));
    assert_eq!(lit_lag.rows[1]["v"], Value::Int(2));
    let lit_lead = db
        .query_sql("SELECT LEAD(x, 0, 1 / 0) OVER (ORDER BY x) AS v FROM t ORDER BY x")
        .unwrap();
    assert_eq!(lit_lead.rows[0]["v"], Value::Int(1));
    assert_eq!(lit_lead.rows[1]["v"], Value::Int(2));
    db.query_sql("CREATE TABLE empty_t (x BIGINT PRIMARY KEY)")
        .unwrap();
    let empty_res = db
        .query_sql("SELECT LAG(1 / 0, 1, 1 / 0) OVER (ORDER BY x) AS v FROM empty_t")
        .unwrap();
    assert!(empty_res.rows.is_empty());
    assert!(db
        .query_sql("SELECT LAG(no_such_col, 1, 0) OVER (ORDER BY x) FROM empty_t")
        .is_err());
}

#[test]
fn window_wide_lag_and_lead_results_respect_tight_memory_budget_and_release_ledger() {
    use std::num::NonZeroUsize;

    let mut db = Database::new();
    db.query_sql("CREATE TABLE wide_win (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)")
        .unwrap();

    // 1,024 rows: id=1 and id=1024 carry a 64 KiB TEXT payload, all other rows
    // carry empty strings (~130 KiB total table payload).
    let wide = "W".repeat(64 * 1024);
    for batch_start in (1..=1024i64).step_by(64) {
        let batch_end = (batch_start + 63).min(1024);
        let mut sql = String::from("INSERT INTO wide_win (id, payload) VALUES ");
        for id in batch_start..=batch_end {
            if id > batch_start {
                sql.push(',');
            }
            if id == 1 || id == 1024 {
                sql.push_str(&format!("({id}, '{wide}')"));
            } else {
                sql.push_str(&format!("({id}, '')"));
            }
        }
        db.query_sql(&sql).unwrap();
    }

    // Tight blocking budget (2 MiB): input (~500 KiB with overhead) fits easily,
    // while every row targeting the 64 KiB payload (1,024 * 64 KiB = 64 MiB)
    // must fail closed with a memory budget error BEFORE allocating 64 MiB.
    let saved = db.config.execution_memory.clone();
    db.config.execution_memory.blocking_operator_bytes =
        NonZeroUsize::new(2 * 1024 * 1024).unwrap();
    db.config.execution_memory.query_memory_bytes = NonZeroUsize::new(32 * 1024 * 1024).unwrap();

    // 1. LAG: every row targets id = 1 (64 KiB payload) -> 64 MiB amplified output before LIMIT 1.
    let lag_err = db
        .query_sql("SELECT LAG(payload, id - 1) OVER (ORDER BY id) AS v FROM wide_win LIMIT 1")
        .unwrap_err()
        .to_string();
    assert!(
        lag_err.contains("WindowExec") && lag_err.contains("budget"),
        "expected tight WindowExec budget refusal for LAG, got: {lag_err}"
    );

    // 2. LEAD: every row targets id = 1024 (64 KiB payload) -> 64 MiB amplified output before LIMIT 1.
    let lead_err = db
        .query_sql("SELECT LEAD(payload, 1024 - id) OVER (ORDER BY id) AS v FROM wide_win LIMIT 1")
        .unwrap_err()
        .to_string();
    assert!(
        lead_err.contains("WindowExec") && lead_err.contains("budget"),
        "expected tight WindowExec budget refusal for LEAD, got: {lead_err}"
    );

    // 3. Control: non-amplifying LAG/LEAD (offset = 1) fits comfortably within the exact same
    //    2 MiB budget, proving the input fits and the prior errors released all ledger memory.
    let lag_ok = db
        .query_sql(
            "SELECT LAG(payload, 1) OVER (ORDER BY id) AS v FROM wide_win ORDER BY id LIMIT 2",
        )
        .unwrap();
    assert_eq!(lag_ok.rows.len(), 2);
    assert_eq!(lag_ok.rows[0]["v"], Value::Null);
    assert_eq!(lag_ok.rows[1]["v"], Value::String(wide.clone()));

    let lead_ok = db
        .query_sql(
            "SELECT LEAD(payload, 1) OVER (ORDER BY id) AS v FROM wide_win ORDER BY id DESC LIMIT 2",
        )
        .unwrap();
    assert_eq!(lead_ok.rows.len(), 2);
    assert_eq!(lead_ok.rows[0]["v"], Value::Null);
    assert_eq!(lead_ok.rows[1]["v"], Value::String(wide));

    // 4. Tight budget on wide PARTITION BY / ORDER BY keys also fails closed cleanly.
    db.config.execution_memory.blocking_operator_bytes = NonZeroUsize::new(64 * 1024).unwrap();
    let key_err = db
        .query_sql("SELECT ROW_NUMBER() OVER (PARTITION BY payload ORDER BY payload) FROM wide_win LIMIT 1")
        .unwrap_err()
        .to_string();
    assert!(
        key_err.contains("WindowExec") && key_err.contains("budget"),
        "expected tight WindowExec budget refusal on wide PARTITION/ORDER keys, got: {key_err}"
    );

    db.config.execution_memory = saved;
}

#[test]
fn window_wildcard_projects_only_source_bindings() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE t (id BIGINT PRIMARY KEY)")
        .unwrap();
    let sql = "SELECT *, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM t";
    let empty = db.query_sql(sql).unwrap();
    assert_eq!(empty.rows.schema().columns(), ["id", "rn"]);
    assert!(empty.rows.is_empty());
    db.query_sql("INSERT INTO t VALUES (42)").unwrap();
    let out = db.query_sql(sql).unwrap();
    assert_eq!(out.rows.schema().columns(), ["id", "rn"]);
    assert_eq!(out.rows.len(), 1);
    assert_eq!(out.rows[0].len(), 2);
    assert_eq!(out.rows[0]["id"], Value::Int(42));
    assert_eq!(out.rows[0]["rn"], Value::Int(1));
}

#[test]
fn window_distinct_wildcard_keeps_source_column_with_internal_name() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, __hawdb_win_0 BIGINT)")
        .unwrap();
    db.query_sql("INSERT INTO items VALUES (42, 99)").unwrap();
    let out = db
        .query_sql("SELECT DISTINCT *, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM items")
        .unwrap();
    assert_eq!(out.rows.schema().columns(), ["id", "__hawdb_win_0", "rn"]);
    assert_eq!(out.rows.len(), 1);
    assert_eq!(out.rows[0].len(), 3);
    assert_eq!(out.rows[0]["id"], Value::Int(42));
    assert_eq!(out.rows[0]["__hawdb_win_0"], Value::Int(99));
    assert_eq!(out.rows[0]["rn"], Value::Int(1));
}

#[test]
fn window_ids_are_independent_of_sql_names() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, __hawdb_win_0 BIGINT)")
        .unwrap();
    db.query_sql("ALTER TABLE items ADD COLUMN __hawdb_win_1 BIGINT")
        .unwrap();
    db.query_sql(r#"ALTER TABLE items RENAME COLUMN __hawdb_win_1 TO "__hawdb_win_23""#)
        .unwrap();
    for sql in [
        "SELECT 1 AS __hawdb_win_0",
        "WITH x (__hawdb_win_3) AS (SELECT 1 AS id) SELECT * FROM x",
        "SELECT * FROM (SELECT 1 AS id) AS x (__hawdb_win_4)",
    ] {
        assert_eq!(db.query_sql(sql).unwrap().rows.len(), 1, "{sql}");
    }
    for populated in [false, true] {
        if populated {
            db.query_sql("INSERT INTO items VALUES (42, 99, 12)")
                .unwrap();
        }
        let out = db
            .query_sql(
                "SELECT __hawdb_win_0 AS stored,
                    __hawdb_window.__hawdb_win_0 + ROW_NUMBER() OVER (ORDER BY id) AS n,
                    COALESCE(LAG(id) OVER (ORDER BY id), __hawdb_win_23) AS fallback
             FROM items AS __hawdb_window ORDER BY n",
            )
            .unwrap();
        assert_eq!(out.rows.schema().columns(), ["stored", "n", "fallback"]);
        assert_eq!(out.rows.len(), usize::from(populated));
        if populated {
            assert_eq!(out.rows[0]["stored"], Value::Int(99));
            assert_eq!(out.rows[0]["n"], Value::Int(100));
            assert_eq!(out.rows[0]["fallback"], Value::Int(12));
        }
        for sql in [
            "SELECT __hawdb_window.__hawdb_win_0 AS leaked, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM items",
            "SELECT \"\0hawdb_window\".\"\0hawdb_win_0\" AS leaked, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM items"
        ] {
            assert!(db.query_sql(sql).is_err(), "{sql}");
        }
    }
}

#[test]
fn window_ids_survive_short_circuit_and_duplicate_calls() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE t (id BIGINT PRIMARY KEY)")
        .unwrap();
    db.query_sql("INSERT INTO t VALUES (1), (2)").unwrap();
    let sql = "SELECT id, COALESCE(id, ROW_NUMBER() OVER (ORDER BY id DESC)) AS first_value,
               ROW_NUMBER() OVER (ORDER BY id) + ROW_NUMBER() OVER (ORDER BY id DESC) AS total,
               ROW_NUMBER() OVER (ORDER BY id) AS rn
               FROM t ORDER BY rn";
    for _ in 0..2 {
        let out = db.query_sql(sql).unwrap();
        assert_eq!(out.rows.len(), 2);
        for (index, row) in out.rows.iter().enumerate() {
            let id = Value::Int(index as i64 + 1);
            assert_eq!(row["first_value"], id);
            assert_eq!(row["total"], Value::Int(3));
            assert_eq!(row["rn"], id);
        }
    }
}
