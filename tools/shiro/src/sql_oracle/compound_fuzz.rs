// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Randomized compound-SQL query-tree generator and universal 6-invariant oracle:
//! 1. `EXPLAIN Q` vs `EXECUTE Q` consistency
//! 2. Indexed vs unindexed result equivalence
//! 3. Plan-cached vs uncached equivalence
//! 4. Auto memo vs explicit `SyntaxOrder` DQP equivalence
//! 5. `UNION ALL` algebraic laws (left/right empty identity, self-doubling, CTE/derived wrapping)
//! 6. `UNION` vs `SELECT DISTINCT * FROM (Q1 UNION ALL Q2)` equivalence

use super::*;
use hawdb::api::{Database, DatabaseConfig};

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xbf58_476d_1ce4_e5b9)
    }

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

    fn coin(&mut self) -> bool {
        self.next() & 1 == 1
    }
}

/// Generated query with fixed 3-column output contract: `(k BIGINT, v BIGINT, t TEXT)`.
#[derive(Clone, Debug)]
struct GeneratedCompoundQuery {
    sql: String,
    ordered: bool,
}

fn gen_int_lit(rng: &mut Rng) -> String {
    match rng.range(10) {
        0 => "CAST(NULL AS BIGINT)".into(),
        1 => "-5".into(),
        2 => "0".into(),
        3 => "1".into(),
        4 => "2".into(),
        5 => "3".into(),
        6 => "5".into(),
        7 => "10".into(),
        8 => "20".into(),
        _ => "99".into(),
    }
}

fn gen_text_lit(rng: &mut Rng) -> String {
    match rng.range(6) {
        0 => "CAST(NULL AS TEXT)".into(),
        1 => "'alpha'".into(),
        2 => "'beta'".into(),
        3 => "'gamma'".into(),
        4 => "''".into(),
        _ => "'alpha_1'".into(),
    }
}

fn gen_predicate(rng: &mut Rng, alias: &str, joined_alias: Option<&str>, depth: usize) -> String {
    if depth > 0 && rng.range(3) == 0 {
        return match rng.range(3) {
            0 => format!(
                "({}) AND ({})",
                gen_predicate(rng, alias, joined_alias, depth - 1),
                gen_predicate(rng, alias, joined_alias, depth - 1)
            ),
            1 => format!(
                "({}) OR ({})",
                gen_predicate(rng, alias, joined_alias, depth - 1),
                gen_predicate(rng, alias, joined_alias, depth - 1)
            ),
            _ => format!(
                "NOT ({})",
                gen_predicate(rng, alias, joined_alias, depth - 1)
            ),
        };
    }
    let op = ["=", "<>", "<", "<=", ">", ">="][rng.range(6)];
    match rng.range(13) {
        0 => format!("{alias}.score {op} {}", gen_int_lit(rng)),
        1 => format!("{alias}.bucket {op} {}", rng.range(5)),
        2 => format!("{alias}.score IS NULL"),
        3 => format!("{alias}.score IS NOT NULL"),
        4 => format!("{alias}.tag IS NULL"),
        5 => format!("{alias}.tag = {}", gen_text_lit(rng)),
        6 => {
            let pat = ["'alpha%'", "'%a%'", "'beta'", "''", "'_lpha%'"][rng.range(5)];
            let kw = if rng.coin() { "LIKE" } else { "ILIKE" };
            let neg = if rng.coin() { "NOT " } else { "" };
            format!("{alias}.tag {neg}{kw} {pat}")
        }
        7 => {
            // Large IN list (9..11 items) to exercise StreamingPredicate::InConstSet.
            let len = 9 + rng.range(3);
            let items: Vec<String> = (0..len).map(|_| gen_int_lit(rng)).collect();
            let neg = if rng.coin() { "NOT " } else { "" };
            format!("{alias}.score {neg}IN ({})", items.join(", "))
        }
        8 => {
            // Small IN list (1..4 items).
            let len = 1 + rng.range(4);
            let items: Vec<String> = (0..len).map(|_| gen_int_lit(rng)).collect();
            let neg = if rng.coin() { "NOT " } else { "" };
            format!("{alias}.score {neg}IN ({})", items.join(", "))
        }
        9 => {
            // Row tuple comparison with nullable columns.
            format!(
                "({alias}.bucket, {alias}.score) {op} ({}, {})",
                rng.range(4),
                gen_int_lit(rng)
            )
        }
        10 => {
            // Uncorrelated IN (UNION ALL) subquery.
            let neg = if rng.coin() { "NOT " } else { "" };
            format!(
                "{alias}.score {neg}IN (SELECT g2.priority FROM t_groups AS g2 WHERE g2.id >= {} UNION ALL SELECT r2.score FROM t_rows AS r2 WHERE r2.bucket = {})",
                rng.range(4),
                rng.range(4)
            )
        }
        11 => {
            // Correlated EXISTS (UNION ALL) subquery.
            let neg = if rng.coin() { "NOT " } else { "" };
            format!(
                "{neg}EXISTS (SELECT 1 FROM t_groups AS g2 WHERE g2.id = {alias}.group_id AND g2.priority >= {} UNION ALL SELECT 1 FROM t_regions AS x2 WHERE x2.id = {alias}.bucket AND x2.rank >= {})",
                rng.range(2) * 10,
                rng.range(3) * 10
            )
        }
        _ => {
            if let Some(j) = joined_alias {
                match rng.range(3) {
                    0 => format!("{j}.priority {op} {}", gen_int_lit(rng)),
                    1 => format!("{j}.priority IS NULL"),
                    _ => format!("{j}.label = {}", gen_text_lit(rng)),
                }
            } else {
                format!("{alias}.score {op} {alias}.bucket")
            }
        }
    }
}

fn gen_leaf(rng: &mut Rng) -> String {
    match rng.range(7) {
        0 | 1 => {
            // Simple single-table SELECT with optional DISTINCT, WHERE, and branch-local ORDER/LIMIT.
            let distinct = if rng.range(4) == 0 { "DISTINCT " } else { "" };
            let where_clause = if rng.range(5) == 0 {
                String::new()
            } else {
                format!(" WHERE {}", gen_predicate(rng, "r", None, 2))
            };
            let score_expr = match rng.range(4) {
                0 => "r.score",
                1 => "COALESCE(r.score, 0)",
                2 => "r.score + r.bucket",
                _ => "OCTET_LENGTH(r.tag)",
            };
            let mut sql = format!(
                "SELECT {distinct}r.bucket AS k, {score_expr} AS v, r.tag AS t FROM t_rows AS r{where_clause}"
            );
            if rng.range(4) == 0 && distinct.is_empty() {
                let lim = 1 + rng.range(6);
                sql.push_str(&format!(
                    " ORDER BY r.score ASC NULLS FIRST, r.id ASC LIMIT {lim}"
                ));
            }
            sql
        }
        2 => {
            // INNER JOIN or LEFT JOIN between t_rows and t_groups (with optional 3rd table t_regions).
            let join_kw = if rng.coin() {
                "LEFT JOIN"
            } else {
                "INNER JOIN"
            };
            let three_way = rng.coin();
            let extra_join = if three_way {
                let j2 = if rng.coin() {
                    "LEFT JOIN"
                } else {
                    "INNER JOIN"
                };
                format!(" {j2} t_regions AS x ON x.id = g.region_id")
            } else {
                String::new()
            };
            let where_clause = if rng.range(4) == 0 {
                String::new()
            } else {
                format!(" WHERE {}", gen_predicate(rng, "r", Some("g"), 2))
            };
            let v_expr = if three_way && rng.coin() {
                "COALESCE(g.priority, x.rank)"
            } else {
                "g.priority"
            };
            format!(
                "SELECT r.bucket AS k, {v_expr} AS v, COALESCE(r.tag, g.label) AS t \
                 FROM t_rows AS r {join_kw} t_groups AS g ON g.id = r.group_id{extra_join}{where_clause}"
            )
        }
        3 => {
            // GROUP BY with aggregates, optional FILTER (WHERE ...), and optional HAVING.
            let agg_expr = match rng.range(4) {
                0 => "SUM(r.score)",
                1 => "COUNT(*)",
                2 => "MAX(r.score)",
                _ => "COUNT(r.score) FILTER (WHERE r.score >= 0)",
            };
            let having = match rng.range(3) {
                0 => String::new(),
                1 => " HAVING COUNT(*) >= 1".into(),
                _ => " HAVING SUM(r.score) IS NULL OR SUM(r.score) >= 0".into(),
            };
            format!(
                "SELECT r.bucket AS k, {agg_expr} AS v, MIN(r.tag) AS t \
                 FROM t_rows AS r GROUP BY r.bucket{having}"
            )
        }
        4 => {
            // Parameter-free VALUES with NULLs and expressions.
            let rows = 1 + rng.range(3);
            let tuples: Vec<String> = (0..rows)
                .map(|_| {
                    format!(
                        "({}, {}, {})",
                        rng.range(4),
                        gen_int_lit(rng),
                        gen_text_lit(rng)
                    )
                })
                .collect();
            format!("VALUES {}", tuples.join(", "))
        }
        5 => {
            // Empty-branch SELECT.
            "SELECT r.bucket AS k, r.score AS v, r.tag AS t FROM t_rows AS r WHERE 1 = 0".into()
        }
        _ => {
            // CTE-wrapped leaf.
            let inner = gen_leaf(rng);
            let outer_where = if rng.coin() {
                " WHERE v >= 0 OR t IS NULL"
            } else {
                ""
            };
            format!("WITH cte(k, v, t) AS ({inner}) SELECT k, v, t FROM cte{outer_where}")
        }
    }
}

fn gen_compound(rng: &mut Rng, depth: usize) -> GeneratedCompoundQuery {
    if depth == 0 {
        return GeneratedCompoundQuery {
            sql: gen_leaf(rng),
            ordered: false,
        };
    }
    let left = gen_compound(rng, depth - 1);
    let right = gen_compound(rng, depth - 1);
    let op = [
        "UNION ALL",
        "UNION ALL",
        "UNION ALL",
        "UNION",
        "INTERSECT",
        "INTERSECT ALL",
        "EXCEPT",
        "EXCEPT ALL",
    ][rng.range(8)];
    let mut sql = format!("({}) {op} ({})", left.sql, right.sql);
    let mut ordered = false;
    if rng.range(3) == 0 {
        // Derived table or CTE wrapper over compound query.
        if rng.coin() {
            sql = format!(
                "SELECT u.k AS k, u.v AS v, u.t AS t FROM ({sql}) AS u WHERE u.v IS NULL OR u.v >= -2"
            );
        } else {
            sql = format!(
                "WITH u(k, v, t) AS ({sql}) SELECT k, v, t FROM u WHERE v IS NULL OR k >= 0"
            );
        }
    }
    if rng.range(4) == 0 {
        let dir1 = if rng.coin() { "ASC" } else { "DESC" };
        let nulls1 = if rng.coin() {
            "NULLS FIRST"
        } else {
            "NULLS LAST"
        };
        let use_pos = rng.coin();
        let order_clause = if use_pos {
            format!("ORDER BY 2 {dir1} {nulls1}, 1 ASC NULLS FIRST, 3 ASC NULLS FIRST")
        } else {
            format!("ORDER BY v {dir1} {nulls1}, k ASC NULLS FIRST, t ASC NULLS FIRST")
        };
        let lim = rng.range(8);
        let off = rng.range(3);
        sql = format!("{sql} {order_clause} LIMIT {lim} OFFSET {off}");
        ordered = true;
    }
    GeneratedCompoundQuery { sql, ordered }
}

fn populate_fixture(
    db: &mut Database,
    seed: u64,
    with_indexes: bool,
) -> std::result::Result<(), String> {
    let mut rng = Rng::new(seed ^ 0x1234_5678);
    let ddls = [
        "CREATE TABLE t_regions (id BIGINT PRIMARY KEY, rank BIGINT, label TEXT)",
        "CREATE TABLE t_groups (id BIGINT PRIMARY KEY, region_id BIGINT REFERENCES t_regions(id), priority BIGINT, label TEXT)",
        "CREATE TABLE t_rows (id BIGINT PRIMARY KEY, group_id BIGINT REFERENCES t_groups(id), bucket BIGINT NOT NULL, score BIGINT, tag TEXT)",
    ];
    for ddl in ddls {
        db.query_sql(ddl).map_err(|e| format!("ddl `{ddl}`: {e}"))?;
    }
    for id in 0..4_i64 {
        let rank = if id == 0 {
            Value::Null
        } else {
            Value::Int(id * 10)
        };
        db.query_sql_with_params(
            "INSERT INTO t_regions VALUES ($1, $2, $3)",
            &[Value::Int(id), rank, Value::String(format!("reg-{id}"))],
        )
        .map_err(|e| e.to_string())?;
    }
    let labels = ["alpha", "beta", "gamma", "alpha_1", ""];
    for id in 0..6_i64 {
        let region_id = if id == 0 {
            Value::Null
        } else {
            Value::Int(id % 4)
        };
        let priority = match id % 3 {
            0 => Value::Null,
            1 => Value::Int(0),
            _ => Value::Int(10),
        };
        let label = if id % 4 == 0 {
            Value::Null
        } else {
            Value::String(labels[id as usize % labels.len()].into())
        };
        db.query_sql_with_params(
            "INSERT INTO t_groups VALUES ($1, $2, $3, $4)",
            &[Value::Int(id), region_id, priority, label],
        )
        .map_err(|e| e.to_string())?;
    }
    let row_count = 14 + rng.range(10) as i64;
    for id in 0..row_count {
        let group_id = if id % 5 == 0 {
            Value::Null
        } else {
            Value::Int(id % 6)
        };
        let bucket = (rng.range(4)) as i64;
        let score = match rng.range(6) {
            0 => Value::Null,
            1 => Value::Int(-5),
            2 => Value::Int(0),
            3 => Value::Int(2),
            4 => Value::Int(10),
            _ => Value::Int((rng.range(12) as i64) - 3),
        };
        let tag = if rng.range(4) == 0 {
            Value::Null
        } else {
            Value::String(labels[rng.range(labels.len())].into())
        };
        db.query_sql_with_params(
            "INSERT INTO t_rows VALUES ($1, $2, $3, $4, $5)",
            &[Value::Int(id), group_id, Value::Int(bucket), score, tag],
        )
        .map_err(|e| e.to_string())?;
    }
    if with_indexes {
        for idx in [
            "CREATE INDEX idx_rows_score ON t_rows (score)",
            "CREATE INDEX idx_rows_bucket_score ON t_rows (bucket, score)",
            "CREATE INDEX idx_rows_group ON t_rows (group_id)",
            "CREATE INDEX idx_groups_priority ON t_groups (priority)",
        ] {
            db.query_sql(idx)
                .map_err(|e| format!("index `{idx}`: {e}"))?;
        }
    }
    Ok(())
}

fn eval_universal_invariants(
    seed: u64,
    query_index: usize,
    q: &GeneratedCompoundQuery,
    q2: &GeneratedCompoundQuery,
    indexed_cached: &mut Database,
    unindexed_uncached: &mut Database,
) -> std::result::Result<bool, String> {
    let ctx = format!("seed={seed} q#{query_index} sql=`{}`", q.sql);
    let sem = if q.ordered {
        ResultSemantics::Ordered
    } else {
        ResultSemantics::Bag
    };

    // 1. EXPLAIN vs EXECUTE consistency on indexed_cached.
    let explain_res = indexed_cached.query_sql(&format!("EXPLAIN {}", q.sql));
    let exec_indexed = indexed_cached.query_sql(&q.sql);
    let exec_unindexed = unindexed_uncached.query_sql(&q.sql);

    match (&explain_res, &exec_indexed) {
        (Ok(_), Err(e)) => {
            return Err(format!("{ctx}: EXPLAIN succeeded but EXECUTE failed: {e}"));
        }
        (Err(e), Ok(out)) => {
            return Err(format!(
                "{ctx}: EXPLAIN failed ({e}) but EXECUTE succeeded ({} rows)",
                out.rows.len()
            ));
        }
        (Err(e1), Err(e2)) => {
            // Both failed — confirm unindexed also fails with same error class.
            if let Ok(out) = &exec_unindexed {
                return Err(format!(
                    "{ctx}: indexed failed ({e2}) while unindexed succeeded ({} rows)",
                    out.rows.len()
                ));
            }
            if error_class(e1) != error_class(e2) {
                return Err(format!(
                    "{ctx}: EXPLAIN error class {} != EXECUTE error class {} ({e1} vs {e2})",
                    error_class(e1),
                    error_class(e2)
                ));
            }
            return Ok(false);
        }
        (Ok(_), Ok(_)) => {}
    }

    let base_rows = exec_indexed.unwrap().rows.into_rows();
    let unindexed_rows = exec_unindexed
        .map_err(|e| format!("{ctx}: indexed succeeded but unindexed failed: {e}"))?
        .rows
        .into_rows();

    // 2. Indexed + cached vs unindexed + uncached equivalence.
    compare_rows(&base_rows, &unindexed_rows, sem)
        .map_err(|d| format!("{ctx}: indexed/cached vs unindexed/uncached mismatch: {d}"))?;

    // 3. Second execution on cached DB (tests plan-cache hit path).
    let cached_hit = indexed_cached
        .query_sql(&q.sql)
        .map_err(|e| format!("{ctx}: cached hit failed: {e}"))?
        .rows
        .into_rows();
    compare_rows(&base_rows, &cached_hit, sem)
        .map_err(|d| format!("{ctx}: cached repeat mismatch: {d}"))?;

    // 4. Auto vs explicit SyntaxOrder DQP equivalence on pinned snapshot.
    let snap = indexed_cached
        .begin_read_transaction()
        .map_err(|e| e.to_string())?;
    let syntax_rows = snap
        .query_sql_with_params_options_with_join_planning(
            &q.sql,
            &[],
            QueryStreamOptions::default(),
            RelationalJoinPlanningDirective::SyntaxOrder,
        )
        .map_err(|e| format!("{ctx}: SyntaxOrder failed: {e}"))?
        .rows
        .into_rows();
    compare_rows(&base_rows, &syntax_rows, sem)
        .map_err(|d| format!("{ctx}: Auto vs SyntaxOrder mismatch: {d}"))?;

    // 5. Algebraic UNION ALL metamorphic laws (using normalized 3-column output (k, v, t)).
    //    Normalize via CTE so VALUES column names (column1, column2, column3) unify cleanly.
    let normalized_sql = format!("WITH _q(k, v, t) AS ({}) SELECT k, v, t FROM _q", q.sql);
    let norm_rows = snap
        .query_sql(&normalized_sql)
        .map_err(|e| format!("{ctx}: CTE wrap failed (`{normalized_sql}`): {e}"))?
        .rows
        .into_rows();
    // Normalize base_rows column names to (k, v, t) if base was bare VALUES.
    let expected_norm: Vec<hawdb::executor::Row> =
        if base_rows.first().is_some_and(|r| r.contains_key("column1")) {
            base_rows
                .iter()
                .map(|r| {
                    BTreeMap::from([
                        ("k".into(), r["column1"].clone()),
                        ("v".into(), r["column2"].clone()),
                        ("t".into(), r["column3"].clone()),
                    ])
                })
                .collect()
        } else {
            base_rows.clone()
        };
    compare_rows(&expected_norm, &norm_rows, ResultSemantics::Bag)
        .map_err(|d| format!("{ctx}: CTE wrap mismatch: {d}"))?;

    // 5a. Derived-table wrapping: SELECT * FROM (Q) AS d.
    let derived_sql = format!(
        "SELECT d.k AS k, d.v AS v, d.t AS t FROM ({}) AS d(k, v, t)",
        q.sql
    );
    let derived_rows = snap
        .query_sql(&derived_sql)
        .map_err(|e| format!("{ctx}: derived wrap failed (`{derived_sql}`): {e}"))?
        .rows
        .into_rows();
    compare_rows(&expected_norm, &derived_rows, ResultSemantics::Bag)
        .map_err(|d| format!("{ctx}: derived wrap mismatch: {d}"))?;

    // 5b. Empty-branch UNION ALL identity (left & right).
    let empty_branch =
        "SELECT r.bucket AS k, r.score AS v, r.tag AS t FROM t_rows AS r WHERE 1 = 0";
    let left_id_sql = format!("({empty_branch}) UNION ALL ({normalized_sql})");
    let right_id_sql = format!("({normalized_sql}) UNION ALL ({empty_branch})");
    for (name, sql) in [
        ("left_empty_id", &left_id_sql),
        ("right_empty_id", &right_id_sql),
    ] {
        let rows = snap
            .query_sql(sql)
            .map_err(|e| format!("{ctx}: {name} failed (`{sql}`): {e}"))?
            .rows
            .into_rows();
        compare_rows(&expected_norm, &rows, ResultSemantics::Bag)
            .map_err(|d| format!("{ctx}: {name} mismatch: {d}"))?;
    }

    // 5c. Self-doubling: (Q) UNION ALL (Q) == 2x bag multiplicity.
    let doubled_sql = format!("({normalized_sql}) UNION ALL ({normalized_sql})");
    let doubled_rows = snap
        .query_sql(&doubled_sql)
        .map_err(|e| format!("{ctx}: self UNION ALL failed: {e}"))?
        .rows
        .into_rows();
    let mut expected_doubled = expected_norm.clone();
    expected_doubled.extend(expected_norm.iter().cloned());
    compare_rows(&expected_doubled, &doubled_rows, ResultSemantics::Bag)
        .map_err(|d| format!("{ctx}: self UNION ALL doubling mismatch: {d}"))?;

    // 6. UNION vs SELECT DISTINCT * FROM ((Q1) UNION ALL (Q2)) equivalence.
    let norm_q2 = format!("WITH _q2(k, v, t) AS ({}) SELECT k, v, t FROM _q2", q2.sql);
    if snap.query_sql(&norm_q2).is_ok() {
        let union_sql = format!("({normalized_sql}) UNION ({norm_q2})");
        let distinct_sql = format!(
            "SELECT DISTINCT u.k AS k, u.v AS v, u.t AS t FROM (({normalized_sql}) UNION ALL ({norm_q2})) AS u"
        );
        let u_rows = snap
            .query_sql(&union_sql)
            .map_err(|e| format!("{ctx}: UNION failed (`{union_sql}`): {e}"))?
            .rows
            .into_rows();
        let d_rows = snap
            .query_sql(&distinct_sql)
            .map_err(|e| format!("{ctx}: DISTINCT over UNION ALL failed (`{distinct_sql}`): {e}"))?
            .rows
            .into_rows();
        compare_rows(&u_rows, &d_rows, ResultSemantics::Bag)
            .map_err(|d| format!("{ctx}: UNION vs DISTINCT(UNION ALL) mismatch: {d}"))?;
    }
    Ok(true)
}

pub(crate) fn run_randomized_compound_fuzz(
    seed: u64,
    query_count: usize,
) -> std::result::Result<(usize, usize), String> {
    let mut indexed_cached = Database::new_with_config(DatabaseConfig {
        max_plan_cache_entries: Some(64),
        ..DatabaseConfig::default()
    });
    let mut unindexed_uncached = Database::new_with_config(DatabaseConfig {
        max_plan_cache_entries: Some(0),
        ..DatabaseConfig::default()
    });
    populate_fixture(&mut indexed_cached, seed, true)?;
    populate_fixture(&mut unindexed_uncached, seed, false)?;

    let mut rng = Rng::new(seed);
    let mut succeeded = 0usize;
    let mut errored = 0usize;
    for idx in 0..query_count {
        let depth = 1 + rng.range(2); // depth 1..=2 compound trees
        let q = gen_compound(&mut rng, depth);
        let q2 = gen_compound(&mut rng, 1);
        if eval_universal_invariants(
            seed,
            idx,
            &q,
            &q2,
            &mut indexed_cached,
            &mut unindexed_uncached,
        )? {
            succeeded += 1;
        } else {
            errored += 1;
        }
    }
    Ok((succeeded, errored))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "reproduces #2348 (compound/derived ORDER BY) and #2349 (parenthesized EXPLAIN / branch-local ORDER BY); un-ignore when fixes land"]
    fn randomized_compound_sql_fuzzer_satisfies_all_universal_invariants() {
        let mut total_ok = 0usize;
        let mut total_err = 0usize;
        for seed in 1..=16_u64 {
            let (ok, err) = run_randomized_compound_fuzz(seed, 24).unwrap_or_else(|err| {
                panic!("randomized compound SQL fuzzer found a bug on seed {seed}: {err}")
            });
            total_ok += ok;
            total_err += err;
        }
        eprintln!("compound_fuzz stats: succeeded={total_ok}, errored={total_err}");
        assert!(
            total_ok >= 300,
            "expected most generated compound queries to execute validly, got ok={total_ok} err={total_err}"
        );
    }
}
