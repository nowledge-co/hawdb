// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! SIMD-scale (>64-row) Cypher columnar filter, SIMD substring search, and
//! Cypher plan-cache differential fuzzing against an independent Rust model
//! and an uncached database.

use super::*;
use hawdb::DatabaseConfig;

#[derive(Clone, Debug)]
struct SimdNode {
    id: i64,
    k: Option<i64>,
    f: Option<f64>,
    s: Option<String>,
    flag: Option<bool>,
}

fn generate_nodes(seed: u64, count: usize) -> Vec<SimdNode> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xd1b5_4a32_d192_ed03;
    let mut next = || {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };
    let long_prefix = format!("{}b", "a".repeat(33));
    let long_mid = format!("{}needle{}", "x".repeat(20), "y".repeat(20));
    let strings: [&str; 12] = [
        "",
        "a",
        "aaaaab",
        "ababa",
        "alpha",
        "ALPHA",
        "beta_gamma",
        "你好世界",
        "café",
        "🚀🎯",
        &long_prefix,
        &long_mid,
    ];
    let mut nodes = Vec::with_capacity(count);
    for id in 0..count as i64 {
        let k = match id % 13 {
            0 => None,
            1 => Some(i64::MIN),
            2 => Some(i64::MAX),
            3 => Some(0),
            4 => Some(-1),
            5 => Some(1),
            _ => Some((next() % 21) as i64 - 10),
        };
        let f = match id % 11 {
            0 => None,
            1 => Some(-0.0),
            2 => Some(0.0),
            3 => Some(-1.5),
            4 => Some(0.5),
            5 => Some(1.0),
            6 => Some(1e100),
            7 => Some(-1e100),
            _ => Some(((next() % 11) as i64 - 5) as f64 * 0.5),
        };
        let s = if id % 9 == 0 {
            None
        } else {
            Some(strings[(next() as usize + id as usize) % strings.len()].to_string())
        };
        let flag = match id % 5 {
            0 => None,
            1 | 2 => Some(true),
            _ => Some(false),
        };
        nodes.push(SimdNode { id, k, f, s, flag });
    }
    nodes
}

fn id_rows(ids: impl IntoIterator<Item = i64>) -> Vec<Row> {
    ids.into_iter()
        .map(|id| row(&[("id", Value::Int(id))]))
        .collect()
}

fn compare_cypher_cached_uncached(
    phase: &str,
    cached: &mut Database,
    uncached: &mut Database,
    query: &str,
    params: &BTreeMap<String, Value>,
    expected: Option<&[Row]>,
) -> std::result::Result<(), String> {
    let left = cached.query_with_params(query, params);
    let right = uncached.query_with_params(query, params);
    match (left, right) {
        (Ok(left_out), Ok(right_out)) => {
            let left_rows = left_out.rows.into_rows();
            let right_rows = right_out.rows.into_rows();
            compare_rows(&left_rows, &right_rows, ResultSemantics::Bag).map_err(|detail| {
                format!("{phase}: cached vs uncached mismatch for `{query}` params={params:?}: {detail}")
            })?;
            if let Some(expected) = expected {
                compare_rows(&left_rows, expected, ResultSemantics::Bag).map_err(|detail| {
                    format!(
                        "{phase}: model mismatch for `{query}` params={params:?}: {detail} (actual={} expected={})",
                        left_rows.len(),
                        expected.len()
                    )
                })?;
            }
            Ok(())
        }
        (Err(left_err), Err(right_err)) => {
            if expected.is_some() {
                return Err(format!(
                    "{phase}: unexpected error for `{query}` params={params:?}: {left_err}"
                ));
            }
            let lc = error_class(&left_err);
            let rc = error_class(&right_err);
            if lc != rc {
                Err(format!(
                    "{phase}: error class mismatch for `{query}` params={params:?}: cached={lc} ({left_err}) vs uncached={rc} ({right_err})"
                ))
            } else {
                Ok(())
            }
        }
        (Ok(left_out), Err(right_err)) => Err(format!(
            "{phase}: cached succeeded ({} rows) while uncached failed ({right_err}) for `{query}` params={params:?}",
            left_out.rows.len()
        )),
        (Err(left_err), Ok(right_out)) => Err(format!(
            "{phase}: cached failed ({left_err}) while uncached succeeded ({} rows) for `{query}` params={params:?}",
            right_out.rows.len()
        )),
    }
}

pub(crate) fn run_simd_and_plan_cache_case(seed: u64) -> std::result::Result<(), String> {
    // 205 nodes spans 3 full 64-row SIMD blocks plus a 13-row scalar tail.
    let nodes = generate_nodes(seed, 205);
    let mut cached = Database::new_with_config(DatabaseConfig {
        max_plan_cache_entries: Some(64),
        ..DatabaseConfig::default()
    });
    let mut uncached = Database::new_with_config(DatabaseConfig {
        max_plan_cache_entries: Some(0),
        ..DatabaseConfig::default()
    });

    // Populate using UNWIND batch for fast setup, keeping some properties missing vs explicit NULL.
    let mut batch_present = Vec::new();
    let mut batch_missing = Vec::new();
    for node in &nodes {
        let mut map = BTreeMap::new();
        map.insert("id".to_string(), Value::Int(node.id));
        if node.id % 26 == 0 {
            // Leave optional properties absent on every 26th node (distinguish missing vs NULL).
            if let Some(s) = &node.s {
                map.insert("s".to_string(), Value::String(s.clone()));
            }
            batch_missing.push(Value::Map(map));
        } else {
            map.insert("k".to_string(), node.k.map_or(Value::Null, Value::Int));
            map.insert("f".to_string(), node.f.map_or(Value::Null, Value::Float));
            map.insert(
                "s".to_string(),
                node.s
                    .as_ref()
                    .map_or(Value::Null, |s| Value::String(s.clone())),
            );
            map.insert(
                "flag".to_string(),
                node.flag.map_or(Value::Null, Value::Bool),
            );
            batch_present.push(Value::Map(map));
        }
    }
    let present_params = BTreeMap::from([("rows".to_string(), Value::List(batch_present))]);
    let missing_params = BTreeMap::from([("rows".to_string(), Value::List(batch_missing))]);
    for db in [&mut cached, &mut uncached] {
        db.query_with_params(
            "UNWIND $rows AS r CREATE (:SimdRow {id: r.id, k: r.k, f: r.f, s: r.s, flag: r.flag})",
            &present_params,
        )
        .map_err(|e| format!("setup present: {e}"))?;
        db.query_with_params(
            "UNWIND $rows AS r CREATE (:SimdRow {id: r.id, s: r.s})",
            &missing_params,
        )
        .map_err(|e| format!("setup missing: {e}"))?;
    }

    // Effective model (accounting for absent properties on id % 26 == 0).
    let effective: Vec<SimdNode> = nodes
        .into_iter()
        .map(|mut node| {
            if node.id % 26 == 0 {
                node.k = None;
                node.f = None;
                node.flag = None;
            }
            node
        })
        .collect();

    let run_checks = |tag: &str,
                      cached: &mut Database,
                      uncached: &mut Database|
     -> std::result::Result<(), String> {
        // 1. SIMD integer range, equality, boundary (i64::MIN/MAX), and negation filters.
        for bound in [i64::MIN, -5, 0, 5, i64::MAX] {
            let params = BTreeMap::from([("b".to_string(), Value::Int(bound))]);
            for (op_name, op_sql, pred) in [
                ("lt", "<", (|v: i64, b: i64| v < b) as fn(i64, i64) -> bool),
                ("le", "<=", |v, b| v <= b),
                ("gt", ">", |v, b| v > b),
                ("ge", ">=", |v, b| v >= b),
                ("eq", "=", |v, b| v == b),
                ("ne", "<>", |v, b| v != b),
            ] {
                let query = format!("MATCH (n:SimdRow) WHERE n.k {op_sql} $b RETURN n.id AS id");
                let expected = id_rows(
                    effective
                        .iter()
                        .filter(|n| n.k.is_some_and(|v| pred(v, bound)))
                        .map(|n| n.id),
                );
                compare_cypher_cached_uncached(
                    &format!("{tag}:int_{op_name}_{bound}"),
                    cached,
                    uncached,
                    &query,
                    &params,
                    Some(&expected),
                )?;
            }
        }

        // Range predicates compare finite floats numerically (both zeros tie).
        // Equality compares stored Value identities, including the sign bit.
        // Keep this model independent of the production comparison helper.
        for bound in [-1e100, -1.5, -0.0, 0.0, 0.5, 1e100] {
            let params = BTreeMap::from([("b".to_string(), Value::Float(bound))]);
            for (op_name, op_sql, pred) in [
                ("lt", "<", (|v: f64, b: f64| v < b) as fn(f64, f64) -> bool),
                ("le", "<=", |v, b| v <= b),
                ("gt", ">", |v, b| v > b),
                ("ge", ">=", |v, b| v >= b),
                ("eq", "=", |v, b| v.total_cmp(&b).is_eq()),
                ("ne", "<>", |v, b| v.total_cmp(&b).is_ne()),
            ] {
                let query = format!("MATCH (n:SimdRow) WHERE n.f {op_sql} $b RETURN n.id AS id");
                let expected = id_rows(
                    effective
                        .iter()
                        .filter(|n| n.f.is_some_and(|v| pred(v, bound)))
                        .map(|n| n.id),
                );
                compare_cypher_cached_uncached(
                    &format!("{tag}:float_{op_name}_{bound:?}"),
                    cached,
                    uncached,
                    &query,
                    &params,
                    Some(&expected),
                )?;
            }
        }

        // 3. SIMD substring search: CONTAINS, STARTS WITH, ENDS WITH, negated, empty, UTF-8, long needles.
        let long_needle = format!("{}b", "a".repeat(16));
        let patterns = [
            "",
            "a",
            "ab",
            "aaab",
            "ALPHA",
            "你好",
            "世界",
            "café",
            "🚀",
            "needle",
            long_needle.as_str(),
            "this_pattern_is_longer_than_most_haystacks_0123456789",
        ];
        for pat in patterns {
            let params = BTreeMap::from([("p".to_string(), Value::String(pat.into()))]);
            for (kind, cypher_op, matcher) in [
                (
                    "contains",
                    "CONTAINS",
                    (|s: &str, p: &str| s.contains(p)) as fn(&str, &str) -> bool,
                ),
                ("starts_with", "STARTS WITH", |s: &str, p: &str| {
                    s.starts_with(p)
                }),
                ("ends_with", "ENDS WITH", |s: &str, p: &str| s.ends_with(p)),
            ] {
                let query = format!("MATCH (n:SimdRow) WHERE n.s {cypher_op} $p RETURN n.id AS id");
                let expected = id_rows(
                    effective
                        .iter()
                        .filter(|n| n.s.as_deref().is_some_and(|s| matcher(s, pat)))
                        .map(|n| n.id),
                );
                compare_cypher_cached_uncached(
                    &format!("{tag}:str_{kind}_{pat:?}"),
                    cached,
                    uncached,
                    &query,
                    &params,
                    Some(&expected),
                )?;

                let neg_query =
                    format!("MATCH (n:SimdRow) WHERE NOT (n.s {cypher_op} $p) RETURN n.id AS id");
                let neg_expected = id_rows(
                    effective
                        .iter()
                        .filter(|n| n.s.as_deref().is_some_and(|s| !matcher(s, pat)))
                        .map(|n| n.id),
                );
                compare_cypher_cached_uncached(
                    &format!("{tag}:str_not_{kind}_{pat:?}"),
                    cached,
                    uncached,
                    &neg_query,
                    &params,
                    Some(&neg_expected),
                )?;
            }
        }

        // Literal CONTAINS / STARTS WITH / ENDS WITH (exercises compile-time constant SIMD path).
        for (label, query, expected) in [
            (
                "lit_contains_aaab",
                "MATCH (n:SimdRow) WHERE n.s CONTAINS 'aaab' RETURN n.id AS id",
                id_rows(
                    effective
                        .iter()
                        .filter(|n| n.s.as_deref().is_some_and(|s| s.contains("aaab")))
                        .map(|n| n.id),
                ),
            ),
            (
                "lit_contains_utf8",
                "MATCH (n:SimdRow) WHERE n.s CONTAINS '你好' RETURN n.id AS id",
                id_rows(
                    effective
                        .iter()
                        .filter(|n| n.s.as_deref().is_some_and(|s| s.contains("你好")))
                        .map(|n| n.id),
                ),
            ),
            (
                "lit_contains_empty",
                "MATCH (n:SimdRow) WHERE n.s CONTAINS '' RETURN n.id AS id",
                id_rows(effective.iter().filter(|n| n.s.is_some()).map(|n| n.id)),
            ),
        ] {
            compare_cypher_cached_uncached(
                &format!("{tag}:{label}"),
                cached,
                uncached,
                query,
                &BTreeMap::new(),
                Some(&expected),
            )?;
        }

        // 4. Compound boolean AND/OR/NOT + NULLs across 64-row SIMD blocks.
        let lo = -3_i64;
        let hi = 4_i64;
        let compound_params = BTreeMap::from([
            ("lo".to_string(), Value::Int(lo)),
            ("hi".to_string(), Value::Int(hi)),
            ("p".to_string(), Value::String("a".into())),
        ]);
        let expected_and = id_rows(
            effective
                .iter()
                .filter(|n| {
                    n.k.is_some_and(|k| k >= lo && k <= hi)
                        && n.s.as_deref().is_some_and(|s| s.contains('a'))
                })
                .map(|n| n.id),
        );
        compare_cypher_cached_uncached(
            &format!("{tag}:compound_and"),
            cached,
            uncached,
            "MATCH (n:SimdRow) WHERE n.k >= $lo AND n.k <= $hi AND n.s CONTAINS $p RETURN n.id AS id",
            &compound_params,
            Some(&expected_and),
        )?;

        let expected_or = id_rows(
            effective
                .iter()
                .filter(|n| {
                    n.k.is_some_and(|k| k < lo)
                        || n.s.as_deref().is_some_and(|s| s.contains('a'))
                        || n.flag == Some(true)
                })
                .map(|n| n.id),
        );
        compare_cypher_cached_uncached(
            &format!("{tag}:compound_or"),
            cached,
            uncached,
            "MATCH (n:SimdRow) WHERE n.k < $lo OR n.s CONTAINS $p OR n.flag = true RETURN n.id AS id",
            &compound_params,
            Some(&expected_or),
        )?;

        // 5. Large IN lists (>16 elements, with and without NULL, positive and negated).
        let base_list: Vec<i64> = (-8..10).step_by(2).chain([i64::MIN, i64::MAX]).collect();
        let list_no_null = Value::List(base_list.iter().copied().map(Value::Int).collect());
        let mut with_null_vec: Vec<Value> = base_list.iter().copied().map(Value::Int).collect();
        with_null_vec.push(Value::Null);
        let list_with_null = Value::List(with_null_vec);

        for (label, list_val, has_null) in [
            ("in_no_null", list_no_null, false),
            ("in_with_null", list_with_null, true),
        ] {
            let params = BTreeMap::from([("xs".to_string(), list_val)]);
            let expected_in = id_rows(
                effective
                    .iter()
                    .filter(|n| n.k.is_some_and(|k| base_list.contains(&k)))
                    .map(|n| n.id),
            );
            compare_cypher_cached_uncached(
                &format!("{tag}:{label}"),
                cached,
                uncached,
                "MATCH (n:SimdRow) WHERE n.k IN $xs RETURN n.id AS id",
                &params,
                Some(&expected_in),
            )?;
            let expected_not_in = id_rows(
                effective
                    .iter()
                    .filter(|n| !has_null && n.k.is_some_and(|k| !base_list.contains(&k)))
                    .map(|n| n.id),
            );
            compare_cypher_cached_uncached(
                &format!("{tag}:not_{label}"),
                cached,
                uncached,
                "MATCH (n:SimdRow) WHERE NOT (n.k IN $xs) RETURN n.id AS id",
                &params,
                Some(&expected_not_in),
            )?;
        }

        // 6. Plan-cache parameter-type polymorphism on identical Cypher strings.
        let poly_query = "MATCH (n:SimdRow) WHERE n.k = $v RETURN n.id AS id";
        for v in [
            Value::Int(0),
            Value::Float(0.0),
            Value::Float(-0.0),
            Value::Null,
            Value::String("0".into()),
            Value::Bool(false),
            Value::Int(1),
        ] {
            let params = BTreeMap::from([("v".to_string(), v)]);
            compare_cypher_cached_uncached(
                &format!("{tag}:poly_eq"),
                cached,
                uncached,
                poly_query,
                &params,
                None,
            )?;
        }
        let poly_str = "MATCH (n:SimdRow) WHERE n.s CONTAINS $p RETURN n.id AS id";
        for p in [
            Value::String("a".into()),
            Value::Null,
            Value::Int(1),
            Value::String("你好".into()),
        ] {
            let params = BTreeMap::from([("p".to_string(), p)]);
            compare_cypher_cached_uncached(
                &format!("{tag}:poly_contains"),
                cached,
                uncached,
                poly_str,
                &params,
                None,
            )?;
        }
        Ok(())
    };

    // Pass 1: Unindexed scan (hits full columnar SIMD scan).
    run_checks("unindexed", &mut cached, &mut uncached)?;

    // Pass 2: Add secondary property indexes and re-run exact same Cypher strings (tests plan-cache invalidation + indexed vs columnar paths).
    for ddl in [
        "CREATE INDEX ON :SimdRow(k)",
        "CREATE INDEX ON :SimdRow(f)",
        "CREATE INDEX ON :SimdRow(s)",
    ] {
        for db in [&mut cached, &mut uncached] {
            db.query(ddl)
                .map_err(|e| format!("index ddl `{ddl}`: {e}"))?;
        }
    }
    run_checks("indexed", &mut cached, &mut uncached)?;

    // Pass 3: Rolled-back mutation inside transaction must not poison cached Cypher plans.
    {
        let mut tx_c = cached.begin_transaction().map_err(|e| e.to_string())?;
        let mut tx_u = uncached.begin_transaction().map_err(|e| e.to_string())?;
        let mut_cypher = "MATCH (n:SimdRow) WHERE n.id < 10 SET n.k = 999";
        let _ = tx_c.query(mut_cypher).map_err(|e| e.to_string())?;
        let _ = tx_u.query(mut_cypher).map_err(|e| e.to_string())?;
        let rc = tx_c
            .query("MATCH (n:SimdRow) WHERE n.k = 999 RETURN n.id AS id")
            .map_err(|e| e.to_string())?
            .rows
            .into_rows();
        let ru = tx_u
            .query("MATCH (n:SimdRow) WHERE n.k = 999 RETURN n.id AS id")
            .map_err(|e| e.to_string())?
            .rows
            .into_rows();
        compare_rows(&rc, &ru, ResultSemantics::Bag)?;
        tx_c.rollback();
        tx_u.rollback();
    }
    run_checks("post_rollback", &mut cached, &mut uncached)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cypher_simd_columnar_substring_and_plan_cache_match_model() {
        for seed in [1, 7, 42] {
            run_simd_and_plan_cache_case(seed).unwrap_or_else(|err| {
                panic!("cypher SIMD/plan-cache oracle failed for seed {seed}: {err}")
            });
        }
    }
}
