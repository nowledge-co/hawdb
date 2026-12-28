// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Differential fuzz oracle for PostgreSQL 18.0 JSON operators (`->`, `->>`) and
//! functions (`json_extract_path`, `json_extract_path_text`, `json_typeof`,
//! `json_array_length`), checking HawDB against an independent `serde_json`
//! PostgreSQL-18.0 reference model.

use hawdb::{Database, Value};
use serde_json::{Map, Value as Json};
use std::collections::BTreeMap;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x517c_c1b7_2722_0a95)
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

const KEYS: &[&str] = &[
    "a", "b", "role", "usage", "a.b", "x\"y", "empty", "arr", "nested", "0", "-1", "+1", " 1", "1 ",
];

const STRINGS: &[&str] = &[
    "",
    "assistant",
    "user",
    "tool_use",
    "line1\nline2",
    "quote\"slash\\",
    "中文😀",
    "42",
    "null",
    "true",
];

fn random_json(rng: &mut Rng, depth: usize) -> Json {
    if depth == 0 {
        return match rng.range(6) {
            0 => Json::Null,
            1 => Json::Bool(rng.range(2) == 0),
            2 => Json::from((rng.next() as i64 % 201) - 100),
            3 => {
                let whole = (rng.next() as i64 % 21) - 10;
                let frac = (rng.next() % 100) as f64 / 100.0;
                Json::from(whole as f64 + frac)
            }
            _ => Json::String(STRINGS[rng.range(STRINGS.len())].to_owned()),
        };
    }
    match rng.range(5) {
        0 => {
            let len = rng.range(5);
            let mut arr = Vec::with_capacity(len);
            for _ in 0..len {
                arr.push(random_json(rng, depth - 1));
            }
            Json::Array(arr)
        }
        1 | 2 => {
            let len = rng.range(5);
            let mut obj = Map::new();
            for _ in 0..len {
                let key = KEYS[rng.range(KEYS.len())].to_owned();
                obj.insert(key, random_json(rng, depth - 1));
            }
            Json::Object(obj)
        }
        _ => random_json(rng, 0),
    }
}

#[derive(Clone)]
enum Step {
    Field(&'static str),
    Index(i64),
}

fn pg_typeof(value: &Json) -> &'static str {
    match value {
        Json::Null => "null",
        Json::Bool(_) => "boolean",
        Json::Number(_) => "number",
        Json::String(_) => "string",
        Json::Array(_) => "array",
        Json::Object(_) => "object",
    }
}

fn pg_array_index(index: i64, len: usize) -> Option<usize> {
    if index >= 0 {
        usize::try_from(index).ok().filter(|&i| i < len)
    } else {
        let resolved = len as i128 + i128::from(index);
        (resolved >= 0)
            .then(|| usize::try_from(resolved).ok())
            .flatten()
            .filter(|&i| i < len)
    }
}

fn ref_extract_steps<'a>(root: &'a Json, steps: &[Step]) -> Option<&'a Json> {
    let mut cur = root;
    for step in steps {
        cur = match (cur, step) {
            (Json::Object(map), Step::Field(k)) => map.get(*k)?,
            (Json::Array(arr), Step::Index(i)) => arr.get(pg_array_index(*i, arr.len())?)?,
            _ => return None,
        };
    }
    Some(cur)
}

fn ref_parse_pg_array_index(elem: &str) -> Option<i64> {
    let bytes = elem.as_bytes();
    let start = bytes
        .iter()
        .position(|&b| !matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c))?;
    let rest = &bytes[start..];
    let digits = match rest.first()? {
        b'+' | b'-' => &rest[1..],
        _ => rest,
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    elem[start..].parse::<i32>().ok().map(i64::from)
}

fn ref_extract_path<'a>(root: &'a Json, elems: &[String]) -> Option<&'a Json> {
    let mut cur = root;
    for elem in elems {
        cur = match cur {
            Json::Object(map) => map.get(elem)?,
            Json::Array(arr) => {
                let idx = ref_parse_pg_array_index(elem)?;
                arr.get(pg_array_index(idx, arr.len())?)?
            }
            _ => return None,
        };
    }
    Some(cur)
}

fn ref_format(value: Option<&Json>, as_text: bool) -> Value {
    let Some(value) = value else {
        return Value::Null;
    };
    if !as_text {
        return Value::String(serde_json::to_string(value).expect("valid JSON value"));
    }
    match value {
        Json::Null => Value::Null,
        Json::String(s) => Value::String(s.clone()),
        other => Value::String(serde_json::to_string(other).expect("valid JSON value")),
    }
}

fn sql_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub(crate) fn run_postgres_json_differential_case(seed: u64) -> Result<(), String> {
    let mut rng = Rng::new(seed);
    let mut db = Database::new();
    db.query_sql("CREATE TABLE json_fuzz (id BIGINT PRIMARY KEY, body TEXT)")
        .map_err(|e| format!("create table failed: {e}"))?;

    let row_count = 6 + rng.range(7);
    let mut docs: BTreeMap<i64, Option<Json>> = BTreeMap::new();
    for id in 0..row_count as i64 {
        if rng.range(6) == 0 {
            db.query_sql_with_params(
                "INSERT INTO json_fuzz (id, body) VALUES ($1, NULL)",
                &[Value::Int(id)],
            )
            .map_err(|e| format!("insert null failed: {e}"))?;
            docs.insert(id, None);
        } else {
            let doc = random_json(&mut rng, 3);
            let encoded = serde_json::to_string(&doc).expect("valid JSON");
            db.query_sql_with_params(
                "INSERT INTO json_fuzz (id, body) VALUES ($1, $2)",
                &[Value::Int(id), Value::String(encoded)],
            )
            .map_err(|e| format!("insert json failed: {e}"))?;
            docs.insert(id, Some(doc));
        }
    }

    // 1. Check json_typeof across all rows (including NULL).
    let typeof_out = db
        .query_sql("SELECT id, json_typeof(body) AS t FROM json_fuzz ORDER BY id")
        .map_err(|e| format!("json_typeof query failed: {e}"))?;
    for row in typeof_out.rows.iter() {
        let Value::Int(id) = row.get("id").cloned().unwrap_or(Value::Null) else {
            return Err("missing id".into());
        };
        let actual = row.get("t").cloned().unwrap_or(Value::Null);
        let expected = match docs.get(&id).and_then(Option::as_ref) {
            None => Value::Null,
            Some(doc) => Value::String(pg_typeof(doc).to_owned()),
        };
        if actual != expected {
            return Err(format!(
                "json_typeof mismatch for id={id}: actual={actual:?} expected={expected:?}"
            ));
        }
    }

    // 2. Check random chained `->` / `->>` expressions and differential equivalence with
    //    `json_extract_path` / `json_extract_path_text`, plus WHERE filtering.
    for trial in 0..10 {
        let depth = 1 + rng.range(3);
        let mut steps = Vec::with_capacity(depth);
        let mut path_elems = Vec::with_capacity(depth);
        for _ in 0..depth {
            if rng.range(2) == 0 {
                let key = KEYS[rng.range(KEYS.len())];
                steps.push(Step::Field(key));
                path_elems.push(key.to_owned());
            } else {
                let idx = (rng.next() as i64 % 9) - 4;
                steps.push(Step::Index(idx));
                path_elems.push(idx.to_string());
            }
        }
        let as_text = trial % 2 == 0;
        let mut arrow_expr = "body".to_owned();
        for (i, step) in steps.iter().enumerate() {
            let op = if i + 1 == steps.len() && as_text {
                "->>"
            } else {
                "->"
            };
            match step {
                Step::Field(k) => arrow_expr.push_str(&format!(" {op} {}", sql_quote(k))),
                Step::Index(idx) => arrow_expr.push_str(&format!(" {op} {idx}")),
            }
        }
        let path_fn = if as_text {
            "json_extract_path_text"
        } else {
            "json_extract_path"
        };
        let path_args = path_elems
            .iter()
            .map(|e| sql_quote(e))
            .collect::<Vec<_>>()
            .join(", ");
        let path_expr = format!("{path_fn}(body, {path_args})");

        let sql =
            format!("SELECT id, {arrow_expr} AS a, {path_expr} AS p FROM json_fuzz ORDER BY id");
        let out = db
            .query_sql(&sql)
            .map_err(|e| format!("query `{sql}` failed: {e}"))?;
        let mut expected_non_null_ids = Vec::new();
        for row in out.rows.iter() {
            let Value::Int(id) = row.get("id").cloned().unwrap_or(Value::Null) else {
                return Err("missing id".into());
            };
            let actual_arrow = row.get("a").cloned().unwrap_or(Value::Null);
            let actual_path = row.get("p").cloned().unwrap_or(Value::Null);
            let doc = docs.get(&id).and_then(Option::as_ref);
            let expected_arrow =
                ref_format(doc.and_then(|d| ref_extract_steps(d, &steps)), as_text);
            let expected_path =
                ref_format(doc.and_then(|d| ref_extract_path(d, &path_elems)), as_text);
            if actual_arrow != expected_arrow {
                return Err(format!(
                    "arrow mismatch on `{sql}` id={id} doc={doc:?}: actual={actual_arrow:?} expected={expected_arrow:?}"
                ));
            }
            if actual_path != expected_path {
                return Err(format!(
                    "path mismatch on `{sql}` id={id} doc={doc:?}: actual={actual_path:?} expected={expected_path:?}"
                ));
            }
            if !matches!(expected_arrow, Value::Null) {
                expected_non_null_ids.push(id);
            }
        }

        // Cross-check WHERE IS NOT NULL streaming predicate against projection model.
        let where_sql =
            format!("SELECT id FROM json_fuzz WHERE {arrow_expr} IS NOT NULL ORDER BY id");
        let where_out = db
            .query_sql(&where_sql)
            .map_err(|e| format!("where query `{where_sql}` failed: {e}"))?;
        let actual_ids = where_out
            .rows
            .iter()
            .filter_map(|r| match r.get("id") {
                Some(Value::Int(id)) => Some(*id),
                _ => None,
            })
            .collect::<Vec<_>>();
        if actual_ids != expected_non_null_ids {
            return Err(format!(
                "WHERE IS NOT NULL mismatch on `{where_sql}`: actual={actual_ids:?} expected={expected_non_null_ids:?}"
            ));
        }
    }

    // 3. Check json_array_length on arrays vs PostgreSQL 18.0 object/scalar errors.
    for (id, doc) in &docs {
        let Some(doc) = doc else {
            continue;
        };
        let res = db.query_sql_with_params(
            "SELECT json_array_length(body) AS len FROM json_fuzz WHERE id = $1",
            &[Value::Int(*id)],
        );
        match doc {
            Json::Array(arr) => {
                let out = res.map_err(|e| format!("json_array_length failed on array: {e}"))?;
                if out.rows[0].get("len") != Some(&Value::Int(arr.len() as i64)) {
                    return Err(format!("json_array_length wrong for id={id}"));
                }
            }
            Json::Object(_) => {
                let err = res.expect_err("object must fail json_array_length");
                if !err
                    .to_string()
                    .contains("cannot get array length of a non-array")
                {
                    return Err(format!("unexpected object array_length error: {err}"));
                }
            }
            _ => {
                let err = res.expect_err("scalar must fail json_array_length");
                if !err
                    .to_string()
                    .contains("cannot get array length of a scalar")
                {
                    return Err(format!("unexpected scalar array_length error: {err}"));
                }
            }
        }
    }

    // 4. Verify PostgreSQL 18.0 strtoint array path rules vs literal object keys.
    for (doc, elem, expected) in [
        ("[10,20]", "+1", Value::String("20".into())),
        ("[10,20]", " 1", Value::String("20".into())),
        ("[10,20]", "\t-1", Value::String("20".into())),
        ("[10,20]", "1 ", Value::Null),
        ("[10,20]", "+1 ", Value::Null),
        ("[10,20]", "+ 1", Value::Null),
        ("[10,20]", "2147483648", Value::Null),
        (
            r#"{"+1":"literal_plus"," 1":"literal_space","1 ":"literal_trail"}"#,
            "+1",
            Value::String("literal_plus".into()),
        ),
        (
            r#"{"+1":"literal_plus"," 1":"literal_space","1 ":"literal_trail"}"#,
            " 1",
            Value::String("literal_space".into()),
        ),
        (
            r#"{"+1":"literal_plus"," 1":"literal_space","1 ":"literal_trail"}"#,
            "1 ",
            Value::String("literal_trail".into()),
        ),
        (r#"{"1":"plain"}"#, "+1", Value::Null),
    ] {
        let out = db
            .query_sql_with_params(
                "SELECT json_extract_path_text($1, $2) AS v",
                &[Value::String(doc.into()), Value::String(elem.into())],
            )
            .map_err(|e| format!("path edge-case query failed for {doc} / {elem:?}: {e}"))?;
        let actual = out.rows[0].get("v").cloned().unwrap_or(Value::Null);
        if actual != expected {
            return Err(format!(
                "strtoint path mismatch for doc={doc} elem={elem:?}: actual={actual:?} expected={expected:?}"
            ));
        }
    }

    // 5. Verify escaped \u0000 fails across all extraction paths (including raw ->,
    //    json_extract_path, and unselected sibling values) while validation-only
    //    callers and literal \\u0000 succeed.
    for (sql, doc) in [
        ("SELECT $1 -> 'k' AS v", r#"{"k":"\u0000"}"#),
        ("SELECT $1 ->> 'k' AS v", r#"{"k":"\u0000"}"#),
        (
            "SELECT json_extract_path($1, 'k') AS v",
            r#"{"k":"\u0000"}"#,
        ),
        (
            "SELECT json_extract_path_text($1, 'k') AS v",
            r#"{"k":"\u0000"}"#,
        ),
        ("SELECT $1 ->> 'k' AS v", r#"{"k":1,"other":"\u0000"}"#),
    ] {
        let nul_err = db.query_sql_with_params(sql, &[Value::String(doc.into())]);
        match nul_err {
            Err(err)
                if err
                    .to_string()
                    .contains("unsupported Unicode escape sequence") => {}
            other => {
                return Err(format!(
                    "expected \\u0000 refusal on `{sql}` ({doc}), got {other:?}"
                ));
            }
        }
    }
    for (sql, expected) in [
        (
            "SELECT $1 -> 'k' AS v",
            Value::String(r#""\\u0000""#.into()),
        ),
        ("SELECT $1 ->> 'k' AS v", Value::String(r"\u0000".into())),
        (
            "SELECT json_extract_path_text($1, 'k') AS v",
            Value::String(r"\u0000".into()),
        ),
    ] {
        let lit = db
            .query_sql_with_params(sql, &[Value::String(r#"{"k":"\\u0000"}"#.into())])
            .map_err(|e| format!("literal \\\\u0000 control failed on `{sql}`: {e}"))?;
        if lit.rows[0].get("v") != Some(&expected) {
            return Err(format!(
                "literal \\\\u0000 mismatch on `{sql}`: {:?}",
                lit.rows[0].get("v")
            ));
        }
    }

    // 6. Verify malformed JSON fails closed with PostgreSQL error text.
    let bad = db.query_sql("SELECT '{bad' -> 'a'");
    match bad {
        Err(err)
            if err
                .to_string()
                .contains("invalid input syntax for type json") =>
        {
            Ok(())
        }
        other => Err(format!("expected malformed JSON refusal, got {other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_json_differential_fuzz_matches_pg18_reference_across_seeds() {
        for seed in 1..=32 {
            run_postgres_json_differential_case(seed).unwrap();
        }
    }
}
