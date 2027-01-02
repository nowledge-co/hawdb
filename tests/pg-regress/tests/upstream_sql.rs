// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Execute unchanged upstream queries against HawDB, using checked-in PostgreSQL
//! expected output. No reference server, libpq, environment or subprocess is used.

use std::fs;
use std::path::Path;

use hawdb::{Database, HawDBError, Value};
use serde::Deserialize;

#[path = "../src/suite.rs"]
mod suite;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Expectations {
    cases: Vec<Expectation>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Expectation {
    id: String,
    source: suite::Range,
    #[serde(default)]
    kinds: Vec<Kind>,
    #[serde(default)]
    fixture_key: bool,
    #[serde(default)]
    error: Option<ExpectedError>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedError {
    upstream: String,
    hawdb: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Int,
    NullableInt,
    Text,
    JsonText,
    NullableJsonText,
}

// Only the bounded integer/ASCII-word fixtures selected below use this decoder.
// Aligned psql output cannot distinguish blank strings from NULL, or preserve
// arbitrary surrounding text whitespace. Do not extend this decoder to those
// text cases. Only an explicitly nullable integer can decode a blank cell.
fn expected_table(text: &str, kinds: &[Kind]) -> (Vec<String>, Vec<Vec<Value>>) {
    let mut lines = text.lines();
    let columns = lines
        .next()
        .expect("expected header")
        .split('|')
        .map(|name| name.trim().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(columns.len(), kinds.len());
    assert!(columns.iter().all(|name| !name.is_empty()));
    let separator = lines.next().expect("expected table separator");
    assert!(separator.chars().all(|c| matches!(c, '-' | '+')));
    assert_eq!(separator.split('+').count(), columns.len());
    let mut body = lines.collect::<Vec<_>>();
    let footer = body.pop().expect("expected row count");
    let rows = body
        .iter()
        .map(|line| {
            let cells = line.split('|').map(str::trim).collect::<Vec<_>>();
            assert_eq!(cells.len(), kinds.len());
            cells
                .iter()
                .zip(kinds)
                .map(|(cell, kind)| match kind {
                    Kind::NullableInt if cell.is_empty() => Value::Null,
                    Kind::Int | Kind::NullableInt => {
                        Value::Int(cell.parse().expect("expected integer cell"))
                    }
                    Kind::Text => {
                        assert!(!cell.is_empty() && cell.bytes().all(|c| c.is_ascii_alphabetic()));
                        Value::String((*cell).to_owned())
                    }
                    Kind::JsonText => {
                        assert!(!cell.is_empty());
                        Value::String((*cell).to_owned())
                    }
                    Kind::NullableJsonText if cell.is_empty() => Value::Null,
                    Kind::NullableJsonText => Value::String((*cell).to_owned()),
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let suffix = if rows.len() == 1 { "row" } else { "rows" };
    assert_eq!(footer, format!("({} {suffix})", rows.len()));
    (columns, rows)
}

fn upstream_case(id: &str) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    // Validate every upstream checksum and exact SQL source range before use.
    let suite = suite::Suite::load(root).unwrap();
    let expectations: Expectations =
        serde_json::from_slice(&fs::read(root.join("data/hawdb-expectations.json")).unwrap())
            .unwrap();
    assert_eq!(expectations.cases.len(), 56);
    let expected = expectations
        .cases
        .iter()
        .find(|case| case.id == id)
        .unwrap();
    let selected = suite.select(&root.join("data/schedule"), id).unwrap();
    let case = selected.iter().find(|case| case.id == id).unwrap();
    assert!(case.unsupported.is_none());
    let (query, setup) = case.steps.split_last().unwrap();
    assert!(
        query.execute_sql.is_none(),
        "upstream query must be unchanged"
    );
    assert!(suite.sources.iter().any(|s| s.file == expected.source.file));
    let output = fs::read_to_string(root.join(&expected.source.file)).unwrap();
    let lines = output.split_inclusive('\n').collect::<Vec<_>>();
    let block = lines[expected.source.first_line - 1..expected.source.last_line].concat();
    let result = block
        .strip_prefix(&query.sql)
        .expect("expected output must echo this exact upstream query")
        .strip_prefix('\n')
        .unwrap();

    let mut database = Database::new();
    for step in setup {
        database
            .query_sql(step.execute_sql.as_deref().unwrap_or(&step.sql))
            .unwrap_or_else(|error| panic!("{id}: fixture failed: {error}"));
    }
    let actual = database.query_sql(&query.sql);
    if let Some(error) = &expected.error {
        assert_eq!(result.lines().next().unwrap(), error.upstream);
        assert!(expected.kinds.is_empty() && !expected.fixture_key);
        let HawDBError::Semantic(message) = actual.unwrap_err() else {
            panic!("{id}: expected a typed ungrouped-column semantic error");
        };
        assert_eq!(message, error.hawdb, "{id}");
        return;
    }
    let actual = actual.unwrap_or_else(|error| panic!("{id}: {error}"));
    let (columns, mut expected_rows) = expected_table(result, &expected.kinds);
    let mut actual_columns = actual.schema().columns().to_vec();
    let mut actual_rows = actual.value_rows().map(<[_]>::to_vec).collect::<Vec<_>>();
    if expected.fixture_key {
        // The additional mandatory key is a documented fixture adaptation.
        // Remove only that exact leading column; retain all upstream values,
        // row multiplicity and any unexpected schema differences.
        assert_eq!(actual_columns.remove(0), "_test_id");
        for row in &mut actual_rows {
            assert!(matches!(row.remove(0), Value::Int(_)));
        }
    }
    if query.compare_column_names {
        assert_eq!(actual_columns, columns, "{id}: result columns");
    } else {
        assert_eq!(actual_columns.len(), columns.len(), "{id}: column count");
    }
    if !query.ordered {
        actual_rows.sort_by_cached_key(|row| format!("{row:?}"));
        expected_rows.sort_by_cached_key(|row| format!("{row:?}"));
    }
    assert_eq!(actual_rows, expected_rows, "{id}: upstream expected rows");
}

macro_rules! regression {
    ($name:ident, $id:literal) => {
        #[test]
        fn $name() {
            upstream_case($id);
        }
    };
}

regression!(int8_eq_int8, "adapted/int8/comparison-0");
regression!(int8_ne_int8, "adapted/int8/comparison-1");
regression!(int8_lt_int8, "adapted/int8/comparison-2");
regression!(int8_gt_int8, "adapted/int8/comparison-3");
regression!(int8_le_int8, "adapted/int8/comparison-4");
regression!(int8_ge_int8, "adapted/int8/comparison-5");
regression!(int8_eq_int4, "adapted/int8/comparison-6");
regression!(int8_ne_int4, "adapted/int8/comparison-7");
regression!(int8_lt_int4, "adapted/int8/comparison-8");
regression!(int8_gt_int4, "adapted/int8/comparison-9");
regression!(int8_le_int4, "adapted/int8/comparison-10");
regression!(int8_ge_int4, "adapted/int8/comparison-11");
regression!(having_min_max_equal, "adapted/select_having/min-max-equal");
regression!(having_min_max_less, "adapted/select_having/min-max-less");
regression!(
    having_ungrouped_projection,
    "adapted/select_having/ungrouped-projection-error"
);
regression!(
    having_ungrouped_predicate,
    "adapted/select_having/ungrouped-having-error"
);
regression!(
    having_constant_false,
    "adapted/select_having/constant-false"
);
regression!(having_constant_true, "adapted/select_having/constant-true");
regression!(
    non_projected_order_key,
    "adapted/select_implicit/non-projected-order-key"
);

regression!(fromless_in_match, "subselect/fromless-in-match");
regression!(fromless_not_in_match, "subselect/fromless-not-in-match");
regression!(fromless_in_miss, "subselect/fromless-in-miss");
regression!(subselect_constant, "adapted/subselect/constant-membership");
regression!(
    subselect_uncorrelated,
    "adapted/subselect/uncorrelated-membership"
);
regression!(subselect_nested, "adapted/subselect/nested-membership");
regression!(
    subselect_correlated,
    "adapted/subselect/correlated-membership"
);
regression!(recursive_with_sum, "with/recursive-sum");
regression!(subselect_row_null, "adapted/subselect/row-not-in-null");
regression!(subselect_empty_null, "adapted/subselect/empty-not-in-null");

regression!(
    subselect_exists_or_correlation,
    "adapted/subselect/exists-or-correlation"
);

regression!(nested_cte_shadowing, "with/nested-cte-shadowing");

regression!(derived_select, "subselect/derived-select");
regression!(
    parenthesized_derived_select,
    "subselect/parenthesized-derived-select"
);

regression!(json_array_length_nonempty, "json/array-length-nonempty");
regression!(json_array_length_empty, "json/array-length-empty");
regression!(
    json_array_length_object_error,
    "json/array-length-object-error"
);
regression!(
    json_array_length_scalar_error,
    "json/array-length-scalar-error"
);
regression!(json_extract_path_string, "json/extract-path-string");
regression!(json_extract_path_object, "json/extract-path-object");
regression!(
    json_extract_path_text_string,
    "json/extract-path-text-string"
);
regression!(
    json_extract_path_text_object,
    "json/extract-path-text-object"
);
regression!(
    json_arrow_missing_scalar,
    "adapted/json/arrow-missing-scalar"
);
regression!(json_arrow_missing_array, "adapted/json/arrow-missing-array");
regression!(
    json_arrow_missing_object,
    "adapted/json/arrow-missing-object"
);
regression!(json_arrow_field2, "adapted/json/arrow-field2");
regression!(json_arrow_text_field2, "adapted/json/arrow-text-field2");
regression!(
    json_arrow_index_on_scalar,
    "adapted/json/arrow-index-on-scalar"
);
regression!(json_arrow_array_index, "adapted/json/arrow-array-index");
regression!(
    json_arrow_array_negative,
    "adapted/json/arrow-array-negative"
);
regression!(
    json_arrow_index_on_object,
    "adapted/json/arrow-index-on-object"
);
regression!(
    json_arrow_text_array_index,
    "adapted/json/arrow-text-array-index"
);
regression!(
    json_arrow_text_array_nested_array,
    "adapted/json/arrow-text-array-nested-array"
);
regression!(
    json_arrow_text_array_nested_object,
    "adapted/json/arrow-text-array-nested-object"
);
regression!(json_arrow_text_field4, "adapted/json/arrow-text-field4");
regression!(json_arrow_text_field5, "adapted/json/arrow-text-field5");
regression!(json_arrow_text_field6, "adapted/json/arrow-text-field6");

#[test]
fn json_extract_path_array_strtoint_semantics() {
    // PostgreSQL 18.0 jsonfuncs.c uses strtoint(path_elems[i], &endptr, 10)
    // with full end-pointer consumption for array path elements, while object
    // keys remain strictly literal.
    let mut database = Database::new();
    for (doc, path, expected) in [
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
        let out = database
            .query_sql_with_params(
                "SELECT json_extract_path_text($1, $2) AS v",
                &[Value::String(doc.into()), Value::String(path.into())],
            )
            .unwrap_or_else(|err| panic!("doc={doc} path={path:?}: {err}"));
        let actual = out
            .value_rows()
            .next()
            .and_then(|row| row.first().cloned())
            .unwrap_or(Value::Null);
        assert_eq!(actual, expected, "doc={doc} path={path:?}");
    }
}

#[test]
fn json_extraction_rejects_unicode_nul_escape_whole_document() {
    // PostgreSQL 18.0 get_worker (src/backend/utils/adt/jsonfuncs.c#L1103-L1117)
    // enables escape processing (need_escapes = true) independently of
    // normalize_results, so `->`, `->>`, `json_extract_path`, and
    // `json_extract_path_text` all reject `\u0000` anywhere in the document
    // (including unselected sibling values), while validation-only callers
    // (`json_typeof`, `json_array_length`) and literal `\\u0000` succeed.
    let mut database = Database::new();
    let nul_doc = r#"{"k":"\u0000"}"#;
    let unselected_nul_doc = r#"{"k":1,"other":"\u0000"}"#;
    let literal_doc = r#"{"k":"\\u0000"}"#;

    for (sql, doc) in [
        ("SELECT $1 -> 'k' AS v", nul_doc),
        ("SELECT $1 ->> 'k' AS v", nul_doc),
        ("SELECT json_extract_path($1, 'k') AS v", nul_doc),
        ("SELECT json_extract_path_text($1, 'k') AS v", nul_doc),
        ("SELECT $1 ->> 'k' AS v", unselected_nul_doc),
        ("SELECT $1 -> 'k' AS v", unselected_nul_doc),
    ] {
        let err = database
            .query_sql_with_params(sql, &[Value::String(doc.into())])
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("unsupported Unicode escape sequence"),
            "{sql} on {doc}: {err}"
        );
    }

    let typeof_out = database
        .query_sql_with_params(
            "SELECT json_typeof($1) AS v",
            &[Value::String(nul_doc.into())],
        )
        .unwrap();
    assert_eq!(
        typeof_out
            .value_rows()
            .next()
            .and_then(|row| row.first().cloned()),
        Some(Value::String("object".into()))
    );
    let len_out = database
        .query_sql_with_params(
            "SELECT json_array_length($1) AS v",
            &[Value::String(r#"["\u0000"]"#.into())],
        )
        .unwrap();
    assert_eq!(
        len_out
            .value_rows()
            .next()
            .and_then(|row| row.first().cloned()),
        Some(Value::Int(1))
    );

    for (sql, expected) in [
        (
            "SELECT $1 -> 'k' AS v",
            Value::String(r#""\\u0000""#.into()),
        ),
        ("SELECT $1 ->> 'k' AS v", Value::String(r"\u0000".into())),
        (
            "SELECT json_extract_path($1, 'k') AS v",
            Value::String(r#""\\u0000""#.into()),
        ),
        (
            "SELECT json_extract_path_text($1, 'k') AS v",
            Value::String(r"\u0000".into()),
        ),
    ] {
        let ok = database
            .query_sql_with_params(sql, &[Value::String(literal_doc.into())])
            .unwrap();
        assert_eq!(
            ok.value_rows().next().and_then(|row| row.first().cloned()),
            Some(expected),
            "{sql}"
        );
    }
}

#[test]
fn window_functions_match_pg18() {
    let mut database = Database::new();
    database
        .query_sql(
            "CREATE TABLE empsalary (
                depname TEXT,
                empno BIGINT PRIMARY KEY,
                salary BIGINT
            )",
        )
        .unwrap();
    database
        .query_sql(
            "INSERT INTO empsalary VALUES
                ('develop', 11, 5200),
                ('develop', 7, 4200),
                ('develop', 9, 4500),
                ('develop', 8, 6000),
                ('develop', 10, 5200),
                ('personnel', 5, 3500),
                ('personnel', 2, 3900),
                ('sales', 3, 4800),
                ('sales', 1, 5000),
                ('sales', 4, 4800)",
        )
        .unwrap();

    // Classic PostgreSQL window.sql parity check (depname, empno, salary, rank, dense_rank, row_number)
    let ranked = database
        .query_sql(
            "SELECT
                depname,
                empno,
                salary,
                RANK() OVER (PARTITION BY depname ORDER BY salary DESC) AS rk,
                DENSE_RANK() OVER (PARTITION BY depname ORDER BY salary DESC) AS drk,
                ROW_NUMBER() OVER (PARTITION BY depname ORDER BY salary DESC, empno ASC) AS rn
             FROM empsalary
             ORDER BY depname ASC, rn ASC",
        )
        .unwrap();
    let got: Vec<(String, i64, i64, i64, i64, i64)> = ranked
        .value_rows()
        .map(|r| match (&r[0], &r[1], &r[2], &r[3], &r[4], &r[5]) {
            (
                Value::String(d),
                Value::Int(e),
                Value::Int(s),
                Value::Int(rk),
                Value::Int(drk),
                Value::Int(rn),
            ) => (d.clone(), *e, *s, *rk, *drk, *rn),
            other => panic!("unexpected row {other:?}"),
        })
        .collect();
    assert_eq!(
        got,
        vec![
            ("develop".into(), 8, 6000, 1, 1, 1),
            ("develop".into(), 10, 5200, 2, 2, 2),
            ("develop".into(), 11, 5200, 2, 2, 3),
            ("develop".into(), 9, 4500, 4, 3, 4),
            ("develop".into(), 7, 4200, 5, 4, 5),
            ("personnel".into(), 2, 3900, 1, 1, 1),
            ("personnel".into(), 5, 3500, 2, 2, 2),
            ("sales".into(), 1, 5000, 1, 1, 1),
            ("sales".into(), 3, 4800, 2, 2, 2),
            ("sales".into(), 4, 4800, 2, 2, 3),
        ]
    );

    // LAG/LEAD with negative offset & defaults (PostgreSQL 18.0 window.sql semantics)
    let lag_lead = database
        .query_sql(
            "SELECT
                empno,
                LAG(salary, 1, 0) OVER (PARTITION BY depname ORDER BY empno) AS prev_sal,
                LEAD(salary, 1) OVER (PARTITION BY depname ORDER BY empno) AS next_sal,
                LAG(salary, -1, -1) OVER (PARTITION BY depname ORDER BY empno) AS neg_lag
             FROM empsalary
             WHERE depname = 'sales'
             ORDER BY empno ASC",
        )
        .unwrap();
    let sales: Vec<(i64, i64, Option<i64>, i64)> = lag_lead
        .value_rows()
        .map(|r| {
            let Value::Int(empno) = r[0] else { panic!() };
            let Value::Int(prev) = r[1] else { panic!() };
            let next = match r[2] {
                Value::Int(v) => Some(v),
                Value::Null => None,
                _ => panic!(),
            };
            let Value::Int(neg) = r[3] else { panic!() };
            (empno, prev, next, neg)
        })
        .collect();
    assert_eq!(
        sales,
        vec![
            (1, 0, Some(4800), 4800),
            (3, 5000, Some(4800), 4800),
            (4, 4800, None, -1),
        ]
    );

    // Lazy default evaluation for LAG/LEAD: unused default must not error, used default must error
    database
        .query_sql("CREATE TABLE lag_lazy (x BIGINT PRIMARY KEY, z BIGINT NOT NULL)")
        .unwrap();
    database
        .query_sql("INSERT INTO lag_lazy VALUES (42, 0), (43, 0)")
        .unwrap();
    let lazy_lag = database
        .query_sql("SELECT LAG(x, 0, 1 / z) OVER (ORDER BY x) AS v FROM lag_lazy ORDER BY x")
        .unwrap();
    assert_eq!(lazy_lag.rows[0]["v"], Value::Int(42));
    assert_eq!(lazy_lag.rows[1]["v"], Value::Int(43));
    let lazy_lead = database
        .query_sql("SELECT LEAD(x, 0, 1 / z) OVER (ORDER BY x) AS v FROM lag_lazy ORDER BY x")
        .unwrap();
    assert_eq!(lazy_lead.rows[0]["v"], Value::Int(42));
    assert_eq!(lazy_lead.rows[1]["v"], Value::Int(43));
    assert!(database
        .query_sql("SELECT LAG(x, 1, 1 / z) OVER (ORDER BY x) FROM lag_lazy")
        .is_err());
    assert!(database
        .query_sql("SELECT LEAD(x, 1, 1 / z) OVER (ORDER BY x) FROM lag_lazy")
        .is_err());

    // Lazy argument 0 evaluation on target row only, plus NULL offset short-circuit (PG 18 parity)
    database
        .query_sql("CREATE TABLE lag_target (x BIGINT PRIMARY KEY, z BIGINT NOT NULL)")
        .unwrap();
    database
        .query_sql("INSERT INTO lag_target VALUES (1, 2), (2, 0)")
        .unwrap();
    let lag_untargeted = database
        .query_sql("SELECT LAG(10 / z, 1, 99) OVER (ORDER BY x) AS v FROM lag_target ORDER BY x")
        .unwrap();
    assert_eq!(lag_untargeted.rows[0]["v"], Value::Int(99));
    assert_eq!(lag_untargeted.rows[1]["v"], Value::Int(5));
    let lead_desc_untargeted = database
        .query_sql(
            "SELECT LEAD(10 / z, 1, 99) OVER (ORDER BY x DESC) AS v FROM lag_target ORDER BY x DESC",
        )
        .unwrap();
    assert_eq!(lead_desc_untargeted.rows[0]["v"], Value::Int(5));
    assert_eq!(lead_desc_untargeted.rows[1]["v"], Value::Int(99));
    assert!(database
        .query_sql("SELECT LEAD(10 / z, 1, 99) OVER (ORDER BY x) FROM lag_target ORDER BY x")
        .is_err());
    assert!(database
        .query_sql(
            "SELECT LAG(10 / z, 1, 99) OVER (ORDER BY x DESC) FROM lag_target ORDER BY x DESC"
        )
        .is_err());
    let lag_null_off = database
        .query_sql(
            "SELECT LAG(10 / z, CAST(NULL AS BIGINT), 1 / z) OVER (ORDER BY x) AS v FROM lag_target ORDER BY x",
        )
        .unwrap();
    assert_eq!(lag_null_off.rows[0]["v"], Value::Null);
    assert_eq!(lag_null_off.rows[1]["v"], Value::Null);

    // PG 18.0 errors: missing OVER, window in WHERE, nested window
    assert!(database
        .query_sql("SELECT ROW_NUMBER() FROM empsalary")
        .is_err());
    assert!(database
        .query_sql("SELECT empno FROM empsalary WHERE ROW_NUMBER() OVER () = 1")
        .is_err());
    assert!(database
        .query_sql("SELECT LAG(ROW_NUMBER() OVER ()) OVER () FROM empsalary")
        .is_err());
}

#[test]
fn identity_and_bigserial_match_pg18() {
    let mut database = Database::new();
    database
        .query_sql(
            "CREATE TABLE itest1 (
                a BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                b TEXT
            )",
        )
        .unwrap();
    database
        .query_sql(
            "CREATE TABLE itest2 (
                a BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 2) PRIMARY KEY,
                b TEXT
            )",
        )
        .unwrap();
    database
        .query_sql("CREATE TABLE itest_serial (id BIGSERIAL PRIMARY KEY, tag TEXT)")
        .unwrap();

    database
        .query_sql("INSERT INTO itest1 (b) VALUES ('one'), ('two')")
        .unwrap();
    database
        .query_sql("INSERT INTO itest1 (a, b) VALUES (10, 'manual')")
        .unwrap();
    database
        .query_sql("INSERT INTO itest1 DEFAULT VALUES")
        .unwrap();
    let r1 = database
        .query_sql("SELECT a, b FROM itest1 ORDER BY a ASC")
        .unwrap();
    let rows1: Vec<(i64, Option<String>)> = r1
        .value_rows()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Int(a), Value::String(b)) => (*a, Some(b.clone())),
            (Value::Int(a), Value::Null) => (*a, None),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        rows1,
        vec![
            (1, Some("one".into())),
            (2, Some("two".into())),
            (3, None),
            (10, Some("manual".into())),
        ]
    );

    // GENERATED ALWAYS refuses non-DEFAULT insert unless OVERRIDING SYSTEM VALUE
    assert!(database
        .query_sql("INSERT INTO itest2 (a, b) VALUES (100, 'fail')")
        .is_err());
    database
        .query_sql("INSERT INTO itest2 (b) VALUES ('x')")
        .unwrap();
    database
        .query_sql("INSERT INTO itest2 (a, b) OVERRIDING SYSTEM VALUE VALUES (100, 'sys')")
        .unwrap();
    database
        .query_sql("INSERT INTO itest2 (a, b) OVERRIDING USER VALUE VALUES (999, 'usr')")
        .unwrap();
    assert!(database
        .query_sql("UPDATE itest2 SET a = 50 WHERE a = 10")
        .is_err());
    let r2 = database
        .query_sql("SELECT a, b FROM itest2 ORDER BY a ASC")
        .unwrap();
    let rows2: Vec<(i64, String)> = r2
        .value_rows()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Int(a), Value::String(b)) => (*a, b.clone()),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        rows2,
        vec![(10, "x".into()), (12, "usr".into()), (100, "sys".into()),]
    );

    // Omitted START WITH follows increment direction (1 ascending, -1 descending)
    database
        .query_sql(
            "CREATE TABLE itest_desc_def (id BIGINT GENERATED ALWAYS AS IDENTITY (INCREMENT BY -2) PRIMARY KEY)",
        )
        .unwrap();
    let d1 = database
        .query_sql("INSERT INTO itest_desc_def DEFAULT VALUES RETURNING id")
        .unwrap();
    let d2 = database
        .query_sql("INSERT INTO itest_desc_def DEFAULT VALUES RETURNING id")
        .unwrap();
    assert_eq!(d1.rows[0]["id"], Value::Int(-1));
    assert_eq!(d2.rows[0]["id"], Value::Int(-3));

    database
        .query_sql(
            "CREATE TABLE itest_asc_def (id BIGINT GENERATED ALWAYS AS IDENTITY (INCREMENT BY 3) PRIMARY KEY)",
        )
        .unwrap();
    let a1 = database
        .query_sql("INSERT INTO itest_asc_def DEFAULT VALUES RETURNING id")
        .unwrap();
    let a2 = database
        .query_sql("INSERT INTO itest_asc_def DEFAULT VALUES RETURNING id")
        .unwrap();
    assert_eq!(a1.rows[0]["id"], Value::Int(1));
    assert_eq!(a2.rows[0]["id"], Value::Int(4));

    // Invalid START WITH bounds relative to default MINVALUE/MAXVALUE in both directions
    assert!(database
        .query_sql("CREATE TABLE bad_asc0 (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0))",)
        .is_err());
    assert!(database
        .query_sql(
            "CREATE TABLE bad_desc100 (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 100 INCREMENT BY -10))",
        )
        .is_err());
    assert!(database
        .query_sql(
            "CREATE TABLE bad_desc0 (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0 INCREMENT BY -1))",
        )
        .is_err());

    // Final legal boundary values (i64::MAX ascending, i64::MIN descending) commit once then exhaust
    database
        .query_sql(
            "CREATE TABLE itest_max (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 9223372036854775807) PRIMARY KEY)",
        )
        .unwrap();
    let max_row = database
        .query_sql("INSERT INTO itest_max DEFAULT VALUES RETURNING id")
        .unwrap();
    assert_eq!(max_row.rows[0]["id"], Value::Int(i64::MAX));
    assert!(database
        .query_sql("INSERT INTO itest_max DEFAULT VALUES")
        .is_err());

    database
        .query_sql(
            "CREATE TABLE itest_min (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH -9223372036854775808 INCREMENT BY -1) PRIMARY KEY)",
        )
        .unwrap();
    let min_row = database
        .query_sql("INSERT INTO itest_min DEFAULT VALUES RETURNING id")
        .unwrap();
    assert_eq!(min_row.rows[0]["id"], Value::Int(i64::MIN));
    assert!(database
        .query_sql("INSERT INTO itest_min DEFAULT VALUES")
        .is_err());

    // BIGSERIAL
    database
        .query_sql("INSERT INTO itest_serial (tag) VALUES ('a'), ('b')")
        .unwrap();
    database
        .query_sql("DELETE FROM itest_serial WHERE id = 2")
        .unwrap();
    let r3 = database
        .query_sql("INSERT INTO itest_serial (tag) VALUES ('c') RETURNING id")
        .unwrap();
    assert_eq!(
        r3.value_rows().next().and_then(|r| r.first().cloned()),
        Some(Value::Int(3))
    );
}

#[test]
fn alter_table_rename_and_drop_column_match_pg18() {
    // PostgreSQL 18.0 ALTER TABLE semantics:
    // - RENAME TO / RENAME COLUMN update referencing foreign keys automatically
    // - Self-rename and duplicate destination names are rejected
    // - DROP COLUMN [IF EXISTS] [RESTRICT] removes unindexed columns and refuses PK/FK/index columns
    // - Table-level IF EXISTS is a no-op for missing relations
    let mut database = Database::new();
    database
        .query_sql("CREATE TABLE p (id BIGINT PRIMARY KEY, code TEXT NOT NULL, extra TEXT)")
        .unwrap();
    database
        .query_sql("CREATE UNIQUE INDEX p_code_idx ON p (code)")
        .unwrap();
    database
        .query_sql("CREATE TABLE c (id BIGINT PRIMARY KEY, p_code TEXT REFERENCES p (code))")
        .unwrap();
    database
        .query_sql("INSERT INTO p (id, code, extra) VALUES (1, 'k1', 'old')")
        .unwrap();
    database
        .query_sql("INSERT INTO c (id, p_code) VALUES (1, 'k1')")
        .unwrap();

    // Rename column and table, keeping FK enforcement intact.
    database
        .query_sql("ALTER TABLE p RENAME COLUMN code TO slug")
        .unwrap();
    database.query_sql("ALTER TABLE p RENAME TO p2").unwrap();
    assert!(database.query_sql("SELECT * FROM p").is_err());
    assert!(database
        .query_sql("INSERT INTO c (id, p_code) VALUES (2, 'missing')")
        .is_err());
    database
        .query_sql("INSERT INTO p2 (id, slug, extra) VALUES (2, 'k2', 'v2')")
        .unwrap();
    database
        .query_sql("INSERT INTO c (id, p_code) VALUES (2, 'k2')")
        .unwrap();

    // Drop unindexed column, verify IF EXISTS no-op, and refuse PK/indexed/FK columns.
    database
        .query_sql("ALTER TABLE p2 DROP COLUMN extra RESTRICT")
        .unwrap();
    database
        .query_sql("ALTER TABLE p2 DROP COLUMN IF EXISTS extra")
        .unwrap();
    assert!(database.query_sql("ALTER TABLE p2 DROP COLUMN id").is_err());
    assert!(database
        .query_sql("ALTER TABLE p2 DROP COLUMN slug")
        .is_err());
    assert!(database
        .query_sql("ALTER TABLE c DROP COLUMN p_code")
        .is_err());
    assert!(database.query_sql("ALTER TABLE p2 RENAME TO p2").is_err());
    assert!(database
        .query_sql("ALTER TABLE p2 RENAME COLUMN slug TO slug")
        .is_err());

    // Table-level IF EXISTS no-ops.
    database
        .query_sql("ALTER TABLE IF EXISTS missing_rel RENAME TO other_rel")
        .unwrap();
    database
        .query_sql("ALTER TABLE IF EXISTS missing_rel DROP COLUMN a")
        .unwrap();

    let rows = database
        .query_sql("SELECT id, slug FROM p2 ORDER BY id")
        .unwrap();
    let values = rows.value_rows().map(<[_]>::to_vec).collect::<Vec<_>>();
    assert_eq!(
        values,
        vec![
            vec![Value::Int(1), Value::String("k1".into())],
            vec![Value::Int(2), Value::String("k2".into())],
        ]
    );
}
