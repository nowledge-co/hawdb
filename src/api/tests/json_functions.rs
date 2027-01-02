// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;

#[test]
fn postgres_json_operators_and_functions_match_pg18_semantics() {
    let mut db = Database::new();
    db.query_sql(
        "CREATE TABLE timeline_events (id BIGINT PRIMARY KEY, session_id TEXT NOT NULL, body TEXT)",
    )
    .unwrap();
    db.query_sql("CREATE TABLE sessions (id TEXT PRIMARY KEY, owner TEXT NOT NULL)")
        .unwrap();
    db.query_sql("INSERT INTO sessions (id, owner) VALUES ('s1', 'alice'), ('s2', 'bob')")
        .unwrap();
    db.query_sql_with_params(
        "INSERT INTO timeline_events (id, session_id, body) VALUES \
         (1, 's1', $1), (2, 's1', $2), (3, 's2', $3), (4, 's2', NULL)",
        &[
            Value::String(
                r#"{"type":"assistant","role":"assistant","content":"migrate from sqlite to hawdb","usage":{"input_tokens":120,"cost":0.012},"tool_calls":[{"name":"read_file","ok":true},{"name":"write_file","ok":true}],"meta":{"a.b":"dot"}}"#
                    .into(),
            ),
            Value::String(
                r#"{"type":"tool_use","role":"tool","content":"ran cargo test","usage":{"input_tokens":45,"cost":0.003},"tool_calls":[{"name":"run_cmd","ok":false}],"empty":null}"#
                    .into(),
            ),
            Value::String(
                r#"{"type":"user","role":"user","content":"check hawdb json support","usage":{"input_tokens":200,"cost":0.02},"tags":["p0","json"]}"#
                    .into(),
            ),
        ],
    )
    .unwrap();

    // Chained -> and ->>, casts, negative array index, literal dotted key, COALESCE, json_extract_path[_text], json_typeof, json_array_length.
    let out = db
        .query_sql(
            "SELECT id, \
             body -> 'role' AS role_json, \
             body ->> 'role' AS role, \
             (body -> 'usage' ->> 'input_tokens')::bigint AS tokens, \
             (body -> 'usage' ->> 'cost')::double precision AS cost, \
             body -> 'tool_calls' -> 0 ->> 'name' AS first_tool, \
             body -> 'tool_calls' -> -1 ->> 'name' AS last_tool, \
             body -> 'meta' ->> 'a.b' AS dotted, \
             COALESCE(body ->> 'missing', 'fallback') AS fb, \
             json_extract_path(body, 'tool_calls', '0', 'name') AS path_json, \
             json_extract_path_text(body, 'tool_calls', '-1', 'name') AS path_text, \
             json_typeof(body -> 'usage') AS usage_type, \
             json_array_length(body -> 'tool_calls') AS call_count \
             FROM timeline_events WHERE id = 1",
        )
        .unwrap();
    assert_eq!(out.rows.len(), 1);
    let row = &out.rows[0];
    assert_eq!(
        row.get("role_json"),
        Some(&Value::String("\"assistant\"".into()))
    );
    assert_eq!(row.get("role"), Some(&Value::String("assistant".into())));
    assert_eq!(row.get("tokens"), Some(&Value::Int(120)));
    assert_eq!(row.get("cost"), Some(&Value::Float(0.012)));
    assert_eq!(
        row.get("first_tool"),
        Some(&Value::String("read_file".into()))
    );
    assert_eq!(
        row.get("last_tool"),
        Some(&Value::String("write_file".into()))
    );
    assert_eq!(row.get("dotted"), Some(&Value::String("dot".into())));
    assert_eq!(row.get("fb"), Some(&Value::String("fallback".into())));
    assert_eq!(
        row.get("path_json"),
        Some(&Value::String("\"read_file\"".into()))
    );
    assert_eq!(
        row.get("path_text"),
        Some(&Value::String("write_file".into()))
    );
    assert_eq!(row.get("usage_type"), Some(&Value::String("object".into())));
    assert_eq!(row.get("call_count"), Some(&Value::Int(2)));

    // PostgreSQL JSON null vs SQL NULL distinction:
    // `-> 'empty'` returns JSON text 'null' (IS NOT NULL), while `->> 'empty'` returns SQL NULL.
    let null_distinction = db
        .query_sql(
            "SELECT \
             body -> 'empty' AS empty_json, \
             body ->> 'empty' AS empty_text, \
             json_typeof(body -> 'empty') AS empty_typeof, \
             json_typeof(body -> 'missing') AS missing_typeof \
             FROM timeline_events WHERE id = 2",
        )
        .unwrap();
    assert_eq!(
        null_distinction.rows[0].get("empty_json"),
        Some(&Value::String("null".into()))
    );
    assert_eq!(
        null_distinction.rows[0].get("empty_text"),
        Some(&Value::Null)
    );
    assert_eq!(
        null_distinction.rows[0].get("empty_typeof"),
        Some(&Value::String("null".into()))
    );
    assert_eq!(
        null_distinction.rows[0].get("missing_typeof"),
        Some(&Value::Null)
    );

    // WHERE comparisons with ->, ->>, casts, IN, LIKE, IS NULL, and positional parameters.
    let filtered = db
        .query_sql_with_params(
            "SELECT id FROM timeline_events \
             WHERE (body -> $1 ->> $2)::bigint > $3 \
             ORDER BY id",
            &[
                Value::String("usage".into()),
                Value::String("input_tokens".into()),
                Value::Int(100),
            ],
        )
        .unwrap();
    assert_eq!(
        filtered
            .rows
            .iter()
            .map(|r| r.get("id").cloned())
            .collect::<Vec<_>>(),
        vec![Some(Value::Int(1)), Some(Value::Int(3))]
    );

    let in_filtered = db
        .query_sql(
            "SELECT id FROM timeline_events \
             WHERE body ->> 'type' IN ('assistant', 'tool_use') \
             ORDER BY id",
        )
        .unwrap();
    assert_eq!(
        in_filtered
            .rows
            .iter()
            .map(|r| r.get("id").cloned())
            .collect::<Vec<_>>(),
        vec![Some(Value::Int(1)), Some(Value::Int(2))]
    );

    let like_filtered = db
        .query_sql(
            "SELECT id FROM timeline_events \
             WHERE body ->> 'content' LIKE '%hawdb%' \
             ORDER BY id",
        )
        .unwrap();
    assert_eq!(
        like_filtered
            .rows
            .iter()
            .map(|r| r.get("id").cloned())
            .collect::<Vec<_>>(),
        vec![Some(Value::Int(1)), Some(Value::Int(3))]
    );

    let null_rows = db
        .query_sql(
            "SELECT id FROM timeline_events \
             WHERE body -> 'tool_calls' -> 0 ->> 'name' IS NULL \
             ORDER BY id",
        )
        .unwrap();
    assert_eq!(
        null_rows
            .rows
            .iter()
            .map(|r| r.get("id").cloned())
            .collect::<Vec<_>>(),
        vec![Some(Value::Int(3)), Some(Value::Int(4))]
    );

    // Aggregate over extracted JSON values (SUM, MIN, MAX, COUNT(*) FILTER).
    let agg = db
        .query_sql(
            "SELECT \
             SUM((body -> 'usage' ->> 'input_tokens')::bigint) AS total_tokens, \
             MIN((body -> 'usage' ->> 'input_tokens')::bigint) AS min_tokens, \
             MAX(body ->> 'role') AS max_role, \
             COUNT(*) FILTER (WHERE body -> 'tool_calls' -> 0 ->> 'name' IS NOT NULL) AS tool_events \
             FROM timeline_events",
        )
        .unwrap();
    assert_eq!(agg.rows[0].get("total_tokens"), Some(&Value::Int(365)));
    assert_eq!(agg.rows[0].get("min_tokens"), Some(&Value::Int(45)));
    assert_eq!(
        agg.rows[0].get("max_role"),
        Some(&Value::String("user".into()))
    );
    assert_eq!(agg.rows[0].get("tool_events"), Some(&Value::Int(2)));

    // JOIN + JSON predicate.
    let joined = db
        .query_sql(
            "SELECT e.id, s.owner \
             FROM timeline_events AS e \
             INNER JOIN sessions AS s ON s.id = e.session_id \
             WHERE e.body -> 'tags' ->> 1 = 'json'",
        )
        .unwrap();
    assert_eq!(joined.rows.len(), 1);
    assert_eq!(joined.rows[0].get("id"), Some(&Value::Int(3)));
    assert_eq!(
        joined.rows[0].get("owner"),
        Some(&Value::String("bob".into()))
    );

    // PostgreSQL precedence: `+` binds tighter than `->` / `->>` (Table 4.2),
    // and FROM-less constant evaluation works.
    let precedence = db
        .query_sql("SELECT '{\"k\":[10,20,30]}' -> 'k' ->> 1 + 1 AS v")
        .unwrap();
    assert_eq!(
        precedence.rows[0].get("v"),
        Some(&Value::String("30".into()))
    );

    // Strict NULL behavior on json_extract_path with any NULL path element.
    let strict_null = db
        .query_sql("SELECT json_extract_path('{\"a\":1}', 'a', NULL) AS v")
        .unwrap();
    assert_eq!(strict_null.rows[0].get("v"), Some(&Value::Null));

    // EXPLAIN renders PostgreSQL -> / ->> syntax cleanly.
    let explain = db
        .query_sql("EXPLAIN SELECT id FROM timeline_events WHERE body ->> 'role' = 'assistant'")
        .unwrap();
    let explain_text = explain
        .rows
        .iter()
        .map(|r| format!("{r:?}"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(explain_text.contains("->>"), "{explain_text}");
}

#[test]
fn postgres_json_hydrates_large_overflow_payloads_and_fails_closed_on_invalid_inputs() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE blobs (id BIGINT PRIMARY KEY, n BIGINT, payload TEXT)")
        .unwrap();

    // Type validation fails even on an empty table.
    assert!(db.query_sql("SELECT n -> 'a' FROM blobs").is_err());
    assert!(db.query_sql("SELECT payload -> true FROM blobs").is_err());
    assert!(db
        .query_sql("SELECT id FROM blobs WHERE n ->> 'a' = 'x'")
        .is_err());
    assert!(db.query_sql("SELECT json_typeof(n) FROM blobs").is_err());
    assert!(db
        .query_sql("SELECT json_array_length(n) FROM blobs")
        .is_err());
    assert!(db
        .query_sql("SELECT json_extract_path(payload, 123) FROM blobs")
        .is_err());
    assert!(db
        .query_sql("SELECT json_typeof(payload, 'a') FROM blobs")
        .is_err());

    // SQLite-specific function names are rejected to stay PostgreSQL-consistent.
    assert!(db
        .query_sql("SELECT json_extract(payload, '$.a') FROM blobs")
        .is_err());
    assert!(db
        .query_sql("SELECT json_type(payload) FROM blobs")
        .is_err());

    // Large JSON payload (>32KB) stored in overflow segments must hydrate properly.
    let padding = "p".repeat(40 * 1024);
    let large_json = format!(r#"{{"pad":"{padding}","nested":{{"answer":42,"label":"ok"}}}}"#);
    db.query_sql_with_params(
        "INSERT INTO blobs (id, n, payload) VALUES (1, 10, $1), (2, 20, '{not valid json')",
        &[Value::String(large_json)],
    )
    .unwrap();

    let hydrated = db
        .query_sql(
            "SELECT (payload -> 'nested' ->> 'answer')::bigint AS ans, \
             payload -> 'nested' ->> 'label' AS lbl \
             FROM blobs WHERE id = 1 AND (payload -> 'nested' ->> 'answer')::bigint = 42",
        )
        .unwrap();
    assert_eq!(hydrated.rows.len(), 1);
    assert_eq!(hydrated.rows[0].get("ans"), Some(&Value::Int(42)));
    assert_eq!(
        hydrated.rows[0].get("lbl"),
        Some(&Value::String("ok".into()))
    );

    // Malformed JSON and non-array json_array_length fail closed with PG-compatible errors.
    let bad_err = db
        .query_sql("SELECT payload ->> 'a' FROM blobs WHERE id = 2")
        .unwrap_err();
    assert!(
        bad_err
            .to_string()
            .contains("invalid input syntax for type json"),
        "{bad_err}"
    );
    let arr_err = db
        .query_sql("SELECT json_array_length(payload) FROM blobs WHERE id = 1")
        .unwrap_err();
    assert!(
        arr_err
            .to_string()
            .contains("cannot get array length of a non-array"),
        "{arr_err}"
    );
}

#[test]
fn postgres_json_extraction_rejects_escaped_nul_whole_document_and_preserves_literal_backslash() {
    let mut db = Database::new();
    let nul_doc = r#"{"k":"\u0000"}"#;
    let unselected_nul_doc = r#"{"k":1,"other":"\u0000"}"#;
    let literal_doc = r#"{"k":"\\u0000"}"#;

    // All extraction forms (`->`, `->>`, `json_extract_path`, `json_extract_path_text`)
    // reject `\u0000` anywhere in the document, including unselected sibling values,
    // matching PostgreSQL 18.0 get_worker (need_escapes = true).
    for (sql, doc) in [
        ("SELECT $1 -> 'k' AS v", nul_doc),
        ("SELECT $1 ->> 'k' AS v", nul_doc),
        ("SELECT json_extract_path($1, 'k') AS v", nul_doc),
        ("SELECT json_extract_path_text($1, 'k') AS v", nul_doc),
        ("SELECT $1 ->> 'k' AS v", unselected_nul_doc),
        ("SELECT $1 -> 'k' AS v", unselected_nul_doc),
    ] {
        let err = db
            .query_sql_with_params(sql, &[Value::String(doc.into())])
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("unsupported Unicode escape sequence"),
            "{sql} on {doc}: {err}"
        );
    }

    // Validation-only callers (`json_typeof`, `json_array_length`) allow raw `\u0000`.
    let validation = db
        .query_sql_with_params(
            "SELECT json_typeof($1) AS t, json_array_length($2) AS len",
            &[
                Value::String(nul_doc.into()),
                Value::String(r#"["\u0000"]"#.into()),
            ],
        )
        .unwrap();
    assert_eq!(
        validation.rows[0].get("t"),
        Some(&Value::String("object".into()))
    );
    assert_eq!(validation.rows[0].get("len"), Some(&Value::Int(1)));

    // Positive control: literal backslash followed by `u0000` succeeds for both raw and text extraction.
    let literal = db
        .query_sql_with_params(
            "SELECT $1 -> 'k' AS raw_val, $1 ->> 'k' AS arrow_val, json_extract_path_text($1, 'k') AS path_val",
            &[Value::String(literal_doc.into())],
        )
        .unwrap();
    assert_eq!(
        literal.rows[0].get("raw_val"),
        Some(&Value::String(r#""\\u0000""#.into()))
    );
    assert_eq!(
        literal.rows[0].get("arrow_val"),
        Some(&Value::String(r"\u0000".into()))
    );
    assert_eq!(
        literal.rows[0].get("path_val"),
        Some(&Value::String(r"\u0000".into()))
    );
}
