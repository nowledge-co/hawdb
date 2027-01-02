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

//! The same public-facade contract runs natively and in a real browser.
use hawdb::{Database, DatabaseConfig, RuntimeTaskContext, Value};
use std::collections::BTreeMap;
use std::time::Duration;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
use wasm_bindgen_test::{wasm_bindgen_test as test, wasm_bindgen_test_configure};
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[test]
fn vector_distances_preserve_ordered_scalar_bits_through_sql_and_cypher() {
    use hawdb::Vector;

    let mut db = Database::new();
    for dimension in [15, 16, 17, 384, 8193] {
        let left = (0..dimension)
            .map(|i| (i % 19) as f32 - 9.25)
            .collect::<Vec<_>>();
        let right = (0..dimension)
            .map(|i| (i % 23) as f32 / 7.0 - 1.5)
            .collect::<Vec<_>>();
        let (mut dot, mut left_norm, mut right_norm, mut squared) =
            (0.0f64, 0.0f64, 0.0f64, 0.0f64);
        for (&left, &right) in left.iter().zip(&right) {
            let (left, right) = (f64::from(left), f64::from(right));
            dot += left * right;
            left_norm += left * left;
            right_norm += right * right;
            squared += (left - right).powi(2);
        }
        let expected = [
            (
                "cosine",
                1.0 - (dot / (left_norm.sqrt() * right_norm.sqrt())).clamp(-1.0, 1.0),
            ),
            ("l2", squared.sqrt()),
        ];
        let left = Value::Vector(Vector::new(&left).unwrap());
        let right = Value::Vector(Vector::new(&right).unwrap());
        let sql = db
            .sql_session()
            .query(
                "SELECT cosine_distance($1, $2) AS cosine, l2_distance($1, $2) AS l2",
                &[left.clone(), right.clone()],
            )
            .unwrap()
            .output
            .rows;
        let cypher = db
            .query_with_params(
                "UNWIND [1] AS row RETURN cosine_distance($left, $right) AS cosine, l2_distance($left, $right) AS l2",
                &BTreeMap::from([("left".into(), left), ("right".into(), right)]),
            )
            .unwrap()
            .rows;
        for rows in [&sql, &cypher] {
            assert_eq!(rows.len(), 1);
            for (column, expected) in expected {
                let Value::Float(actual) = rows[0][column] else {
                    panic!("expected a float distance")
                };
                assert_eq!(
                    actual.to_bits(),
                    expected.to_bits(),
                    "{column}, dimension={dimension}"
                );
            }
        }
    }
}

#[test]
fn writes_parameters_traversal_and_error_recovery_share_one_database() {
    let mut db = Database::new();
    db.query_with_params(
        "CREATE (:Memory {id: $id, title: $title})-[:MENTIONS]->(:Entity {name: 'Browser'})",
        &BTreeMap::from([
            ("id".into(), Value::Int(42)),
            ("title".into(), Value::String("WASM memory".into())),
        ]),
    )
    .unwrap();
    assert!(db.query("this is not Cypher").is_err());
    let output = db
        .query_with_params(
            "MATCH (m:Memory)-[:MENTIONS]->(e:Entity) WHERE m.id = $id RETURN m.title AS title, e.name AS name",
            &BTreeMap::from([("id".into(), Value::Int(42))]),
        )
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("WASM memory".into()))
    );
    assert_eq!(
        output.rows[0].get("name"),
        Some(&Value::String("Browser".into()))
    );

    let mut transaction = db.begin_transaction().unwrap();
    transaction.query("CREATE (:Memory {id: 99})").unwrap();
    transaction.rollback();
    assert!(db
        .query("MATCH (m:Memory) WHERE m.id = 99 RETURN m.id AS id")
        .unwrap()
        .rows
        .is_empty());
    let mut transaction = db.begin_transaction().unwrap();
    transaction.query("CREATE (:Memory {id: 100})").unwrap();
    transaction.commit().unwrap();
    assert_eq!(
        db.query("MATCH (m:Memory) WHERE m.id = 100 RETURN m.id AS id")
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[test]
fn json_value_groups_string_properties_without_host_row_scans() {
    let mut db = Database::new();
    for (id, metadata) in [
        (1, r#"{"original_source":"claude-code","count":3}"#),
        (2, r#"{"original_source":"claude-code"}"#),
        (3, r#"{"original_source":"mcp"}"#),
    ] {
        db.query_with_params(
            "CREATE (:Memory {id: $id, metadata: $metadata})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("metadata".into(), Value::String(metadata.into())),
            ]),
        )
        .unwrap();
    }

    let grouped = db
        .query_with_params(
            "MATCH (m:Memory) WITH json_value(m.metadata, $path) AS origin, COUNT(*) AS total RETURN origin, total ORDER BY origin",
            &BTreeMap::from([(
                "path".into(),
                Value::String("$.original_source".into()),
            )]),
        )
        .unwrap();
    assert_eq!(grouped.rows.len(), 2);
    assert_eq!(
        grouped.rows[0].get("origin"),
        Some(&Value::String("claude-code".into()))
    );
    assert_eq!(grouped.rows[0].get("total"), Some(&Value::Int(2)));
    assert_eq!(
        grouped.rows[1].get("origin"),
        Some(&Value::String("mcp".into()))
    );
    assert_eq!(grouped.rows[1].get("total"), Some(&Value::Int(1)));

    let count = db
        .query_with_params(
            "MATCH (m:Memory) WHERE json_value(m.metadata, $path) = 'claude-code' RETURN COUNT(*) AS total",
            &BTreeMap::from([(
                "path".into(),
                Value::String("$.original_source".into()),
            )]),
        )
        .unwrap();
    assert_eq!(count.rows[0].get("total"), Some(&Value::Int(2)));

    let same_query =
        "MATCH (m:Memory) WHERE m.id = 1 RETURN json_value(m.metadata, $path) AS value";
    let source = db
        .query_with_params(
            same_query,
            &BTreeMap::from([("path".into(), Value::String("$.original_source".into()))]),
        )
        .unwrap();
    let numeric = db
        .query_with_params(
            same_query,
            &BTreeMap::from([("path".into(), Value::String("$.count".into()))]),
        )
        .unwrap();
    assert_eq!(
        source.rows[0].get("value"),
        Some(&Value::String("claude-code".into()))
    );
    assert_eq!(numeric.rows[0].get("value"), Some(&Value::Int(3)));

    let mut budgeted = Database::new_with_config(DatabaseConfig {
        max_read_result_rows: Some(1),
        ..DatabaseConfig::default()
    });
    budgeted
        .query(r#"CREATE (:Memory {metadata: '{"source":"a"}'})"#)
        .unwrap();
    budgeted
        .query(r#"CREATE (:Memory {metadata: '{"source":"b"}'})"#)
        .unwrap();
    let grouped_query = "MATCH (m:Memory) WITH json_value(m.metadata, '$.source') AS source, COUNT(*) AS total RETURN source, total";
    assert!(budgeted
        .query(grouped_query)
        .unwrap_err()
        .to_string()
        .contains("max_read_result_rows"));

    let mut payload_limited = Database::new_with_config(DatabaseConfig {
        max_read_result_payload_bytes: Some(16),
        ..DatabaseConfig::default()
    });
    payload_limited
        .query(r#"CREATE (:Memory {metadata: '{"source":"a-long-source-name"}'})"#)
        .unwrap();
    assert!(payload_limited
        .query("MATCH (m:Memory) RETURN json_value(m.metadata, '$.source') AS source")
        .unwrap_err()
        .to_string()
        .contains("max_read_result_payload_bytes"));

    let mut memory_limited = Database::new_with_config(DatabaseConfig {
        execution_memory: hawdb::executor::ExecutionMemoryConfig {
            query_memory_bytes: std::num::NonZeroUsize::new(1536).unwrap(),
            ..hawdb::executor::ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    memory_limited
        .query(r#"CREATE (:Memory {metadata: '{"source":"limited"}'})"#)
        .unwrap();
    assert!(memory_limited
        .query("MATCH (m:Memory) RETURN m.metadata AS metadata")
        .is_ok());
    let memory_error = memory_limited
        .query("MATCH (m:Memory) RETURN json_value(m.metadata, '$.source') AS source")
        .unwrap_err()
        .to_string();
    assert!(
        memory_error.contains("query memory account"),
        "{memory_error}"
    );

    assert!(db
        .query_with_context(
            "MATCH (m:Memory) RETURN json_value(m.metadata, '$.original_source') AS source",
            &RuntimeTaskContext::with_timeout(Duration::ZERO),
        )
        .is_err());
}

#[test]
fn json_value_distinguishes_missing_invalid_and_non_string_documents() {
    let mut db = Database::new();
    db.query(r#"CREATE (:Memory {id: 1, metadata: '{"flag":true,"count":3,"nested":{"name":"Ada"},"nothing":null}'})"#)
        .unwrap();
    let row = &db
        .query("MATCH (m:Memory) RETURN json_value(m.metadata, '$.flag') AS flag, json_value(m.metadata, '$.count') AS count, json_value(m.metadata, '$.nested.name') AS name, json_value(m.metadata, '$.missing') AS missing, coalesce(json_value(m.metadata, '$.nothing'), 'fallback') AS fallback")
        .unwrap()
        .rows[0];
    assert_eq!(row.get("flag"), Some(&Value::Bool(true)));
    assert_eq!(row.get("count"), Some(&Value::Int(3)));
    assert_eq!(row.get("name"), Some(&Value::String("Ada".into())));
    assert_eq!(row.get("missing"), Some(&Value::Null));
    assert_eq!(row.get("fallback"), Some(&Value::String("fallback".into())));
    let case = db
        .query("MATCH (m:Memory) RETURN CASE WHEN json_value(m.metadata, '$.flag') = true THEN 'yes' ELSE 'no' END AS verdict")
        .unwrap();
    assert_eq!(
        case.rows[0].get("verdict"),
        Some(&Value::String("yes".into()))
    );

    assert!(db
        .query("MATCH (m:Memory) RETURN json_value(m.metadata, '$.nested') AS value")
        .unwrap_err()
        .to_string()
        .contains("not scalar"));
    assert!(db
        .query("MATCH (m:Memory) RETURN json_value(m.metadata, '$[0]') AS value")
        .unwrap_err()
        .to_string()
        .contains("path"));
    db.query("CREATE (:Memory {id: 2, metadata: '{invalid'})")
        .unwrap();
    assert!(db
        .query("MATCH (m:Memory) WHERE m.id = 2 RETURN json_value(m.metadata, '$.flag') AS value")
        .unwrap_err()
        .to_string()
        .contains("invalid JSON"));
    db.query("CREATE (:Memory {id: 3, metadata: 12})").unwrap();
    assert!(db
        .query("MATCH (m:Memory) WHERE m.id = 3 RETURN json_value(m.metadata, '$.flag') AS value")
        .unwrap_err()
        .to_string()
        .contains("string document"));
    db.query(r#"CREATE (:Memory {id: 5, metadata: '{"count":18446744073709551615}'})"#)
        .unwrap();
    assert!(db
        .query("MATCH (m:Memory) WHERE m.id = 5 RETURN json_value(m.metadata, '$.count') AS value")
        .unwrap_err()
        .to_string()
        .contains("signed 64-bit range"));
    assert!(db
        .query_with_params(
            "MATCH (m:Memory) WHERE m.id = 1 RETURN json_value(m.metadata, $path) AS value",
            &BTreeMap::from([("path".into(), Value::Int(1))]),
        )
        .unwrap_err()
        .to_string()
        .contains("path must be a string"));
    db.query_with_params(
        "CREATE (:Memory {id: 4, metadata: $metadata})",
        &BTreeMap::from([(
            "metadata".into(),
            Value::String(format!(r#"{{"field":"{}"}}"#, "a".repeat(1024 * 1024))),
        )]),
    )
    .unwrap();
    assert!(db
        .query("MATCH (m:Memory) WHERE m.id = 4 RETURN json_value(m.metadata, '$.field') AS value")
        .unwrap_err()
        .to_string()
        .contains("1 MiB input limit"));
}

#[test]
fn json_string_selects_decoded_strings_before_numeric_conversion() {
    let mut db = Database::new();
    let cases = [
        (Value::Null, "$.state", Value::Null),
        (Value::String("null".into()), "$.state", Value::Null),
        (Value::String("{}".into()), "$.state", Value::Null),
        (
            Value::String(r#"{"state":" active "}"#.into()),
            "$.state",
            Value::String(" active ".into()),
        ),
        (
            Value::String(r#"{"\u0073tate":"a\n\"b\\c\u2603","nested":{"state":"nested"}}"#.into()),
            "$.state",
            Value::String("a\n\"b\\c\u{2603}".into()),
        ),
        (
            Value::String(r#"{"state":"top","nested":{"state":"nested"}}"#.into()),
            "$.nested.state",
            Value::String("nested".into()),
        ),
        (
            Value::String(r#"{"state":"","other":"bound"}"#.into()),
            "$.state",
            Value::String(String::new()),
        ),
        (
            Value::String(r#"{"state":"wrong","other":"bound"}"#.into()),
            "$.other",
            Value::String("bound".into()),
        ),
    ];
    let non_strings = [
        "null",
        "true",
        "false",
        "0",
        "-9223372036854775808",
        "9223372036854775807",
        "9223372036854775808",
        "18446744073709551615",
        "1.25",
        "-1.25e100",
        "[]",
        "{}",
    ];
    let cases = cases
        .into_iter()
        .chain(non_strings.into_iter().map(|value| {
            (
                Value::String(format!(r#"{{"state":{value}}}"#)),
                "$.state",
                Value::Null,
            )
        }));
    db.query("CREATE (:Memory {id: 1})").unwrap();
    for (metadata, path, expected) in cases {
        db.query_with_params(
            "MATCH (m:Memory) SET m.metadata = $metadata",
            &BTreeMap::from([("metadata".into(), metadata.clone())]),
        )
        .unwrap();
        let result = db
            .query_with_params(
                "MATCH (m:Memory) RETURN json_string(m.metadata, $path) AS value",
                &BTreeMap::from([("path".into(), Value::String(path.into()))]),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].get("value"),
            Some(&expected),
            "{metadata:?}, {path}"
        );
    }
}

#[test]
fn json_string_nested_expressions_preserve_scalar_column_scope() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1})").unwrap();
    for (document, expected) in [
        (r#"{"state":"active"}"#, "active"),
        (r#"{"state":18446744073709551615}"#, "fallback"),
        (r#"{}"#, "fallback"),
    ] {
        let parameters = BTreeMap::from([
            ("document".into(), Value::String(document.into())),
            ("path".into(), Value::String("$.state".into())),
        ]);
        db.query_with_params("MATCH (m:Memory) SET m.metadata = $document", &parameters)
            .unwrap();
        for query in [
            "UNWIND [$document] AS doc RETURN coalesce(json_string(doc, $path), 'fallback') AS state",
            "MATCH (m:Memory) WITH m.metadata AS doc RETURN coalesce(json_string(doc, $path), 'fallback') AS state",
        ] {
            let result = db.query_with_params(query, &parameters).unwrap();
            assert_eq!(result.rows.len(), 1, "{query}");
            assert_eq!(
                result.rows[0].get("state"),
                Some(&Value::String(expected.into())),
                "{query}, {document}"
            );
        }
    }
}

#[test]
fn json_string_filters_and_aggregates_preserve_non_string_absence() {
    let mut db = Database::new();
    for (id, metadata) in [
        (1, r#"{"state":"active"}"#),
        (2, r#"{"state":18446744073709551615}"#),
        (3, r#"{"state":[]}"#),
        (4, r#"{"state":"archived"}"#),
        (5, r#"{"nested":{"state":"archived"}}"#),
    ] {
        db.query_with_params(
            "CREATE (:Memory {id: $id, metadata: $metadata})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("metadata".into(), Value::String(metadata.into())),
            ]),
        )
        .unwrap();
    }
    let parameters = BTreeMap::from([("path".into(), Value::String("$.state".into()))]);
    let filtered = db.query_with_params("MATCH (m:Memory) WHERE coalesce(json_string(m.metadata, $path), 'active') = 'active' RETURN COUNT(*) AS total", &parameters).unwrap();
    assert_eq!(filtered.rows[0].get("total"), Some(&Value::Int(4)));
    for aggregate in ["COUNT(*)", "COUNT(DISTINCT m.id)"] {
        let result = db.query_with_params(&format!("MATCH (m:Memory) WITH json_string(m.metadata, $path) AS state, {aggregate} AS total RETURN state, total"), &parameters).unwrap();
        assert_eq!(result.rows.len(), 3);
        for (state, count) in [
            (Value::Null, 3),
            (Value::String("active".into()), 1),
            (Value::String("archived".into()), 1),
        ] {
            let row = result
                .rows
                .iter()
                .find(|row| row.get("state") == Some(&state))
                .unwrap();
            assert_eq!(row.get("total"), Some(&Value::Int(count)));
        }
    }
    let result = db.query_with_params("MATCH (m:Memory) WHERE m.id = 2 RETURN CASE WHEN json_string(m.metadata, $path) IS NULL THEN 'absent' ELSE 'present' END AS state", &parameters).unwrap();
    assert_eq!(
        result.rows[0].get("state"),
        Some(&Value::String("absent".into()))
    );
}

#[test]
fn json_string_preserves_strict_document_path_and_cancellation_errors() {
    let mut db = Database::new();
    for (metadata, expected) in [
        (Value::String("{invalid".into()), "invalid JSON"),
        (Value::Int(12), "string document"),
        (
            Value::String(format!(r#"{{"state":"{}"}}"#, "a".repeat(1024 * 1024))),
            "1 MiB input limit",
        ),
    ] {
        db.query("MATCH (m:Memory) DELETE m").unwrap();
        db.query_with_params(
            "CREATE (:Memory {id: 1, metadata: $metadata})",
            &BTreeMap::from([("metadata".into(), metadata)]),
        )
        .unwrap();
        for query in [
            "MATCH (m:Memory) RETURN json_string(m.metadata, '$.state') AS value",
            "MATCH (m:Memory) WHERE coalesce(json_string(m.metadata, '$.state'), '') = '' RETURN COUNT(*) AS total",
            "MATCH (m:Memory) WITH json_string(m.metadata, '$.state') AS value, COUNT(*) AS total RETURN value, total",
            "MATCH (m:Memory) WITH json_string(m.metadata, '$.state') AS value, COUNT(DISTINCT m.id) AS total RETURN value, total",
        ] {
            let error = db.query(query).unwrap_err();
            assert!(matches!(&error, hawdb::HawDBError::Execution(message) if message.contains(expected)), "{query}: {error}");
        }
    }
    for path in [
        Value::Int(1),
        Value::Null,
        Value::String("$[0]".into()),
        Value::String("$.".into()),
        Value::String("$.a..b".into()),
        Value::String(format!("$.{}", "a".repeat(255))),
    ] {
        let error = db
            .query_with_params(
                "MATCH (m:Memory) RETURN json_string(m.metadata, $path)",
                &BTreeMap::from([("path".into(), path)]),
            )
            .unwrap_err();
        assert!(matches!(error, hawdb::HawDBError::Semantic(_)), "{error}");
    }
    let error = db
        .query_with_context(
            "MATCH (m:Memory) RETURN json_string(m.metadata, '$.state')",
            &RuntimeTaskContext::with_timeout(Duration::ZERO),
        )
        .unwrap_err();
    assert!(
        matches!(
            &error,
            hawdb::HawDBError::RuntimeTaskStopped(
                hawdb::RuntimeCancellationReason::DeadlineExceeded
            )
        ),
        "{error}"
    );
}

#[test]
fn json_value_null_on_nonscalar_maps_only_selected_arrays_and_objects_to_null() {
    let mut db = Database::new();
    for (id, metadata) in [
        (
            1,
            Value::String(
                r#"{"missing_sentinel":null,"flag":true,"count":3,"ratio":1.5,"name":"Ada\nLovelace","array":[1],"object":{"nested":1},"state":"active"}"#
                    .into(),
            ),
        ),
        (2, Value::String(r#"{"state":[]}"#.into())),
        (3, Value::String(r#"{"state":{}}"#.into())),
        (4, Value::String(r#"{}"#.into())),
        (5, Value::String(r#"{"state":null}"#.into())),
        (6, Value::String(r#"{"state":"inactive"}"#.into())),
        (7, Value::Null),
    ] {
        db.query_with_params(
            "CREATE (:Memory {id: $id, metadata: $metadata})",
            &BTreeMap::from([("id".into(), Value::Int(id)), ("metadata".into(), metadata)]),
        )
        .unwrap();
    }

    let row = &db
        .query("MATCH (m:Memory) WHERE m.id = 1 RETURN json_value(m.metadata, '$.missing' NULL ON NONSCALAR) AS missing, json_value(m.metadata, '$.missing_sentinel' NULL ON NONSCALAR) AS json_null, json_value(m.metadata, '$.flag' NULL ON NONSCALAR) AS flag, json_value(m.metadata, '$.count' NULL ON NONSCALAR) AS count, json_value(m.metadata, '$.ratio' NULL ON NONSCALAR) AS ratio, json_value(m.metadata, '$.name' NULL ON NONSCALAR) AS name, json_value(m.metadata, '$.array' NULL ON NONSCALAR) AS array, json_value(m.metadata, '$.object' NULL ON NONSCALAR) AS object")
        .unwrap()
        .rows[0];
    for name in ["missing", "json_null", "array", "object"] {
        assert_eq!(row.get(name), Some(&Value::Null), "{name}");
    }
    assert_eq!(row.get("flag"), Some(&Value::Bool(true)));
    assert_eq!(row.get("count"), Some(&Value::Int(3)));
    assert_eq!(row.get("ratio"), Some(&Value::Float(1.5)));
    assert_eq!(
        row.get("name"),
        Some(&Value::String("Ada\nLovelace".into()))
    );

    let parameters = BTreeMap::from([("path".into(), Value::String("$.state".into()))]);
    let active_or_absent = db
        .query_with_params(
            "MATCH (m:Memory) WHERE coalesce(json_value(m.metadata, $path NULL ON NONSCALAR), 'active') = 'active' RETURN COUNT(*) AS total",
            &parameters,
        )
        .unwrap();
    assert_eq!(active_or_absent.rows[0].get("total"), Some(&Value::Int(6)));

    let grouped = db
        .query_with_params(
            "MATCH (m:Memory) WITH json_value(m.metadata, $path NULL ON NONSCALAR) AS state, COUNT(*) AS total RETURN state, total ORDER BY total DESC",
            &parameters,
        )
        .unwrap();
    assert_eq!(grouped.rows.len(), 3);
    assert_eq!(grouped.rows[0].get("state"), Some(&Value::Null));
    assert_eq!(grouped.rows[0].get("total"), Some(&Value::Int(5)));

    let case = db
        .query("MATCH (m:Memory) WHERE m.id = 2 RETURN CASE WHEN json_value(m.metadata, '$.state' NULL ON NONSCALAR) IS NULL THEN 'absent' ELSE 'present' END AS visibility")
        .unwrap();
    assert_eq!(
        case.rows[0].get("visibility"),
        Some(&Value::String("absent".into()))
    );

    assert!(db
        .query("MATCH (m:Memory) WHERE m.id = 1 RETURN json_value(m.metadata, '$.object') AS value")
        .unwrap_err()
        .to_string()
        .contains("JSON_VALUE selected value is not scalar"));
}

#[test]
fn json_value_null_on_nonscalar_preserves_other_errors() {
    let mut db = Database::new();
    for (id, metadata) in [
        (1, Value::String("{invalid".into())),
        (2, Value::Int(12)),
        (3, Value::String(r#"{"value":18446744073709551615}"#.into())),
        (
            4,
            Value::String(format!(r#"{{"value":"{}"}}"#, "a".repeat(1024 * 1024))),
        ),
    ] {
        db.query_with_params(
            "CREATE (:Memory {id: $id, metadata: $metadata})",
            &BTreeMap::from([("id".into(), Value::Int(id)), ("metadata".into(), metadata)]),
        )
        .unwrap();
    }

    for (id, expected) in [
        (1, "invalid JSON"),
        (2, "string document"),
        (3, "signed 64-bit range"),
        (4, "1 MiB input limit"),
    ] {
        let error = db
            .query(&format!(
                "MATCH (m:Memory) WHERE m.id = {id} RETURN json_value(m.metadata, '$.value' NULL ON NONSCALAR) AS value"
            ))
            .unwrap_err();
        assert!(matches!(error, hawdb::HawDBError::Execution(_)), "{error}");
        assert!(error.to_string().contains(expected), "{error}");
    }
    let path_error = db
        .query_with_params(
            "MATCH (m:Memory) WHERE m.id = 1 RETURN json_value(m.metadata, $path NULL ON NONSCALAR) AS value",
            &BTreeMap::from([("path".into(), Value::Int(1))]),
        )
        .unwrap_err();
    assert!(
        path_error
            .to_string()
            .contains("JSON_VALUE path must be a string"),
        "{path_error}"
    );

    let mut memory_limited = Database::new_with_config(DatabaseConfig {
        execution_memory: hawdb::executor::ExecutionMemoryConfig {
            query_memory_bytes: std::num::NonZeroUsize::new(1536).unwrap(),
            ..hawdb::executor::ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    memory_limited
        .query(r#"CREATE (:Memory {metadata: '{"value":"limited"}'})"#)
        .unwrap();
    let memory_error = memory_limited
        .query(
            "MATCH (m:Memory) RETURN json_value(m.metadata, '$.value' NULL ON NONSCALAR) AS value",
        )
        .unwrap_err();
    assert!(
        matches!(memory_error, hawdb::HawDBError::ResourceBudgetExceeded(_)),
        "{memory_error}"
    );

    let cancellation = db
        .query_with_context(
            "MATCH (m:Memory) RETURN json_value(m.metadata, '$.value' NULL ON NONSCALAR) AS value",
            &RuntimeTaskContext::with_timeout(Duration::ZERO),
        )
        .unwrap_err();
    assert!(
        matches!(
            &cancellation,
            hawdb::HawDBError::RuntimeTaskStopped(
                hawdb::RuntimeCancellationReason::DeadlineExceeded
            )
        ),
        "{cancellation}"
    );
}

#[test]
fn try_json_selectors_return_null_on_data_errors_and_preserve_runtime_errors() {
    // #2012: a single malformed, oversized, non-string, non-scalar, or
    // out-of-range row must return NULL instead of aborting a full scan, while
    // invalid paths, query-memory refusals, and cancellation still fail.
    let mut db = Database::new();
    let oversized = format!(r#"{{"state":"{}"}}"#, "a".repeat(1024 * 1024));
    for (id, metadata) in [
        (1, Value::String(r#"{"state":"active","score":7}"#.into())),
        (2, Value::String("{invalid".into())),
        (3, Value::Int(12)),
        (4, Value::String(oversized)),
        (5, Value::Null),
        (
            6,
            Value::String(r#"{"state":{"nested":1},"score":[1]}"#.into()),
        ),
        (
            7,
            Value::String(r#"{"state":18446744073709551615,"score":18446744073709551615}"#.into()),
        ),
        (8, Value::String(r#"{"other":"ok"}"#.into())),
    ] {
        db.query_with_params(
            "CREATE (:Memory {id: $id, metadata: $metadata})",
            &BTreeMap::from([("id".into(), Value::Int(id)), ("metadata".into(), metadata)]),
        )
        .unwrap();
    }

    let rows = db
        .query(
            "MATCH (m:Memory) RETURN m.id AS id, \
             try_json_string(m.metadata, '$.state') AS state, \
             try_json_value(m.metadata, '$.score') AS score \
             ORDER BY m.id",
        )
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 8);
    assert_eq!(rows[0]["state"], Value::String("active".into()));
    assert_eq!(rows[0]["score"], Value::Int(7));
    for row in rows.iter().skip(1) {
        assert_eq!(row["state"], Value::Null, "{row:?}");
        assert_eq!(row["score"], Value::Null, "{row:?}");
    }

    // Parameter paths, coalesce, predicates, and grouping over mixed rows.
    let grouped = db
        .query_with_params(
            "MATCH (m:Memory) \
             WITH coalesce(try_json_string(m.metadata, $path), 'fallback') AS state, \
                  COUNT(*) AS total \
             RETURN state, total ORDER BY state",
            &BTreeMap::from([("path".into(), Value::String("$.state".into()))]),
        )
        .unwrap()
        .rows;
    assert_eq!(grouped.len(), 2);
    assert_eq!(grouped[0]["state"], Value::String("active".into()));
    assert_eq!(grouped[0]["total"], Value::Int(1));
    assert_eq!(grouped[1]["state"], Value::String("fallback".into()));
    assert_eq!(grouped[1]["total"], Value::Int(7));

    // Plan-time invalid paths remain Semantic errors.
    for query in [
        "MATCH (m:Memory) RETURN try_json_string(m.metadata, $path) AS v",
        "MATCH (m:Memory) RETURN try_json_value(m.metadata, $path) AS v",
    ] {
        let error = db
            .query_with_params(
                query,
                &BTreeMap::from([("path".into(), Value::String("$[0]".into()))]),
            )
            .unwrap_err();
        assert!(
            matches!(error, hawdb::HawDBError::Semantic(_)),
            "{query}: {error}"
        );
    }

    // Query-memory reservation failures must propagate even for malformed docs.
    let mut memory_limited = Database::new_with_config(DatabaseConfig {
        execution_memory: hawdb::executor::ExecutionMemoryConfig {
            query_memory_bytes: std::num::NonZeroUsize::new(1536).unwrap(),
            ..hawdb::executor::ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    memory_limited
        .query(r#"CREATE (:Memory {metadata: '{invalid'})"#)
        .unwrap();
    for query in [
        "MATCH (m:Memory) RETURN try_json_string(m.metadata, '$.state') AS value",
        "MATCH (m:Memory) RETURN try_json_value(m.metadata, '$.state') AS value",
    ] {
        let error = memory_limited.query(query).unwrap_err();
        assert!(
            matches!(error, hawdb::HawDBError::ResourceBudgetExceeded(_)),
            "{query}: {error}"
        );
    }

    // Cancellation / deadline exceeded must still propagate.
    for query in [
        "MATCH (m:Memory) RETURN try_json_string(m.metadata, '$.state') AS value",
        "MATCH (m:Memory) RETURN try_json_value(m.metadata, '$.state') AS value",
    ] {
        let error = db
            .query_with_context(query, &RuntimeTaskContext::with_timeout(Duration::ZERO))
            .unwrap_err();
        assert!(
            matches!(
                &error,
                hawdb::HawDBError::RuntimeTaskStopped(
                    hawdb::RuntimeCancellationReason::DeadlineExceeded
                )
            ),
            "{query}: {error}"
        );
    }
}

#[test]
fn json_value_group_keys_propagate_errors_in_partial_and_buffered_aggregates() {
    let parameters = BTreeMap::from([("path".into(), Value::String("$.source".into()))]);
    for (metadata, expected) in [
        (Value::String("{invalid".into()), "invalid JSON"),
        (Value::Int(12), "string document"),
        (
            Value::String(r#"{"source":{"nested":1}}"#.into()),
            "not scalar",
        ),
        (Value::String(r#"{"source":[1]}"#.into()), "not scalar"),
        (
            Value::String(r#"{"source":18446744073709551615}"#.into()),
            "signed 64-bit range",
        ),
        (
            Value::String(format!(r#"{{"source":"{}"}}"#, "a".repeat(1024 * 1024))),
            "1 MiB input limit",
        ),
    ] {
        let mut db = Database::new();
        db.query(r#"CREATE (:Memory {id: 1, metadata: '{"source":"valid"}'})"#)
            .unwrap();
        db.query_with_params(
            "CREATE (:Memory {id: 2, metadata: $metadata})",
            &BTreeMap::from([("metadata".into(), metadata)]),
        )
        .unwrap();
        for aggregate in ["COUNT(*)", "COUNT(DISTINCT m.id)"] {
            for expression in [
                "json_value(m.metadata, $path)",
                "coalesce(json_value(m.metadata, $path), 'fallback')",
                "CASE WHEN m.id > 0 THEN json_value(m.metadata, $path) ELSE NULL END",
            ] {
                let query = format!(
                    "MATCH (m:Memory) WITH {expression} AS origin, {aggregate} AS total RETURN origin, total"
                );
                let error = db.query_with_params(&query, &parameters).unwrap_err();
                assert!(matches!(error, hawdb::HawDBError::Execution(_)), "{error}");
                assert!(error.to_string().contains(expected), "{query}: {error}");
            }
        }
        let count = db
            .query("MATCH (m:Memory) RETURN COUNT(*) AS total")
            .unwrap();
        assert_eq!(count.rows[0].get("total"), Some(&Value::Int(2)));
    }
}

#[test]
fn json_value_group_keys_preserve_missing_and_null_values() {
    let mut db = Database::new();
    for (id, metadata) in [
        (1, Value::Null),
        (2, Value::String("{}".into())),
        (3, Value::String(r#"{"source":null}"#.into())),
        (4, Value::String(r#"{"source":"valid"}"#.into())),
    ] {
        db.query_with_params(
            "CREATE (:Memory {id: $id, metadata: $metadata})",
            &BTreeMap::from([("id".into(), Value::Int(id)), ("metadata".into(), metadata)]),
        )
        .unwrap();
    }
    for aggregate in ["COUNT(*)", "COUNT(DISTINCT m.id)"] {
        for (expression, missing) in [
            ("json_value(m.metadata, $path)", Value::Null),
            (
                "coalesce(json_value(m.metadata, $path), 'fallback')",
                Value::String("fallback".into()),
            ),
        ] {
            let query = format!(
                "MATCH (m:Memory) WITH {expression} AS origin, {aggregate} AS total RETURN origin, total"
            );
            let result = db
                .query_with_params(
                    &query,
                    &BTreeMap::from([("path".into(), Value::String("$.source".into()))]),
                )
                .unwrap();
            assert_eq!(result.rows.len(), 2, "{query}");
            for (origin, total) in [(missing, 3), (Value::String("valid".into()), 1)] {
                let row = result
                    .rows
                    .iter()
                    .find(|row| row.get("origin") == Some(&origin))
                    .unwrap();
                assert_eq!(row.get("total"), Some(&Value::Int(total)), "{query}");
            }
        }
    }
}

#[test]
fn json_expression_positions_share_configured_and_runtime_memory_admission() {
    use hawdb::{HawDBError, ResourceBudgetScope, RuntimeMemoryReservation};
    use std::num::NonZeroUsize;

    let cases = [
        ("MATCH (m:Memory) RETURN json_value(m.metadata, $path) AS value", "$.source", vec![vec![Value::String("ok".into())]; 2], "external_read"),
        ("MATCH (m:Memory) WHERE json_value(m.metadata, $path) = 'ok' RETURN COUNT(*) AS total", "$.source", vec![vec![Value::Int(2)]], "external_read"),
        ("MATCH (m:Memory) WHERE json_value(m.metadata, $path) <> '' RETURN COUNT(*) AS total", "$.source", vec![vec![Value::Int(2)]], "external_read"),
        ("MATCH (m:Memory) WHERE json_value(m.metadata, $path) > 'a' RETURN COUNT(*) AS total", "$.source", vec![vec![Value::Int(2)]], "external_read"),
        ("MATCH (m:Memory) WHERE json_value(m.metadata, $path) IN ['ok'] RETURN COUNT(*) AS total", "$.source", vec![vec![Value::Int(2)]], "external_read"),
        ("MATCH (m:Memory) WHERE json_value(m.metadata, $path) CONTAINS 'o' RETURN COUNT(*) AS total", "$.source", vec![vec![Value::Int(2)]], "external_read"),
        ("MATCH (m:Memory) WHERE coalesce(json_value(m.metadata, $path), '') = 'ok' RETURN COUNT(*) AS total", "$.source", vec![vec![Value::Int(2)]], "external_read"),
        ("MATCH (m:Memory) WHERE CASE WHEN m.id > 0 THEN json_value(m.metadata, $path) ELSE '' END = 'ok' RETURN COUNT(*) AS total", "$.source", vec![vec![Value::Int(2)]], "external_read"),
        ("MATCH (m:Memory) WITH json_value(m.metadata, $path) AS origin, COUNT(*) AS total RETURN origin, total", "$.source", vec![vec![Value::String("ok".into()), Value::Int(2)]], "blocking_state"),
        ("MATCH (m:Memory) WITH json_value(m.metadata, $path) AS origin, COUNT(DISTINCT m.id) AS total RETURN origin, total", "$.source", vec![vec![Value::String("ok".into()), Value::Int(2)]], "blocking_state"),
        ("MATCH (m:Memory) RETURN m.id AS id ORDER BY json_value(m.metadata, $path)", "$.rank", vec![vec![Value::Int(2)], vec![Value::Int(1)]], "blocking_state"),
        ("MATCH (m:Memory) RETURN m.id AS id ORDER BY json_value(m.metadata, $path) LIMIT 1", "$.rank", vec![vec![Value::Int(2)]], "blocking_state"),
    ];
    let cases: Vec<_> = cases
        .into_iter()
        .flat_map(|(query, path, expected, memory_class)| {
            let mut variants = vec![(query.to_owned(), path, expected.clone(), memory_class)];
            if path == "$.source" {
                variants.push((
                    query.replace("json_value(", "json_string("),
                    path,
                    expected,
                    memory_class,
                ));
            }
            variants
        })
        .collect();
    for (configured, runtime) in [
        (8192, None),
        (65536, Some(8192)),
        (8192, Some(65536)),
        (65536, None),
        (65536, Some(65536)),
    ] {
        let mut db = Database::new_with_config(DatabaseConfig {
            execution_memory: hawdb::executor::ExecutionMemoryConfig {
                query_memory_bytes: NonZeroUsize::new(configured).unwrap(),
                batch_rows: NonZeroUsize::MIN,
                batch_payload_bytes: NonZeroUsize::new(2048).unwrap(),
                ..Default::default()
            },
            ..Default::default()
        });
        for (id, rank) in [(1, 2), (2, 1)] {
            let metadata = format!(
                r#"{{"source":"ok","rank":{rank},"padding":"{}"}}"#,
                "x".repeat(256)
            );
            db.query_with_params(
                "CREATE (:Memory {id: $id, metadata: $metadata})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("metadata".into(), Value::String(metadata)),
                ]),
            )
            .unwrap();
        }
        let context = runtime.map_or_else(RuntimeTaskContext::default, |bytes| {
            RuntimeTaskContext::default()
                .with_memory_reservation(RuntimeMemoryReservation::new(bytes, 65536))
        });
        // The source rows fit even at the low limit; only JSON working memory refuses.
        assert_eq!(
            db.query_with_context("MATCH (m:Memory) RETURN m.metadata AS value", &context)
                .unwrap()
                .rows
                .len(),
            2
        );
        for (query, path, expected, memory_class) in &cases {
            let parameters = BTreeMap::from([("path".into(), Value::String((*path).into()))]);
            let result = db.query_with_params_context(query, &parameters, &context);
            if configured == 8192 || runtime == Some(8192) {
                let error = result.unwrap_err();
                let HawDBError::ResourceBudgetExceeded(cause) = error else {
                    panic!("{query}: expected typed memory refusal, got {error}");
                };
                assert_eq!(cause.budget, 8192, "{query}");
                assert!(cause.requested > 8192, "{query}: {cause:?}");
                assert_eq!(
                    cause.memory_class.map(hawdb::MemoryClass::as_str),
                    Some(*memory_class),
                    "{query}"
                );
                let (scope, origin) = if configured == 8192 {
                    (
                        ResourceBudgetScope::Account,
                        "ExecutionMemoryConfig.query_memory_bytes",
                    )
                } else {
                    (
                        ResourceBudgetScope::Query,
                        "RuntimeTaskContext.memory_reservation.memory_bytes",
                    )
                };
                assert_eq!(cause.scope, scope, "{query}");
                assert_eq!(cause.budget_option.as_str(), origin, "{query}");
            } else {
                let result = result.unwrap_or_else(|error| panic!("{query}: {error}"));
                assert_eq!(
                    result
                        .rows
                        .value_rows()
                        .map(<[Value]>::to_vec)
                        .collect::<Vec<_>>(),
                    *expected,
                    "{query}"
                );
            }
        }
        assert_eq!(
            db.query_with_context("MATCH (m:Memory) RETURN COUNT(*) AS total", &context)
                .unwrap()
                .rows[0]
                .get("total"),
            Some(&Value::Int(2))
        );
    }
}

#[test]
fn browser_clock_and_randomness_generate_distinct_uuidv7_values() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY)")
        .unwrap();
    db.query_sql("INSERT INTO items (id) VALUES (1)").unwrap();
    let first = db.query_sql("SELECT uuidv7() AS id FROM items").unwrap();
    let second = db.query_sql("SELECT uuidv7() AS id FROM items").unwrap();
    assert_ne!(first.rows[0].get("id"), second.rows[0].get("id"));
    let Some(Value::Uuid(id)) = first.rows[0].get("id") else {
        panic!("expected UUID value")
    };
    assert_eq!(id.get_version_num(), 7);
}

#[test]
fn expired_deadline_returns_an_error_without_poisoning_the_database() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1})").unwrap();
    let context = RuntimeTaskContext::with_timeout(Duration::ZERO);
    assert!(db
        .query_with_context("MATCH (m:Memory) RETURN m.id AS id", &context)
        .is_err());
    assert_eq!(
        db.query("MATCH (m:Memory) RETURN m.id AS id")
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[test]
fn result_budget_returns_an_error_instead_of_partial_rows() {
    let mut db = Database::new_with_config(DatabaseConfig {
        max_read_result_rows: Some(1),
        ..DatabaseConfig::default()
    });
    db.query("CREATE (:Memory {id: 1})").unwrap();
    db.query("CREATE (:Memory {id: 2})").unwrap();
    let error = db.query("MATCH (m:Memory) RETURN m.id AS id").unwrap_err();
    assert!(
        error.to_string().contains("max_read_result_rows"),
        "{error}"
    );
    assert_eq!(
        db.query("MATCH (m:Memory) RETURN m.id AS id LIMIT 1")
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[test]
fn segment_read_waves_keep_order_and_budget_on_the_serial_backend() {
    use hawdb::{
        SegmentBytes, SegmentRangeReader, SegmentReadError, SegmentReadExecutor, SegmentReadRange,
        SegmentReadScheduler,
    };
    use std::num::{NonZeroU64, NonZeroUsize};

    struct MemoryReader;
    impl SegmentRangeReader for MemoryReader {
        fn read_range(&self, range: &SegmentReadRange) -> Result<SegmentBytes, SegmentReadError> {
            Ok(vec![range.offset as u8; range.length.get() as usize].into())
        }
    }

    let schedule = SegmentReadScheduler::new(NonZeroUsize::new(2).unwrap(), NonZeroU64::MIN)
        .schedule([
            SegmentReadRange::new(1, 1, 0, NonZeroU64::MIN),
            SegmentReadRange::new(1, 2, 1, NonZeroU64::MIN),
        ]);
    let mut bytes = Vec::new();
    let report = SegmentReadExecutor::new(NonZeroU64::new(2).unwrap())
        .execute(&MemoryReader, &schedule, |payload| {
            bytes.extend_from_slice(&payload.bytes);
            Ok::<_, std::convert::Infallible>(())
        })
        .unwrap();
    assert_eq!(bytes, [0, 1]);
    assert_eq!(report.range_count, 2);
    let error = SegmentReadExecutor::new(NonZeroU64::MIN)
        .execute(
            &MemoryReader,
            &schedule,
            |_| -> Result<(), std::convert::Infallible> {
                panic!("an over-budget wave must not deliver a partial result");
            },
        )
        .unwrap_err();
    assert!(error.to_string().contains("budget"), "{error}");
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
#[test]
fn persistent_open_is_rejected() {
    let error = match Database::open("browser-database") {
        Ok(_) => panic!("persistent open must fail"),
        Err(error) => error,
    };
    assert!(error
        .to_string()
        .contains("persistent storage is unavailable"));
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
#[test]
fn sort_that_needs_disk_spill_fails_explicitly() {
    let mut config = DatabaseConfig::default();
    config.execution_memory.blocking_operator_bytes =
        std::num::NonZeroUsize::new(64 * 1024).unwrap();
    let mut db = Database::new_with_config(config);
    for id in 0..128 {
        db.query_with_params(
            "CREATE (:Memory {id: $id, title: $title})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                (
                    "title".into(),
                    Value::String(format!("{id:04}{}", "x".repeat(2048))),
                ),
            ]),
        )
        .unwrap();
    }
    let error = db
        .query("MATCH (m:Memory) RETURN m.title AS title ORDER BY title DESC")
        .unwrap_err();
    assert!(
        error.to_string().contains("disk spill is unavailable"),
        "{error}"
    );
    assert_eq!(
        db.query("MATCH (m:Memory) WHERE m.id = 0 RETURN m.id AS id")
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[test]
fn fromless_select_evaluates_once_and_rejects_column_references() {
    let mut db = Database::new();
    let output = db
        .query_sql("SELECT 1 AS one, version() AS server_version")
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(output.rows[0].get("one"), Some(&Value::Int(1)));
    assert!(matches!(
        output.rows[0].get("server_version"),
        Some(Value::String(version)) if version.starts_with("HawDB ")
    ));
    assert!(db.query_sql("SELECT does_not_exist").is_err());
}

#[test]
fn database_instance_identity_is_stable_and_distinguishes_equal_state() {
    let mut database = Database::new();
    let identity = database.instance_identity().unwrap();
    let another = Database::new();
    assert_eq!(
        database.commit_epoch().unwrap(),
        another.commit_epoch().unwrap()
    );
    assert_ne!(identity, another.instance_identity().unwrap());
    assert_eq!(identity.clone(), identity);
    database.query("CREATE (:Memory {id: 'instance'})").unwrap();
    assert_eq!(database.instance_identity().unwrap(), identity);
    let moved = database;
    assert_eq!(moved.instance_identity().unwrap(), identity);
    drop(moved);
    assert_ne!(Database::new().instance_identity().unwrap(), identity);
}

#[test]
fn consumed_retained_node_snapshot_keeps_old_data_and_task_bound_after_database_drop() {
    use hawdb::{
        RetainedNodeField, RetainedNodeSnapshotCursor, RetainedQueryOptions, RetainedQueryStatus,
    };

    let mut db = Database::new();
    db.query("CREATE NODE TABLE Item").unwrap();
    db.query("CREATE PROPERTY ON NODE TABLE Item(key) TYPE INT")
        .unwrap();
    db.query("CREATE INDEX ON :Item(key)").unwrap();
    db.query("CREATE CONSTRAINT ON :Item(key) ASSERT UNIQUE")
        .unwrap();
    db.query_with_params(
        "UNWIND $rows AS row CREATE (:Item {key: row.key, text: 'original'})",
        &BTreeMap::from([(
            "rows".into(),
            Value::List(
                (0..17)
                    .map(|key| Value::Map(BTreeMap::from([("key".into(), Value::Int(key))])))
                    .collect(),
            ),
        )]),
    )
    .unwrap();
    let context = RuntimeTaskContext::default();
    let cancellation = context.cancellation().clone();
    let snapshot = db.begin_read_transaction_with_context(&context).unwrap();
    drop(context);
    let parameters = BTreeMap::from([("key".into(), Value::Int(7))]);
    db.query_with_params(
        "MATCH (n:Item {key: $key}) SET n.text = 'current'",
        &parameters,
    )
    .unwrap();
    let mut cursor: RetainedNodeSnapshotCursor = snapshot
        .into_retained_node_query(
            "MATCH (n:Item {key: $key}) RETURN n AS node",
            &parameters,
            RetainedQueryOptions::default(),
        )
        .unwrap();
    drop(db);
    let view = cursor.next_node().unwrap().unwrap();
    assert!(matches!(view.field("text").unwrap(),
        Some(RetainedNodeField::Value(Value::String(text))) if text == "original"));
    cancellation.cancel();
    assert!(cursor.next_node().is_err());
    assert_eq!(cursor.status(), RetainedQueryStatus::Failed);
    drop(cursor);
    assert_eq!(view.status(), RetainedQueryStatus::Failed);
    assert!(matches!(view.field("text").unwrap(),
        Some(RetainedNodeField::Value(Value::String(text))) if text == "original"));
}

#[cfg(not(feature = "vector-search"))]
#[test]
fn schema_bound_vector_index_refuses_unavailable_native_backend() {
    use hawdb::{HawDBError, RuntimeCapability, VectorIndexBuildError, VectorIndexField};
    let mut db = Database::new();
    let error = db
        .create_vector_index(
            "unavailable",
            &VectorIndexField::SqlColumn {
                table: "items".into(),
                column: "embedding".into(),
            },
            "unavailable-vector-index",
            hawdb::SearchProjectionConsumerOptions::new(std::num::NonZeroU64::new(10).unwrap()),
            Default::default(),
        )
        .unwrap_err();
    assert!(matches!(
        error,
        VectorIndexBuildError::Query(HawDBError::CapabilityUnavailable {
            capability: RuntimeCapability::VectorSearch,
        })
    ));
}

#[test]
fn experimental_elastic_query_memory_preserves_results_and_explicit_caps() {
    use hawdb::experimental::{ElasticMemoryPolicy, ElasticMemoryPool};
    use std::num::{NonZeroU64, NonZeroUsize};

    let nz = |v| NonZeroU64::new(v).unwrap();
    let pool =
        ElasticMemoryPool::new(nz(8 << 20), nz(4096), NonZeroUsize::new(4).unwrap()).unwrap();
    let policy = ElasticMemoryPolicy::new(nz(4096), nz(4096), nz(4 << 20)).unwrap();
    let owner = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
    let task = owner
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    let mut db = Database::new();
    let statement = "UNWIND range(1, 128) AS n RETURN n ORDER BY n DESC";
    let expected = db.query(statement).unwrap();
    let actual = db.query_with_context(statement, &task).unwrap();
    assert_eq!(actual.rows, expected.rows);
    assert_eq!(actual.rows.len(), 128);
    assert!(owner.snapshot().peak_bytes > 4096);
    assert!(pool.snapshot().granted_bytes <= 8 << 20);
    drop(owner);
    assert_eq!(pool.snapshot().retained_owners, 1);
    assert!(pool.snapshot().granted_bytes > 0);
    drop((actual, expected, task));
    assert_eq!(pool.snapshot().granted_bytes, 0);

    let tiny = ElasticMemoryPolicy::new(nz(1), nz(1), nz(2)).unwrap();
    let owner = pool.request(tiny).unwrap().try_admit().unwrap().unwrap();
    let task = owner
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    assert!(db.query_with_context(statement, &task).is_err());
    drop((owner, task));
    assert_eq!(pool.snapshot().granted_bytes, 0);
    assert_eq!(db.query(statement).unwrap().rows.len(), 128);
}

#[test]
fn experimental_elastic_rollback_drains_active_and_retained_queries() {
    use hawdb::experimental::{ElasticBenefitPolicy, ElasticMemoryPolicy, ElasticMemoryPool};
    use hawdb::QueryStreamOptions;
    use std::num::{NonZeroU64, NonZeroUsize};

    for weighted in [false, true] {
        let n = |x| NonZeroU64::new(x).unwrap();
        let capacity = 8 << 20;
        let pool =
            ElasticMemoryPool::new(n(capacity), n(4096), NonZeroUsize::new(4).unwrap()).unwrap();
        if weighted {
            pool.set_benefit_policy(Some(
                ElasticBenefitPolicy::new(
                    Duration::from_secs(1),
                    Duration::from_secs(5),
                    4u8.try_into().unwrap(),
                )
                .unwrap(),
            ));
        }
        let admit = || {
            pool.request(ElasticMemoryPolicy::new(n(4096), n(4096), n(capacity / 2)).unwrap())
                .unwrap()
                .try_admit()
                .unwrap()
                .unwrap()
        };
        let mut db = Database::new();
        let mut fixed = Database::new();
        let sql = "UNWIND range(1, 128) AS n RETURN n ORDER BY n DESC";
        let first = admit();
        let context = first
            .bind_task_context(RuntimeTaskContext::default())
            .unwrap();
        let held = db.query_with_context(sql, &context).unwrap();
        drop((first, context));
        let retained = pool.snapshot();
        assert_eq!(retained.retained_owners, 1);
        assert!(retained.granted_bytes > 0);
        let owner = admit();
        let task = owner
            .bind_task_context(RuntimeTaskContext::default())
            .unwrap();
        let mut pending = pool
            .request(ElasticMemoryPolicy::new(n(capacity), n(capacity), n(capacity)).unwrap())
            .unwrap();
        assert!(pending.try_admit().unwrap().is_none());
        let mut pending = Some(pending);
        let mut tx = db.begin_read_transaction().unwrap();
        let mut rows = Vec::new();
        tx.query_with_params_streaming_context(
            sql,
            &BTreeMap::new(),
            QueryStreamOptions::default(),
            &task,
            |row| {
                if rows.is_empty() {
                    assert_eq!(pool.snapshot().pending_queries, 1);
                    let old = owner.snapshot();
                    assert!(old.used_bytes > 0);
                    // Roll back host routing while the old stream owns a live row.
                    // Withdraw queued work and send new requests through fixed admission.
                    drop(pending.take());
                    let before = pool.snapshot();
                    assert_eq!(before.pending_queries, 0);
                    assert_eq!(before.active_queries, 1);
                    assert_eq!(before.retained_owners, 1);
                    assert_eq!(owner.snapshot().granted_bytes, old.granted_bytes);
                    assert_eq!(fixed.query(sql).unwrap().rows, held.rows);
                    assert_eq!(pool.snapshot(), before);
                }
                assert_eq!(row.get("n"), Some(&Value::Int(128 - rows.len() as i64)));
                rows.push(row);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(rows.len(), 128);
        assert_eq!(rows, held.rows);
        drop((tx, owner, task, rows));
        let drained = pool.snapshot();
        assert_eq!(drained.active_queries, 0);
        assert_eq!(drained.pending_queries, 0);
        assert_eq!(drained.retained_owners, 1);
        assert_eq!(drained.granted_bytes, retained.granted_bytes);
        assert_eq!(db.query(sql).unwrap().rows, held.rows);
        assert_eq!(pool.snapshot(), drained);
        drop(held);
        assert_eq!(pool.snapshot().granted_bytes, 0);
        assert_eq!(pool.snapshot().retained_owners, 0);
    }
}

#[test]
fn experimental_elastic_governed_results_keep_memory_but_release_execution() {
    use hawdb::experimental::{ElasticMemoryPolicy, ElasticMemoryPool};
    use hawdb::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
    };
    use std::num::{NonZeroU64, NonZeroUsize};

    let nz = |v| NonZeroU64::new(v).unwrap();
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(256 << 20),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(2).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
    );
    let pool = ElasticMemoryPool::new_governed(
        governor.clone(),
        nz(8 << 20),
        nz(4096),
        NonZeroUsize::new(4).unwrap(),
    )
    .unwrap();
    let owner = pool
        .request(ElasticMemoryPolicy::new(nz(4096), nz(4096), nz(4 << 20)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let execution = governor
        .try_admit(RuntimeWorkRequest::foreground_query(0, 0))
        .unwrap();
    let task = owner
        .bind_execution_context(&execution, RuntimeTaskContext::default())
        .unwrap();
    let mut db = Database::new();
    let statement = "UNWIND range(1, 128) AS n RETURN n ORDER BY n DESC";
    let before_switch = owner.snapshot();
    // The host switches new admissions to fixed budgets while the existing
    // elastic query still owns its original context and execution permit.
    let fixed = governor
        .try_admit(RuntimeWorkRequest::foreground_query(128 << 20, 4 << 20))
        .unwrap();
    let fixed_task = fixed.bind_task_context(RuntimeTaskContext::default());
    let expected = db.query_with_context(statement, &fixed_task).unwrap();
    assert_eq!(owner.snapshot(), before_switch);
    assert_eq!(pool.snapshot().granted_bytes, before_switch.granted_bytes);
    drop((fixed_task, fixed));
    let actual = db.query_with_context(statement, &task).unwrap();
    assert_eq!(actual.rows, expected.rows);
    assert_eq!(actual.rows.len(), 128);
    assert_eq!(actual.rows[0]["n"], Value::Int(128));
    assert_eq!(actual.rows[127]["n"], Value::Int(1));
    drop(expected);
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        pool.snapshot().granted_bytes
    );
    assert!(owner.snapshot().peak_bytes > before_switch.granted_bytes);
    drop((execution, owner, task));
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    assert!(governor.snapshot().admitted_memory_bytes > 0);
    drop(actual);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn experimental_elastic_context_constraints_preserve_domain_identity() {
    use hawdb::experimental::{ElasticMemoryPolicy, ElasticMemoryPool};
    use std::num::{NonZeroU64, NonZeroUsize};

    let nz = |v| NonZeroU64::new(v).unwrap();
    let pool = ElasticMemoryPool::new(nz(8192), nz(64), NonZeroUsize::new(4).unwrap()).unwrap();
    let policy = ElasticMemoryPolicy::new(nz(64), nz(64), nz(8192)).unwrap();
    let first = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
    let second = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
    let a = first
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    let b = second
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    assert!(a.constrained_by(&a.child()).is_ok());
    assert!(a.constrained_by(&b).is_err());
    let linked = a.constrained_by(&RuntimeTaskContext::default()).unwrap();
    assert!(linked.has_resource_controllers());
    a.cancellation().cancel();
    assert!(linked.checkpoint().is_err());
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn experimental_elastic_observation_preserves_terminal_cause_and_retained_ownership() {
    use hawdb::experimental::{
        query_elastic_observed, ElasticMemoryError, ElasticMemoryPolicy, ElasticMemoryPool,
        ElasticQueryError, ElasticQueryObservation, ElasticQueryOptions, ElasticQueryOutcome,
        ElasticQueryPhase,
    };
    use hawdb::{HawDBError, QueryRequest, RuntimeCancellationReason};
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::time::Duration;

    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let pool = ElasticMemoryPool::new(n(8 << 20), n(4096), NonZeroUsize::new(4).unwrap()).unwrap();
    let options = ElasticQueryOptions::new(n(4096), n(4 << 20), Duration::ZERO).unwrap();
    let mut db = Database::new();
    let query = "UNWIND range(1, 128) AS n RETURN n ORDER BY n DESC";
    let observation = ElasticQueryObservation::default();
    let result = query_elastic_observed(
        &mut db,
        QueryRequest::new(query),
        &pool,
        options,
        &observation,
    )
    .unwrap();
    assert_eq!(result.output.rows, db.query(query).unwrap().rows);
    let report = observation.report();
    assert_eq!(report.phase, ElasticQueryPhase::Finished);
    assert_eq!(report.outcome, Some(ElasticQueryOutcome::Succeeded));
    let execution = report.execution.as_ref().unwrap();
    assert!(execution.pipeline.query_memory_peak_bytes > 0);
    assert!(execution
        .operators
        .iter()
        .any(|operator| operator.input_rows == 128));
    assert!(execution
        .operators
        .iter()
        .all(|operator| operator.spilled_bytes == 0));
    let memory = report.memory.unwrap();
    assert!(memory.diagnostics.closed);
    assert!(memory.retained_charge_bytes > 0);
    assert_eq!(memory.memory.granted_bytes, pool.snapshot().granted_bytes);
    assert!(matches!(
        query_elastic_observed(
            &mut db,
            QueryRequest::new(query),
            &pool,
            options,
            &observation,
        ),
        Err(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy))
    ));
    assert_eq!(observation.report(), report);
    assert!(std::sync::Arc::ptr_eq(
        observation.report().execution.as_ref().unwrap(),
        execution,
    ));
    drop(result);
    assert_eq!(
        observation.report().memory.unwrap().retained_charge_bytes,
        0
    );
    assert_eq!(pool.snapshot().granted_bytes, 0);

    let stopped = ElasticQueryObservation::default();
    let context = RuntimeTaskContext::default();
    context.cancellation().cancel();
    assert!(matches!(
        query_elastic_observed(
            &mut db,
            QueryRequest::new(query).with_task_context(&context),
            &pool,
            options,
            &stopped,
        ),
        Err(ElasticQueryError::Query(HawDBError::RuntimeTaskStopped(
            RuntimeCancellationReason::Cancelled
        )))
    ));
    assert_eq!(
        stopped.report().outcome,
        Some(ElasticQueryOutcome::Stopped(
            RuntimeCancellationReason::Cancelled
        ))
    );
    assert!(stopped.report().memory.is_none());
    assert!(stopped.report().execution.is_none());

    let blocker = pool
        .request(ElasticMemoryPolicy::new(n(8 << 20), n(8 << 20), n(8 << 20)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let timed_out = ElasticQueryObservation::default();
    assert!(matches!(
        query_elastic_observed(
            &mut db,
            QueryRequest::new(query),
            &pool,
            options,
            &timed_out,
        ),
        Err(ElasticQueryError::Memory(ElasticMemoryError::TimedOut))
    ));
    let report = timed_out.report();
    assert!(report.execution.is_none());
    assert_eq!(
        report.outcome,
        Some(ElasticQueryOutcome::Memory(ElasticMemoryError::TimedOut))
    );
    assert!(report.memory.unwrap().diagnostics.closed);
    assert!(!report.memory.unwrap().queued);
    assert_eq!(pool.snapshot().pending_queries, 0);
    assert_eq!(pool.snapshot().granted_bytes, 8 << 20);
    drop(blocker);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn experimental_elastic_sort_spills_before_competing_row_growth_is_refused() {
    check_sort_with_competing_demand(192, 96, 8192, false);
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn experimental_elastic_small_run_carry() {
    // A narrow live share makes run descriptors compete with each input.
    // Keep the default cumulative run limit even under this pressure.
    check_sort_with_competing_demand(72, 48, 4096, true);
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
fn check_sort_with_competing_demand(
    pool_kib: u64,
    blocking_kib: usize,
    width: usize,
    aggregate: bool,
) {
    use hawdb::experimental::{
        query_elastic_observed, ElasticMemoryError, ElasticMemoryPolicy, ElasticMemoryPool,
        ElasticQueryObservation, ElasticQueryOptions,
    };
    use std::num::{NonZeroU64, NonZeroUsize};

    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let path = std::env::temp_dir().join(format!(
        "hawdb-sort-credit-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    ));
    std::fs::create_dir(&path).unwrap();
    let memory = hawdb::executor::ExecutionMemoryConfig {
        spill_directory: path.clone(),
        min_spill_free_bytes: NonZeroU64::MIN,
        blocking_operator_bytes: NonZeroUsize::new(blocking_kib << 10).unwrap(),
        batch_payload_bytes: NonZeroUsize::new(width * 2).unwrap(),
        ..Default::default()
    };
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory: memory.clone(),
        ..Default::default()
    });
    let capacity = pool_kib << 10;
    let pool = ElasticMemoryPool::new(n(capacity), n(1024), NonZeroUsize::new(4).unwrap()).unwrap();
    let admit = || {
        pool.request(ElasticMemoryPolicy::new(n(1024), n(1024), n(capacity)).unwrap())
            .unwrap()
            .try_admit()
            .unwrap()
            .unwrap()
    };
    let anchor = admit();
    let peer = admit();
    // Leave unmet demand without physically pinning half the pool.
    assert!(matches!(
        peer.reserve(capacity),
        Err(ElasticMemoryError::Capacity)
    ));
    drop(anchor);
    let params = BTreeMap::from([("payload".into(), Value::String("x".repeat(width)))]);
    for (suffix, expected, spills) in [
        ("", 168, true),
        (" LIMIT 24", 24, true),
        (" LIMIT 3", 3, false),
    ] {
        let observation = ElasticQueryObservation::default();
        let projection = if aggregate {
            "count(*) AS total, sum(n) AS checksum"
        } else {
            "n, size(payload) AS bytes"
        };
        let statement = format!("UNWIND range(1, 168) AS n WITH n, $payload AS payload ORDER BY n DESC{suffix} RETURN {projection}");
        let result = query_elastic_observed(
            &mut db,
            hawdb::QueryRequest::new(&statement).with_params(&params),
            &pool,
            ElasticQueryOptions::new(n(4096), n(capacity), Duration::from_secs(1)).unwrap(),
            &observation,
        )
        .unwrap_or_else(|error| panic!("{statement}: {error:?}"));
        if aggregate {
            let total = expected as i64;
            assert_eq!(result.output.rows.len(), 1);
            let row = &result.output.rows[0];
            assert_eq!(row.get("total"), Some(&Value::Int(total)));
            assert_eq!(
                row.get("checksum"),
                Some(&Value::Int(total * (337 - total) / 2))
            );
        } else {
            assert_eq!(result.output.rows.len(), expected);
            for (index, row) in result.output.rows.iter().enumerate() {
                assert_eq!(row.get("n"), Some(&Value::Int(168 - index as i64)));
                assert_eq!(row.get("bytes"), Some(&Value::Int(width as i64)));
            }
        }
        let report = observation.report().memory.unwrap();
        assert_eq!(report.events.spill_runs > 0, spills, "{statement}");
        assert!(report.diagnostics.peak_grant_bytes <= capacity - 1024);
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_bytes, 0);
        drop(result);
        assert_eq!(pool.snapshot().granted_bytes, peer.snapshot().granted_bytes);
    }
    drop(peer);
    assert_eq!(pool.snapshot().granted_bytes, 0);
    std::fs::remove_dir_all(path).unwrap();
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn experimental_elastic_observation_retains_actual_spill_reports_after_cleanup() {
    use hawdb::experimental::{
        query_elastic_observed, ElasticMemoryPool, ElasticQueryObservation, ElasticQueryOptions,
    };
    use std::num::{NonZeroU64, NonZeroUsize};
    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let path = std::env::temp_dir().join(format!(
        "hawdb-elastic-report-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    ));
    std::fs::create_dir(&path).unwrap();
    let memory = hawdb::executor::ExecutionMemoryConfig {
        spill_directory: path.clone(),
        min_spill_free_bytes: NonZeroU64::MIN,
        blocking_operator_bytes: NonZeroUsize::new(64 << 10).unwrap(),
        ..hawdb::executor::ExecutionMemoryConfig::default()
    };
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory: memory.clone(),
        ..DatabaseConfig::default()
    });
    let statement = "UNWIND range(1, 512) AS n RETURN n, $payload AS payload ORDER BY n DESC";
    let params = BTreeMap::from([("payload".into(), Value::String("x".repeat(2048)))]);
    let expected = db.query_with_params(statement, &params).unwrap();
    let pool = ElasticMemoryPool::new(n(32 << 20), n(4096), NonZeroUsize::new(4).unwrap()).unwrap();
    let options =
        ElasticQueryOptions::new(n(4096), n(16 << 20), std::time::Duration::ZERO).unwrap();
    let observation = ElasticQueryObservation::default();
    let result = query_elastic_observed(
        &mut db,
        hawdb::QueryRequest::new(statement).with_params(&params),
        &pool,
        options,
        &observation,
    )
    .unwrap();
    assert_eq!(result.output.rows, expected.rows);
    let report = observation.report();
    let execution = report.execution.as_ref().unwrap();
    assert!(!execution.blocking_operator_kinds.is_empty());
    assert!(execution
        .operators
        .iter()
        .any(|operator| operator.spilled_bytes > 0 && operator.spill_run_count > 0));
    assert!(execution.pipeline.query_memory_peak_bytes > 0);
    assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
    assert_eq!(memory.spill_pool_snapshot().unwrap().active_bytes, 0);
    drop(result);
    assert_eq!(pool.snapshot().granted_bytes, 0);
    assert_eq!(observation.report().execution.as_ref(), Some(execution));
    std::fs::remove_dir_all(path).unwrap();
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn experimental_elastic_failed_spill_preserves_partial_counters_and_cause() {
    use hawdb::experimental::{
        query_elastic_observed, ElasticMemoryPool, ElasticQueryError, ElasticQueryObservation,
        ElasticQueryOptions,
    };
    use std::num::{NonZeroU64, NonZeroUsize};
    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let path = std::env::temp_dir().join(format!(
        "hawdb-elastic-failed-spill-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    ));
    std::fs::create_dir(&path).unwrap();
    let memory = hawdb::executor::ExecutionMemoryConfig {
        spill_directory: path.clone(),
        min_spill_free_bytes: NonZeroU64::MIN,
        max_spill_bytes: n(32 << 10),
        blocking_operator_bytes: NonZeroUsize::new(64 << 10).unwrap(),
        ..hawdb::executor::ExecutionMemoryConfig::default()
    };
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory: memory.clone(),
        ..DatabaseConfig::default()
    });
    let pool = ElasticMemoryPool::new(n(32 << 20), n(4096), NonZeroUsize::new(4).unwrap()).unwrap();
    let options =
        ElasticQueryOptions::new(n(4096), n(16 << 20), std::time::Duration::ZERO).unwrap();
    let observation = ElasticQueryObservation::default();
    let params = BTreeMap::from([("payload".into(), Value::String("x".repeat(2048)))]);
    let error = query_elastic_observed(
        &mut db,
        hawdb::QueryRequest::new(
            "UNWIND range(1, 512) AS n RETURN n, $payload AS payload ORDER BY n DESC",
        )
        .with_params(&params),
        &pool,
        options,
        &observation,
    )
    .unwrap_err();
    assert!(
        matches!(error, ElasticQueryError::Query(hawdb::HawDBError::ResourceBudgetExceeded(ref error))
        if error.resource == hawdb::ResourceBudgetKind::SpillBytes)
    );
    let report = observation.report();
    assert!(matches!(
        report.outcome,
        Some(hawdb::experimental::ElasticQueryOutcome::ResourceBudget {
            resource: hawdb::ResourceBudgetKind::SpillBytes,
            ..
        })
    ));
    assert!(report.execution.is_none());
    let events = report.memory.unwrap().events;
    assert!(events.completed_spill_trackers > 0);
    assert!(events.logical_spill_bytes > 0);
    assert!(events.logical_spill_bytes <= 32 << 10);
    assert!(events.spill_runs > 0);
    assert_eq!(pool.snapshot().granted_bytes, 0);
    let spill = memory.spill_pool_snapshot().unwrap();
    assert_eq!(spill.active_runs, 0);
    assert_eq!(spill.active_bytes, 0);
    assert_eq!(spill.pending_write_bytes, 0);
    std::fs::remove_dir_all(path).unwrap();
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn experimental_elastic_prepared_query_admits_and_releases_its_own_execution() {
    use hawdb::experimental::{
        query_elastic, ElasticMemoryPool, ElasticQueryError, ElasticQueryOptions,
    };
    use hawdb::{
        IoConcurrencyBudget, QueryRequest, RuntimeGovernor, RuntimeGovernorConfig,
        RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot,
    };
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::time::Duration;
    let n = |v| NonZeroU64::new(v).unwrap();
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(8 << 20),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(2).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
    );
    let pool = ElasticMemoryPool::new_governed(
        governor.clone(),
        n(8 << 20),
        n(4096),
        NonZeroUsize::new(4).unwrap(),
    )
    .unwrap();
    let options = ElasticQueryOptions::new(n(4096), n(4 << 20), Duration::from_secs(1)).unwrap();
    let mut db = Database::new();
    let statement = "UNWIND range(1, 128) AS n RETURN n ORDER BY n DESC";
    let expected = db.query(statement).unwrap();
    let result = query_elastic(&mut db, QueryRequest::new(statement), &pool, options).unwrap();
    assert_eq!(result.output.rows, expected.rows);
    assert!(result.requirements.startup_bytes() < 4096);
    assert!(result.memory.peak_bytes > 4096);
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    assert!(pool.snapshot().granted_bytes > 0);
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        pool.snapshot().granted_bytes
    );
    drop(result);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    db.query("CREATE (n:ElasticPrepared {id: 1})").unwrap();
    assert!(matches!(
        query_elastic(
            &mut db,
            QueryRequest::new("CREATE (n:ElasticPrepared {id: 2})"),
            &pool,
            options
        ),
        Err(ElasticQueryError::UnsupportedStatement)
    ));
    assert_eq!(
        db.query("MATCH (n:ElasticPrepared) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    let tiny = ElasticQueryOptions::new(n(1), n(1), Duration::ZERO).unwrap();
    assert!(matches!(
        query_elastic(&mut db, QueryRequest::new(statement), &pool, tiny),
        Err(ElasticQueryError::Memory(_))
    ));
    assert_eq!(pool.snapshot().granted_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    let cancelled = RuntimeTaskContext::default();
    cancelled.cancellation().cancel();
    assert!(matches!(
        query_elastic(
            &mut db,
            QueryRequest::new(statement).with_task_context(&cancelled),
            &pool,
            options
        ),
        Err(ElasticQueryError::Query(
            hawdb::HawDBError::RuntimeTaskStopped(_)
        ))
    ));
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn experimental_elastic_cache_attachment_preserves_persistent_query_results() {
    use hawdb::experimental::{
        attach_elastic_cache, query_elastic, ElasticMemoryPool, ElasticQueryOptions,
    };
    use std::num::{NonZeroU64, NonZeroUsize};
    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let path = std::env::temp_dir().join(format!(
        "hawdb-elastic-cache-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&path).unwrap();
    let config = DatabaseConfig {
        storage_residency_mode: hawdb::StorageResidencyMode::OutOfCore,
        segment_cache_capacity_bytes: 256 << 10,
        ..DatabaseConfig::default()
    };
    let statement = "MATCH (n:ElasticCache) RETURN n.id AS id ORDER BY id";
    let expected = {
        let mut db = Database::open_with_config(&path, config.clone()).unwrap();
        db.query_with_params(
            "UNWIND $rows AS row CREATE (:ElasticCache {id: row.id})",
            &BTreeMap::from([(
                "rows".into(),
                Value::List(
                    (1..=128)
                        .map(|id| Value::Map(BTreeMap::from([("id".into(), Value::Int(id))])))
                        .collect(),
                ),
            )]),
        )
        .unwrap();
        db.checkpoint().unwrap();
        db.query(statement).unwrap().rows
    };
    let mut db = Database::open_with_config(&path, config).unwrap();
    assert_eq!(db.query(statement).unwrap().rows, expected);
    let pool = ElasticMemoryPool::new(n(8 << 20), n(4096), NonZeroUsize::new(4).unwrap()).unwrap();
    attach_elastic_cache(&db, &pool, n(4096), n(8192)).unwrap();
    assert_eq!(
        db.segment_cache_snapshot().unwrap().unwrap().resident_bytes,
        0
    );
    let options = ElasticQueryOptions::new(n(4096), n(4 << 20), Duration::from_secs(1)).unwrap();
    let mut retained_grant = None;
    for _ in 0..2 {
        let output =
            query_elastic(&mut db, hawdb::QueryRequest::new(statement), &pool, options).unwrap();
        assert_eq!(output.output.rows, expected);
        drop(output);
        let cache = db.segment_cache_snapshot().unwrap().unwrap();
        assert!(cache.resident_bytes > 0);
        assert!(pool.snapshot().granted_bytes >= cache.resident_bytes);
        // The domain also owns payload controls and retained index/clock
        // capacities. A warm read must not accumulate a second ownership set.
        let granted = pool.snapshot().granted_bytes;
        if let Some(previous) = retained_grant {
            assert_eq!(granted, previous);
        }
        retained_grant = Some(granted);
        assert!(granted <= pool.snapshot().limit_bytes);
    }
    drop(db);
    assert_eq!(pool.snapshot().granted_bytes, 0);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn experimental_elastic_graph_expansion_keeps_cycle_results() {
    use hawdb::experimental::{ElasticMemoryPolicy, ElasticMemoryPool};
    use std::num::{NonZeroU64, NonZeroUsize};

    let nz = |v| NonZeroU64::new(v).unwrap();
    let pool =
        ElasticMemoryPool::new(nz(8 << 20), nz(4096), NonZeroUsize::new(4).unwrap()).unwrap();
    let policy = ElasticMemoryPolicy::new(nz(4096), nz(4096), nz(4 << 20)).unwrap();
    let owner = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
    let task = owner
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    // The elastic query cap is below the default batch ceiling. Keep the
    // database configuration unchanged for the fixed-mode differential query.
    let mut db = Database::new();
    db.query("CREATE (a:ElasticBudget {id: 1})-[:LINK]->(b:ElasticBudget {id: 2})")
        .unwrap();
    db.query("MATCH (a:ElasticBudget {id: 1}), (b:ElasticBudget {id: 2}) CREATE (b)-[:LINK]->(a)")
        .unwrap();
    for statement in [
        "MATCH (a:ElasticBudget)-[:LINK]->(b:ElasticBudget) RETURN a.id, b.id ORDER BY a.id, b.id",
        "MATCH (a:ElasticBudget)-[:LINK*1..3]->(b:ElasticBudget) RETURN a.id, b.id ORDER BY a.id, b.id",
    ] {
        let expected = db.query(statement).unwrap();
        assert!(!expected.rows.is_empty());
        assert_eq!(db.query_with_context(statement, &task).unwrap().rows, expected.rows);
    }
    drop((task, owner));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn experimental_elastic_slow_consumers_release_capacity_without_losing_rows() {
    use hawdb::experimental::{
        query_elastic_observed, ElasticMemoryError, ElasticMemoryPool, ElasticQueryError,
        ElasticQueryObservation, ElasticQueryOptions, ElasticQueryOutcome,
    };
    use std::num::{NonZeroU64, NonZeroUsize};
    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let mut db = Database::new();
    let governor = hawdb::RuntimeGovernor::new(
        hawdb::RuntimeGovernorConfig {
            memory_budget_bytes: Some(8 << 20),
            ..hawdb::RuntimeGovernorConfig::shared_host()
        },
        hawdb::RuntimeResourceSnapshot::from_parts(
            hawdb::RuntimeResourceBudget::from_limits(NonZeroUsize::new(2).unwrap(), None, None),
            hawdb::RuntimeMemorySnapshot::from_limits(
                Some(1 << 30),
                Some(1 << 30),
                None,
                None,
                None,
            ),
        ),
        hawdb::IoConcurrencyBudget::new(2, 1),
    );
    let pool = ElasticMemoryPool::new_governed(
        governor.clone(),
        n(8 << 20),
        n(4096),
        NonZeroUsize::new(2).unwrap(),
    )
    .unwrap();
    let options = ElasticQueryOptions::new(n(4096), n(4 << 20), std::time::Duration::ZERO).unwrap();
    let statement = "UNWIND range(1, 128) AS n RETURN n ORDER BY n DESC";
    let expected = db.query(statement).unwrap().rows;
    let first_trace = ElasticQueryObservation::default();
    let first = query_elastic_observed(
        &mut db,
        hawdb::QueryRequest::new(statement),
        &pool,
        options,
        &first_trace,
    )
    .unwrap();
    let second_trace = ElasticQueryObservation::default();
    let second = query_elastic_observed(
        &mut db,
        hawdb::QueryRequest::new(statement),
        &pool,
        options,
        &second_trace,
    )
    .unwrap();
    assert_eq!(first.output.rows, expected);
    assert_eq!(second.output.rows, expected);
    let held = pool.snapshot().granted_bytes;
    assert!(held > 0);
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, held);
    pool.set_growth_paused(true);
    let refused_trace = ElasticQueryObservation::default();
    assert!(matches!(
        query_elastic_observed(
            &mut db,
            hawdb::QueryRequest::new(statement),
            &pool,
            options,
            &refused_trace
        ),
        Err(ElasticQueryError::Memory(ElasticMemoryError::Capacity))
    ));
    assert_eq!(
        refused_trace.report().outcome,
        Some(ElasticQueryOutcome::Memory(ElasticMemoryError::Capacity))
    );
    assert_eq!(pool.snapshot().granted_bytes, held);
    assert_eq!(first.output.rows, expected);
    assert_eq!(second.output.rows, expected);
    drop(first);
    assert_eq!(
        first_trace.report().memory.unwrap().retained_charge_bytes,
        0
    );
    assert!(pool.snapshot().granted_bytes < held);
    assert!(second_trace.report().memory.unwrap().retained_charge_bytes > 0);
    let paused_trace = ElasticQueryObservation::default();
    assert!(matches!(
        query_elastic_observed(
            &mut db,
            hawdb::QueryRequest::new(statement),
            &pool,
            options,
            &paused_trace,
        ),
        Err(ElasticQueryError::Memory(ElasticMemoryError::TimedOut))
    ));
    assert_eq!(pool.snapshot().pending_queries, 0);
    assert_eq!(
        paused_trace.report().outcome,
        Some(ElasticQueryOutcome::Memory(ElasticMemoryError::TimedOut))
    );
    assert_eq!(second.output.rows, expected);
    pool.set_growth_paused(false);
    let replacement_trace = ElasticQueryObservation::default();
    let replacement = query_elastic_observed(
        &mut db,
        hawdb::QueryRequest::new(statement),
        &pool,
        options,
        &replacement_trace,
    )
    .unwrap();
    assert_eq!(replacement.output.rows, expected);
    assert_eq!(
        first_trace.report().memory.unwrap().retained_charge_bytes,
        0
    );
    assert_eq!(second.output.rows, expected);
    drop((second, replacement));
    assert_eq!(pool.snapshot().granted_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn experimental_elastic_external_shortest_path_preserves_public_results() {
    use hawdb::experimental::{ElasticMemoryPolicy, ElasticMemoryPool};
    use std::num::{NonZeroU64, NonZeroUsize};
    let n = |value| NonZeroU64::new(value).unwrap();
    let path = std::env::temp_dir().join(format!(
        "hawdb-external-path-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    ));
    std::fs::create_dir(&path).unwrap();
    let memory = hawdb::executor::ExecutionMemoryConfig {
        spill_directory: path.clone(),
        min_spill_free_bytes: NonZeroU64::MIN,
        ..hawdb::executor::ExecutionMemoryConfig::default()
    };
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory: memory.clone(),
        ..DatabaseConfig::default()
    });
    let nodes = Value::List(
        (0..=513)
            .map(|id| Value::Map(BTreeMap::from([("id".into(), Value::Int(id))])))
            .collect(),
    );
    db.query_with_params(
        "UNWIND $rows AS row CREATE (:ExternalPath {id: row.id})",
        &BTreeMap::from([("rows".into(), nodes)]),
    )
    .unwrap();
    for id in 1..=512 {
        for statement in [
            "MATCH (a:ExternalPath {id: 0}), (m:ExternalPath {id: $id}) CREATE (a)-[:LINK]->(m)",
            "MATCH (m:ExternalPath {id: $id}), (b:ExternalPath {id: 513}) CREATE (m)-[:LINK]->(b)",
        ] {
            db.query_with_params(statement, &BTreeMap::from([("id".into(), Value::Int(id))]))
                .unwrap();
        }
    }
    let statement = "MATCH (a:ExternalPath {id: 0}), (b:ExternalPath {id: 513}) MATCH p = shortestPath((a)-[:LINK*1..4]->(b)) RETURN properties(nodes(p), 'id') AS ids, relationships(p) AS rels";
    let expected = db.query(statement).unwrap();
    // The same graph should not touch disk when both search sides fit.
    {
        let roomy = ElasticMemoryPool::new(n(16 << 20), n(4096), NonZeroUsize::MIN).unwrap();
        roomy.set_external_graph_spill(true);
        let owner = roomy
            .request(ElasticMemoryPolicy::new(n(4096), n(4096), n(8 << 20)).unwrap())
            .unwrap()
            .try_admit()
            .unwrap()
            .unwrap();
        let task = owner
            .bind_task_context(RuntimeTaskContext::default())
            .unwrap();
        let actual = db.query_with_context(statement, &task).unwrap();
        assert_eq!(actual.rows, expected.rows);
        assert_eq!(memory.spill_pool_snapshot().unwrap().peak_active_bytes, 0);
        drop((actual, task, owner));
        assert_eq!(roomy.snapshot().granted_bytes, 0);
    }
    let pool = ElasticMemoryPool::new(n(2 << 20), n(4096), NonZeroUsize::new(4).unwrap()).unwrap();
    pool.set_external_graph_spill(true);
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(4096), n(4096), n(1 << 20)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let task = owner
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    let actual = db.query_with_context(statement, &task).unwrap();
    assert_eq!(actual.rows, expected.rows);
    let mut pinned = db.begin_read_transaction_with_context(&task).unwrap();
    db.query("MATCH (a:ExternalPath {id: 0}), (b:ExternalPath {id: 513}) CREATE (a)-[:LINK]->(b)")
        .unwrap();
    let old = pinned
        .query_request(hawdb::QueryRequest::new(statement))
        .unwrap();
    assert_eq!(old.rows, expected.rows);
    let current = db.query_with_context(statement, &task).unwrap();
    assert_ne!(current.rows, old.rows);
    assert_eq!(
        current.rows[0]["ids"],
        Value::List(vec![Value::Int(0), Value::Int(513)])
    );
    drop((old, current, pinned));
    assert!(memory.spill_pool_snapshot().unwrap().peak_active_bytes > 0);
    assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
    assert_eq!(memory.spill_pool_snapshot().unwrap().active_bytes, 0);
    drop((actual, task, owner));
    assert_eq!(pool.snapshot().granted_bytes, 0);
    std::fs::remove_dir_all(path).unwrap();
}
