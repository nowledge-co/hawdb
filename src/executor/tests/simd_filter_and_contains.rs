// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_core::{PropertyType, TableKind};
use hawdb_plan_cypher::ComparisonOp;
use hawdb_storage::store::GraphStore;

const TOTAL_ROWS: usize = 300;

fn row_score(i: usize) -> Option<i64> {
    (!i.is_multiple_of(7)).then_some(i as i64)
}

fn row_weight(i: usize) -> Option<f64> {
    match i {
        0 => None,
        1 => Some(f64::NEG_INFINITY),
        2 => Some(-0.0),
        3 => Some(0.0),
        4 => Some(f64::INFINITY),
        5 => Some(f64::NAN),
        _ if i.is_multiple_of(9) => None,
        _ => Some((i as f64) * 0.5),
    }
}

fn row_tag(i: usize) -> String {
    if i.is_multiple_of(10) {
        format!("Prefix-Block-Alpha-HawDB_Search_Token-Row-{i:04}-Suffix")
    } else if i % 15 == 1 {
        format!("Über-Fast-Unicode-Row-{i:04}")
    } else {
        format!("Ordinary-Long-Document-Without-Target-Key-Row-{i:04}-Tail")
    }
}

fn run_graph_store_plan(
    plan: &PhysicalPlan,
    catalog: &mut Catalog,
    store: &mut GraphStore,
    memory: &ExecutionMemoryConfig,
) -> Vec<(i64, Value)> {
    let parameters = BTreeMap::new();
    let mut external = NoExternalReadOperator;
    let output = execute_with_request(
        ExecutionRequest::new(plan, &parameters, memory),
        ExecutionResources::new(catalog, store, &mut external),
    )
    .unwrap();
    output
        .rows
        .into_iter()
        .map(|row| {
            let id = match row.get("id") {
                Some(Value::Int(v)) => *v,
                other => panic!("expected int id, got {other:?}"),
            };
            let val = row.get("v").cloned().unwrap_or(Value::Null);
            (id, val)
        })
        .collect()
}

#[test]
fn columnar_simd_filters_and_ascii_contains_preserve_float_null_and_case_semantics_on_graph_store()
{
    let mut catalog = Catalog::default();
    catalog.get_or_create_label("Item");
    let item_table = catalog.get_or_create_table(TableKind::Node, "Item");
    catalog.get_or_create_property(item_table, "score", PropertyType::Int, true);
    catalog.get_or_create_property(item_table, "weight", PropertyType::Float, true);

    // 300 nodes (> 4 SIMD 64-row blocks + tail) in a real materialized GraphStore
    // so GraphStoreExecutionAdapter exercises the production borrowed scan path
    // across NULLs, -0.0, +0.0, ±inf, NaN, and mixed-case ASCII + Unicode tags.
    let mut store = GraphStore::default();
    assert!(
        !store.is_out_of_core(),
        "materialized GraphStore must exercise the production borrowed scan adapter path"
    );
    for i in 0..TOTAL_ROWS {
        let mut props = BTreeMap::new();
        if let Some(score) = row_score(i) {
            props.insert("score".to_string(), Value::Int(score));
        }
        if let Some(weight) = row_weight(i) {
            props.insert("weight".to_string(), Value::Float(weight));
        }
        props.insert(
            "tags".to_string(),
            Value::List(vec![Value::String(row_tag(i))]),
        );
        store.create_node(&mut catalog, "Item", props).unwrap();
    }

    let memory = ExecutionMemoryConfig::default();

    let project_numeric = |prop: &str, predicate: Predicate| PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "id".into(),
                expression: ProjectionExpression::Id {
                    variable: "n".into(),
                },
            },
            Projection {
                name: "v".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: prop.into(),
                },
            },
        ],
        input: Box::new(PhysicalPlan::FilterExec {
            predicate,
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "n".into(),
                label: "Item".into(),
            }),
        }),
    };

    // 1. Int empty (0%), sparse (5%), dense (50%) with NULL exclusion through NumericFragment.
    let empty_int_plan = project_numeric(
        "score",
        Predicate::PropertyCompare {
            variable: "n".into(),
            property: "score".into(),
            op: ComparisonOp::Lt,
            value: Value::Int(-1),
        },
    );
    assert!(
        hawdb_executor::numeric::try_prepare_retained_numeric_plan(&empty_int_plan, &catalog)
            .is_some(),
        "int filter plan must execute through columnar NumericFragment"
    );
    assert!(run_graph_store_plan(&empty_int_plan, &mut catalog, &mut store, &memory).is_empty());

    let sparse_int_plan = project_numeric(
        "score",
        Predicate::PropertyCompare {
            variable: "n".into(),
            property: "score".into(),
            op: ComparisonOp::Lt,
            value: Value::Int(15),
        },
    );
    assert!(
        hawdb_executor::numeric::try_prepare_retained_numeric_plan(&sparse_int_plan, &catalog)
            .is_some()
    );
    let sparse_int = run_graph_store_plan(&sparse_int_plan, &mut catalog, &mut store, &memory);
    let expected_sparse_int: Vec<(i64, Value)> = (0..15)
        .filter(|i| i % 7 != 0)
        .map(|i| (i, Value::Int(i)))
        .collect();
    assert_eq!(sparse_int, expected_sparse_int);

    let dense_int_plan = project_numeric(
        "score",
        Predicate::PropertyCompare {
            variable: "n".into(),
            property: "score".into(),
            op: ComparisonOp::Gte,
            value: Value::Int(150),
        },
    );
    assert!(
        hawdb_executor::numeric::try_prepare_retained_numeric_plan(&dense_int_plan, &catalog)
            .is_some()
    );
    let dense_int = run_graph_store_plan(&dense_int_plan, &mut catalog, &mut store, &memory);
    let expected_dense_int: Vec<(i64, Value)> = (150..TOTAL_ROWS as i64)
        .filter(|i| i % 7 != 0)
        .map(|i| (i, Value::Int(i)))
        .collect();
    assert_eq!(dense_int, expected_dense_int);

    // 2. Float selection with NULLs, -0.0, +0.0, ±inf, and NaN via NumericFragment.
    let neg_zero_eq_plan = project_numeric(
        "weight",
        Predicate::PropertyEq {
            variable: "n".into(),
            property: "weight".into(),
            value: Value::Float(-0.0),
        },
    );
    assert!(
        hawdb_executor::numeric::try_prepare_retained_numeric_plan(&neg_zero_eq_plan, &catalog)
            .is_some(),
        "float equality plan must execute through columnar NumericFragment"
    );
    let neg_zero_eq = run_graph_store_plan(&neg_zero_eq_plan, &mut catalog, &mut store, &memory);
    assert_eq!(neg_zero_eq.len(), 1);
    assert_eq!(neg_zero_eq[0].0, 2);
    assert!(matches!(
        neg_zero_eq[0].1,
        Value::Float(v) if v.to_bits() == (-0.0f64).to_bits()
    ));

    let float_lt_10_plan = project_numeric(
        "weight",
        Predicate::PropertyCompare {
            variable: "n".into(),
            property: "weight".into(),
            op: ComparisonOp::Lt,
            value: Value::Float(10.0),
        },
    );
    assert!(hawdb_executor::numeric::try_prepare_retained_numeric_plan(
        &float_lt_10_plan,
        &catalog
    )
    .is_some());
    let float_lt_10 = run_graph_store_plan(&float_lt_10_plan, &mut catalog, &mut store, &memory);
    // Rows 1 (-inf), 2 (-0.0), 3 (+0.0), and 6..20 excluding row 9 (NULL) and row 18 (NULL).
    let expected_float_lt_10: Vec<i64> = vec![1, 2, 3, 6, 7, 8, 10, 11, 12, 13, 14, 15, 16, 17, 19];
    assert_eq!(
        float_lt_10.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected_float_lt_10
    );
    assert!(matches!(
        float_lt_10[0].1,
        Value::Float(v) if v.is_infinite() && v.is_sign_negative()
    ));
    assert!(matches!(
        float_lt_10[1].1,
        Value::Float(v) if v.to_bits() == (-0.0f64).to_bits()
    ));
    assert!(matches!(
        float_lt_10[2].1,
        Value::Float(v) if v.to_bits() == 0.0f64.to_bits()
    ));

    let float_gt_inf_plan = project_numeric(
        "weight",
        Predicate::PropertyCompare {
            variable: "n".into(),
            property: "weight".into(),
            op: ComparisonOp::Gt,
            value: Value::Float(f64::INFINITY),
        },
    );
    assert!(hawdb_executor::numeric::try_prepare_retained_numeric_plan(
        &float_gt_inf_plan,
        &catalog
    )
    .is_some());
    let float_gt_inf = run_graph_store_plan(&float_gt_inf_plan, &mut catalog, &mut store, &memory);
    // IEEE-754 total_cmp places positive NaN strictly above +infinity.
    assert_eq!(
        float_gt_inf.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![5]
    );
    assert!(matches!(float_gt_inf[0].1, Value::Float(v) if v.is_nan()));

    // 3. ASCII case-insensitive CONTAINS match, miss, and Unicode fallback through FilterExec.
    let contains_match = run_graph_store_plan(
        &project_numeric(
            "score",
            Predicate::PropertyListContainsLower {
                variable: "n".into(),
                property: "tags".into(),
                value: "hawdb_search_token".into(),
            },
        ),
        &mut catalog,
        &mut store,
        &memory,
    );
    let expected_matches: Vec<i64> = (0..TOTAL_ROWS as i64).step_by(10).collect();
    assert_eq!(
        contains_match.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected_matches
    );

    let contains_miss = run_graph_store_plan(
        &project_numeric(
            "score",
            Predicate::PropertyListContainsLower {
                variable: "n".into(),
                property: "tags".into(),
                value: "absent_sentinel_token".into(),
            },
        ),
        &mut catalog,
        &mut store,
        &memory,
    );
    assert!(contains_miss.is_empty());

    let contains_unicode = run_graph_store_plan(
        &project_numeric(
            "score",
            Predicate::PropertyListContainsLower {
                variable: "n".into(),
                property: "tags".into(),
                value: "über-fast".into(),
            },
        ),
        &mut catalog,
        &mut store,
        &memory,
    );
    let expected_unicode: Vec<i64> = (0..TOTAL_ROWS as i64).filter(|i| i % 15 == 1).collect();
    assert_eq!(
        contains_unicode
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        expected_unicode
    );
}

#[test]
fn embedded_database_queries_preserve_simd_filter_float_null_and_case_semantics() {
    let mut db = crate::Database::new();
    db.query("CREATE NODE TABLE Item").unwrap();
    db.query("CREATE PROPERTY ON NODE TABLE Item(score) TYPE INT")
        .unwrap();
    db.query("CREATE PROPERTY ON NODE TABLE Item(weight) TYPE FLOAT")
        .unwrap();

    let rows: Vec<Value> = (0..TOTAL_ROWS)
        .map(|i| {
            Value::Map(BTreeMap::from([
                ("score".into(), row_score(i).map_or(Value::Null, Value::Int)),
                (
                    "weight".into(),
                    row_weight(i).map_or(Value::Null, Value::Float),
                ),
                ("tags".into(), Value::List(vec![Value::String(row_tag(i))])),
            ]))
        })
        .collect();
    db.query_with_params(
        "UNWIND $rows AS r CREATE (:Item {score: r.score, weight: r.weight, tags: r.tags})",
        &BTreeMap::from([("rows".into(), Value::List(rows))]),
    )
    .unwrap();

    let run_cypher = |db: &mut crate::Database,
                      query: &str,
                      params: BTreeMap<String, Value>,
                      expect_numeric_fragment: bool|
     -> Vec<(i64, Value)> {
        if expect_numeric_fragment {
            let mut cursor = db
                .query_with_params_retained(query, &params, crate::RetainedQueryOptions::default())
                .expect("embedded numeric Cypher query must lower to columnar NumericFragment");
            while cursor.next_batch().unwrap().is_some() {}
        }
        let output = db.query_with_params(query, &params).unwrap();
        output
            .rows
            .into_iter()
            .map(|row| {
                let id = match row.get("id") {
                    Some(Value::Int(v)) => *v,
                    other => panic!("expected int id, got {other:?}"),
                };
                let val = row.get("v").cloned().unwrap_or(Value::Null);
                (id, val)
            })
            .collect()
    };

    // 1. Int empty (0%), sparse (5%), dense (50%) with NULL exclusion.
    assert!(run_cypher(
        &mut db,
        "MATCH (n:Item) WHERE n.score < $v RETURN id(n) AS id, n.score AS v",
        BTreeMap::from([("v".into(), Value::Int(-1))]),
        true,
    )
    .is_empty());

    let sparse_int = run_cypher(
        &mut db,
        "MATCH (n:Item) WHERE n.score < $v RETURN id(n) AS id, n.score AS v",
        BTreeMap::from([("v".into(), Value::Int(15))]),
        true,
    );
    let expected_sparse_int: Vec<(i64, Value)> = (0..15)
        .filter(|i| i % 7 != 0)
        .map(|i| (i, Value::Int(i)))
        .collect();
    assert_eq!(sparse_int, expected_sparse_int);

    let dense_int = run_cypher(
        &mut db,
        "MATCH (n:Item) WHERE n.score >= $v RETURN id(n) AS id, n.score AS v",
        BTreeMap::from([("v".into(), Value::Int(150))]),
        true,
    );
    let expected_dense_int: Vec<(i64, Value)> = (150..TOTAL_ROWS as i64)
        .filter(|i| i % 7 != 0)
        .map(|i| (i, Value::Int(i)))
        .collect();
    assert_eq!(dense_int, expected_dense_int);

    // 2. Float selection with NULLs, -0.0, +0.0, ±inf, and NaN.
    let neg_zero_eq = run_cypher(
        &mut db,
        "MATCH (n:Item) WHERE n.weight = $v RETURN id(n) AS id, n.weight AS v",
        BTreeMap::from([("v".into(), Value::Float(-0.0))]),
        true,
    );
    assert_eq!(neg_zero_eq.len(), 1);
    assert_eq!(neg_zero_eq[0].0, 2);
    assert!(matches!(
        neg_zero_eq[0].1,
        Value::Float(v) if v.to_bits() == (-0.0f64).to_bits()
    ));

    let float_lt_10 = run_cypher(
        &mut db,
        "MATCH (n:Item) WHERE n.weight < $v RETURN id(n) AS id, n.weight AS v",
        BTreeMap::from([("v".into(), Value::Float(10.0))]),
        true,
    );
    let expected_float_lt_10: Vec<i64> = vec![1, 2, 3, 6, 7, 8, 10, 11, 12, 13, 14, 15, 16, 17, 19];
    assert_eq!(
        float_lt_10.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected_float_lt_10
    );

    let float_gt_inf = run_cypher(
        &mut db,
        "MATCH (n:Item) WHERE n.weight > $v RETURN id(n) AS id, n.weight AS v",
        BTreeMap::from([("v".into(), Value::Float(f64::INFINITY))]),
        true,
    );
    assert_eq!(
        float_gt_inf.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![5]
    );
    assert!(matches!(float_gt_inf[0].1, Value::Float(v) if v.is_nan()));

    // 3. ASCII case-insensitive CONTAINS match, miss, and Unicode fallback.
    let contains_match = run_cypher(
        &mut db,
        "MATCH (n:Item) WHERE list_contains_lower(n.tags, $needle) RETURN id(n) AS id, n.score AS v",
        BTreeMap::from([("needle".into(), Value::String("hawdb_search_token".into()))]),
        false,
    );
    let expected_matches: Vec<i64> = (0..TOTAL_ROWS as i64).step_by(10).collect();
    assert_eq!(
        contains_match.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected_matches
    );

    let contains_miss = run_cypher(
        &mut db,
        "MATCH (n:Item) WHERE list_contains_lower(n.tags, $needle) RETURN id(n) AS id, n.score AS v",
        BTreeMap::from([("needle".into(), Value::String("absent_sentinel_token".into()))]),
        false,
    );
    assert!(contains_miss.is_empty());

    let contains_unicode = run_cypher(
        &mut db,
        "MATCH (n:Item) WHERE list_contains_lower(n.tags, $needle) RETURN id(n) AS id, n.score AS v",
        BTreeMap::from([("needle".into(), Value::String("über-fast".into()))]),
        false,
    );
    let expected_unicode: Vec<i64> = (0..TOTAL_ROWS as i64).filter(|i| i % 15 == 1).collect();
    assert_eq!(
        contains_unicode
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        expected_unicode
    );
}
