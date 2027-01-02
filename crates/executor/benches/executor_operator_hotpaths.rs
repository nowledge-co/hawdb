// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::Instant;

use hawdb_core::schema::Catalog;
use hawdb_core::Value;
use hawdb_executor::batch::{execute_binding_batches, BatchReadContext};
use hawdb_executor::binding::Binding;
use hawdb_executor::external::seed::BatchExternalReadAdapter;
use hawdb_executor::external::NoExternalReadOperator;
use hawdb_executor::observer::QueryExecutionObserver;
use hawdb_executor::pipeline::BatchControl;
use hawdb_executor::{ExecutionLimit, ExecutionMemoryConfig, QueryMemoryLedger};
use hawdb_plan_cypher::{
    AggregateFunction, AggregateTarget, Aggregation, PhysicalPlan, Predicate, Projection,
    ProjectionExpression,
};
mod common;
use common::BenchGraphStore as GraphStore;

fn fnv1a_mix(hash: &mut u64, bytes: &[u8]) {
    for &byte in bytes {
        *hash ^= u64::from(byte);
        *hash = hash.wrapping_mul(0x1000_0000_01b3);
    }
}

fn hash_value(hash: &mut u64, value: &Value) {
    match value {
        Value::Null => fnv1a_mix(hash, &[0]),
        Value::Bool(b) => fnv1a_mix(hash, &[1, u8::from(*b)]),
        Value::Int(v) => {
            fnv1a_mix(hash, &[2]);
            fnv1a_mix(hash, &v.to_le_bytes());
        }
        Value::Float(v) => {
            fnv1a_mix(hash, &[3]);
            fnv1a_mix(hash, &v.to_bits().to_le_bytes());
        }
        Value::String(s) => {
            fnv1a_mix(hash, &[4]);
            fnv1a_mix(hash, &(s.len() as u64).to_le_bytes());
            fnv1a_mix(hash, s.as_bytes());
        }
        Value::List(items) => {
            fnv1a_mix(hash, &[5]);
            fnv1a_mix(hash, &(items.len() as u64).to_le_bytes());
            for item in items {
                hash_value(hash, item);
            }
        }
        Value::Map(map) => {
            fnv1a_mix(hash, &[6]);
            fnv1a_mix(hash, &(map.len() as u64).to_le_bytes());
            for (k, v) in map {
                fnv1a_mix(hash, k.as_bytes());
                hash_value(hash, v);
            }
        }
        other => {
            fnv1a_mix(hash, &[7]);
            let rendered = format!("{other:?}");
            fnv1a_mix(hash, rendered.as_bytes());
        }
    }
}

fn digest_binding(hash: &mut u64, row: &Binding) {
    fnv1a_mix(hash, &(row.values.len() as u64).to_le_bytes());
    for (k, v) in &row.values {
        fnv1a_mix(hash, k.as_bytes());
        hash_value(hash, v);
    }
    fnv1a_mix(hash, &(row.nodes.len() as u64).to_le_bytes());
    for (var, node) in row.nodes.iter() {
        fnv1a_mix(hash, var.as_bytes());
        fnv1a_mix(hash, &node.id.0.to_le_bytes());
    }
}

fn run_plan_digest(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &GraphStore,
    memory: &ExecutionMemoryConfig,
) -> (usize, usize, u64) {
    let parameters = BTreeMap::new();
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let mut external = NoExternalReadOperator;
    let external = BatchExternalReadAdapter::new(&mut external);
    let observer = QueryExecutionObserver::new(plan);
    let mut rows = 0usize;
    let mut batches = 0usize;
    let mut digest = 0xcbf2_9ce4_8422_2325u64;
    execute_binding_batches(
        plan,
        BatchReadContext {
            catalog,
            store,
            memory,
            memory_ledger: &ledger,
            parameters: &parameters,
            external: &external,
            observer: &observer,
            host_scorer: None,
            task_context: None,
        },
        ExecutionLimit::unlimited(),
        &mut |batch| {
            batches += 1;
            rows += batch.len();
            for row in batch.iter() {
                digest_binding(&mut digest, row);
            }
            Ok(BatchControl::Continue)
        },
    )
    .expect("execute benchmark plan");
    assert_eq!(ledger.snapshot().used_bytes, 0);
    (rows, batches, digest)
}

fn build_fixture(node_count: usize) -> (Catalog, GraphStore) {
    let mut catalog = Catalog::default();
    let mut store = GraphStore::default();
    store
        .create_property_index(&mut catalog, "Memory", "bucket")
        .expect("create bucket index");

    let tag_sets = [
        vec![
            Value::String("RustLang".into()),
            Value::String("Systems".into()),
            Value::String("Database".into()),
        ],
        vec![
            Value::String("Python".into()),
            Value::String("Analytics".into()),
            Value::String("Graph".into()),
        ],
        vec![
            Value::String("VectorSearch".into()),
            Value::String("RustLang".into()),
            Value::String("Storage".into()),
        ],
        vec![
            Value::String("Distributed".into()),
            Value::String("Storage".into()),
            Value::String("Query".into()),
        ],
    ];

    for idx in 0..node_count {
        let bucket = (idx % 64) as i64;
        let code = (idx % 128) as i64;
        let props = BTreeMap::from([
            ("id".into(), Value::Int(idx as i64)),
            ("bucket".into(), Value::Int(bucket)),
            ("code".into(), Value::Int(code)),
            ("score".into(), Value::Int((idx * 17 % 1000) as i64)),
            (
                "title".into(),
                Value::String(format!("memory-document-title-{bucket:02}")),
            ),
            (
                "summary".into(),
                Value::String(format!(
                    "compact-summary-payload-for-bucket-{bucket:02}-with-extra-bytes"
                )),
            ),
            ("kind".into(), Value::String(format!("kind-{}", idx % 8))),
            (
                "tags".into(),
                Value::List(tag_sets[idx % tag_sets.len()].clone()),
            ),
        ]);
        store
            .create_node(&mut catalog, "Memory", props)
            .expect("create node");
    }

    (catalog, store)
}

fn run_case(
    name: &str,
    iters: usize,
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &GraphStore,
    memory: &ExecutionMemoryConfig,
) {
    // 1 warmup iteration before timing.
    let (warm_rows, warm_batches, warm_digest) = run_plan_digest(plan, catalog, store, memory);
    black_box((warm_rows, warm_batches, warm_digest));

    let start = Instant::now();
    let mut final_rows = 0usize;
    let mut final_batches = 0usize;
    let mut final_digest = 0u64;
    for _ in 0..iters {
        let (rows, batches, digest) = run_plan_digest(plan, catalog, store, memory);
        final_rows = rows;
        final_batches = batches;
        final_digest = digest;
        black_box((rows, batches, digest));
    }
    let elapsed_us = start.elapsed().as_secs_f64() * 1_000_000.0;
    let us_per_iter = elapsed_us / iters as f64;
    println!(
        "{name}: {us_per_iter:.2} us/iter (iters={iters}, rows={final_rows}, batches={final_batches}, digest={final_digest:#018x})"
    );
}

fn main() {
    let (catalog_4k, store_4k) = build_fixture(4_096);
    let (catalog_10k, store_10k) = build_fixture(10_000);

    let memory = ExecutionMemoryConfig {
        query_memory_bytes: NonZeroUsize::new(64 * 1024 * 1024).unwrap(),
        blocking_operator_bytes: NonZeroUsize::new(32 * 1024 * 1024).unwrap(),
        batch_payload_bytes: NonZeroUsize::new(256 * 1024).unwrap(),
        batch_rows: NonZeroUsize::new(64).unwrap(),
        ..Default::default()
    };

    let in_codes: Vec<Value> = (0..64).map(|i| Value::Int(i * 2)).collect();
    let all_buckets: Vec<Value> = (0..64).map(Value::Int).collect();

    // 1. FilterExec over IndexNodeMultiSeek (batched vs 1-row-per-batch + PreparedPredicate)
    let filter_index_plan = PhysicalPlan::FilterExec {
        predicate: Predicate::And(vec![
            Predicate::PropertyIn {
                variable: "n".into(),
                property: "code".into(),
                values: in_codes.clone(),
            },
            Predicate::PropertyListContainsLower {
                variable: "n".into(),
                property: "tags".into(),
                value: "rustlang".into(),
            },
        ]),
        input: Box::new(PhysicalPlan::IndexNodeMultiSeek {
            variable: "n".into(),
            label: "Memory".into(),
            property: "bucket".into(),
            values: all_buckets,
        }),
    };

    // 2. ProjectExec with 8 unique output columns over 4k rows
    let project_plan = PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "id".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "id".into(),
                },
            },
            Projection {
                name: "bucket".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "bucket".into(),
                },
            },
            Projection {
                name: "code".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "code".into(),
                },
            },
            Projection {
                name: "score".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "score".into(),
                },
            },
            Projection {
                name: "title".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "title".into(),
                },
            },
            Projection {
                name: "summary".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "summary".into(),
                },
            },
            Projection {
                name: "kind".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "kind".into(),
                },
            },
            Projection {
                name: "const_tag".into(),
                expression: ProjectionExpression::Literal(Value::String("bench".into())),
            },
        ],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Memory".into(),
        }),
    };

    // 3. AggregateExec partial fixed-size (COUNT, SUM, AVG) over 10k rows x 64 groups
    let aggregate_plan = PhysicalPlan::AggregateExec {
        graph_keys: Default::default(),
        group_keys: vec![Projection {
            name: "bucket".into(),
            expression: ProjectionExpression::Property {
                variable: "n".into(),
                property: "bucket".into(),
            },
        }],
        items: vec![
            Aggregation {
                name: "cnt".into(),
                function: AggregateFunction::Count,
                target: AggregateTarget::All,
                distinct: false,
            },
            Aggregation {
                name: "sum_score".into(),
                function: AggregateFunction::Sum,
                target: AggregateTarget::Property {
                    variable: "n".into(),
                    property: "score".into(),
                },
                distinct: false,
            },
            Aggregation {
                name: "avg_score".into(),
                function: AggregateFunction::Avg,
                target: AggregateTarget::Property {
                    variable: "n".into(),
                    property: "score".into(),
                },
                distinct: false,
            },
        ],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Memory".into(),
        }),
    };

    // 4. DistinctExec over 10k projected rows collapsing to 64 distinct keys
    let distinct_plan = PhysicalPlan::DistinctExec {
        input: Box::new(PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    name: "bucket".into(),
                    expression: ProjectionExpression::Property {
                        variable: "n".into(),
                        property: "bucket".into(),
                    },
                },
                Projection {
                    name: "title".into(),
                    expression: ProjectionExpression::Property {
                        variable: "n".into(),
                        property: "title".into(),
                    },
                },
                Projection {
                    name: "summary".into(),
                    expression: ProjectionExpression::Property {
                        variable: "n".into(),
                        property: "summary".into(),
                    },
                },
            ],
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "n".into(),
                label: "Memory".into(),
            }),
        }),
    };

    // 5. FilterExec over SeqNodeScan isolating PreparedPredicate (64-item IN + contains_lower)
    let filter_in_lower_plan = PhysicalPlan::FilterExec {
        predicate: Predicate::And(vec![
            Predicate::PropertyIn {
                variable: "n".into(),
                property: "code".into(),
                values: in_codes,
            },
            Predicate::PropertyListContainsLower {
                variable: "n".into(),
                property: "tags".into(),
                value: "rustlang".into(),
            },
        ]),
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Memory".into(),
        }),
    };

    run_case(
        "filter_index_multi_seek_4k_batched",
        15,
        &filter_index_plan,
        &catalog_4k,
        &store_4k,
        &memory,
    );
    run_case(
        "project_unique_columns_4k",
        25,
        &project_plan,
        &catalog_4k,
        &store_4k,
        &memory,
    );
    run_case(
        "aggregate_partial_count_sum_10k_x_64_groups",
        15,
        &aggregate_plan,
        &catalog_10k,
        &store_10k,
        &memory,
    );
    run_case(
        "distinct_high_duplication_10k_to_64",
        15,
        &distinct_plan,
        &catalog_10k,
        &store_10k,
        &memory,
    );
    run_case(
        "filter_in_list_64_and_contains_lower_4k",
        25,
        &filter_in_lower_plan,
        &catalog_4k,
        &store_4k,
        &memory,
    );
}
