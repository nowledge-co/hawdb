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
fn nowledge_graph_adapter_runs_parameterized_query_explain_and_transaction() {
    let mut db = Database::new();
    let mut adapter = NowledgeGraphAdapter::new(&mut db);
    let transaction = adapter
        .transaction(&[
            NowledgeGraphStatement {
                cypher: "CREATE (:Memory {id: $id, title: $title})".to_string(),
                parameters: BTreeMap::from([
                    ("id".to_string(), Value::Int(1)),
                    (
                        "title".to_string(),
                        Value::String("Adapter memory".to_string()),
                    ),
                ]),
            },
            NowledgeGraphStatement {
                cypher: "CREATE (:Memory {id: $id, title: $title})".to_string(),
                parameters: BTreeMap::from([
                    ("id".to_string(), Value::Int(2)),
                    (
                        "title".to_string(),
                        Value::String("Second adapter memory".to_string()),
                    ),
                ]),
            },
        ])
        .unwrap();

    assert_eq!(transaction.statement_outputs.len(), 2);
    assert_eq!(transaction.commit_output.rows.len(), 2);

    let query = adapter
        .query(&NowledgeGraphStatement {
            cypher: "MATCH (m:Memory) WHERE m.id = $id RETURN m.title AS title".to_string(),
            parameters: BTreeMap::from([("id".to_string(), Value::Int(1))]),
        })
        .unwrap();
    assert_eq!(
        query.rows[0].get("title"),
        Some(&Value::String("Adapter memory".to_string()))
    );

    let explain = adapter
        .explain(&NowledgeGraphStatement {
            cypher: "MATCH (m:Memory) WHERE m.id = $id RETURN m.title AS title".to_string(),
            parameters: BTreeMap::from([("id".to_string(), Value::Int(1))]),
        })
        .unwrap();
    assert!(explain.plan.contains("NodeProjectionScanExec"));
    assert!(explain
        .trace
        .selected_plan
        .contains("NodeProjectionScanExec"));
    assert_eq!(
        explain.work_request,
        WorkRequest::foreground(WorkClass::Query, 1)
    );

    let hinted_work = adapter
        .query_work_request(&NowledgeGraphStatement {
            cypher: "CYPHER system.work_priority = 'background' system.work_class = 'analytics' \
                     system.estimated_operations = 64 MATCH (m:Memory) RETURN m.id AS id"
                .to_string(),
            parameters: BTreeMap::new(),
        })
        .unwrap();
    assert_eq!(
        hinted_work,
        WorkRequest::background(WorkClass::Analytics, 64)
    );
    let hinted_explain = adapter
        .explain(&NowledgeGraphStatement {
            cypher: "CYPHER system.work_priority = 'background' system.work_class = 'analytics' \
                     system.estimated_operations = 64 MATCH (m:Memory) RETURN m.id AS id"
                .to_string(),
            parameters: BTreeMap::new(),
        })
        .unwrap();
    assert_eq!(
        hinted_explain.work_request,
        WorkRequest::background(WorkClass::Analytics, 64)
    );
}

#[test]
fn nowledge_graph_adapter_transaction_rolls_back_on_parameter_error() {
    let mut db = Database::new();
    let error = {
        let mut adapter = NowledgeGraphAdapter::new(&mut db);
        adapter
            .transaction(&[
                NowledgeGraphStatement {
                    cypher: "CREATE (:Memory {id: $id, title: 'Buffered'})".to_string(),
                    parameters: BTreeMap::from([("id".to_string(), Value::Int(1))]),
                },
                NowledgeGraphStatement {
                    cypher: "CREATE (:Memory {id: $missing, title: 'Missing'})".to_string(),
                    parameters: BTreeMap::new(),
                },
            ])
            .unwrap_err()
    };

    assert!(error.to_string().contains("missing parameter"));
    let output = db
        .query("MATCH (m:Memory) WHERE m.id = 1 RETURN m.title AS title")
        .unwrap();
    assert!(output.rows.is_empty());
}
