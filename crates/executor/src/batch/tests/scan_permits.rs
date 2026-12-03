// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A streaming full-node scan holds each in-flight row's source permit beside
//! the output batch's own charge of that row; both share the one batch
//! payload the planner estimate reserves for the scan.

use super::*;
use hawdb_plan_cypher::{ComparisonOp, ProjectionExpression};

fn nz(bytes: usize) -> NonZeroUsize {
    NonZeroUsize::new(bytes).unwrap()
}

/// An out-of-core store, as in the mixed soak, so full-node scans stream.
fn fixture(count: u64, body_bytes: usize) -> (Catalog, store::ReadFixture) {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("L");
    let store = store::ReadFixture {
        nodes: (0..count)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    ("body".into(), Value::String("x".repeat(body_bytes))),
                ]),
            })
            .collect(),
        out_of_core: true,
        ..Default::default()
    };
    (catalog, store)
}

/// The mixed soak's background cartesian query at small scale, executed with
/// the planner estimate as the whole ledger budget, as the runtime grant does.
/// The plan is what the planner selects for `MATCH (a:L), (b:L) WHERE a.id <
/// 32 AND b.id < 32 RETURN a.id AS left_id, b.id AS right_id`.
#[test]
fn soak_cartesian_label_scans_fit_the_estimate_grant() {
    let (catalog, store) = fixture(1024, 256);
    let scan = |variable: &str| {
        Box::new(PhysicalPlan::SeqNodeScan {
            variable: variable.into(),
            label: "L".into(),
        })
    };
    let below = |variable: &str| Predicate::PropertyCompare {
        variable: variable.into(),
        property: "id".into(),
        op: ComparisonOp::Lt,
        value: Value::Int(32),
    };
    let column = |name: &str, variable: &str| Projection {
        name: name.into(),
        expression: ProjectionExpression::Property {
            variable: variable.into(),
            property: "id".into(),
        },
    };
    let plan = PhysicalPlan::ProjectExec {
        items: vec![column("left_id", "a"), column("right_id", "b")],
        input: Box::new(PhysicalPlan::FilterExec {
            predicate: Predicate::And(vec![below("a"), below("b")]),
            input: Box::new(PhysicalPlan::NodeCartesianProductExec {
                left: scan("a"),
                right: scan("b"),
            }),
        }),
    };
    let memory = ExecutionMemoryConfig {
        blocking_operator_bytes: nz(4 * 1024),
        batch_payload_bytes: nz(16 * 1024),
        batch_rows: nz(256),
        max_spill_runs: nz(4096),
        max_total_spill_runs: nz(4096),
        ..Default::default()
    };
    let estimate_bytes =
        usize::try_from(estimated_execution_memory(&plan, &memory).total_bytes).unwrap();
    let ledger = QueryMemoryLedger::new(nz(estimate_bytes));
    let parameters = BTreeMap::new();
    let mut external = NoExternalReadOperator;
    let external = BatchExternalReadAdapter::new(&mut external);
    let mut rows = 0;
    let result = execute_binding_batches(
        &plan,
        BatchReadContext {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            memory_ledger: &ledger,
            parameters: &parameters,
            external: &external,
            observer: &QueryExecutionObserver::new(&plan),
            host_scorer: None,
            task_context: None,
        },
        ExecutionLimit::unlimited(),
        &mut |batch| {
            rows += batch.len();
            Ok(BatchControl::Continue)
        },
    );
    let snapshot = ledger.snapshot();
    eprintln!(
        "scan-permit-cartesian estimate={estimate_bytes} peak={} rows={rows}",
        snapshot.peak_bytes
    );
    assert_eq!(snapshot.used_bytes, 0);
    result.unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(rows, 32 * 32);
    assert!(snapshot.peak_bytes <= estimate_bytes);
}
