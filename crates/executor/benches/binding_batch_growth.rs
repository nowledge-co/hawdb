// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Non-`cfg(test)` production benchmark for `BindingBatch` growth across
//! `AccountedBindingBatch`, `TransformBatchBuilder`, and an end-to-end
//! `SeqNodeScan -> FilterExec -> ProjectExec` pipeline.
//!
//! Uses only public `hawdb-executor` APIs so the exact same benchmark source
//! compiles and runs unmodified on both baseline and candidate revisions.

use hawdb_core::{Catalog, Result, RuntimeTaskContext, Value};
use hawdb_executor::batch::{execute_binding_batches, BatchReadContext};
use hawdb_executor::binding::{binding_memory_bytes, Binding};
use hawdb_executor::external::seed::BatchExternalRead;
use hawdb_executor::external::{
    TextSeedExecutionOutput, TextSeedExecutionRequest, VectorSeedExecutionOutput,
    VectorSeedExecutionRequest,
};
use hawdb_executor::observer::QueryExecutionObserver;
use hawdb_executor::pipeline::{
    AccountedBindingBatch, BatchControl, BindingBatch, TransformBatchBuilder,
};
use hawdb_executor::{ExecutionLimit, ExecutionMemoryConfig, QueryMemoryLedger};
use hawdb_plan_cypher::{PhysicalPlan, Predicate, Projection, ProjectionExpression};
mod common;
use common::BenchGraphStore as GraphStore;
use std::collections::BTreeMap;
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

const WARMUP_ITERS: usize = 3;
const MEASURE_ITERS: usize = 11;
const TOTAL_ROWS_MICRO: usize = 102_400;
const SINGLE_ROW_BATCHES: usize = 20_000;
const SCAN_NODE_COUNT: usize = 8_192;

struct EmptyExternalRead;

impl BatchExternalRead for EmptyExternalRead {
    fn execute_vector_seed(
        &self,
        _: VectorSeedExecutionRequest<'_>,
    ) -> Result<VectorSeedExecutionOutput> {
        unreachable!("benchmark plan does not invoke vector seeds")
    }

    fn execute_text_seed(
        &self,
        _: TextSeedExecutionRequest<'_>,
    ) -> Result<TextSeedExecutionOutput> {
        unreachable!("benchmark plan does not invoke text seeds")
    }
}

fn scalar_binding(index: i64) -> Binding {
    Binding::values(BTreeMap::from([
        ("id".to_string(), Value::Int(index)),
        ("rank".to_string(), Value::Int(index.wrapping_mul(31))),
    ]))
}

fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("benchmark config value must be non-zero")
}

fn bench_accounted_batch(batch_rows: usize) -> u64 {
    let budget = nz(16 * 1024 * 1024);
    let ledger = QueryMemoryLedger::new(budget);
    let mut batch = AccountedBindingBatch::with_ledger("bench_scan", batch_rows, budget, &ledger);
    let mut checksum = 0u64;
    let mut emit = |rows: BindingBatch| -> Result<BatchControl> {
        checksum = checksum.wrapping_add(rows.len() as u64);
        if let Some(first) = rows.first()
            && let Some(Value::Int(v)) = first.values.get("id")
        {
            checksum = checksum.wrapping_add(*v as u64);
        }
        black_box(&rows);
        Ok(BatchControl::Continue)
    };

    for idx in 0..TOTAL_ROWS_MICRO {
        batch
            .push(scalar_binding(idx as i64), &mut emit)
            .expect("push within generous budget");
        if batch.is_full() {
            batch.emit(&mut emit).expect("emit batch");
        }
    }
    if !batch.is_empty() {
        batch.emit(&mut emit).expect("emit trailing batch");
    }
    assert_eq!(ledger.snapshot().used_bytes, 0);
    checksum
}

fn bench_accounted_batch_single_row() -> u64 {
    let budget = nz(16 * 1024 * 1024);
    let ledger = QueryMemoryLedger::new(budget);
    let mut batch = AccountedBindingBatch::with_ledger("bench_limit1", 256, budget, &ledger);
    let mut checksum = 0u64;
    let mut emit = |rows: BindingBatch| -> Result<BatchControl> {
        checksum = checksum.wrapping_add(rows.len() as u64);
        black_box(&rows);
        Ok(BatchControl::Continue)
    };

    for idx in 0..SINGLE_ROW_BATCHES {
        batch
            .push(scalar_binding(idx as i64), &mut emit)
            .expect("push single row");
        batch.emit(&mut emit).expect("emit single row");
    }
    assert_eq!(ledger.snapshot().used_bytes, 0);
    checksum
}

fn bench_transform_builder(batch_rows: usize) -> u64 {
    let budget = nz(16 * 1024 * 1024);
    let ledger = QueryMemoryLedger::new(budget);
    let mut builder = TransformBatchBuilder::new("bench_project", batch_rows, budget, &ledger)
        .expect("create builder");
    let mut checksum = 0u64;
    let mut emit = |rows: BindingBatch| -> Result<BatchControl> {
        checksum = checksum.wrapping_add(rows.len() as u64);
        if let Some(first) = rows.first()
            && let Some(Value::Int(v)) = first.values.get("id")
        {
            checksum = checksum.wrapping_add(*v as u64);
        }
        black_box(&rows);
        Ok(BatchControl::Continue)
    };

    for idx in 0..TOTAL_ROWS_MICRO {
        let row = scalar_binding(idx as i64);
        let bytes = binding_memory_bytes(&row);
        builder
            .reserve_row_before_allocation(bytes, &mut emit)
            .expect("reserve row");
        builder.push(row);
        if builder.is_full() {
            builder.emit(&mut emit).expect("emit batch");
        }
    }
    if !builder.is_empty() {
        builder.emit(&mut emit).expect("emit trailing batch");
    }
    assert_eq!(ledger.snapshot().used_bytes, 0);
    checksum
}

struct ScanFixture {
    catalog: Catalog,
    store: GraphStore,
    plan: PhysicalPlan,
    parameters: BTreeMap<String, Value>,
    external: EmptyExternalRead,
}

impl ScanFixture {
    fn new() -> Self {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::default();
        for idx in 0..SCAN_NODE_COUNT {
            store
                .create_node(
                    &mut catalog,
                    "Item",
                    BTreeMap::from([
                        ("id".to_string(), Value::Int(idx as i64)),
                        ("bucket".to_string(), Value::Int((idx % 16) as i64)),
                    ]),
                )
                .expect("create fixture node");
        }
        let scan = PhysicalPlan::SeqNodeScan {
            variable: "n".to_string(),
            label: "Item".to_string(),
        };
        let filter = PhysicalPlan::FilterExec {
            predicate: Predicate::ConstantBool(true),
            input: Box::new(scan),
        };
        let plan = PhysicalPlan::ProjectExec {
            items: vec![Projection {
                name: "n_id".to_string(),
                expression: ProjectionExpression::Property {
                    variable: "n".to_string(),
                    property: "id".to_string(),
                },
            }],
            input: Box::new(filter),
        };
        Self {
            catalog,
            store,
            plan,
            parameters: BTreeMap::new(),
            external: EmptyExternalRead,
        }
    }

    fn run(&self, batch_rows: usize, with_task: bool) -> u64 {
        let memory = ExecutionMemoryConfig {
            batch_rows: nz(batch_rows),
            ..Default::default()
        };
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let observer = QueryExecutionObserver::new(&self.plan);
        let task = with_task.then(|| RuntimeTaskContext::with_timeout(Duration::from_secs(30)));
        let context = BatchReadContext {
            catalog: &self.catalog,
            store: &self.store,
            parameters: &self.parameters,
            external: &self.external,
            memory: &memory,
            memory_ledger: &ledger,
            task_context: task.as_ref(),
            observer: &observer,
            host_scorer: None,
        };
        let mut checksum = 0u64;
        execute_binding_batches(
            &self.plan,
            context,
            ExecutionLimit::unlimited(),
            &mut |batch| {
                checksum = checksum.wrapping_add(batch.len() as u64);
                for row in &batch {
                    if let Some(Value::Int(v)) = row.values.get("n_id") {
                        checksum = checksum.wrapping_add(*v as u64);
                    }
                }
                black_box(&batch);
                Ok(BatchControl::Continue)
            },
        )
        .expect("execute scan-filter-project plan");
        assert_eq!(ledger.snapshot().used_bytes, 0);
        checksum
    }
}

fn measure<F: FnMut() -> u64>(name: &str, mut f: F) {
    let mut expected = None;
    for _ in 0..WARMUP_ITERS {
        let digest = f();
        if let Some(prev) = expected {
            assert_eq!(digest, prev, "{name}: digest drift during warmup");
        }
        expected = Some(digest);
    }
    let mut samples_us = Vec::with_capacity(MEASURE_ITERS);
    for _ in 0..MEASURE_ITERS {
        let start = Instant::now();
        let digest = f();
        let elapsed_us = start.elapsed().as_secs_f64() * 1_000_000.0;
        assert_eq!(Some(digest), expected, "{name}: digest drift");
        samples_us.push(elapsed_us);
    }
    samples_us.sort_by(|a, b| a.total_cmp(b));
    let median_us = samples_us[samples_us.len() / 2];
    let min_us = samples_us[0];
    let max_us = samples_us[samples_us.len() - 1];
    println!(
        "BENCH name={name} median_us={median_us:.2} min_us={min_us:.2} max_us={max_us:.2} digest={}",
        expected.unwrap_or(0)
    );
}

fn main() {
    let fixture = ScanFixture::new();
    measure("accounted_batch_256_scalar", || bench_accounted_batch(256));
    measure("accounted_batch_1024_scalar", || {
        bench_accounted_batch(1024)
    });
    measure("accounted_batch_1_row", bench_accounted_batch_single_row);
    measure("transform_builder_256_scalar", || {
        bench_transform_builder(256)
    });
    measure("transform_builder_1024_scalar", || {
        bench_transform_builder(1024)
    });
    measure("e2e_scan_filter_project_256_no_task", || {
        fixture.run(256, false)
    });
    measure("e2e_scan_filter_project_256_with_task", || {
        fixture.run(256, true)
    });
    measure("e2e_scan_filter_project_1024_no_task", || {
        fixture.run(1024, false)
    });
}
