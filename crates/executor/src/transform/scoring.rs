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

use crate::binding::{binding_memory_bytes, binding_memory_bytes_replacing_value};
use crate::blocking::stream_top_n_batches;
use crate::observer::ExecutionObserver;
use crate::pipeline::{
    runtime_checkpoint, BatchControl, BatchExecutionContext, BindingBatch, BindingBatchSource,
    TransformBatchBuilder,
};
use crate::{BlockingOperatorMemoryReport, ExecutionLimit, QueryMemoryClass};
use hawdb_core::graph_rag::{ScoringProgram, ScoringSpec};
use hawdb_core::{HawDBError, Result, Value};
use hawdb_plan_cypher::{
    PhysicalPlan, ProjectionExpression, ScalarBinaryOp, SortDirection, SortItem, SortKey,
    SCORING_RERANK_SCORE_COLUMN,
};
use hawdb_storage_contracts::scan::ScanPruningReport;

/// Scores the complete candidate stream and ranks through the shared,
/// accounted TopN implementation, including its spill and stable-tie rules.
#[allow(clippy::too_many_arguments)]
pub fn stream_scoring_rerank_batches(
    input: &PhysicalPlan,
    score_column: &str,
    spec: &ScoringSpec,
    limit: usize,
    source: &mut dyn BindingBatchSource,
    context: BatchExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_scoring_batches(
        ScoringBatchSpec {
            input,
            score_column,
            spec: ScoringEvaluator::Legacy(spec),
            reference_time: crate::scoring::reference_time_millis(),
            limit,
        },
        source,
        context,
        execution_limit,
        emit,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn stream_scoring_program_batches(
    input: &PhysicalPlan,
    score_column: &str,
    program: &ScoringProgram,
    reference_time_millis: u64,
    limit: usize,
    source: &mut dyn BindingBatchSource,
    context: BatchExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_scoring_batches(
        ScoringBatchSpec {
            input,
            score_column,
            spec: ScoringEvaluator::Program(program),
            reference_time: reference_time_millis,
            limit,
        },
        source,
        context,
        execution_limit,
        emit,
    )
}

#[derive(Clone, Copy)]
enum ScoringEvaluator<'a> {
    Legacy(&'a ScoringSpec),
    Program(&'a ScoringProgram),
}

impl ScoringEvaluator<'_> {
    fn operator(self) -> &'static str {
        match self {
            Self::Legacy(_) => "ScoringRerankExec",
            Self::Program(_) => "ScoringProgramExec",
        }
    }

    fn input_account(self) -> &'static str {
        match self {
            Self::Legacy(_) => "ScoringRerankExec input",
            Self::Program(_) => "ScoringProgramExec input",
        }
    }

    fn evaluate(
        self,
        features: &crate::scoring::BindingScoreFeatures<'_>,
        time: u64,
    ) -> Result<f64> {
        match self {
            Self::Legacy(spec) => Ok(spec.evaluate_score(features, time)),
            Self::Program(program) => program.evaluate_score(features, time).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("scoring program failed: {error}"))
                })
            }),
        }
    }
}

struct ScoringBatchSpec<'a> {
    input: &'a PhysicalPlan,
    score_column: &'a str,
    spec: ScoringEvaluator<'a>,
    reference_time: u64,
    limit: usize,
}

fn stream_scoring_batches(
    scoring: ScoringBatchSpec<'_>,
    source: &mut dyn BindingBatchSource,
    context: BatchExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let ScoringBatchSpec {
        input,
        score_column,
        spec,
        reference_time,
        limit,
    } = scoring;
    runtime_checkpoint(context.task_context)?;
    if let ScoringEvaluator::Legacy(spec) = spec {
        spec.validate().map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("invalid scoring specification: {error}"))
            })
        })?;
    }
    let retained = limit.min(execution_limit.output_rows.unwrap_or(usize::MAX));
    if retained == 0 {
        return Ok(BatchControl::Continue);
    }
    let mut scored = ScoringSource {
        source,
        score_column,
        spec,
        context,
        reference_time,
    };
    let observer = ScoringObserver(context.observer, spec.operator());
    stream_top_n_batches(
        input,
        &[SortItem {
            // The previous scorer used numerical float equality: -0.0 and
            // +0.0 tie. Normalize only the ordering value and preserve the
            // reported arithmetic score, including its sign bit.
            key: SortKey::Expression(ProjectionExpression::Binary {
                left: Box::new(ProjectionExpression::Column(
                    SCORING_RERANK_SCORE_COLUMN.to_string(),
                )),
                op: ScalarBinaryOp::Add,
                right: Box::new(ProjectionExpression::Literal(Value::Float(0.0))),
            }),
            direction: SortDirection::Desc,
        }],
        0,
        retained,
        &mut scored,
        BatchExecutionContext {
            observer: &observer,
            ..context
        },
        execution_limit,
        emit,
    )
}

pub(super) struct ScoringObserver<'a>(
    pub(super) &'a dyn ExecutionObserver,
    pub(super) &'static str,
);

impl ExecutionObserver for ScoringObserver<'_> {
    fn record_scan_pruning_report(&self, report: ScanPruningReport) {
        self.0.record_scan_pruning_report(report);
    }

    fn record_blocking_memory_report(&self, mut report: BlockingOperatorMemoryReport) {
        if report.operator == "TopNExec" {
            report.operator = self.1.to_string();
        }
        self.0.record_blocking_memory_report(report);
    }
}

struct ScoringSource<'a, 'runtime> {
    source: &'a mut dyn BindingBatchSource,
    score_column: &'a str,
    spec: ScoringEvaluator<'a>,
    context: BatchExecutionContext<'runtime>,
    reference_time: u64,
}

impl BindingBatchSource for ScoringSource<'_, '_> {
    fn execute(
        &mut self,
        input: &PhysicalPlan,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let context = self.context;
        let input_account = context.memory_ledger.account(
            QueryMemoryClass::PipelineBatch,
            self.spec.input_account(),
            context.memory.batch_payload_bytes,
        );
        let output_account = context.memory_ledger.account(
            QueryMemoryClass::PipelineBatch,
            format!("{} output batch", self.spec.operator()),
            context.memory.batch_payload_bytes,
        );
        self.source.execute(input, execution_limit, &mut |batch| {
            runtime_checkpoint(context.task_context)?;
            let input_bytes = batch.iter().fold(0usize, |total, row| {
                total.saturating_add(binding_memory_bytes(row))
            });
            let mut input_lease = input_account.reserve(input_bytes)?;
            let mut output = TransformBatchBuilder::with_account(
                context.memory.batch_rows.get(),
                context.memory.batch_payload_bytes,
                &output_account,
            )?;
            let mut output_bytes = 0usize;
            for mut binding in batch {
                runtime_checkpoint(context.task_context)?;
                let features = crate::scoring::BindingScoreFeatures::with_seed_graph_input(
                    &binding,
                    self.score_column,
                    context.observer.seed_graph_scoring_input(),
                );
                let score = self.spec.evaluate(&features, self.reference_time)?;
                runtime_checkpoint(context.task_context)?;
                if !score.is_finite() {
                    return Err(HawDBError::Execution(
                        "combined scoring result must be finite".to_string(),
                    ));
                }
                let original_bytes = binding_memory_bytes(&binding);
                if context.observer.seed_graph_scoring_input().is_some() {
                    crate::scoring::strip_seed_annotations(&mut binding);
                }
                let bytes = binding_memory_bytes_replacing_value(
                    &binding,
                    SCORING_RERANK_SCORE_COLUMN,
                    &Value::Float(score),
                );
                if bytes > context.memory.batch_payload_bytes.get() {
                    return Err(HawDBError::Execution(format!(
                        "scored row uses {bytes} bytes, exceeding batch_payload_bytes {}",
                        context.memory.batch_payload_bytes
                    )));
                }
                if !output.is_empty()
                    && (output_bytes.saturating_add(bytes)
                        > context.memory.batch_payload_bytes.get()
                        || output.would_exceed_payload(bytes))
                {
                    if output.emit(emit)? == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                    output_bytes = 0;
                }
                // Reserve and check the final footprint before creating the
                // score column. The scalar evaluator allocates no report.
                output.reserve_before_allocation_for_row(bytes)?;
                binding
                    .values
                    .insert(SCORING_RERANK_SCORE_COLUMN.to_string(), Value::Float(score));
                input_lease.shrink(original_bytes);
                output_bytes = output_bytes.saturating_add(bytes);
                output.push(binding);
                if output.is_full() {
                    if output.emit(emit)? == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                    output_bytes = 0;
                }
            }
            if !output.is_empty() && output.emit(emit)? == BatchControl::Stop {
                return Ok(BatchControl::Stop);
            }
            Ok(BatchControl::Continue)
        })
    }
}
