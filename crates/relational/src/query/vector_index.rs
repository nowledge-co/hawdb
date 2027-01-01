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

//! Explicit candidate input for a SQL table function. Identities are hydrated
//! through the caller's canonical row snapshot; ordinary relational predicates,
//! projections and Top-N execute after membership is selected. Explicit
//! eligible modes collect WHERE matches before exact or approximate ranking.

use super::*;

use hawdb_storage::relational::{decode_relational_primary_key, RelationalColumnSchema};
use projection::{
    add_relational_order_keys, execute_relational_order, strip_relational_sort_columns,
};

pub trait VectorIndexCandidates {
    fn row_count(&self) -> usize;
    fn row(&self, ordinal: usize) -> Result<(&str, f64)>;
}

pub struct VectorIndexInput<'a> {
    pub table: &'a str,
    pub candidates: &'a dyn VectorIndexCandidates,
}

/// How a candidate table function exposes its per-row score.
#[derive(Clone, Copy)]
pub(super) struct CandidateScore {
    /// Default qualifier when the call has no alias.
    pub function: &'static str,
    /// Subject of user-facing refusals.
    pub context: &'static str,
    /// Virtual DOUBLE PRECISION output column; a source column of the same
    /// name is refused.
    pub column: &'static str,
    pub valid: fn(f64) -> bool,
    pub invalid: &'static str,
    /// Integrity refusal when a ranked identity has no row in the snapshot.
    pub absent: &'static str,
    /// Stop after this many candidates satisfy WHERE (filter before ranking).
    pub max_accepted: Option<usize>,
}

const VECTOR_DISTANCE: CandidateScore = CandidateScore {
    function: "vector_index_search",
    context: "vector index SQL",
    column: "distance",
    valid: |distance| distance.is_finite() && (0.0..=2.0).contains(&distance),
    invalid: "invalid vector index cosine distance",
    absent: "vector candidate is absent from the bound SQL snapshot",
    max_accepted: None,
};

pub struct VectorIndexSqlRows {
    rows: Vec<Row>,
    pub row_execution: RelationalRowExecutionEvidence,
    pub output_payload_bytes: usize,
    _memory: QueryMemoryLease,
}

impl VectorIndexSqlRows {
    pub fn row_count(&self) -> usize {
        self.rows.len()
    }
    pub(super) fn into_parts(self) -> (Vec<Row>, RelationalRowExecutionEvidence) {
        (self.rows, self.row_execution)
    }
    pub fn deliver(self, mut consumer: impl FnMut(Row) -> Result<()>) -> Result<()> {
        for row in self.rows {
            consumer(row)?;
        }
        Ok(())
    }
}

pub struct VectorIndexSqlExecution<'state, 'runtime, R: RelationalQueryStoreReader> {
    pub state: &'state RelationalState,
    pub read_modes: RelationalQueryReadModes<'state, R>,
    pub resources: RelationalQueryResourceContext<'runtime>,
    pub memory_ledger: &'runtime QueryMemoryLedger,
}

impl<'runtime, R: RelationalQueryStoreReader> VectorIndexSqlExecution<'_, 'runtime, R> {
    fn admitted_ledger(&self) -> Result<&'runtime QueryMemoryLedger> {
        let limit = hawdb_executor::memory::enforced_query_memory_budget(
            self.resources.execution_memory,
            self.resources.task_context,
        )?;
        if self.memory_ledger.snapshot().budget_bytes > limit.get() {
            return Err(HawDBError::Execution(
                "vector SQL ledger exceeds the canonical query memory grant".into(),
            ));
        }
        Ok(self.memory_ledger)
    }
}

fn validate_vector_index_select(select: &SelectStatement) -> Result<()> {
    if select.vector_index().is_none() {
        return Err(HawDBError::Semantic(
            "vector index SQL requires a vector_index_search source".into(),
        ));
    }
    validate_candidate_select(select, "vector index SQL")
}

pub(super) fn validate_candidate_select(select: &SelectStatement, context: &str) -> Result<()> {
    if select.lock_strength.is_some() {
        return Err(HawDBError::Semantic(format!(
            "{context} does not support row-level locking clauses"
        )));
    }
    Ok(())
}

pub(super) fn is_composed_candidate_select(select: &SelectStatement) -> bool {
    !select.joins.is_empty()
        || select.distinct
        || !select.group_by.is_empty()
        || select.having.is_some()
        || select.projection.iter().any(projection_contains_aggregate)
}

pub(super) fn unique_ephemeral_candidate_table_name(
    state: &RelationalState,
    prefix: &str,
) -> String {
    for suffix in 0usize.. {
        let candidate = format!("__hawdb_{prefix}_{suffix}");
        if state.table_schema(&candidate).is_none() {
            return candidate;
        }
    }
    unreachable!("unbounded suffix range")
}

pub(super) fn candidate_table_schema(
    canonical_schema: &RelationalTableSchema,
    table_name: &str,
    score_column: &str,
    context: &str,
) -> Result<RelationalTableSchema> {
    if canonical_schema.column_position(score_column).is_some() {
        return Err(HawDBError::Semantic(format!(
            "{context} reserves the {score_column} output column"
        )));
    }
    let mut columns: Vec<RelationalColumnSchema> = canonical_schema
        .columns
        .iter()
        .map(|column| RelationalColumnSchema {
            name: column.name.clone(),
            scalar_type: column.scalar_type,
            nullable: column.nullable,
            default: None,
        })
        .collect();
    columns.push(RelationalColumnSchema {
        name: score_column.into(),
        scalar_type: RelationalScalarType::DoublePrecision,
        nullable: false,
        default: None,
    });
    Ok(RelationalTableSchema {
        materialized_view: None,
        name: table_name.to_owned(),
        columns,
        primary_key: Vec::new(),
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    })
}

fn flatten_and_conjuncts<'a>(expression: &'a SqlExpression, out: &mut Vec<&'a SqlExpression>) {
    if let hawdb_sql::ExprKind::And(left, right) = &expression.kind {
        flatten_and_conjuncts(left, out);
        flatten_and_conjuncts(right, out);
    } else {
        out.push(expression);
    }
}

fn combine_and_conjuncts(conjuncts: Vec<SqlExpression>) -> Option<SqlExpression> {
    conjuncts.into_iter().reduce(|left, right| {
        hawdb_sql::Expr::unspanned(hawdb_sql::ExprKind::And(Box::new(left), Box::new(right)))
    })
}

fn expression_targets_only_candidate_source(
    expression: &SqlExpression,
    source_schema: &RelationalTableSchema,
    source_qualifier: &str,
    join_relations: &[(Option<&str>, &str, &RelationalTableSchema)],
) -> bool {
    let mut source_only = true;
    expression.visit(&mut |node| {
        if !source_only {
            return;
        }
        match &node.kind {
            hawdb_sql::ExprKind::Function { name, .. }
                if matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") =>
            {
                source_only = false;
            }
            hawdb_sql::ExprKind::Column(column) => match column.qualifier.as_deref() {
                Some(qualifier) => {
                    let matches_join = join_relations.iter().any(|(alias, table, _)| {
                        alias.is_some_and(|alias| alias == qualifier) || *table == qualifier
                    });
                    if qualifier != source_qualifier
                        || matches_join
                        || source_schema.column_position(&column.name).is_none()
                    {
                        source_only = false;
                    }
                }
                None => {
                    let in_source = source_schema.column_position(&column.name).is_some();
                    let in_join = join_relations
                        .iter()
                        .any(|(_, _, schema)| schema.column_position(&column.name).is_some());
                    if !in_source || in_join {
                        source_only = false;
                    }
                }
            },
            _ => {}
        }
    });
    source_only
}

pub(super) fn partition_candidate_selection_refs<'a>(
    select: &'a SelectStatement,
    source_schema: &RelationalTableSchema,
    source_qualifier: &str,
    state: &RelationalState,
) -> (Vec<&'a SqlExpression>, Vec<&'a SqlExpression>) {
    let Some(selection) = select.selection.as_ref() else {
        return (Vec::new(), Vec::new());
    };
    let mut conjuncts = Vec::new();
    flatten_and_conjuncts(selection, &mut conjuncts);
    if select.joins.is_empty() {
        return (conjuncts, Vec::new());
    }
    let mut join_relations = Vec::with_capacity(select.joins.len());
    for join in &select.joins {
        let Some(schema) = state.table_schema(&join.table.name) else {
            // Defer unknown-table errors to the outer relational planner.
            return (Vec::new(), conjuncts);
        };
        join_relations.push((join.alias.as_deref(), join.table.name.as_str(), schema));
    }
    let mut source_only = Vec::new();
    let mut post_join = Vec::new();
    for conjunct in conjuncts {
        if expression_targets_only_candidate_source(
            conjunct,
            source_schema,
            source_qualifier,
            &join_relations,
        ) {
            source_only.push(conjunct);
        } else {
            post_join.push(conjunct);
        }
    }
    (source_only, post_join)
}

/// Partitions a `WHERE` clause into conjuncts that depend exclusively on the
/// candidate table-function source (`source_selection`) and residual conjuncts
/// that must run after joins (`post_selection`).
///
/// For single-source queries (`select.joins.is_empty()`), the entire `WHERE`
/// clause stays in `source_selection` so unknown columns and invalid predicates
/// are rejected with the exact single-source semantics.
pub(super) fn partition_candidate_selection(
    select: &SelectStatement,
    source_schema: &RelationalTableSchema,
    source_qualifier: &str,
    state: &RelationalState,
) -> (Option<SqlExpression>, Option<SqlExpression>) {
    let (source_only, post_join) =
        partition_candidate_selection_refs(select, source_schema, source_qualifier, state);
    (
        combine_and_conjuncts(source_only.into_iter().cloned().collect()),
        combine_and_conjuncts(post_join.into_iter().cloned().collect()),
    )
}

pub(super) fn merge_row_execution_evidence(
    target: &mut RelationalRowExecutionEvidence,
    source: &RelationalRowExecutionEvidence,
) {
    target.descriptor_reads = target
        .descriptor_reads
        .saturating_add(source.descriptor_reads);
    target.logical_pages = target.logical_pages.saturating_add(source.logical_pages);
    target.logical_bytes = target.logical_bytes.saturating_add(source.logical_bytes);
    target.file_pages = target.file_pages.saturating_add(source.file_pages);
    target.file_bytes = target.file_bytes.saturating_add(source.file_bytes);
    target.cache_hits = target.cache_hits.saturating_add(source.cache_hits);
    target.cache_misses = target.cache_misses.saturating_add(source.cache_misses);
    target.cache_admission_rejections = target
        .cache_admission_rejections
        .saturating_add(source.cache_admission_rejections);
    target.rows_visited = target.rows_visited.saturating_add(source.rows_visited);
    target.borrowed_rows_visited = target
        .borrowed_rows_visited
        .saturating_add(source.borrowed_rows_visited);
    target.owned_rows_visited = target
        .owned_rows_visited
        .saturating_add(source.owned_rows_visited);
    target.index_covered_rows = target
        .index_covered_rows
        .saturating_add(source.index_covered_rows);
    target.postings_visited = target
        .postings_visited
        .saturating_add(source.postings_visited);
    target.posting_blocks_read = target
        .posting_blocks_read
        .saturating_add(source.posting_blocks_read);
    target.posting_blocks_skipped = target
        .posting_blocks_skipped
        .saturating_add(source.posting_blocks_skipped);
}

pub fn collect_vector_eligible_domain<'query, R: RelationalQueryStoreReader>(
    select: &SelectStatement,
    parameters: &[Value],
    definition: &'query hawdb_core::VectorIndexDescriptor,
    identity: hawdb_core::VectorIndexReadIdentity,
    embedding: hawdb_core::VectorRef<'query>,
    max_work: usize,
    execution: VectorIndexSqlExecution<'_, 'query, R>,
) -> Result<(
    hawdb_executor::vector_eligibility::VectorEligibleDomain<'query>,
    RelationalRowExecutionEvidence,
)> {
    use hawdb_executor::vector_eligibility::VectorEligibleDomain;
    validate_vector_index_select(select)?;
    let hawdb_core::VectorIndexTarget::Relational {
        table,
        column_ordinal,
        ..
    } = definition.target()
    else {
        return Err(HawDBError::Semantic(
            "SQL eligibility requires a relational index".into(),
        ));
    };
    let resources = execution.resources;
    let task = resources.task_context;
    let schema = execution.state.table_schema(table).ok_or_else(|| {
        HawDBError::StorageIntegrity("vector index source table is absent".into())
    })?;
    if schema.column_position("distance").is_some() {
        return Err(HawDBError::Semantic(
            "vector index SQL reserves the distance output column".into(),
        ));
    }
    let qualifier = select
        .from_alias
        .as_deref()
        .unwrap_or("vector_index_search");
    let ledger = execution.admitted_ledger()?;
    let account = ledger.account(
        QueryMemoryClass::BlockingState,
        "VectorIndexSqlScan eligibility",
        resources.execution_memory.blocking_operator_bytes,
    );
    let mut domain = VectorEligibleDomain::new(
        definition,
        identity,
        embedding,
        select.vector_index().expect("validated vector source").mode,
        max_work.min(resources.limits.max_candidate_work),
        &account,
        task,
    )?;
    let _setup_memory = account.reserve(
        schema
            .columns
            .len()
            .saturating_mul(256)
            .saturating_add(table.len())
            .saturating_add(qualifier.len())
            .saturating_add(4096),
    )?;
    let meta = BindingMeta {
        binding: BindingId::new(0),
        qualifier,
        schema,
    };
    let empty = BoundRow::single(Binding::new(&meta, None));
    let (source_selection, _) =
        partition_candidate_selection(select, schema, qualifier, execution.state);
    // The generated distance column does not exist in this input schema.
    // Validate names and predicate types before looking at any source rows.
    let _predicate_memory = source_selection
        .as_ref()
        .map(|predicate| {
            projection_memory::admit_predicate(predicate, &empty, parameters, &account)
        })
        .transpose()?;
    let _predicate = source_selection
        .as_ref()
        .map(|predicate| {
            BoundStreamingPredicate::bind(predicate, parameters, schema, table, qualifier)
        })
        .transpose()?;
    let original_task = domain.task().clone();
    let row_task = original_task
        .clone()
        .with_memory_controller(Arc::new(CanonicalPointMemory {
            account: ledger.account(
                QueryMemoryClass::PipelineBatch,
                "VectorIndexSqlScan eligible rows",
                resources.execution_memory.batch_payload_bytes,
            ),
            original_task,
        }));
    let row_runtime = execution.read_modes.row.open_runtime(
        execution.state,
        crate::field_plan::RelationalFieldPlan::all_columns(table, schema.columns.len()),
        resources.limits.row_read,
        resources.limits.hydration,
        &row_task,
    )?;
    row_runtime.visit_all(table, |row| {
        domain.observe_input()?;
        let _row_memory =
            account.reserve(row.resident_bytes().saturating_mul(4).saturating_add(4096))?;
        let binding = BoundRow::single(Binding::new(&meta, Some(RelationalRowSource::Owned(row))));
        let _scratch = source_selection
            .as_ref()
            .map(|predicate| {
                projection_memory::admit_predicate(predicate, &binding, parameters, &account)
            })
            .transpose()?;
        if let Some(predicate) = &source_selection
            && predicate_truth(predicate, &binding, parameters)? != Some(true)
        {
            return Ok(true);
        }
        let row = binding.bindings[0]
            .row
            .as_ref()
            .expect("canonical eligible row");
        let vector = match row.value(*column_ordinal as usize)? {
            RelationalValue::Null => return Ok(true),
            RelationalValue::Vector(vector) => vector.as_ref(),
            _ => {
                return Err(HawDBError::StorageIntegrity(
                    "eligible SQL field is not a vector".into(),
                ))
            }
        };
        let encoded = hawdb_storage::relational::encode_relational_primary_key(row.primary_key())
            .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
        let mut identity = String::with_capacity(encoded.len().saturating_mul(2).saturating_add(2));
        identity.push_str("r:");
        use std::fmt::Write;
        for byte in encoded {
            write!(&mut identity, "{byte:02x}").expect("String write");
        }
        domain.insert(&identity, vector)?;
        Ok(true)
    })?;
    domain.finish()?;
    Ok((domain, row_runtime.evidence()))
}

pub(super) fn residual_selection(select: &SelectStatement) -> Option<&SqlExpression> {
    if select
        .vector_index()
        .is_some_and(|search| search.mode.requires_eligible_domain())
    {
        None
    } else {
        select.selection.as_ref()
    }
}

pub fn execute_vector_index_select<R: RelationalQueryStoreReader>(
    select: &SelectStatement,
    parameters: &[Value],
    input: VectorIndexInput<'_>,
    execution: VectorIndexSqlExecution<'_, '_, R>,
) -> Result<VectorIndexSqlRows> {
    validate_vector_index_select(select)?;
    if !is_composed_candidate_select(select) {
        return execute_candidate_select(select, parameters, input, execution, VECTOR_DISTANCE);
    }
    hawdb_executor::pipeline::runtime_checkpoint(execution.resources.task_context)?;
    if input.candidates.row_count() > execution.resources.limits.max_candidate_work {
        return Err(HawDBError::read_budget_exceeded(
            hawdb_core::ReadBudgetResource::Rows,
            execution.resources.limits.max_candidate_work,
            "vector candidate input exceeds SQL work admission",
        ));
    }
    let resources = execution.resources;
    let ledger = execution.admitted_ledger()?;
    let mut ranked = RankedIdentities(input.candidates);
    let output = execute_composed_ranked_select(
        select,
        parameters,
        input.table,
        &mut ranked,
        execution,
        VECTOR_DISTANCE,
        RelationalSqlStageTimings::default(),
    )?;
    let result_budget = hawdb_executor::memory::enforced_result_memory_budget(
        resources.execution_memory,
        resources.task_context,
    )?;
    let result_account = ledger.account(
        QueryMemoryClass::BlockingState,
        "VectorIndexSqlScan result",
        result_budget,
    );
    let mut result_memory = result_account.reserve(0)?;
    let mut rows = Vec::new();
    let mut payload_bytes = 0usize;
    for row in output.rows.into_rows() {
        let bytes =
            map_payload_bytes(&row).saturating_add(std::mem::size_of::<Row>().saturating_mul(4));
        result_memory.grow(bytes)?;
        push_relational_output(row, &mut rows, &mut payload_bytes, resources.limits)?;
    }
    Ok(VectorIndexSqlRows {
        rows,
        row_execution: output.row_execution_evidence,
        output_payload_bytes: payload_bytes,
        _memory: result_memory,
    })
}

/// One ranked candidate's source-row identity.
pub(super) enum CandidateIdentity<'a> {
    /// `r:` followed by the hex of the encoded primary key.
    Hex(&'a str),
    /// The encoded primary key.
    Encoded(&'a [u8]),
}

/// Ranked candidates in rank order, produced on demand: a source can rank
/// more candidates only when the hydrated ones fail WHERE.
pub(super) trait CandidateSource {
    /// The candidate at `position` in rank order, or `None` past the last.
    fn candidate(&mut self, position: usize) -> Result<Option<(CandidateIdentity<'_>, f64)>>;
}

struct RankedIdentities<'a>(&'a dyn VectorIndexCandidates);

impl CandidateSource for RankedIdentities<'_> {
    fn candidate(&mut self, position: usize) -> Result<Option<(CandidateIdentity<'_>, f64)>> {
        if position >= self.0.row_count() {
            return Ok(None);
        }
        let (identity, score) = self.0.row(position)?;
        Ok(Some((CandidateIdentity::Hex(identity), score)))
    }
}

/// Hydrates ranked candidate identities through the canonical row snapshot,
/// then applies WHERE, projection, ORDER BY, LIMIT and OFFSET.
pub(super) fn execute_candidate_select<R: RelationalQueryStoreReader>(
    select: &SelectStatement,
    parameters: &[Value],
    input: VectorIndexInput<'_>,
    execution: VectorIndexSqlExecution<'_, '_, R>,
    score: CandidateScore,
) -> Result<VectorIndexSqlRows> {
    hawdb_executor::pipeline::runtime_checkpoint(execution.resources.task_context)?;
    if input.candidates.row_count() > execution.resources.limits.max_candidate_work {
        return Err(HawDBError::read_budget_exceeded(
            hawdb_core::ReadBudgetResource::Rows,
            execution.resources.limits.max_candidate_work,
            "vector candidate input exceeds SQL work admission",
        ));
    }
    execute_ranked_select(
        select,
        parameters,
        input.table,
        &mut RankedIdentities(input.candidates),
        execution,
        score,
    )
}

fn decode_candidate_primary_key(
    identity: CandidateIdentity<'_>,
    account: &hawdb_executor::QueryMemoryAccount,
) -> Result<RelationalKey> {
    let key_bytes = match &identity {
        CandidateIdentity::Hex(hex) => hex.len(),
        CandidateIdentity::Encoded(bytes) => bytes.len().saturating_mul(2),
    };
    let _key_memory = account.reserve(key_bytes.saturating_mul(16).saturating_add(4096))?;
    let decoded;
    let bytes = match identity {
        CandidateIdentity::Hex(identity) => {
            let hex = identity
                .strip_prefix("r:")
                .filter(|hex| hex.len().is_multiple_of(2))
                .ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "vector index has an invalid SQL row identity".into(),
                    )
                })?;
            decoded = hex
                .as_bytes()
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| {
                    let digit = |b: u8| (b as char).to_digit(16).map(|n| n as u8);
                    digit(pair[0])
                        .zip(digit(pair[1]))
                        .map(|(a, b)| a * 16 + b)
                        .ok_or_else(|| {
                            HawDBError::StorageIntegrity(
                                "invalid vector index primary-key encoding".into(),
                            )
                        })
                })
                .collect::<Result<Vec<_>>>()?;
            decoded.as_slice()
        }
        CandidateIdentity::Encoded(bytes) => bytes,
    };
    decode_relational_primary_key(bytes)
        .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))
}

/// Executes a composed (`JOIN`, `DISTINCT`, `GROUP BY`, `HAVING`, or aggregate)
/// query over a ranked candidate table function by hydrating admitted candidate
/// rows into a statement-scoped ephemeral table and delegating the relational
/// pipeline to `execute_select_statement` under the same `QueryMemoryLedger`.
pub(super) fn execute_composed_ranked_select<R: RelationalQueryStoreReader>(
    select: &SelectStatement,
    parameters: &[Value],
    table: &str,
    candidates: &mut dyn CandidateSource,
    execution: VectorIndexSqlExecution<'_, '_, R>,
    score: CandidateScore,
    stage_timings: RelationalSqlStageTimings,
) -> Result<RelationalQueryOutput> {
    let resources = execution.resources;
    let task = resources.task_context;
    hawdb_executor::pipeline::runtime_checkpoint(task)?;
    let canonical_schema = execution.state.table_schema(table).ok_or_else(|| {
        HawDBError::StorageIntegrity("vector index source table is absent".into())
    })?;
    let ledger = execution.admitted_ledger()?;
    let account = ledger.account(
        QueryMemoryClass::BlockingState,
        "CandidateTableFunction materialization",
        resources.execution_memory.blocking_operator_bytes,
    );
    let ephemeral_name = unique_ephemeral_candidate_table_name(execution.state, score.function);
    let schema_bytes = canonical_schema
        .columns
        .iter()
        .try_fold(4096usize, |bytes, column| {
            bytes
                .checked_add(column.name.len())
                .and_then(|n| n.checked_add(1024))
                .ok_or_else(|| HawDBError::Execution("candidate SQL schema size overflow".into()))
        })?;
    let _schema_memory = account.reserve(schema_bytes)?;
    let mut ephemeral_schema = candidate_table_schema(
        canonical_schema,
        &ephemeral_name,
        score.column,
        score.context,
    )?;
    let distance_ordinal = canonical_schema.columns.len();
    let qualifier = select.from_alias.as_deref().unwrap_or(score.function);
    // In vector eligible mode, source-only predicates over canonical columns
    // were already enforced while collecting the eligible domain; any predicate
    // referencing joined tables or `distance` runs in `outer_select`.
    let (hydration_selection, outer_selection) = if select
        .vector_index()
        .is_some_and(|search| search.mode.requires_eligible_domain())
    {
        let (_, canonical_post) =
            partition_candidate_selection(select, canonical_schema, qualifier, execution.state);
        (None, canonical_post)
    } else {
        partition_candidate_selection(select, &ephemeral_schema, qualifier, execution.state)
    };
    // Temporarily expose the source table name on `ephemeral_schema.name` so
    // `Binding::table()` matches qualified predicates (`docs.col`) during
    // hydration without cloning the schema (#2163).
    let saved_ephemeral_name = hydration_selection
        .is_some()
        .then(|| std::mem::replace(&mut ephemeral_schema.name, table.to_owned()));
    if let Some(predicate) = hydration_selection.as_ref() {
        let empty_meta = BindingMeta {
            binding: BindingId::new(0),
            qualifier,
            schema: &ephemeral_schema,
        };
        let empty = BoundRow::single(Binding::new(&empty_meta, None));
        let _memory = projection_memory::admit_predicate(predicate, &empty, parameters, &account)?;
        let _bound = BoundStreamingPredicate::bind(
            predicate,
            parameters,
            &ephemeral_schema,
            table,
            qualifier,
        )?;
    }
    let original_task = task.cloned().unwrap_or_default();
    let row_task = original_task
        .clone()
        .with_memory_controller(Arc::new(CanonicalPointMemory {
            account: ledger.account(
                QueryMemoryClass::PipelineBatch,
                "CandidateTableFunction canonical point",
                resources.execution_memory.batch_payload_bytes,
            ),
            original_task,
        }));
    let row_runtime = execution.read_modes.row.open_runtime(
        execution.state,
        crate::field_plan::RelationalFieldPlan::all_columns(table, distance_ordinal),
        resources.limits.row_read,
        resources.limits.hydration,
        &row_task,
    )?;
    let scratch_account = ledger.account(
        QueryMemoryClass::PipelineBatch,
        "CandidateTableFunction hydration",
        resources.execution_memory.batch_payload_bytes,
    );
    let mut ephemeral_memory = account.reserve(0)?;
    let mut hydrated_rows = Vec::new();
    let mut accepted = 0usize;
    for ordinal in 0.. {
        if score
            .max_accepted
            .is_some_and(|maximum| accepted >= maximum)
        {
            break;
        }
        hawdb_executor::pipeline::runtime_checkpoint(task)?;
        let Some((identity, distance)) = candidates.candidate(ordinal)? else {
            break;
        };
        let key = decode_candidate_primary_key(identity, &scratch_account)?;
        if !(score.valid)(distance) {
            return Err(HawDBError::StorageIntegrity(score.invalid.into()));
        }
        let (row, _point_allocation) = row_runtime.read_point_admitted(table, &key)?;
        let row = row.ok_or_else(|| HawDBError::StorageIntegrity(score.absent.into()))?;
        let row_bytes = row.resident_bytes().saturating_mul(2).saturating_add(256);
        let row = row.with_vector_distance(distance_ordinal, distance);
        if let Some(predicate) = hydration_selection.as_ref() {
            let meta = BindingMeta {
                binding: BindingId::new(0),
                qualifier,
                schema: &ephemeral_schema,
            };
            let binding =
                BoundRow::single(Binding::new(&meta, Some(RelationalRowSource::Owned(row))));
            let _scratch = projection_memory::admit_predicate(
                predicate,
                &binding,
                parameters,
                &scratch_account,
            )?;
            if predicate_truth(predicate, &binding, parameters)? != Some(true) {
                continue;
            }
            let row = binding
                .bindings
                .into_iter()
                .next()
                .and_then(|binding| binding.row)
                .map(RelationalRowSource::into_owned)
                .expect("hydrated candidate row");
            ephemeral_memory.grow(row_bytes)?;
            hydrated_rows.push(row.into_relational_row(ephemeral_schema.columns.len())?);
        } else {
            ephemeral_memory.grow(row_bytes)?;
            hydrated_rows.push(row.into_relational_row(ephemeral_schema.columns.len())?);
        }
        accepted += 1;
    }
    if let Some(name) = saved_ephemeral_name {
        ephemeral_schema.name = name;
    }
    let hydration_evidence = row_runtime.evidence();
    let mut overlay_state = execution.state.clone();
    overlay_state
        .attach_ephemeral_query_table(ephemeral_schema, hydrated_rows)
        .map_err(HawDBError::from_execution_error)?;
    let mut ephemeral_tables = BTreeSet::new();
    ephemeral_tables.insert(ephemeral_name.clone());
    let overlay_read_modes = execution.read_modes.with_memory_overlay(&ephemeral_tables);
    let mut outer_select = select.clone();
    outer_select.table_function = None;
    outer_select.from = Some(hawdb_sql::SqlTableName {
        schema: None,
        name: ephemeral_name,
    });
    outer_select.from_alias = Some(qualifier.to_owned());
    outer_select.selection = outer_selection;
    let outer_resources = resources.with_memory_ledger(ledger);
    let mut output = execute_select_statement(
        outer_select,
        parameters,
        &overlay_state,
        overlay_read_modes,
        outer_resources,
        stage_timings,
    )?;
    merge_row_execution_evidence(&mut output.row_execution_evidence, &hydration_evidence);
    drop(overlay_state);
    drop(ephemeral_memory);
    Ok(output)
}

/// [`execute_candidate_select`] over a candidate source that ranks on demand.
pub(super) fn execute_ranked_select<R: RelationalQueryStoreReader>(
    select: &SelectStatement,
    parameters: &[Value],
    table: &str,
    candidates: &mut dyn CandidateSource,
    execution: VectorIndexSqlExecution<'_, '_, R>,
    score: CandidateScore,
) -> Result<VectorIndexSqlRows> {
    let resources = execution.resources;
    let task = resources.task_context;
    hawdb_executor::pipeline::runtime_checkpoint(task)?;
    let canonical_schema = execution.state.table_schema(table).ok_or_else(|| {
        HawDBError::StorageIntegrity("vector index source table is absent".into())
    })?;
    if canonical_schema.column_position(score.column).is_some() {
        return Err(HawDBError::Semantic(format!(
            "{} reserves the {} output column",
            score.context, score.column
        )));
    }
    let ledger = execution.admitted_ledger()?;
    let account = ledger.account(
        QueryMemoryClass::BlockingState,
        "VectorIndexSqlScan",
        resources.execution_memory.blocking_operator_bytes,
    );
    // This projection schema excludes canonical index/FK metadata. Prepay names,
    // field maps and column slots before cloning the narrow query-owned schema.
    let schema_bytes = canonical_schema
        .columns
        .iter()
        .try_fold(4096usize, |bytes, column| {
            bytes
                .checked_add(column.name.len())
                .and_then(|n| n.checked_add(1024))
                .ok_or_else(|| HawDBError::Execution("vector SQL schema size overflow".into()))
        })?;
    let _schema_memory = account.reserve(schema_bytes)?;
    let mut schema = RelationalTableSchema {
        materialized_view: None,
        name: table.to_owned(),
        columns: canonical_schema
            .columns
            .iter()
            .map(|column| RelationalColumnSchema {
                name: column.name.clone(),
                scalar_type: column.scalar_type,
                nullable: column.nullable,
                default: None,
            })
            .collect(),
        primary_key: Vec::new(),
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    };
    let distance_ordinal = schema.columns.len();
    schema.columns.push(RelationalColumnSchema {
        name: score.column.into(),
        scalar_type: RelationalScalarType::DoublePrecision,
        nullable: false,
        default: None,
    });
    let qualifier = select.from_alias.as_deref().unwrap_or(score.function);
    // Bind even when the candidate stream is empty; invalid names must not
    // become data-dependent successes.
    let empty_meta = BindingMeta {
        binding: BindingId::new(0),
        qualifier,
        schema: &schema,
    };
    let empty = BoundRow::single(Binding::new(&empty_meta, None));
    {
        let _memory = projection_memory::admit(select, &empty, parameters, &account)?;
        let mut empty_projection = project_bound_row(&empty, &select.projection, parameters)?;
        add_relational_order_keys(select, &empty, &mut empty_projection)?;
        let _predicate = residual_selection(select)
            .map(|predicate| {
                BoundStreamingPredicate::bind(predicate, parameters, &schema, table, qualifier)
            })
            .transpose()?;
    }
    let original_task = task.cloned().unwrap_or_default();
    let row_task = original_task
        .clone()
        .with_memory_controller(std::sync::Arc::new(CanonicalPointMemory {
            account: ledger.account(
                QueryMemoryClass::PipelineBatch,
                "VectorIndexSqlScan canonical point",
                resources.execution_memory.batch_payload_bytes,
            ),
            original_task,
        }));
    let row_runtime = execution.read_modes.row.open_runtime(
        execution.state,
        crate::field_plan::RelationalFieldPlan::all_columns(table, distance_ordinal),
        resources.limits.row_read,
        resources.limits.hydration,
        &row_task,
    )?;
    let mut source = CandidateRows {
        select,
        parameters,
        table,
        candidates,
        schema: &schema,
        qualifier,
        row_runtime: &row_runtime,
        resources,
        ledger,
        score,
    };
    let offset = usize::try_from(bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0))
        .map_err(|_| HawDBError::Semantic("SQL OFFSET is too large".into()))?;
    let limit = bind_bound(select.limit, parameters, "LIMIT")?
        .map(usize::try_from)
        .transpose()
        .map_err(|_| HawDBError::Semantic("SQL LIMIT is too large".into()))?
        .unwrap_or(usize::MAX);
    let result_budget =
        hawdb_executor::memory::enforced_result_memory_budget(resources.execution_memory, task)?;
    let result_account = ledger.account(
        QueryMemoryClass::BlockingState,
        "VectorIndexSqlScan result",
        result_budget,
    );
    let mut result_memory = result_account.reserve(0)?;
    let mut rows = Vec::new();
    let mut payload_bytes = 0usize;
    let mut skipped = 0usize;
    let mut emit = |batch: BindingBatch| {
        for mut row in batch {
            if select.order_by.is_empty() && skipped < offset {
                skipped += 1;
                continue;
            }
            if rows.len() >= limit {
                return Ok(BatchControl::Stop);
            }
            strip_relational_sort_columns(&mut row.values);
            let bytes = hawdb_executor::binding::binding_memory_bytes(&row)
                .saturating_add(std::mem::size_of::<Row>().saturating_mul(4));
            result_memory.grow(bytes)?;
            push_relational_output(row.values, &mut rows, &mut payload_bytes, resources.limits)?;
        }
        Ok(BatchControl::Continue)
    };
    if limit != 0 {
        if select.order_by.is_empty() {
            source.execute(&(), ExecutionLimit::unlimited(), &mut emit)?;
        } else {
            let catalog = Catalog::default();
            let observer = RelationalBlockingObserver::default();
            execute_relational_order(
                &(),
                &mut source,
                select,
                offset,
                limit.min(resources.limits.max_output_rows.saturating_add(1)),
                hawdb_executor::blocking::BlockingExecutionContext {
                    catalog: &catalog,
                    memory: resources.execution_memory,
                    memory_ledger: ledger,
                    task_context: task,
                    observer: &observer,
                    graph: None,
                },
                &mut emit,
            )?;
        }
    }
    hawdb_executor::pipeline::runtime_checkpoint(task)?;
    Ok(VectorIndexSqlRows {
        rows,
        row_execution: row_runtime.evidence(),
        output_payload_bytes: payload_bytes,
        _memory: result_memory,
    })
}

struct CandidateRows<'a> {
    select: &'a SelectStatement,
    parameters: &'a [Value],
    table: &'a str,
    candidates: &'a mut dyn CandidateSource,
    schema: &'a RelationalTableSchema,
    qualifier: &'a str,
    row_runtime: &'a RelationalRowRuntime<'a>,
    resources: RelationalQueryResourceContext<'a>,
    ledger: &'a QueryMemoryLedger,
    score: CandidateScore,
}

impl BindingBatchSource<()> for CandidateRows<'_> {
    fn execute(
        &mut self,
        _: &(),
        _: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let task = self.resources.task_context;
        let memory = self.resources.execution_memory;
        let account = self.ledger.account(
            QueryMemoryClass::PipelineBatch,
            "VectorIndexSqlScan source",
            memory.batch_payload_bytes,
        );
        let mut batch = AccountedBindingBatch::with_ledger(
            "VectorIndexSqlScan output",
            memory.batch_rows.get(),
            memory.batch_payload_bytes,
            self.ledger,
        );
        let row_meta = BindingMeta {
            binding: BindingId::new(0),
            qualifier: self.qualifier,
            schema: self.schema,
        };
        let mut accepted = 0usize;
        for ordinal in 0.. {
            if self
                .score
                .max_accepted
                .is_some_and(|maximum| accepted >= maximum)
            {
                break;
            }
            hawdb_executor::pipeline::runtime_checkpoint(task)?;
            let Some((identity, distance)) = self.candidates.candidate(ordinal)? else {
                break;
            };
            let key = decode_candidate_primary_key(identity, &account)?;
            if !(self.score.valid)(distance) {
                return Err(HawDBError::StorageIntegrity(self.score.invalid.into()));
            }
            let (row, _point_allocation) =
                self.row_runtime.read_point_admitted(self.table, &key)?;
            let row = row.ok_or_else(|| HawDBError::StorageIntegrity(self.score.absent.into()))?;
            // The decoded row remains admitted while adding the virtual column.
            // Projection and sort copies are admitted per expression below.
            let _row_memory =
                account.reserve(row.resident_bytes().saturating_mul(2).saturating_add(8192))?;
            let row = row.with_vector_distance(self.schema.columns.len() - 1, distance);
            let binding = BoundRow::single(Binding::new(
                &row_meta,
                Some(RelationalRowSource::Owned(row)),
            ));
            let _projection_memory =
                projection_memory::admit(self.select, &binding, self.parameters, &account)?;
            if let Some(predicate) = residual_selection(self.select)
                && predicate_truth(predicate, &binding, self.parameters)? != Some(true)
            {
                continue;
            }
            accepted += 1;
            let mut projected =
                project_bound_row(&binding, &self.select.projection, self.parameters)?;
            add_relational_order_keys(self.select, &binding, &mut projected)?;
            let mut control = batch.push(ExecutorBinding::values(projected), emit)?;
            if control == BatchControl::Continue && batch.is_full() {
                control = batch.emit(emit)?;
            }
            if control == BatchControl::Stop {
                return Ok(control);
            }
        }
        batch.emit(emit)
    }
}

/// Compose storage allocation ownership with the query's shared ledger. The
/// original controller still owns process admission, cancellation and closure.
#[derive(Debug)]
struct CanonicalPointMemory {
    account: hawdb_executor::QueryMemoryAccount,
    original_task: hawdb_core::RuntimeTaskContext,
}

#[derive(Debug)]
struct CanonicalPointPermit {
    lease: QueryMemoryLease,
    _runtime: Option<Box<dyn hawdb_core::RuntimeMemoryPermit>>,
}

impl hawdb_core::RuntimeMemoryPermit for CanonicalPointPermit {
    fn bytes(&self) -> u64 {
        self.lease.bytes() as u64
    }
}

impl hawdb_core::RuntimeMemoryController for CanonicalPointMemory {
    fn reserve(
        &self,
        bytes: u64,
        ceiling: u64,
    ) -> std::result::Result<Box<dyn hawdb_core::RuntimeMemoryPermit>, hawdb_core::RuntimeMemoryError>
    {
        let available = (self.account.available_bytes() as u64).min(ceiling);
        let denied = || hawdb_core::RuntimeMemoryError::ReservationExceeded {
            requested_bytes: bytes,
            available_bytes: available,
        };
        if bytes > available {
            return Err(denied());
        }
        let lease = self
            .account
            .reserve(usize::try_from(bytes).map_err(|_| denied())?)
            .map_err(|_| denied())?;
        let runtime = self.original_task.reserve_working_memory(bytes)?;
        Ok(Box::new(CanonicalPointPermit {
            lease,
            _runtime: runtime,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_core::{RuntimeMemoryController, RuntimeTaskContext};

    #[test]
    fn vector_index_canonical_point_retains_memory_and_refuses_before_wide_copy() {
        let mut state = RelationalState::default();
        for (sql, parameters) in [
            (
                "CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT)",
                vec![],
            ),
            (
                "INSERT INTO docs (id, body) VALUES ($1, $2)",
                vec![Value::Int(1), Value::String("x".repeat(256 * 1024))],
            ),
        ] {
            let transaction =
                crate::compile_relational_statement_sql(sql, &parameters, &state).unwrap();
            state = state
                .stage_transaction(transaction, Default::default(), Default::default())
                .unwrap();
        }
        for capacity in [128 * 1024, 1024 * 1024] {
            let ledger = QueryMemoryLedger::new(NonZeroUsize::new(capacity).unwrap());
            let controller = std::sync::Arc::new(CanonicalPointMemory {
                account: ledger.account(
                    QueryMemoryClass::PipelineBatch,
                    "point test",
                    NonZeroUsize::new(capacity).unwrap(),
                ),
                original_task: RuntimeTaskContext::default(),
            });
            let task = RuntimeTaskContext::default().with_memory_controller(controller.clone());
            let runtime = RelationalRowRuntime::new(
                &state,
                None,
                None,
                crate::field_plan::RelationalFieldPlan::all_columns("docs", 2),
                Default::default(),
                Default::default(),
                &task,
            );
            let result = runtime.read_point_admitted(
                "docs",
                &hawdb_storage::relational::RelationalKey(vec![
                    hawdb_storage::relational::RelationalValue::BigInt(1),
                ]),
            );
            if capacity == 128 * 1024 {
                assert!(
                    matches!(result, Err(HawDBError::ResourceBudgetExceeded(_))),
                    "{result:?}"
                );
                assert!(ledger.snapshot().peak_bytes < 256 * 1024);
            } else {
                let (row, memory) = result.unwrap();
                assert!(row.unwrap().resident_bytes() >= 256 * 1024);
                assert!(ledger.snapshot().used_bytes >= 256 * 1024);
                assert!(controller
                    .reserve(capacity as u64, capacity as u64)
                    .is_err());
                drop(memory);
            }
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }

    struct VecCandidates(Vec<(Vec<u8>, f64)>);

    impl CandidateSource for VecCandidates {
        fn candidate(&mut self, position: usize) -> Result<Option<(CandidateIdentity<'_>, f64)>> {
            Ok(self
                .0
                .get(position)
                .map(|(encoded, distance)| (CandidateIdentity::Encoded(encoded), *distance)))
        }
    }

    #[test]
    fn composed_ranked_select_resolves_source_table_qualified_hydration_predicate() {
        let mut state = RelationalState::default();
        for sql in [
            "CREATE TABLE docs (id BIGINT PRIMARY KEY, tag TEXT)",
            "INSERT INTO docs (id, tag) VALUES (1, 'keep'), (2, 'drop')",
        ] {
            let transaction = crate::compile_relational_statement_sql(sql, &[], &state).unwrap();
            state = state
                .stage_transaction(transaction, Default::default(), Default::default())
                .unwrap();
        }
        let select =
            match hawdb_sql::prepare_postgres_sql("SELECT id FROM docs WHERE docs.tag = 'keep'")
                .expect("parse SELECT")
                .statement
            {
                hawdb_sql::SqlStatement::Select(select) => select,
                other => panic!("expected SELECT, got {other:?}"),
            };
        let encoded_1 = hawdb_storage::relational::encode_relational_primary_key(
            &hawdb_storage::relational::RelationalKey(vec![
                hawdb_storage::relational::RelationalValue::BigInt(1),
            ]),
        )
        .unwrap();
        let encoded_2 = hawdb_storage::relational::encode_relational_primary_key(
            &hawdb_storage::relational::RelationalKey(vec![
                hawdb_storage::relational::RelationalValue::BigInt(2),
            ]),
        )
        .unwrap();
        let execution_memory = hawdb_executor::ExecutionMemoryConfig::default();
        let limits = RelationalQueryLimits {
            max_output_rows: 100,
            max_output_payload_bytes: 1024 * 1024,
            max_intermediate_rows: 100,
            max_candidate_work: 100,
            hydration: Default::default(),
            index_read: Default::default(),
            row_read: Default::default(),
        };
        let read_modes = RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        );
        let resources = RelationalQueryResourceContext::new(
            crate::query::RelationalJoinEnumerationConfig::default(),
            limits,
            &execution_memory,
            None,
        );
        let ledger = QueryMemoryLedger::new(execution_memory.query_memory_bytes);
        let mut candidates = VecCandidates(vec![(encoded_1.clone(), 0.1), (encoded_2, 0.2)]);
        let output = execute_composed_ranked_select(
            &select,
            &[],
            "docs",
            &mut candidates,
            VectorIndexSqlExecution {
                state: &state,
                read_modes,
                resources,
                memory_ledger: &ledger,
            },
            VECTOR_DISTANCE,
            RelationalSqlStageTimings::default(),
        )
        .expect("table-qualified hydration predicate should resolve against source table name");
        assert_eq!(output.rows.len(), 1);
        assert_eq!(output.rows[0].get("id"), Some(&Value::Int(1)));
        assert!(state
            .table_schema("__hawdb_vector_index_search_0")
            .is_none());

        // Early error during hydration must leave the caller snapshot untouched.
        let mut invalid_candidates = VecCandidates(vec![(encoded_1, 9.0)]);
        let err = execute_composed_ranked_select(
            &select,
            &[],
            "docs",
            &mut invalid_candidates,
            VectorIndexSqlExecution {
                state: &state,
                read_modes,
                resources,
                memory_ledger: &ledger,
            },
            VECTOR_DISTANCE,
            RelationalSqlStageTimings::default(),
        )
        .expect_err("invalid distance should fail closed");
        assert!(matches!(err, HawDBError::StorageIntegrity(_)));
        assert!(state
            .table_schema("__hawdb_vector_index_search_0")
            .is_none());
    }

    #[test]
    fn ranked_candidate_rows_never_exceed_batch_rows_and_preserve_order() {
        const BATCH: usize = 8;
        // Empty, exactly one and two batches, one row over, and many partial batches.
        for count in [0, BATCH, 2 * BATCH, 2 * BATCH + 1, 101] {
            let mut state = RelationalState::default();
            let mut statements = vec!["CREATE TABLE docs (id BIGINT PRIMARY KEY)".to_owned()];
            statements.extend((0..count).map(|id| format!("INSERT INTO docs (id) VALUES ({id})")));
            for sql in &statements {
                let transaction =
                    crate::compile_relational_statement_sql(sql, &[], &state).unwrap();
                state = state
                    .stage_transaction(transaction, Default::default(), Default::default())
                    .unwrap();
            }
            let candidates: Vec<_> = (0..count)
                .map(|id| {
                    let key = hawdb_storage::relational::RelationalKey(vec![
                        hawdb_storage::relational::RelationalValue::BigInt(id as i64),
                    ]);
                    let encoded =
                        hawdb_storage::relational::encode_relational_primary_key(&key).unwrap();
                    (encoded, id as f64 / 1000.0)
                })
                .collect();
            let select = match hawdb_sql::prepare_postgres_sql("SELECT id FROM docs")
                .unwrap()
                .statement
            {
                hawdb_sql::SqlStatement::Select(select) => select,
                other => panic!("expected SELECT, got {other:?}"),
            };
            let run = |batch_rows: usize, stop_after: Option<usize>| {
                let memory = hawdb_executor::ExecutionMemoryConfig {
                    batch_rows: NonZeroUsize::new(batch_rows).unwrap(),
                    ..Default::default()
                };
                let limits = RelationalQueryLimits {
                    max_output_rows: 1024,
                    max_output_payload_bytes: 1024 * 1024,
                    max_intermediate_rows: 1024,
                    max_candidate_work: 1024,
                    hydration: Default::default(),
                    index_read: Default::default(),
                    row_read: Default::default(),
                };
                let resources = RelationalQueryResourceContext::new(
                    crate::query::RelationalJoinEnumerationConfig::default(),
                    limits,
                    &memory,
                    None,
                );
                let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
                let mut schema = state.table_schema("docs").unwrap().clone();
                schema
                    .columns
                    .push(hawdb_storage::relational::RelationalColumnSchema {
                        name: VECTOR_DISTANCE.column.into(),
                        scalar_type:
                            hawdb_storage::relational::RelationalScalarType::DoublePrecision,
                        nullable: false,
                        default: None,
                    });
                let row_task = resources.task_context.cloned().unwrap_or_default();
                let row_runtime = RelationalRowRuntime::new(
                    &state,
                    None,
                    None,
                    crate::field_plan::RelationalFieldPlan::all_columns("docs", 1),
                    Default::default(),
                    Default::default(),
                    &row_task,
                );
                let mut source = VecCandidates(candidates.clone());
                let mut source = CandidateRows {
                    select: &select,
                    parameters: &[],
                    table: "docs",
                    candidates: &mut source,
                    schema: &schema,
                    qualifier: "docs",
                    row_runtime: &row_runtime,
                    resources,
                    ledger: &ledger,
                    score: VECTOR_DISTANCE,
                };
                let mut sizes = Vec::new();
                let mut seen = Vec::new();
                source
                    .execute(&(), ExecutionLimit::unlimited(), &mut |batch| {
                        sizes.push(batch.len());
                        seen.extend(batch.into_iter().map(|binding| binding.values));
                        Ok(if stop_after == Some(sizes.len()) {
                            BatchControl::Stop
                        } else {
                            BatchControl::Continue
                        })
                    })
                    .unwrap();
                assert_eq!(ledger.snapshot().used_bytes, 0);
                (sizes, seen)
            };
            let (_, all) = run(4096, None);
            assert_eq!(all.len(), count);
            for stop_after in [None, Some(1)] {
                let (sizes, seen) = run(BATCH, stop_after);
                let mut expected: Vec<usize> = all.chunks(BATCH).map(<[_]>::len).collect();
                if let Some(batches) = stop_after {
                    expected.truncate(batches);
                }
                assert_eq!(sizes, expected, "count={count} stop_after={stop_after:?}");
                assert_eq!(seen, all[..expected.iter().sum::<usize>()]);
            }
        }
    }
}
