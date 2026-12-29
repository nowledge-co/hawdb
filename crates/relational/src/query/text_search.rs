// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! `FROM text_search(index, query, top_k => k)`: the `Bm25IndexScan` access
//! path over an engine-owned search index.
//!
//! Planning binds the call to its index and decides how many accepted rows
//! the scan must produce: `top_k`, or `OFFSET + LIMIT` when the output is in
//! rank order (no `ORDER BY`, or `ORDER BY score DESC`). The scan ranks that
//! many documents exactly with the shared Block-Max WAND kernel
//! (`hawdb_executor::bm25`) over the index's block-max skip entries, so it
//! decodes only the blocks that can still reach the top-k. Candidates are
//! hydrated from the source table in rank order and checked against WHERE;
//! when some fail, the scan ranks a prefix four times as long (bounded iterative
//! over-fetch) and continues with the next candidates, so a filter never
//! requires ranking the whole match set first. Projection, ORDER BY, LIMIT
//! and OFFSET then apply to the accepted rows.

mod scan;

use super::projection::add_relational_order_keys;
use super::vector_index::{
    candidate_table_schema, execute_composed_ranked_select, execute_ranked_select,
    is_composed_candidate_select, merge_row_execution_evidence, partition_candidate_selection,
    partition_candidate_selection_refs, unique_ephemeral_candidate_table_name,
    validate_candidate_select, CandidateIdentity, CandidateScore, CandidateSource,
    VectorIndexSqlExecution,
};
use super::*;
use hawdb_executor::bm25::Bm25Hit;
use hawdb_sql::{ExprKind, SqlComparisonOp, SqlOrderDirection, SqlTextSearch};
use hawdb_storage::relational::{
    encode_search_index_filter_key_into, search_index_filter_key_encoded_len,
    RelationalColumnSchema, RelationalValueRef, SearchIndexAnalyzer, SearchIndexSpec,
    SEARCH_INDEX_COLUMN_COUNT,
};
pub use scan::SearchIndexScanEvidence;
use scan::{rank_top_k, FilterPostings, ScanContext, TermPostings};
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};

pub const TEXT_SEARCH_SCORE_COLUMN: &str = "score";
/// Upper bound on `top_k`; larger result sets should page with OFFSET.
pub const TEXT_SEARCH_MAX_TOP_K: usize = 10_000;

fn semantic(message: impl Into<String>) -> HawDBError {
    HawDBError::Semantic(message.into())
}

fn bind<'a>(value: &'a SqlValue, parameters: &'a [Value], name: &str) -> Result<&'a Value> {
    match value {
        SqlValue::Literal(value) => Ok(value),
        SqlValue::Parameter(position) => position
            .checked_sub(1)
            .and_then(|position| parameters.get(position))
            .ok_or_else(|| semantic(format!("missing text_search {name} parameter"))),
        SqlValue::Expression(_) => Err(semantic(format!(
            "text_search {name} must be a literal or parameter"
        ))),
    }
}

struct BoundTextSearch<'a> {
    index: &'a str,
    query: &'a str,
    top_k: usize,
}

fn bind_call<'a>(call: &'a SqlTextSearch, parameters: &'a [Value]) -> Result<BoundTextSearch<'a>> {
    let Value::String(index) = bind(&call.index, parameters, "index")? else {
        return Err(semantic("text_search index must be a string"));
    };
    let Value::String(query) = bind(&call.query, parameters, "query")? else {
        return Err(semantic("text_search query must be a string"));
    };
    let top_k = match bind(&call.top_k, parameters, "top_k")? {
        Value::Int(value) => usize::try_from(*value)
            .ok()
            .filter(|value| (1..=TEXT_SEARCH_MAX_TOP_K).contains(value)),
        _ => None,
    }
    .ok_or_else(|| {
        semantic(format!(
            "text_search top_k must be an integer between 1 and {TEXT_SEARCH_MAX_TOP_K}"
        ))
    })?;
    Ok(BoundTextSearch {
        index,
        query,
        top_k,
    })
}

/// Unmaterialized filter operand referenced during planning; values are
/// bound and encoded only after the query memory ledger is established.
#[derive(Clone, Copy)]
enum PushedFilterValue<'a> {
    Null,
    Sql(&'a SqlValue),
}

enum BorrowedSqlValue<'a> {
    Borrowed(&'a Value),
    Owned(Value),
}

impl BorrowedSqlValue<'_> {
    fn as_value(&self) -> &Value {
        match self {
            Self::Borrowed(value) => value,
            Self::Owned(value) => value,
        }
    }
}

fn peek_sql_value<'a>(
    value: &'a SqlValue,
    parameters: &'a [Value],
) -> Result<BorrowedSqlValue<'a>> {
    match value {
        SqlValue::Literal(literal) => Ok(BorrowedSqlValue::Borrowed(literal)),
        SqlValue::Parameter(position) => position
            .checked_sub(1)
            .and_then(|index| parameters.get(index))
            .map(BorrowedSqlValue::Borrowed)
            .ok_or_else(|| semantic(format!("missing SQL parameter ${position}"))),
        SqlValue::Expression(_) => {
            crate::query_value::bind_sql_value(value, parameters).map(BorrowedSqlValue::Owned)
        }
    }
}

/// One WHERE conjunct pushed into an `INCLUDE` filter column of the search
/// index (`col = v`, `col IS NULL`, or `col IN (v1, v2, ...)`).
///
/// Retains only AST references until execution so planning allocates zero
/// filter key bytes before the query memory ledger exists.
struct PushedFilterSpec<'a> {
    filter_index: usize,
    column: &'a RelationalColumnSchema,
    values: Vec<PushedFilterValue<'a>>,
}

/// Partition of a `text_search` statement's WHERE clause into index-pushed
/// filter clauses and residual post-filter predicates.
struct PushedFilterPlan<'a> {
    pushed_specs: Vec<PushedFilterSpec<'a>>,
    pushed_columns: Vec<&'a str>,
    unsatisfiable: bool,
    residual_predicates: Vec<&'a SqlExpression>,
}

impl PushedFilterPlan<'_> {
    fn has_residual_where(&self) -> bool {
        !self.residual_predicates.is_empty()
    }
}

fn flatten_conjuncts<'a>(expression: &'a SqlExpression, out: &mut Vec<&'a SqlExpression>) {
    if let ExprKind::And(left, right) = &expression.kind {
        flatten_conjuncts(left, out);
        flatten_conjuncts(right, out);
    } else {
        out.push(expression);
    }
}

fn match_filter_column<'a>(
    expression: &SqlExpression,
    spec: &'a SearchIndexSpec,
    source: &'a RelationalTableSchema,
    qualifier: &str,
) -> Option<(usize, &'a RelationalColumnSchema)> {
    let ExprKind::Column(column) = &expression.kind else {
        return None;
    };
    if let Some(col_qualifier) = column.qualifier.as_deref()
        && col_qualifier != qualifier
        && col_qualifier != source.name
    {
        return None;
    }
    let filter_index = spec
        .filter_columns
        .iter()
        .position(|name| name == &column.name)?;
    let schema_column = source
        .columns
        .iter()
        .find(|candidate| candidate.name == column.name)?;
    Some((filter_index, schema_column))
}

/// Converts a borrowed SQL [`Value`] into a borrowed [`RelationalValueRef`]
/// ONLY when it maps **exactly** to the indexed column's stored `scalar_type`
/// (same ordered-key tag and value domain, without cloning `String`/`Binary`).
///
/// Cross-type comparisons such as `BIGINT = DOUBLE PRECISION` or fractional
/// `DECIMAL` against `BIGINT` return `None` so the predicate stays residual
/// and runs through normal row-level SQL comparison semantics.
fn exact_filter_value_ref<'a>(
    value: &'a Value,
    scalar_type: RelationalScalarType,
) -> Option<RelationalValueRef<'a>> {
    match (scalar_type, value) {
        (_, Value::Null) => Some(RelationalValueRef::Null),
        (RelationalScalarType::Boolean, Value::Bool(value)) => {
            Some(RelationalValueRef::Boolean(*value))
        }
        (RelationalScalarType::BigInt, Value::Int(value)) => {
            Some(RelationalValueRef::BigInt(*value))
        }
        (RelationalScalarType::BigInt, Value::Decimal(value)) => {
            value.to_i64().ok().map(RelationalValueRef::BigInt)
        }
        (RelationalScalarType::Decimal(_), Value::Decimal(value)) => {
            Some(RelationalValueRef::Decimal(*value))
        }
        (RelationalScalarType::Decimal(_), Value::Int(value)) => {
            Some(RelationalValueRef::Decimal((*value).into()))
        }
        (RelationalScalarType::Text, Value::String(value)) => {
            Some(RelationalValueRef::Text(value.as_str()))
        }
        (RelationalScalarType::Bytea, Value::Binary(value)) => {
            Some(RelationalValueRef::Bytea(value.as_slice()))
        }
        (RelationalScalarType::Uuid, Value::Uuid(value)) => Some(RelationalValueRef::Uuid(*value)),
        (RelationalScalarType::Uuid, Value::String(text)) => hawdb_core::Uuid::parse_str(text)
            .ok()
            .map(RelationalValueRef::Uuid),
        (RelationalScalarType::Timestamp(_), Value::LocalDateTime(value)) => {
            hawdb_core::sql_timestamp::from_naive(*value)
                .ok()
                .map(|micros| RelationalValueRef::Timestamp(micros.into()))
        }
        (RelationalScalarType::Timestamp(_), Value::String(text)) => {
            hawdb_core::sql_timestamp::parse_timestamp(text)
                .ok()
                .map(|micros| RelationalValueRef::Timestamp(micros.into()))
        }
        (RelationalScalarType::TimestampTz(_), Value::DateTime(value)) => {
            hawdb_core::sql_timestamp::from_datetime(*value)
                .ok()
                .map(|micros| RelationalValueRef::TimestampTz(micros.into()))
        }
        (RelationalScalarType::TimestampTz(_), Value::String(text)) => {
            hawdb_core::sql_timestamp::parse_timestamptz(text)
                .ok()
                .map(|micros| RelationalValueRef::TimestampTz(micros.into()))
        }
        _ => None,
    }
}

enum ConjunctPushdown<'a> {
    Pushed(PushedFilterSpec<'a>),
    Unsatisfiable,
    Residual,
}

fn try_push_conjunct<'a>(
    conjunct: &'a SqlExpression,
    parameters: &'a [Value],
    spec: &'a SearchIndexSpec,
    source: &'a RelationalTableSchema,
    qualifier: &str,
) -> ConjunctPushdown<'a> {
    match &conjunct.kind {
        ExprKind::Compare {
            left,
            op: SqlComparisonOp::Eq,
            right,
        } => {
            let (matched, value_expr) =
                if let Some(col) = match_filter_column(left, spec, source, qualifier) {
                    (col, right.as_ref())
                } else if let Some(col) = match_filter_column(right, spec, source, qualifier) {
                    (col, left.as_ref())
                } else {
                    return ConjunctPushdown::Residual;
                };
            let ExprKind::Value(sql_value) = &value_expr.kind else {
                return ConjunctPushdown::Residual;
            };
            let Ok(bound) = peek_sql_value(sql_value, parameters) else {
                return ConjunctPushdown::Residual;
            };
            if matches!(bound.as_value(), Value::Null) {
                return ConjunctPushdown::Unsatisfiable;
            }
            if exact_filter_value_ref(bound.as_value(), matched.1.scalar_type).is_none() {
                return ConjunctPushdown::Residual;
            }
            ConjunctPushdown::Pushed(PushedFilterSpec {
                filter_index: matched.0,
                column: matched.1,
                values: vec![PushedFilterValue::Sql(sql_value)],
            })
        }
        ExprKind::IsNull {
            expression,
            negated: false,
        } => {
            let Some((filter_index, column)) =
                match_filter_column(expression, spec, source, qualifier)
            else {
                return ConjunctPushdown::Residual;
            };
            ConjunctPushdown::Pushed(PushedFilterSpec {
                filter_index,
                column,
                values: vec![PushedFilterValue::Null],
            })
        }
        ExprKind::InList {
            left,
            values,
            negated: false,
        } => {
            let Some((filter_index, column)) = match_filter_column(left, spec, source, qualifier)
            else {
                return ConjunctPushdown::Residual;
            };
            let mut operands = Vec::with_capacity(values.len());
            for item in values {
                let ExprKind::Value(sql_value) = &item.kind else {
                    return ConjunctPushdown::Residual;
                };
                let Ok(bound) = peek_sql_value(sql_value, parameters) else {
                    return ConjunctPushdown::Residual;
                };
                if matches!(bound.as_value(), Value::Null) {
                    // SQL `x IN (..., NULL)` never matches via the NULL element.
                    continue;
                }
                if exact_filter_value_ref(bound.as_value(), column.scalar_type).is_none() {
                    return ConjunctPushdown::Residual;
                }
                operands.push(PushedFilterValue::Sql(sql_value));
            }
            if operands.is_empty() {
                return ConjunctPushdown::Unsatisfiable;
            }
            ConjunctPushdown::Pushed(PushedFilterSpec {
                filter_index,
                column,
                values: operands,
            })
        }
        _ => ConjunctPushdown::Residual,
    }
}

fn extract_pushed_filters<'a>(
    select: &'a SelectStatement,
    parameters: &'a [Value],
    spec: &'a SearchIndexSpec,
    source: &'a RelationalTableSchema,
    state: &RelationalState,
) -> PushedFilterPlan<'a> {
    if select.selection.is_none() {
        return PushedFilterPlan {
            pushed_specs: Vec::new(),
            pushed_columns: Vec::new(),
            unsatisfiable: false,
            residual_predicates: Vec::new(),
        };
    }
    let qualifier = select.from_alias.as_deref().unwrap_or("text_search");
    let source_schema_with_score = candidate_table_schema(
        source,
        &source.name,
        TEXT_SEARCH_SCORE_COLUMN,
        "text_search",
    )
    .ok();
    let (conjuncts, _) = if let Some(schema) = source_schema_with_score.as_ref() {
        partition_candidate_selection_refs(select, schema, qualifier, state)
    } else {
        let mut all = Vec::new();
        if let Some(selection) = select.selection.as_ref() {
            flatten_conjuncts(selection, &mut all);
        }
        (all, Vec::new())
    };
    if spec.filter_columns.is_empty() {
        return PushedFilterPlan {
            pushed_specs: Vec::new(),
            pushed_columns: Vec::new(),
            unsatisfiable: false,
            residual_predicates: conjuncts,
        };
    }
    let mut pushed_specs = Vec::new();
    let mut pushed_columns = Vec::new();
    let mut unsatisfiable = false;
    let mut residual_predicates = Vec::new();
    for conjunct in conjuncts {
        match try_push_conjunct(conjunct, parameters, spec, source, qualifier) {
            ConjunctPushdown::Pushed(clause) => {
                let col_name = clause.column.name.as_str();
                if !pushed_columns.contains(&col_name) {
                    pushed_columns.push(col_name);
                }
                pushed_specs.push(clause);
            }
            ConjunctPushdown::Unsatisfiable => {
                unsatisfiable = true;
            }
            ConjunctPushdown::Residual => {
                residual_predicates.push(conjunct);
            }
        }
    }
    PushedFilterPlan {
        pushed_specs,
        pushed_columns,
        unsatisfiable,
        residual_predicates,
    }
}

fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut hasher = DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

/// The physical `Bm25IndexScan` of one `text_search` call.
struct Bm25IndexScanPlan<'a> {
    index: &'a str,
    table: &'a str,
    column: &'a str,
    analyzer: SearchIndexAnalyzer,
    query: &'a str,
    top_k: usize,
    /// Accepted rows the scan must produce.
    needed: usize,
    /// `needed` came from LIMIT/OFFSET rather than `top_k`.
    limit_pushdown: bool,
    source: &'a RelationalTableSchema,
    filters: PushedFilterPlan<'a>,
}

/// Whether the statement's output order is the scan's rank order (score
/// descending, ties by encoded primary key), so LIMIT can bound the scan.
fn output_is_rank_order(select: &SelectStatement) -> bool {
    if is_composed_candidate_select(select) {
        return false;
    }
    let aliases_score = select.projection.iter().any(|item| {
        matches!(item, SelectProjection::Expression { alias: Some(alias), expression }
            if alias == TEXT_SEARCH_SCORE_COLUMN
                && !matches!(&expression.kind, ExprKind::Column(column)
                    if column.name == TEXT_SEARCH_SCORE_COLUMN))
    });
    match select.order_by.as_slice() {
        [] => true,
        [item] => {
            !aliases_score
                && item.direction == SqlOrderDirection::Desc
                && matches!(&item.expression.kind, ExprKind::Column(column)
                if column.name == TEXT_SEARCH_SCORE_COLUMN
                    && column.qualifier.as_deref().is_none_or(|qualifier| {
                        qualifier == select.from_alias.as_deref().unwrap_or("text_search")
                    }))
        }
        _ => false,
    }
}

fn plan<'a>(
    select: &'a SelectStatement,
    parameters: &'a [Value],
    state: &'a RelationalState,
) -> Result<Bm25IndexScanPlan<'a>> {
    let call = select.text_search().expect("text_search source");
    if select.vector_index().is_some() {
        return Err(semantic(
            "text_search cannot be combined with vector_index_search",
        ));
    }
    validate_candidate_select(select, "text_search")?;
    let bound = bind_call(call, parameters)?;
    let index_schema = state
        .table_schema(bound.index)
        .ok_or_else(|| semantic(format!("unknown search index {}", bound.index)))?;
    let (Some(spec), Some(definition)) = (
        index_schema.search_index(),
        index_schema.materialized_view.as_deref(),
    ) else {
        return Err(semantic(format!("{} is not a search index", bound.index)));
    };
    if spec.backfill_pending {
        return Err(HawDBError::Execution(format!(
            "search index {} backfill is still in progress",
            bound.index
        )));
    }
    let source = state.table_schema(&definition.source).ok_or_else(|| {
        HawDBError::StorageIntegrity("search index source table is absent".into())
    })?;
    let mut needed = bound.top_k;
    if output_is_rank_order(select)
        && let Some(limit) = bind_bound(select.limit, parameters, "LIMIT")?
    {
        let offset = bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0);
        let window = usize::try_from(limit.saturating_add(offset)).unwrap_or(usize::MAX);
        needed = needed.min(window);
    }
    let filters = extract_pushed_filters(select, parameters, spec, source, state);
    Ok(Bm25IndexScanPlan {
        index: bound.index,
        table: &definition.source,
        column: &spec.column,
        analyzer: spec.analyzer,
        query: bound.query,
        top_k: bound.top_k,
        limit_pushdown: needed < bound.top_k,
        needed,
        source,
        filters,
    })
}

/// Ranked candidates produced in rounds: each round is an exact top-k with a
/// k four times the previous one, issued only when hydrated candidates failed
/// WHERE. Rank order is total, so each round's prefix equals the previous
/// round; it is checked anyway.
/// Growth of the ranked prefix between over-fetch rounds.
const GROWTH: usize = 4;

struct RankedRounds<'a> {
    context: &'a ScanContext<'a>,
    /// Upper bound on matching candidates across queried terms and pushed filters.
    matches_bound: usize,
    /// The statement has a residual WHERE not covered by in-index filter pushdown.
    filtered: bool,
    terms: &'a [TermPostings],
    filter_clauses: &'a [Vec<FilterPostings>],
    average_length: f64,
    needed: usize,
    k: usize,
    hits: Vec<Bm25Hit>,
    hits_bytes: usize,
    exhausted: bool,
}

impl RankedRounds<'_> {
    fn next_round(&mut self) -> Result<()> {
        // Each round re-reads what it ranks, so the prefix grows fourfold;
        // once it would cover every posting of the queried terms (an upper
        // bound on the matches), the round ranks the whole match set.
        // A residual WHERE is expected to reject candidates: its first
        // round already over-fetches by the growth factor.
        let mut k = if self.k == 0 {
            if self.filtered {
                self.needed.saturating_mul(GROWTH)
            } else {
                self.needed
            }
        } else {
            self.k.saturating_mul(GROWTH)
        };
        if k >= self.matches_bound {
            k = self.matches_bound.max(self.k.saturating_add(1));
        }
        let k = k.min(self.context.max_work.max(1));
        if k <= self.k {
            return Err(HawDBError::read_budget_exceeded(
                hawdb_core::ReadBudgetResource::Rows,
                self.context.max_work,
                "text_search candidates exceed SQL candidate work admission",
            ));
        }
        let before = self.context.memory.borrow().bytes();
        let hits = rank_top_k(
            self.context,
            self.terms,
            self.filter_clauses,
            self.average_length,
            k,
        )?;
        let retained = self.context.memory.borrow().bytes().saturating_sub(before);
        let consistent = hits.len() >= self.hits.len()
            && self.hits.iter().zip(&hits).all(|(old, new)| {
                old.ordinal == new.ordinal
                    && old.key == new.key
                    && old.score.to_bits() == new.score.to_bits()
            });
        if !consistent {
            return Err(HawDBError::StorageIntegrity(
                "text_search ranking rounds disagree on their common prefix".into(),
            ));
        }
        self.context
            .memory
            .borrow_mut()
            .shrink(std::mem::replace(&mut self.hits_bytes, retained));
        self.exhausted = hits.len() < k || k >= self.matches_bound;
        self.hits = hits;
        self.k = k;
        Ok(())
    }
}

impl CandidateSource for RankedRounds<'_> {
    fn candidate(&mut self, position: usize) -> Result<Option<(CandidateIdentity<'_>, f64)>> {
        while position >= self.hits.len() {
            if self.exhausted || self.terms.is_empty() {
                return Ok(None);
            }
            self.next_round()?;
        }
        self.context.charge(1)?;
        self.context.evidence.borrow_mut().candidates_hydrated += 1;
        let hit = &self.hits[position];
        Ok(Some((CandidateIdentity::Encoded(&hit.key), hit.score)))
    }
}

fn output_schema(select: &SelectStatement, source: &RelationalTableSchema) -> Result<QuerySchema> {
    let mut columns = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        match item {
            SelectProjection::Wildcard => {
                columns.extend(source.columns.iter().map(|column| column.name.clone()));
                columns.push(TEXT_SEARCH_SCORE_COLUMN.to_owned());
            }
            SelectProjection::Expression { expression, alias } => {
                columns.push(
                    alias
                        .clone()
                        .unwrap_or_else(|| crate::query_value::expression_name(expression)),
                );
            }
        }
    }
    QuerySchema::try_new(columns)
}

fn access_path(plan: &Bm25IndexScanPlan<'_>) -> RelationalAccessPathDescriptor {
    RelationalAccessPathDescriptor {
        kind: RelationalAccessPathKind::SearchIndex,
        name: plan.index.to_owned(),
        index_columns: vec![plan.column.to_owned()],
        access_columns: BTreeSet::new(),
        equality_prefix_len: 0,
        order_prefix_len: 0,
        exclusive_range: false,
        range: None,
        reverse_order: false,
        unique_point: false,
        covering: false,
        requires_row_fetch: true,
        estimated_rows: plan.needed,
    }
}

pub(super) fn execute_text_search_select<R: RelationalQueryStoreReader>(
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
    read_modes: RelationalQueryReadModes<'_, R>,
    resources: RelationalQueryResourceContext<'_>,
    stage_timings: RelationalSqlStageTimings,
) -> Result<RelationalQueryOutput> {
    let plan = plan(select, parameters, state)?;
    let schema = output_schema(select, plan.source)?;
    let ledger = QueryMemoryLedger::new(hawdb_executor::memory::enforced_query_memory_budget(
        resources.execution_memory,
        resources.task_context,
    )?);
    let default_task = hawdb_core::RuntimeTaskContext::default();
    let task = resources.task_context.unwrap_or(&default_task);
    let index_runtime = read_modes.row.open_runtime(
        state,
        crate::field_plan::RelationalFieldPlan::all_columns(plan.index, SEARCH_INDEX_COLUMN_COUNT),
        resources.limits.row_read,
        resources.limits.hydration,
        task,
    )?;
    let account = ledger.account(
        QueryMemoryClass::BlockingState,
        "Bm25IndexScan",
        resources.execution_memory.blocking_operator_bytes,
    );
    let context = ScanContext {
        runtime: &index_runtime,
        index: plan.index,
        task: resources.task_context,
        max_work: resources.limits.max_candidate_work,
        work: Default::default(),
        memory: std::cell::RefCell::new(account.reserve(0)?),
        evidence: std::cell::RefCell::new(SearchIndexScanEvidence {
            index: plan.index.to_owned(),
            table: plan.table.to_owned(),
            needed: plan.needed,
            limit_pushdown: plan.limit_pushdown,
            pushed_filters: plan.filters.pushed_specs.len()
                + usize::from(plan.filters.unsatisfiable),
            ..SearchIndexScanEvidence::default()
        }),
    };
    if context.is_backfilling()? {
        return Err(HawDBError::Execution(format!(
            "search index {} backfill is still in progress",
            plan.index
        )));
    }
    // Query terms are admitted before each allocation, like every other
    // piece of scan state below.
    let query_terms = plan
        .analyzer
        .admitted_query_terms(plan.query, |bytes| context.admit(bytes))?;
    let mut terms = Vec::new();
    let mut filter_clauses: Vec<Vec<FilterPostings>> = Vec::new();
    let mut filter_empty = plan.filters.unsatisfiable;
    let mut average_length = 1.0;
    if !filter_empty
        && let Some(statistics) = context.statistics()?
        && statistics.documents > 0
        && statistics.tokens > 0
    {
        average_length = statistics.tokens as f64 / statistics.documents as f64;
        // Load pushed filter dictionaries first so an empty filter clause
        // short-circuits before reading any term dictionary or block bounds.
        // Filter keys are encoded on demand into one admitted reusable buffer
        // and borrowed during lookup so misses retain zero key bytes.
        let mut key_buf: Vec<u8> = Vec::new();
        let mut key_buf_admitted: usize = 0;
        let mut single_clause_hashes: HashMap<u64, Vec<usize>> = HashMap::new();
        let mut single_clause_map_admitted: usize = 0;
        let filter_load_result: Result<()> = (|| {
            for spec in &plan.filters.pushed_specs {
                let mut loaded: Vec<FilterPostings> = Vec::new();
                let mut seen_in_clause: HashMap<u64, Vec<usize>> = HashMap::new();
                let mut seen_in_clause_admitted: usize = 0;
                let mut duplicate_single_clause = false;
                let clause_result: Result<()> = (|| {
                    for operand in &spec.values {
                        context.checkpoint()?;
                        let borrowed;
                        let rel_ref = match operand {
                            PushedFilterValue::Null => RelationalValueRef::Null,
                            PushedFilterValue::Sql(sql_value) => {
                                borrowed = peek_sql_value(sql_value, parameters)?;
                                exact_filter_value_ref(
                                    borrowed.as_value(),
                                    spec.column.scalar_type,
                                )
                                .ok_or_else(|| {
                                    HawDBError::Execution(
                                        "pushed search filter operand no longer matches indexed column type".into(),
                                    )
                                })?
                            }
                        };
                        let encoded_len = search_index_filter_key_encoded_len(rel_ref);
                        if encoded_len > key_buf_admitted {
                            let delta = encoded_len - key_buf_admitted;
                            context.admit(delta)?;
                            key_buf.reserve(encoded_len.saturating_sub(key_buf.capacity()));
                            key_buf_admitted = encoded_len;
                        }
                        encode_search_index_filter_key_into(
                            spec.filter_index,
                            rel_ref,
                            &mut key_buf,
                        )
                        .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
                        let key_hash = hash_bytes(&key_buf);
                        if spec.values.len() == 1
                            && single_clause_hashes.get(&key_hash).is_some_and(|indices| {
                                indices.iter().any(|&clause_idx| {
                                    filter_clauses[clause_idx]
                                        .first()
                                        .is_some_and(|p| p.filter_key() == key_buf.as_slice())
                                })
                            })
                        {
                            // Identical single-value conjunct already loaded; avoid
                            // retaining duplicate FilterPostings and key bytes.
                            duplicate_single_clause = true;
                            break;
                        }
                        if seen_in_clause.get(&key_hash).is_some_and(|indices| {
                            indices
                                .iter()
                                .any(|&idx| loaded[idx].filter_key() == key_buf.as_slice())
                        }) {
                            continue;
                        }
                        if let Some(postings) =
                            FilterPostings::load(&context, &key_buf, &statistics)?
                        {
                            let entry_bytes = 32usize;
                            context.admit(entry_bytes)?;
                            seen_in_clause_admitted =
                                seen_in_clause_admitted.saturating_add(entry_bytes);
                            let idx = loaded.len();
                            loaded.push(postings);
                            seen_in_clause.entry(key_hash).or_default().push(idx);
                        }
                    }
                    Ok(())
                })();
                context.release(seen_in_clause_admitted);
                drop(seen_in_clause);
                clause_result?;
                if duplicate_single_clause {
                    continue;
                }
                if loaded.is_empty() {
                    filter_empty = true;
                    break;
                }
                let clause_df: u64 = loaded.iter().map(FilterPostings::document_frequency).sum();
                if clause_df < statistics.documents {
                    let clause_idx = filter_clauses.len();
                    if loaded.len() == 1 {
                        let key_hash = hash_bytes(loaded[0].filter_key());
                        let entry_bytes = 32usize;
                        context.admit(entry_bytes)?;
                        single_clause_map_admitted =
                            single_clause_map_admitted.saturating_add(entry_bytes);
                        single_clause_hashes
                            .entry(key_hash)
                            .or_default()
                            .push(clause_idx);
                    }
                    filter_clauses.push(loaded);
                } else {
                    for postings in loaded {
                        postings.release_memory(&context);
                    }
                }
            }
            Ok(())
        })();
        context.release(single_clause_map_admitted);
        drop(single_clause_hashes);
        context.release(key_buf_admitted);
        drop(key_buf);
        filter_load_result?;
        // Order conjunction clauses from most selective to least selective so
        // leapfrog skips the largest gaps first.
        filter_clauses.sort_by_key(|clause| {
            clause
                .iter()
                .map(FilterPostings::document_frequency)
                .sum::<u64>()
        });
        if !filter_empty {
            context.admit(
                query_terms
                    .len()
                    .saturating_mul(std::mem::size_of::<TermPostings>()),
            )?;
            for term in &query_terms {
                if let Some(postings) =
                    TermPostings::load(&context, term, &statistics, average_length)?
                {
                    terms.push(postings);
                }
            }
        }
    }
    {
        let mut evidence = context.evidence.borrow_mut();
        evidence.query_terms = query_terms.len();
        evidence.matched_terms = terms.len();
        evidence.postings_total = terms.iter().map(TermPostings::document_frequency).sum();
    }
    let term_bound = context.evidence.borrow().postings_total;
    let filter_bound = filter_clauses
        .iter()
        .map(|clause| {
            clause
                .iter()
                .map(FilterPostings::document_frequency)
                .sum::<u64>()
        })
        .min();
    let matches_bound = usize::try_from(filter_bound.map_or(term_bound, |f| term_bound.min(f)))
        .unwrap_or(usize::MAX)
        .max(1);
    let mut rounds = RankedRounds {
        context: &context,
        matches_bound,
        filtered: plan.filters.has_residual_where(),
        terms: &terms,
        filter_clauses: &filter_clauses,
        average_length,
        needed: plan.needed,
        k: 0,
        hits: Vec::new(),
        hits_bytes: 0,
        exhausted: filter_empty,
    };
    let composed = is_composed_candidate_select(select);
    let score = CandidateScore {
        function: "text_search",
        context: "text_search",
        column: TEXT_SEARCH_SCORE_COLUMN,
        valid: |score| score.is_finite() && score > 0.0,
        invalid: "invalid text_search BM25 score",
        absent: "text_search candidate is absent from the bound SQL snapshot",
        max_accepted: Some(plan.needed),
    };
    let execution = VectorIndexSqlExecution {
        state,
        read_modes,
        resources,
        memory_ledger: &ledger,
    };
    if composed {
        let mut output = execute_composed_ranked_select(
            select,
            parameters,
            plan.table,
            &mut rounds,
            execution,
            score,
            stage_timings,
        )?;
        drop(rounds);
        let index_evidence = index_runtime.evidence();
        merge_row_execution_evidence(&mut output.row_execution_evidence, &index_evidence);
        let evidence = context.evidence.into_inner();
        let scan_memory_report = BlockingOperatorMemoryReport {
            operator: "Bm25IndexScan".to_string(),
            budget_bytes: resources.execution_memory.blocking_operator_bytes.get(),
            peak_tracked_bytes: ledger.snapshot().peak_bytes,
            input_rows: evidence.ranked_rows,
            candidate_rows: evidence.candidates_hydrated,
            replay_rows: 0,
            repartitions: 0,
            max_spill_bytes: 0,
            max_spill_runs: 0,
            spilled_bytes: 0,
            spill_run_count: 0,
            spilled_rows: 0,
        };
        output
            .blocking_operator_memory_reports
            .push(scan_memory_report);
        let saturate = |count: u64| usize::try_from(count).unwrap_or(usize::MAX);
        output.row_execution_evidence.postings_visited = output
            .row_execution_evidence
            .postings_visited
            .saturating_add(saturate(evidence.postings_visited));
        output.row_execution_evidence.posting_blocks_read = output
            .row_execution_evidence
            .posting_blocks_read
            .saturating_add(saturate(evidence.blocks_read));
        output.row_execution_evidence.posting_blocks_skipped = output
            .row_execution_evidence
            .posting_blocks_skipped
            .saturating_add(saturate(evidence.blocks_skipped));
        output.intermediate_rows = output
            .intermediate_rows
            .saturating_add(evidence.candidates_hydrated);
        output.search_index_scan = Some(evidence);
        return Ok(output);
    }
    let rows = execute_ranked_select(
        select,
        parameters,
        plan.table,
        &mut rounds,
        execution,
        score,
    )?;
    drop(rounds);
    let (rows, mut row_execution) = rows.into_parts();
    let index_evidence = index_runtime.evidence();
    row_execution.rows_visited = row_execution
        .rows_visited
        .saturating_add(index_evidence.rows_visited);
    row_execution.logical_pages = row_execution
        .logical_pages
        .saturating_add(index_evidence.logical_pages);
    row_execution.logical_bytes = row_execution
        .logical_bytes
        .saturating_add(index_evidence.logical_bytes);
    let evidence = context.evidence.into_inner();
    let scan_memory_report = BlockingOperatorMemoryReport {
        operator: "Bm25IndexScan".to_string(),
        budget_bytes: resources.execution_memory.blocking_operator_bytes.get(),
        peak_tracked_bytes: ledger.snapshot().peak_bytes,
        input_rows: evidence.ranked_rows,
        candidate_rows: evidence.candidates_hydrated,
        replay_rows: 0,
        repartitions: 0,
        max_spill_bytes: 0,
        max_spill_runs: 0,
        spilled_bytes: 0,
        spill_run_count: 0,
        spilled_rows: 0,
    };
    let saturate = |count: u64| usize::try_from(count).unwrap_or(usize::MAX);
    row_execution.postings_visited = saturate(evidence.postings_visited);
    row_execution.posting_blocks_read = saturate(evidence.blocks_read);
    row_execution.posting_blocks_skipped = saturate(evidence.blocks_skipped);
    Ok(RelationalQueryOutput {
        rows: QueryRows::try_from_named_rows(schema, rows)?,
        stage_timings,
        join_planning: RelationalJoinPlanningOutcome::not_eligible(
            RelationalJoinPlanningReason::NoJoin,
            Vec::new(),
            RelationalJoinEnumerationConfig::default(),
        ),
        operator_cardinality_profiles: Vec::new(),
        intermediate_rows: evidence.candidates_hydrated,
        hydration: resources.limits.hydration,
        access_path: access_path(&plan),
        join_access_paths: Vec::new(),
        index_execution_evidence: Vec::new(),
        row_execution_evidence: row_execution,
        blocking_operator_memory_reports: vec![scan_memory_report],
        search_index_scan: Some(evidence),
    })
}

/// Builds a cloned `RelationalState` with an empty ephemeral table matching the
/// `text_search` output schema and a rewritten `SelectStatement` referencing it.
/// Used for schema/type inference (e.g. CTEs, subqueries, and `EXPLAIN`).
pub(super) fn prepare_text_search_outer_select(
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
) -> Result<(RelationalState, SelectStatement, BTreeSet<String>)> {
    let plan = plan(select, parameters, state)?;
    let ephemeral_name = unique_ephemeral_candidate_table_name(state, "text_search");
    let ephemeral_schema = candidate_table_schema(
        plan.source,
        &ephemeral_name,
        TEXT_SEARCH_SCORE_COLUMN,
        "text_search",
    )?;
    let qualifier = select.from_alias.as_deref().unwrap_or("text_search");
    let mut overlay_state = state.clone();
    overlay_state
        .attach_ephemeral_query_table(ephemeral_schema, Vec::new())
        .map_err(HawDBError::from_execution_error)?;
    let mut ephemeral_tables = BTreeSet::new();
    ephemeral_tables.insert(ephemeral_name.clone());
    let mut outer_select = select.clone();
    outer_select.table_function = None;
    outer_select.from = Some(hawdb_sql::SqlTableName {
        schema: None,
        name: ephemeral_name,
    });
    outer_select.from_alias = Some(qualifier.to_owned());
    Ok((overlay_state, outer_select, ephemeral_tables))
}

/// `EXPLAIN [ANALYZE]` of a `text_search` query: the plan as operator rows,
/// with the scan's visit/skip evidence under ANALYZE.
/// Binds the projection, ORDER BY and WHERE against the source columns plus
/// `score` without reading anything, so a plain EXPLAIN refuses the same
/// unknown names an execution would.
fn validate_output_bindings(
    select: &SelectStatement,
    parameters: &[Value],
    source: &RelationalTableSchema,
) -> Result<()> {
    if source.column_position(TEXT_SEARCH_SCORE_COLUMN).is_some() {
        return Err(semantic(format!(
            "text_search reserves the {TEXT_SEARCH_SCORE_COLUMN} output column"
        )));
    }
    let mut schema = RelationalTableSchema {
        materialized_view: None,
        name: source.name.clone(),
        columns: source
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
    schema.columns.push(RelationalColumnSchema {
        name: TEXT_SEARCH_SCORE_COLUMN.into(),
        scalar_type: RelationalScalarType::DoublePrecision,
        nullable: false,
        default: None,
    });
    let qualifier = select.from_alias.as_deref().unwrap_or("text_search");
    let empty = BoundRow {
        bindings: vec![Binding {
            binding: BindingId::new(0),
            table: &source.name,
            qualifier,
            schema: &schema,
            row: None,
        }],
    };
    let mut projection = project_bound_row(&empty, &select.projection, parameters)?;
    add_relational_order_keys(select, &empty, &mut projection)?;
    let _predicate = select
        .selection
        .as_ref()
        .map(|predicate| {
            BoundStreamingPredicate::bind(predicate, parameters, &schema, &source.name, qualifier)
        })
        .transpose()?;
    Ok(())
}

pub(super) fn explain_text_search_select<R: RelationalQueryStoreReader>(
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
    read_modes: RelationalQueryReadModes<'_, R>,
    resources: RelationalQueryResourceContext<'_>,
    stage_timings: RelationalSqlStageTimings,
    analyze: bool,
) -> Result<RelationalQueryOutput> {
    let plan = plan(select, parameters, state)?;
    let composed = is_composed_candidate_select(select);
    let terms = plan.analyzer.query_terms(plan.query);
    let mut output = if analyze {
        execute_text_search_select(
            select,
            parameters,
            state,
            read_modes,
            resources,
            stage_timings,
        )?
    } else if composed {
        let (overlay_state, outer_select, ephemeral_tables) =
            prepare_text_search_outer_select(select, parameters, state)?;
        let overlay_read_modes = read_modes.with_memory_overlay(&ephemeral_tables);
        let (prepared, _) = prepare_relational_select_with_snapshot(
            outer_select,
            parameters,
            &overlay_state,
            overlay_read_modes,
            resources,
            stage_timings,
        )?;
        let (_, join_access_paths) = prepared_access_descriptors(&prepared.access_plan);
        RelationalQueryOutput {
            rows: QueryRows::try_from_named_rows(prepared.output_schema, Vec::new())?,
            stage_timings,
            join_planning: prepared.join_planning,
            operator_cardinality_profiles: Vec::new(),
            intermediate_rows: 0,
            hydration: resources.limits.hydration,
            access_path: access_path(&plan),
            join_access_paths,
            index_execution_evidence: Vec::new(),
            row_execution_evidence: RelationalRowExecutionEvidence::default(),
            blocking_operator_memory_reports: Vec::new(),
            search_index_scan: None,
        }
    } else {
        validate_output_bindings(select, parameters, plan.source)?;
        RelationalQueryOutput {
            rows: QueryRows::try_from_named_rows(output_schema(select, plan.source)?, Vec::new())?,
            stage_timings,
            join_planning: RelationalJoinPlanningOutcome::not_eligible(
                RelationalJoinPlanningReason::NoJoin,
                Vec::new(),
                RelationalJoinEnumerationConfig::default(),
            ),
            operator_cardinality_profiles: Vec::new(),
            intermediate_rows: 0,
            hydration: resources.limits.hydration,
            access_path: access_path(&plan),
            join_access_paths: Vec::new(),
            index_execution_evidence: Vec::new(),
            row_execution_evidence: RelationalRowExecutionEvidence::default(),
            blocking_operator_memory_reports: Vec::new(),
            search_index_scan: None,
        }
    };
    let statement_rows = output.rows.len();
    let evidence = output.search_index_scan.clone();
    let limit = bind_bound(select.limit, parameters, "LIMIT")?;
    let offset = bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0);
    let mut nodes: Vec<crate::explain::ExplainRow> = Vec::new();
    if select.limit.is_some() || select.offset.is_some() {
        nodes.push(crate::explain::ExplainRow {
            operator: "LimitExec",
            id: "logical_limit".into(),
            estimated_rows: limit.map(|limit| usize::try_from(limit).unwrap_or(usize::MAX)),
            actual_rows: Some(statement_rows),
            access_object: String::new(),
            operator_info: format!(
                "implementation=fused, offset={offset}, count={}",
                limit.map_or_else(|| "unbounded".to_owned(), |limit| limit.to_string())
            ),
            execution_info: None,
        });
    }
    if !select.order_by.is_empty() {
        nodes.push(crate::explain::ExplainRow {
            operator: "TopNExec",
            id: "blocking_top_n".into(),
            estimated_rows: Some(plan.needed),
            actual_rows: None,
            access_object: String::new(),
            operator_info: format!(
                "order_by={}, offset={offset}, input={}",
                crate::explain::explain_order_by(&select.order_by),
                if composed {
                    "relational_pipeline"
                } else {
                    "rank_order"
                }
            ),
            execution_info: None,
        });
    }
    if select.distinct {
        nodes.push(crate::explain::ExplainRow {
            operator: "DistinctExec",
            id: "blocking_distinct".into(),
            estimated_rows: Some(plan.needed),
            actual_rows: None,
            access_object: String::new(),
            operator_info: "implementation=blocking".into(),
            execution_info: None,
        });
    }
    if !select.group_by.is_empty()
        || select.having.is_some()
        || select.projection.iter().any(projection_contains_aggregate)
    {
        nodes.push(crate::explain::ExplainRow {
            operator: "AggregateExec",
            id: "logical_aggregate".into(),
            estimated_rows: Some(plan.needed),
            actual_rows: None,
            access_object: String::new(),
            operator_info: format!(
                "group_by_keys={}, having={}",
                select.group_by.len(),
                select.having.is_some()
            ),
            execution_info: None,
        });
    }
    if !select.joins.is_empty() {
        let joined_tables = select
            .joins
            .iter()
            .map(|join| format!("table:{}", join.table.name))
            .collect::<Vec<_>>()
            .join(", ");
        let join_kinds = select
            .joins
            .iter()
            .map(|join| match join.kind {
                SqlJoinKind::Inner => "inner",
                SqlJoinKind::Left => "left",
            })
            .collect::<Vec<_>>()
            .join(",");
        nodes.push(crate::explain::ExplainRow {
            operator: "JoinExec",
            id: "relational_join".into(),
            estimated_rows: Some(plan.needed),
            actual_rows: None,
            access_object: joined_tables,
            operator_info: format!(
                "joins={}, kinds=[{join_kinds}], input=ephemeral_search_table",
                select.joins.len()
            ),
            execution_info: None,
        });
    }
    let post_join_selection = if composed && !select.joins.is_empty() {
        let qualifier = select.from_alias.as_deref().unwrap_or("text_search");
        candidate_table_schema(
            plan.source,
            &plan.source.name,
            TEXT_SEARCH_SCORE_COLUMN,
            "text_search",
        )
        .ok()
        .and_then(|schema| partition_candidate_selection(select, &schema, qualifier, state).1)
    } else {
        None
    };
    if let Some(post_predicate) = post_join_selection.as_ref() {
        nodes.push(crate::explain::ExplainRow {
            operator: "SelectionExec",
            id: "post_join_selection".into(),
            estimated_rows: Some(plan.needed),
            actual_rows: None,
            access_object: String::new(),
            operator_info: format!(
                "implementation=post_join, predicate={}",
                crate::explain::explain_predicate(post_predicate)
            ),
            execution_info: None,
        });
    }
    nodes.push(crate::explain::ExplainRow {
        operator: "ProjectionExec",
        id: "logical_projection".into(),
        estimated_rows: Some(plan.needed),
        actual_rows: None,
        access_object: String::new(),
        operator_info: format!(
            "implementation={}, columns={}, virtual_columns=[{TEXT_SEARCH_SCORE_COLUMN}]",
            if composed {
                "relational_pipeline"
            } else {
                "fused"
            },
            select.projection.len()
        ),
        execution_info: None,
    });
    if !plan.filters.residual_predicates.is_empty() {
        let residual = plan
            .filters
            .residual_predicates
            .iter()
            .map(|predicate| crate::explain::explain_predicate(predicate))
            .collect::<Vec<_>>()
            .join(" AND ");
        let direct_selection_count = !composed && select.limit.is_none() && select.offset.is_none();
        nodes.push(crate::explain::ExplainRow {
            operator: "SelectionExec",
            id: "logical_selection".into(),
            estimated_rows: Some(plan.needed),
            actual_rows: evidence
                .as_ref()
                .filter(|_| direct_selection_count)
                .map(|_| statement_rows),
            access_object: String::new(),
            operator_info: format!(
                "implementation=post_filter, residual_predicate={residual}, strategy=bounded_over_fetch, growth=4x"
            ),
            execution_info: evidence.as_ref().map(|evidence| {
                let refill_rounds = evidence.rounds.saturating_sub(1);
                if direct_selection_count {
                    let rejected = evidence.candidates_hydrated.saturating_sub(statement_rows);
                    format!(
                        "accepted_rows={statement_rows}, rejected_rows={rejected}, refill_rounds={refill_rounds}"
                    )
                } else {
                    format!("refill_rounds={refill_rounds}")
                }
            }),
        });
    }
    let peak_memory_bytes = output
        .blocking_operator_memory_reports
        .iter()
        .map(|report| report.peak_tracked_bytes)
        .max()
        .unwrap_or(0);
    nodes.push(crate::explain::ExplainRow {
        operator: "SearchHydrationExec",
        id: "search_hydration".into(),
        estimated_rows: Some(plan.needed),
        actual_rows: evidence
            .as_ref()
            .map(|evidence| evidence.candidates_hydrated),
        access_object: format!("table:{}", plan.table),
        operator_info: format!(
            "fetch=primary_key, order=rank, stop_after_accepted={}",
            plan.needed
        ),
        execution_info: evidence.as_ref().map(|evidence| {
            format!(
                "candidates_hydrated={}, rows_visited={}, lookup_batches={}, logical_bytes={}, file_bytes={}, peak_memory_bytes={}",
                evidence.candidates_hydrated,
                output.row_execution_evidence.rows_visited,
                output.row_execution_evidence.logical_pages,
                output.row_execution_evidence.logical_bytes,
                output.row_execution_evidence.file_bytes,
                peak_memory_bytes
            )
        }),
    });
    let pushed_filter_info = if plan.filters.unsatisfiable {
        ", pushed_filters=[unsatisfiable]".to_owned()
    } else if !plan.filters.pushed_columns.is_empty() {
        format!(
            ", pushed_filters=[{}]",
            plan.filters.pushed_columns.join(",")
        )
    } else {
        String::new()
    };
    let scan_info = format!(
        "algorithm=block_max_wand, analyzer={}, terms=[{}], top_k={}, k={}, limit_pushdown={}{}, ties=primary_key",
        plan.analyzer.name(),
        terms.join(","),
        plan.top_k,
        plan.needed,
        plan.limit_pushdown,
        pushed_filter_info
    );
    nodes.push(crate::explain::ExplainRow {
        operator: "Bm25IndexScan",
        id: "search_index_scan".into(),
        estimated_rows: Some(plan.needed),
        actual_rows: evidence.as_ref().map(|evidence| evidence.ranked_rows),
        access_object: format!(
            "table:{}, search_index:{}({})",
            plan.table, plan.index, plan.column
        ),
        operator_info: scan_info,
        execution_info: evidence.as_ref().map(|evidence| {
            let filter_exec = if evidence.pushed_filters > 0 {
                format!(
                    ", pushed_filters={}, filter_skips={}, filter_probes={}, filter_blocks_read={}, filter_blocks_decoded={}",
                    evidence.pushed_filters,
                    evidence.filter_skips,
                    evidence.filter_probes,
                    evidence.filter_blocks_read,
                    evidence.filter_blocks_decoded
                )
            } else {
                String::new()
            };
            format!(
                "rounds={}, final_k={}, ranked_rows={}, matched_terms={}/{}, postings_visited={}/{}, \
                 blocks_decoded={}, blocks_read={}, blocks_skipped={}, blocks_total={}, \
                 block_skips={}{}, documents_scored={}, lengths_rows_read={}, terminated_early={}",
                evidence.rounds,
                evidence.final_k,
                evidence.ranked_rows,
                evidence.matched_terms,
                evidence.query_terms,
                evidence.postings_visited,
                evidence.postings_total,
                evidence.blocks_decoded,
                evidence.blocks_read,
                evidence.blocks_skipped,
                evidence.blocks_total,
                evidence.block_skips,
                filter_exec,
                evidence.documents_scored,
                evidence.lengths_rows_read,
                evidence.terminated_early
            )
        }),
    });
    output.rows =
        crate::explain::render_explain_rows(&nodes, analyze, statement_rows, resources.limits)?;
    Ok(output)
}
