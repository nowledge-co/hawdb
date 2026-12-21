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

//! Transaction-local incremental maintenance. Definitions and state share the
//! relational WAL/checkpoint boundary; no separately acknowledged refresh exists.

use super::*;

mod search_index;
pub(crate) use search_index::{
    decode_search_document_ordinal, search_index_bounds_key, search_index_bounds_upper_key,
    search_index_document_key, search_index_filter_bounds_key,
    search_index_filter_bounds_upper_key, search_index_filter_sealed_block_key,
    search_index_sealed_block_key, SEARCH_INDEX_FILTERED_LAYOUT_TAG,
    SEARCH_INDEX_FILTERED_PENDING_BACKFILL_LAYOUT_TAG, SEARCH_INDEX_LAYOUT_TAG,
    SEARCH_INDEX_PENDING_BACKFILL_LAYOUT_TAG,
};
pub use search_index::{
    decode_search_sealed_block, decode_search_sealed_block_header, encode_search_index_filter_key,
    encode_search_index_filter_key_into, is_supported_search_filter_type,
    search_index_backfill_key, search_index_block_bounds_range, search_index_block_fence,
    search_index_dictionary_key, search_index_filter_block_bounds_range,
    search_index_filter_dictionary_key, search_index_filter_key_encoded_len,
    search_index_filter_sealed_block_window, search_index_length_block_key,
    search_index_length_block_range, search_index_length_block_start,
    search_index_sealed_block_after_range, search_index_sealed_block_range,
    search_index_sealed_block_window, search_index_statistics_key, SearchBlockBounds,
    SearchDocumentEntry, SearchIndexAnalyzer, SearchIndexBackfillCursor, SearchIndexSpec,
    SearchIndexStatistics, SearchLengthBlock, SearchPosting, SearchPostingBlockHeader,
    SearchTermDictionary, SEARCH_INDEX_BLOCK_POSTINGS, SEARCH_INDEX_COLUMN_COUNT,
    SEARCH_INDEX_DATA_COLUMN, SEARCH_INDEX_KIND_COLUMN, SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS,
    SEARCH_INDEX_MAX_BLOCK_POSTINGS, SEARCH_INDEX_MAX_FILTER_COLUMNS, SEARCH_INDEX_MAX_TOKEN_BYTES,
    SEARCH_INDEX_NAME_COLUMN, SEARCH_INDEX_SLOT_COLUMN, SEARCH_INDEX_TAIL_POSTINGS,
};

const INTERNAL_PREFIX: &str = "__hawdb_mv_";
const KEY_COLUMN: &str = "__hawdb_mv_key";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedViewDefinition {
    pub source: String,
    pub columns: Vec<MaterializedViewColumn>,
    pub group_by: Vec<String>,
    pub filter: Option<RelationalPredicate>,
    /// A search index is a derived relation of BM25 postings rather than a
    /// queryable projection. It has no visible columns and is read only
    /// through the `text_search` table function.
    pub search: Option<SearchIndexSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedViewColumn {
    pub name: String,
    pub expression: MaterializedViewExpression,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaterializedViewExpression {
    Column(String),
    Count(Option<String>),
    Sum(String),
    Min(String),
    Max(String),
}

impl RelationalTableSchema {
    pub fn visible_columns(&self) -> &[RelationalColumnSchema] {
        let count = self
            .materialized_view
            .as_ref()
            .map_or(self.columns.len(), |view| view.columns.len());
        &self.columns[..count]
    }
}

impl RelationalTableSchema {
    /// The search index definition when this relation holds BM25 postings.
    pub fn search_index(&self) -> Option<&SearchIndexSpec> {
        self.materialized_view
            .as_ref()
            .and_then(|view| view.search.as_ref())
    }
}

impl MaterializedViewDefinition {
    fn grouped(&self) -> bool {
        !self.group_by.is_empty()
            || self
                .columns
                .iter()
                .any(|column| !matches!(column.expression, MaterializedViewExpression::Column(_)))
    }

    fn has_extrema(&self) -> bool {
        self.columns.iter().any(|column| {
            matches!(
                column.expression,
                MaterializedViewExpression::Min(_) | MaterializedViewExpression::Max(_)
            )
        })
    }

    pub fn table_schema(
        &self,
        name: String,
        source: &RelationalTableSchema,
    ) -> Result<RelationalTableSchema, RelationalError> {
        if source.materialized_view.is_some() || source.name != self.source || name == self.source {
            return Err(RelationalError::Schema(
                "materialized views require one base RowPage table".into(),
            ));
        }
        if let Some(spec) = &self.search {
            return search_index::table_schema(name, self, spec, source);
        }
        if self.columns.is_empty() {
            return Err(RelationalError::Schema(
                "materialized view projection must not be empty".into(),
            ));
        }
        if let Some(filter) = &self.filter {
            validate_predicate(source, filter)?;
        }
        for column in &self.group_by {
            source_column(source, column)?;
        }
        if self.has_extrema() {
            extrema_index(self, source)?;
        }
        let mut names = BTreeSet::new();
        let mut columns = Vec::new();
        for column in &self.columns {
            if column.name.is_empty()
                || column.name.starts_with(INTERNAL_PREFIX)
                || !names.insert(&column.name)
            {
                return Err(RelationalError::Schema(
                    "materialized view output names must be unique and non-reserved".into(),
                ));
            }
            let (scalar_type, nullable) = match &column.expression {
                MaterializedViewExpression::Column(input) => {
                    if self.grouped() && !self.group_by.contains(input) {
                        return Err(RelationalError::Schema(format!(
                            "materialized view column {input} must be in GROUP BY"
                        )));
                    }
                    let input = source_column(source, input)?;
                    (input.scalar_type, input.nullable)
                }
                MaterializedViewExpression::Count(input) => {
                    if let Some(input) = input {
                        source_column(source, input)?;
                    }
                    (RelationalScalarType::BigInt, false)
                }
                MaterializedViewExpression::Min(input) | MaterializedViewExpression::Max(input) => {
                    let scalar_type = source_column(source, input)?.scalar_type;
                    if !matches!(
                        scalar_type,
                        RelationalScalarType::BigInt | RelationalScalarType::Text
                    ) {
                        return Err(RelationalError::Schema(
                            "materialized MIN/MAX requires BIGINT or TEXT input".into(),
                        ));
                    }
                    (scalar_type, true)
                }
                MaterializedViewExpression::Sum(input) => {
                    if source_column(source, input)?.scalar_type != RelationalScalarType::BigInt {
                        return Err(RelationalError::Schema(
                            "materialized SUM requires BIGINT input".into(),
                        ));
                    }
                    (RelationalScalarType::BigInt, true)
                }
            };
            columns.push(RelationalColumnSchema {
                name: column.name.clone(),
                scalar_type,
                nullable,
                default: None,
            });
        }
        columns.push(RelationalColumnSchema {
            name: KEY_COLUMN.into(),
            scalar_type: RelationalScalarType::Bytea,
            nullable: false,
            default: None,
        });
        if self.grouped() {
            // Retraction needs the group's cardinality and each SUM's non-NULL
            // cardinality even when the SELECT does not expose COUNT.
            columns.push(internal_count("__hawdb_mv_rows".into()));
            for (position, column) in self.columns.iter().enumerate() {
                if matches!(column.expression, MaterializedViewExpression::Sum(_)) {
                    columns.push(internal_count(format!("__hawdb_mv_count_{position}")));
                }
            }
        }
        let schema = RelationalTableSchema {
            name,
            columns,
            primary_key: vec![KEY_COLUMN.into()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
            materialized_view: Some(Box::new(self.clone())),
        };
        validate_table_schema(&schema)?;
        Ok(schema)
    }
}

pub(super) fn clone_definition(
    view: &MaterializedViewDefinition,
    context: &crate::background::CheckpointDecodeContext,
) -> Result<Box<MaterializedViewDefinition>, RelationalError> {
    context
        .reserve(std::mem::size_of::<MaterializedViewDefinition>())
        .map_err(RelationalError::from_admission)?;
    let name = |value: &str| clone_string_with_allocations(value, Some(context));
    let columns = collect_results_with_allocations(
        view.columns.iter().map(|column| {
            let expression = match &column.expression {
                MaterializedViewExpression::Column(input) => {
                    MaterializedViewExpression::Column(name(input)?)
                }
                MaterializedViewExpression::Count(input) => {
                    MaterializedViewExpression::Count(input.as_deref().map(name).transpose()?)
                }
                MaterializedViewExpression::Sum(input) => {
                    MaterializedViewExpression::Sum(name(input)?)
                }
                MaterializedViewExpression::Min(input) => {
                    MaterializedViewExpression::Min(name(input)?)
                }
                MaterializedViewExpression::Max(input) => {
                    MaterializedViewExpression::Max(name(input)?)
                }
            };
            Ok(MaterializedViewColumn {
                name: name(&column.name)?,
                expression,
            })
        }),
        view.columns.len(),
        Some(context),
    )?;
    Ok(Box::new(MaterializedViewDefinition {
        source: name(&view.source)?,
        columns,
        group_by: clone_schema_strings(&view.group_by, context)?,
        filter: view
            .filter
            .as_ref()
            .map(|filter| clone_predicate(filter, context))
            .transpose()?,
        search: view
            .search
            .as_ref()
            .map(|spec| {
                Ok::<_, RelationalError>(SearchIndexSpec {
                    column: name(&spec.column)?,
                    analyzer: spec.analyzer,
                    filter_columns: clone_schema_strings(&spec.filter_columns, context)?,
                    backfill_pending: spec.backfill_pending,
                })
            })
            .transpose()?,
    }))
}

pub(super) fn clone_predicate(
    filter: &RelationalPredicate,
    context: &crate::background::CheckpointDecodeContext,
) -> Result<RelationalPredicate, RelationalError> {
    let boxed = |filter: &RelationalPredicate| {
        context
            .reserve(std::mem::size_of::<RelationalPredicate>())
            .map_err(RelationalError::from_admission)?;
        Ok::<_, RelationalError>(Box::new(clone_predicate(filter, context)?))
    };
    Ok(match filter {
        RelationalPredicate::NumericCompare { left, op, right } => {
            RelationalPredicate::NumericCompare {
                left: left.clone_with_allocations(context)?,
                op: *op,
                right: right.clone_with_allocations(context)?,
            }
        }
        RelationalPredicate::NumericIsNull {
            expression,
            negated,
        } => RelationalPredicate::NumericIsNull {
            expression: expression.clone_with_allocations(context)?,
            negated: *negated,
        },
        RelationalPredicate::RowCompare { fields, op } => {
            let mut cloned = context
                .vector_capacity(fields.len())
                .map_err(RelationalError::from_admission)?;
            for field in fields {
                cloned.push(RelationalRowComparisonField {
                    equality: clone_predicate(&field.equality, context)?,
                    ordering: field
                        .ordering
                        .as_ref()
                        .map(|ordering| clone_predicate(ordering, context))
                        .transpose()?,
                });
            }
            RelationalPredicate::RowCompare {
                fields: cloned,
                op: *op,
            }
        }
        RelationalPredicate::And(left, right) => {
            RelationalPredicate::And(boxed(left)?, boxed(right)?)
        }
        RelationalPredicate::Or(left, right) => {
            RelationalPredicate::Or(boxed(left)?, boxed(right)?)
        }
        RelationalPredicate::Not(inner) => RelationalPredicate::Not(boxed(inner)?),
        RelationalPredicate::Compare { column, op, value } => RelationalPredicate::Compare {
            column: clone_string_with_allocations(column, Some(context))?,
            op: *op,
            value: value.as_ref().to_owned_value_with_allocations(context)?,
        },
        RelationalPredicate::IsNull { column, negated } => RelationalPredicate::IsNull {
            column: clone_string_with_allocations(column, Some(context))?,
            negated: *negated,
        },
    })
}

fn internal_count(name: String) -> RelationalColumnSchema {
    RelationalColumnSchema {
        name,
        scalar_type: RelationalScalarType::BigInt,
        nullable: false,
        default: None,
    }
}

fn source_column<'a>(
    schema: &'a RelationalTableSchema,
    name: &str,
) -> Result<&'a RelationalColumnSchema, RelationalError> {
    schema
        .columns
        .iter()
        .find(|column| column.name == name)
        .ok_or_else(|| {
            RelationalError::Schema(format!("unknown materialized view input column {name}"))
        })
}

pub(super) fn validate_definition(
    state: &RelationalState,
    schema: &RelationalTableSchema,
) -> Result<(), RelationalError> {
    if let Some(view) = &schema.materialized_view {
        let source = state.table_schema(&view.source).ok_or_else(|| {
            RelationalError::Schema(format!("unknown materialized view source {}", view.source))
        })?;
        let mut expected = view.table_schema(schema.name.clone(), source)?;
        for index in &schema.indexes {
            validate_view_index(schema, index)?;
        }
        expected.indexes.clone_from(&schema.indexes);
        if expected != *schema {
            return Err(RelationalError::Schema(
                "materialized view schema does not match its definition".into(),
            ));
        }
    }
    for foreign_key in &schema.foreign_keys {
        if state
            .table_schema(&foreign_key.referenced_table)
            .is_some_and(|target| target.materialized_view.is_some())
        {
            return Err(RelationalError::Schema(
                "foreign keys cannot reference materialized views".into(),
            ));
        }
    }
    Ok(())
}

pub(super) fn reject_write(
    state: &RelationalState,
    write: &RelationalWrite,
) -> Result<(), RelationalError> {
    let table = match write {
        RelationalWrite::CreateTable(_)
        | RelationalWrite::CreateSearchIndexDeferred(_)
        | RelationalWrite::BackfillSearchIndexChunk { .. }
        | RelationalWrite::DropMaterializedView { .. } => return Ok(()),
        RelationalWrite::CreateIndex { table, index } => {
            if let Some(schema) = state.table_schema(table)
                && schema.materialized_view.is_some()
            {
                validate_view_index(schema, index)?;
            }
            return Ok(());
        }
        RelationalWrite::AddColumn { table, .. }
        | RelationalWrite::Insert { table, .. }
        | RelationalWrite::Upsert { table, .. }
        | RelationalWrite::DeleteByPrimaryKey { table, .. }
        | RelationalWrite::DeleteWhere { table, .. }
        | RelationalWrite::UpdateWhere { table, .. } => table,
    };
    if state
        .table_schema(table)
        .is_some_and(|schema| schema.materialized_view.is_some())
    {
        return Err(RelationalError::Schema(format!(
            "materialized view {table} is read-only"
        )));
    }
    Ok(())
}

fn validate_view_index(
    schema: &RelationalTableSchema,
    index: &RelationalIndexSchema,
) -> Result<(), RelationalError> {
    if index.columns.iter().any(|name| {
        !schema
            .visible_columns()
            .iter()
            .any(|column| column.name == *name)
    }) {
        return Err(RelationalError::Schema(
            "materialized view indexes require visible output columns".into(),
        ));
    }
    Ok(())
}

fn extrema_index<'a>(
    definition: &MaterializedViewDefinition,
    source: &'a RelationalTableSchema,
) -> Result<&'a RelationalIndexSchema, RelationalError> {
    // Unique indexes omit NULL keys. A non-unique prefix is complete even for
    // nullable grouping columns and nullable suffixes.
    source.indexes.iter().find(|index| !index.unique && index.predicate.is_none() && index.columns.starts_with(&definition.group_by))
        .ok_or_else(|| RelationalError::Schema("materialized MIN/MAX requires a non-unique source index starting with the GROUP BY columns".into()))
}

pub(crate) struct SparseSearchIndexExistingDocument {
    pub document_key: Vec<u8>,
    pub terms: BTreeSet<String>,
    pub added_terms: BTreeSet<String>,
    pub removed_terms: BTreeSet<String>,
    pub filters: BTreeSet<Vec<u8>>,
    pub added_filters: BTreeSet<Vec<u8>>,
    pub removed_filters: BTreeSet<Vec<u8>>,
}

pub(crate) struct SparseSearchIndexHydrationTarget {
    pub index_table: String,
    pub backfill_pending: bool,
    pub new_document_count: u64,
    pub added_per_term: BTreeMap<String, usize>,
    pub added_per_filter: BTreeMap<Vec<u8>, usize>,
    pub existing_documents: Vec<SparseSearchIndexExistingDocument>,
}

pub(super) struct MaintenanceOptions<'a> {
    pub limits: RelationalMutationLimits,
    pub overflow_config: RelationalOverflowConfig,
    pub allocations: Option<&'a crate::background::CheckpointDecodeContext>,
    pub replay_access_tracker: Option<&'a mut RelationalReplayAccessTracker>,
}

struct MaintenanceBudget<'a> {
    allocations: Option<&'a crate::background::CheckpointDecodeContext>,
    limits: RelationalMutationLimits,
    rows: usize,
    bytes: usize,
    hydration: RelationalHydrationBudget,
    replay_access_tracker: Option<&'a mut RelationalReplayAccessTracker>,
}

impl<'a> MaintenanceBudget<'a> {
    fn new(
        limits: RelationalMutationLimits,
        allocations: Option<&'a crate::background::CheckpointDecodeContext>,
        replay_access_tracker: Option<&'a mut RelationalReplayAccessTracker>,
    ) -> Self {
        Self {
            allocations,
            limits,
            rows: 0,
            bytes: 0,
            hydration: RelationalHydrationBudget {
                max_rows: limits.max_rows.get(),
                max_compressed_bytes: limits.max_payload_bytes.get(),
                max_decompressed_bytes: limits.max_payload_bytes.get(),
                max_memory_bytes: limits.max_payload_bytes.get(),
                ..RelationalHydrationBudget::default()
            },
            replay_access_tracker,
        }
    }

    pub(super) fn record_replay_access(
        &mut self,
        table: &str,
        key: &RelationalKey,
    ) -> Result<(), RelationalError> {
        if let Some(tracker) = self.replay_access_tracker.as_deref_mut() {
            tracker.record(table, key)?;
        }
        Ok(())
    }

    fn ensure_rows(&self, additional: usize) -> Result<(), RelationalError> {
        if additional > self.limits.max_rows.get().saturating_sub(self.rows) {
            return Err(RelationalError::Admission(
                "materialized view maintenance exceeds the transaction row budget".into(),
            ));
        }
        Ok(())
    }

    fn charge(&mut self, rows: usize, bytes: usize) -> Result<(), RelationalError> {
        self.rows = self.rows.saturating_add(rows);
        self.bytes = self.bytes.saturating_add(bytes);
        if self.rows > self.limits.max_rows.get()
            || self.bytes > self.limits.max_payload_bytes.get()
        {
            return Err(RelationalError::Admission(
                "materialized view maintenance exceeds the transaction row or payload budget"
                    .into(),
            ));
        }
        if let Some(context) = self.allocations {
            context
                .reserve(
                    bytes.saturating_add(rows.saturating_mul(std::mem::size_of::<RelationalRow>())),
                )
                .map_err(RelationalError::from_admission)?;
            context.checkpoint().map_err(RelationalError::from_work)?;
        }
        Ok(())
    }

    fn read(
        &mut self,
        state: &RelationalState,
        table: &str,
        key: &RelationalKey,
    ) -> Result<Option<RelationalRow>, RelationalError> {
        self.ensure_rows(1)?;
        self.record_replay_access(table, key)?;
        let row = state.hydrate_row_with_context(
            table,
            key,
            &mut self.hydration,
            self.allocations.map(|context| context.work.task_context()),
        )?;
        if let Some(row) = &row {
            self.charge(1, row.estimated_payload_bytes())?;
        }
        Ok(row)
    }

    fn copy_value(&mut self, value: &RelationalValue) -> Result<RelationalValue, RelationalError> {
        // Repeated projection/group expressions can amplify a single source
        // payload. Admit each copy before allocating it, separately from output.
        self.charge(0, value.estimated_payload_bytes())?;
        match self.allocations {
            Some(context) => value.as_ref().to_owned_value_with_allocations(context),
            None => Ok(value.clone()),
        }
    }
}

pub(super) fn init_deferred_search_index(
    previous: &RelationalState,
    next: &mut RelationalState,
    table: &str,
    changed_keys: &mut BTreeMap<String, BTreeSet<RelationalKey>>,
    touched: &mut BTreeSet<String>,
    options: MaintenanceOptions<'_>,
) -> Result<(), RelationalError> {
    let MaintenanceOptions {
        limits,
        overflow_config,
        allocations,
        replay_access_tracker,
    } = options;
    let schema = Arc::clone(
        next.schemas
            .get(table)
            .ok_or_else(|| RelationalError::Schema(format!("unknown search index {table}")))?,
    );
    let (Some(definition), Some(spec)) =
        (schema.materialized_view.as_deref(), schema.search_index())
    else {
        return Err(RelationalError::Schema(format!(
            "{table} is not a search index"
        )));
    };
    let source =
        Arc::clone(next.schemas.get(&definition.source).ok_or_else(|| {
            RelationalError::Schema(format!("unknown table {}", definition.source))
        })?);
    let mut budget = MaintenanceBudget::new(limits, allocations, replay_access_tracker);
    let view_keys = changed_table_keys_with_allocations(changed_keys, &schema.name, allocations)?;
    search_index::init_deferred_backfill(search_index::SearchMaintenance {
        previous,
        next,
        schema: &schema,
        source: &source,
        spec,
        rebuild: true,
        view_keys,
        overflow_config,
        budget: &mut budget,
    })?;
    insert_table_name_with_allocations(touched, &schema.name, allocations)?;
    Ok(())
}

pub(super) struct BackfillChunkRequest<'a> {
    pub table: &'a str,
    pub max_rows: usize,
    pub max_work_units: usize,
}

pub(super) fn backfill_search_index_chunk(
    previous: &RelationalState,
    next: &mut RelationalState,
    request: BackfillChunkRequest<'_>,
    changed_keys: &mut BTreeMap<String, BTreeSet<RelationalKey>>,
    touched: &mut BTreeSet<String>,
    options: MaintenanceOptions<'_>,
) -> Result<(usize, bool), RelationalError> {
    let BackfillChunkRequest {
        table,
        max_rows,
        max_work_units,
    } = request;
    let MaintenanceOptions {
        limits,
        overflow_config,
        allocations,
        replay_access_tracker,
    } = options;
    let schema = Arc::clone(
        next.schemas
            .get(table)
            .ok_or_else(|| RelationalError::Schema(format!("unknown search index {table}")))?,
    );
    let (Some(definition), Some(spec)) =
        (schema.materialized_view.as_deref(), schema.search_index())
    else {
        return Err(RelationalError::Schema(format!(
            "{table} is not a search index"
        )));
    };
    let source =
        Arc::clone(next.schemas.get(&definition.source).ok_or_else(|| {
            RelationalError::Schema(format!("unknown table {}", definition.source))
        })?);
    let mut budget = MaintenanceBudget::new(limits, allocations, replay_access_tracker);
    let view_keys = changed_table_keys_with_allocations(changed_keys, &schema.name, allocations)?;
    let (rows_backfilled, completed) = search_index::backfill_chunk(
        search_index::SearchMaintenance {
            previous,
            next,
            schema: &schema,
            source: &source,
            spec,
            rebuild: true,
            view_keys,
            overflow_config,
            budget: &mut budget,
        },
        max_rows,
        max_work_units,
    )?;
    if completed {
        let mut completed_schema = schema.schema.clone();
        if let Some(view) = completed_schema.materialized_view.as_deref_mut()
            && let Some(spec) = view.search.as_mut()
        {
            spec.backfill_pending = false;
        }
        match allocations {
            Some(context) => {
                let owned_schema =
                    RelationalSchemaData::checkpoint_copy(&completed_schema, &context.work)?;
                let map_context = crate::background::CheckpointDecodeContext {
                    work: context.work.clone(),
                    memory: Default::default(),
                };
                let schema_name =
                    clone_string_with_allocations(&completed_schema.name, Some(&map_context))?;
                let mut memory = map_context.memory.into_inner();
                next._metadata_memory
                    .append_retained(&mut memory, &context.work)
                    .map_err(RelationalError::from_work)?;
                let unit = context.start_unit().map_err(RelationalError::from_work)?;
                next.schemas.insert(schema_name, owned_schema);
                next.bump_schema_epoch();
                unit.finish();
            }
            None => {
                next.schemas.insert(
                    completed_schema.name.clone(),
                    Arc::new(completed_schema.into()),
                );
                next.bump_schema_epoch();
            }
        }
        insert_table_name_with_allocations(touched, &schema.name, allocations)?;
    } else if !changed_keys
        .get(&schema.name)
        .is_none_or(BTreeSet::is_empty)
    {
        insert_table_name_with_allocations(touched, &schema.name, allocations)?;
    }
    Ok((rows_backfilled, completed))
}

pub(super) fn collect_search_index_hydration_targets(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: &BTreeMap<String, BTreeSet<RelationalKey>>,
    limits: RelationalMutationLimits,
) -> Result<Vec<SparseSearchIndexHydrationTarget>, RelationalError> {
    let mut budget = MaintenanceBudget::new(limits, None, None);
    let mut targets = Vec::new();
    for schema in next.schemas.values() {
        let (Some(definition), Some(spec)) =
            (schema.materialized_view.as_deref(), schema.search_index())
        else {
            continue;
        };
        let Some(keys) = changed_keys.get(&definition.source) else {
            continue;
        };
        let source = next
            .schemas
            .get(&definition.source)
            .ok_or_else(|| RelationalError::Corruption("search index source is absent".into()))?;
        if let Some(target) = search_index::collect_hydration_target(
            previous,
            next,
            schema,
            source,
            spec,
            keys,
            &mut budget,
        )? {
            targets.push(target);
        }
    }
    Ok(targets)
}

pub(super) fn maintain(
    previous: &RelationalState,
    next: &mut RelationalState,
    changed_keys: &mut BTreeMap<String, BTreeSet<RelationalKey>>,
    touched: &mut BTreeSet<String>,
    rebuilt_tables: &BTreeSet<String>,
    options: MaintenanceOptions<'_>,
) -> Result<(), RelationalError> {
    let MaintenanceOptions {
        limits,
        overflow_config,
        allocations,
        replay_access_tracker,
    } = options;
    let schemas = collect_results_with_allocations(
        next.schemas
            .values()
            .filter(|schema| schema.materialized_view.is_some())
            .map(|schema| Ok(Arc::clone(schema))),
        next.schemas
            .values()
            .filter(|schema| schema.materialized_view.is_some())
            .count(),
        allocations,
    )?;
    let mut budget = MaintenanceBudget::new(limits, allocations, replay_access_tracker);
    for schema in schemas {
        let definition = schema.materialized_view.as_ref().expect("view schema");
        validate_definition(next, &schema)?;
        let rebuild = rebuilt_tables.contains(&schema.name);
        let source = Arc::clone(
            next.schemas
                .get(&definition.source)
                .expect("validated source"),
        );
        let keys = if rebuild {
            let rows = &next.segments[&source.name].rows;
            // Reject known read + output costs before allocating backfill keys.
            // Filtered projections and grouped cardinalities are charged exactly
            // as they are discovered, without a second scan to estimate them.
            let outputs = if !definition.grouped() && definition.filter.is_none() {
                rows.len()
            } else if definition.grouped() && definition.group_by.is_empty() {
                1
            } else {
                usize::from(rows.len() != 0 && definition.filter.is_none())
            };
            budget.ensure_rows(rows.len().saturating_add(outputs))?;
            let mut keys = BTreeSet::new();
            for (key, _) in rows.iter() {
                budget.charge(
                    0,
                    key.0
                        .iter()
                        .map(RelationalValue::estimated_payload_bytes)
                        .sum(),
                )?;
                insert_changed_key_with_allocations(&mut keys, key, allocations)?;
            }
            keys
        } else if let Some(keys) = changed_keys.get(&source.name) {
            let mut copied = BTreeSet::new();
            for key in keys {
                insert_changed_key_with_allocations(&mut copied, key, allocations)?;
            }
            copied
        } else {
            continue;
        };
        let view_keys =
            changed_table_keys_with_allocations(changed_keys, &schema.name, allocations)?;
        if let Some(spec) = &definition.search {
            search_index::maintain(
                search_index::SearchMaintenance {
                    previous,
                    next,
                    schema: &schema,
                    source: &source,
                    spec,
                    rebuild,
                    view_keys,
                    overflow_config,
                    budget: &mut budget,
                },
                &keys,
            )?;
        } else if definition.grouped() {
            let mut deltas = BTreeMap::<RelationalKey, GroupDelta>::new();
            if rebuild && definition.group_by.is_empty() {
                budget.charge(0, GroupDelta::estimated_bytes(definition))?;
                deltas.insert(RelationalKey(Vec::new()), GroupDelta::new(definition));
            }
            for key in &keys {
                if !rebuild && let Some(row) = budget.read(previous, &source.name, key)? {
                    add_group_delta(definition, &source, &row, -1, &mut deltas, &mut budget)?;
                }
                if let Some(row) = budget.read(next, &source.name, key)? {
                    add_group_delta(definition, &source, &row, 1, &mut deltas, &mut budget)?;
                }
            }
            for (group, mut delta) in deltas {
                if !rebuild && definition.has_extrema() {
                    merge_unchanged_extrema(
                        previous,
                        definition,
                        &source,
                        &group,
                        &keys,
                        &mut delta,
                        &mut budget,
                    )?;
                }
                let key = encoded_key(&group)?;
                let old = if rebuild {
                    None
                } else {
                    budget.read(previous, &schema.name, &key)?
                };
                let row =
                    apply_group_delta(definition, &group, &key, old.as_ref(), delta, &mut budget)?;
                write_output(
                    next,
                    &schema,
                    key,
                    row,
                    view_keys,
                    overflow_config,
                    &mut budget,
                )?;
            }
        } else {
            for key in keys {
                let output_key = encoded_key(&key)?;
                let row = budget.read(next, &source.name, &key)?;
                // Evaluate errors explicitly; filter NULL is SQL UNKNOWN.
                let row = match row {
                    Some(row) if matches_filter(definition, &source, &row)? => {
                        let mut values = definition
                            .columns
                            .iter()
                            .map(|column| {
                                let MaterializedViewExpression::Column(name) = &column.expression
                                else {
                                    unreachable!("projection view")
                                };
                                budget.copy_value(value(&source, &row, name))
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        values.extend(output_key.0.iter().cloned());
                        Some(RelationalRow::new(values))
                    }
                    _ => None,
                };
                if rebuild && row.is_none() {
                    continue;
                }
                write_output(
                    next,
                    &schema,
                    output_key,
                    row,
                    view_keys,
                    overflow_config,
                    &mut budget,
                )?;
            }
        }
        insert_table_name_with_allocations(touched, &schema.name, allocations)?;
    }
    Ok(())
}

fn write_output(
    next: &mut RelationalState,
    schema: &RelationalTableSchema,
    key: RelationalKey,
    row: Option<RelationalRow>,
    changed_keys: &mut BTreeSet<RelationalKey>,
    overflow_config: RelationalOverflowConfig,
    budget: &mut MaintenanceBudget<'_>,
) -> Result<(), RelationalError> {
    budget.charge(
        1,
        key.0
            .iter()
            .map(RelationalValue::estimated_payload_bytes)
            .sum(),
    )?;
    let row = row
        .map(|mut row| {
            budget.charge(0, row.estimated_payload_bytes())?;
            validate_row(schema, &row)?;
            if let Some(context) = budget.allocations {
                row =
                    RelationalRow::reconstruct_with_allocations(&row, Some(context), |ordinal| {
                        Ok(row.values()[ordinal].as_ref())
                    })?;
            }
            overflow::externalize_row_with_allocations(
                next,
                schema,
                &mut row,
                overflow_config,
                budget.allocations,
            )?;
            Ok::<_, RelationalError>(row)
        })
        .transpose()?;
    let segment = mutable_segment_with_allocations(
        next.segments.get_mut(&schema.name).expect("view segment"),
        budget.allocations,
    )?;
    if let Some(row) = row {
        segment
            .rows
            .insert_with_allocations(key.clone(), row, budget.allocations)?;
    } else {
        if let Some(context) = budget.allocations {
            segment
                .rows
                .prepare_checkpoint_copy_for_key(&key, &context.work)?;
        }
        segment.rows.remove(&key);
    }
    insert_changed_key_with_allocations(changed_keys, &key, budget.allocations)?;
    Ok(())
}

fn value<'a>(
    source: &RelationalTableSchema,
    row: &'a RelationalRow,
    name: &str,
) -> &'a RelationalValue {
    &row.values()[source.column_position(name).expect("validated view input")]
}

fn matches_filter(
    definition: &MaterializedViewDefinition,
    source: &RelationalTableSchema,
    row: &RelationalRow,
) -> Result<bool, RelationalError> {
    definition.filter.as_ref().map_or(Ok(true), |filter| {
        Ok(predicate_truth(source, row, filter)? == Some(true))
    })
}

fn encoded_key(key: &RelationalKey) -> Result<RelationalKey, RelationalError> {
    Ok(RelationalKey(vec![RelationalValue::Bytea(
        codec::encode_relational_row_payload(&RelationalRow::new(key.0.clone()))?,
    )]))
}

struct GroupDelta {
    rows: i128,
    values: Vec<i128>,
    counts: Vec<i128>,
    extrema: Vec<RelationalValue>,
}

impl GroupDelta {
    fn estimated_bytes(definition: &MaterializedViewDefinition) -> usize {
        let extrema_bytes = if definition.has_extrema() {
            std::mem::size_of::<RelationalValue>()
        } else {
            0
        };
        definition
            .columns
            .len()
            .saturating_mul(2 * std::mem::size_of::<i128>() + extrema_bytes)
    }

    fn new(definition: &MaterializedViewDefinition) -> Self {
        let columns = definition.columns.len();
        Self {
            rows: 0,
            values: vec![0; columns],
            counts: vec![0; columns],
            extrema: if definition.has_extrema() {
                vec![RelationalValue::Null; columns]
            } else {
                Vec::new()
            },
        }
    }
}

fn add_group_delta(
    definition: &MaterializedViewDefinition,
    source: &RelationalTableSchema,
    row: &RelationalRow,
    sign: i128,
    deltas: &mut BTreeMap<RelationalKey, GroupDelta>,
    budget: &mut MaintenanceBudget<'_>,
) -> Result<(), RelationalError> {
    if !matches_filter(definition, source, row)? {
        return Ok(());
    }
    let group = RelationalKey(
        definition
            .group_by
            .iter()
            .map(|name| budget.copy_value(value(source, row, name)))
            .collect::<Result<_, _>>()?,
    );
    if !deltas.contains_key(&group) {
        budget.charge(0, GroupDelta::estimated_bytes(definition))?;
    }
    let delta = deltas
        .entry(group)
        .or_insert_with(|| GroupDelta::new(definition));
    delta.rows += sign;
    for (position, column) in definition.columns.iter().enumerate() {
        match &column.expression {
            MaterializedViewExpression::Min(input) | MaterializedViewExpression::Max(input) => {
                if sign > 0 {
                    merge_extremum(
                        &column.expression,
                        value(source, row, input),
                        &mut delta.extrema[position],
                        budget,
                    )?;
                }
            }
            MaterializedViewExpression::Column(_) => {}
            MaterializedViewExpression::Count(input) => {
                if input
                    .as_ref()
                    .is_none_or(|name| !matches!(value(source, row, name), RelationalValue::Null))
                {
                    delta.values[position] += sign;
                }
            }
            MaterializedViewExpression::Sum(input) => {
                if let RelationalValue::BigInt(number) = value(source, row, input) {
                    delta.values[position] += sign * i128::from(*number);
                    delta.counts[position] += sign;
                }
            }
        }
    }
    Ok(())
}

fn merge_extremum(
    expression: &MaterializedViewExpression,
    candidate: &RelationalValue,
    current: &mut RelationalValue,
    budget: &mut MaintenanceBudget<'_>,
) -> Result<(), RelationalError> {
    if !matches!(candidate, RelationalValue::Null)
        && (matches!(current, RelationalValue::Null)
            || if matches!(expression, MaterializedViewExpression::Min(_)) {
                candidate < current
            } else {
                candidate > current
            })
    {
        *current = budget.copy_value(candidate)?;
    }
    Ok(())
}

fn merge_unchanged_extrema(
    previous: &RelationalState,
    definition: &MaterializedViewDefinition,
    source: &RelationalTableSchema,
    group: &RelationalKey,
    changed: &BTreeSet<RelationalKey>,
    delta: &mut GroupDelta,
    budget: &mut MaintenanceBudget<'_>,
) -> Result<(), RelationalError> {
    let index = extrema_index(definition, source)?;
    let mut result = Ok(());
    // Indexes are refreshed after maintenance. Read the committed prefix and
    // exclude every changed identity; new images are already in the delta.
    let visited =
        previous.visit_index_prefix_entries(&source.name, &index.name, group, |_, key| {
            result = (|| {
                if changed.contains(key) {
                    return budget.charge(1, 0);
                }
                if let Some(row) = budget.read(previous, &source.name, key)?
                    && matches_filter(definition, source, &row)?
                {
                    for (position, column) in definition.columns.iter().enumerate() {
                        if let MaterializedViewExpression::Min(input)
                        | MaterializedViewExpression::Max(input) = &column.expression
                        {
                            merge_extremum(
                                &column.expression,
                                value(source, &row, input),
                                &mut delta.extrema[position],
                                budget,
                            )?;
                        }
                    }
                }
                Ok(())
            })();
            result.is_ok()
        });
    if visited.is_none() {
        return Err(RelationalError::Corruption(
            "materialized MIN/MAX source index is missing".into(),
        ));
    }
    result
}

fn number(value: Option<&RelationalValue>) -> i128 {
    match value {
        Some(RelationalValue::BigInt(number)) => i128::from(*number),
        _ => 0,
    }
}

fn bigint(number: i128) -> Result<RelationalValue, RelationalError> {
    i64::try_from(number)
        .map(RelationalValue::BigInt)
        .map_err(|_| RelationalError::Constraint("materialized aggregate BIGINT overflow".into()))
}

fn apply_group_delta(
    definition: &MaterializedViewDefinition,
    group: &RelationalKey,
    key: &RelationalKey,
    old: Option<&RelationalRow>,
    delta: GroupDelta,
    budget: &mut MaintenanceBudget<'_>,
) -> Result<Option<RelationalRow>, RelationalError> {
    let old_value = |position| old.and_then(|row| row.values().get(position));
    let size = definition.columns.len();
    let rows = number(old_value(size + 1)) + delta.rows;
    if rows < 0 {
        return Err(RelationalError::Corruption(
            "negative materialized group cardinality".into(),
        ));
    }
    if rows == 0 && !definition.group_by.is_empty() {
        return Ok(None);
    }
    let mut values = Vec::new();
    let mut counts = Vec::new();
    for (position, column) in definition.columns.iter().enumerate() {
        values.push(match &column.expression {
            MaterializedViewExpression::Column(input) => {
                let position = definition
                    .group_by
                    .iter()
                    .position(|name| name == input)
                    .expect("group column");
                budget.copy_value(&group.0[position])?
            }
            MaterializedViewExpression::Min(_) | MaterializedViewExpression::Max(_) => {
                budget.copy_value(&delta.extrema[position])?
            }
            MaterializedViewExpression::Count(_) => {
                bigint(number(old_value(position)) + delta.values[position])?
            }
            MaterializedViewExpression::Sum(_) => {
                let count = number(old_value(size + 2 + counts.len())) + delta.counts[position];
                if count < 0 || count > rows {
                    return Err(RelationalError::Corruption(
                        "invalid materialized SUM cardinality".into(),
                    ));
                }
                counts.push(bigint(count)?);
                if count == 0 {
                    RelationalValue::Null
                } else {
                    bigint(number(old_value(position)) + delta.values[position])?
                }
            }
        });
    }
    values.extend(key.0.iter().cloned());
    values.push(bigint(rows)?);
    values.extend(counts);
    Ok(Some(RelationalRow::new(values)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn budget() -> MaintenanceBudget<'static> {
        MaintenanceBudget::new(RelationalMutationLimits::default(), None, None)
    }

    #[test]
    fn hydration_limits_follow_explicit_maintenance_work_limits() {
        let limits = RelationalMutationLimits {
            max_rows: std::num::NonZeroUsize::new(3).unwrap(),
            max_payload_bytes: std::num::NonZeroUsize::new(4096).unwrap(),
        };
        let budget = MaintenanceBudget::new(limits, None, None);
        assert_eq!(budget.hydration.max_rows, limits.max_rows.get());
        assert_eq!(
            budget.hydration.max_compressed_bytes,
            limits.max_payload_bytes.get()
        );
        assert_eq!(
            budget.hydration.max_decompressed_bytes,
            limits.max_payload_bytes.get()
        );
        assert_eq!(
            budget.hydration.max_memory_bytes,
            limits.max_payload_bytes.get()
        );
    }

    #[test]
    fn default_row_budget_admits_projection_backfill_and_still_bounds_total_work() {
        let mut budget = budget();
        // Model source reads and projection outputs without allocating a large
        // table merely to cross the former 100,000-unit admission threshold.
        budget.ensure_rows(120_000).unwrap();
        budget.charge(60_000, 0).unwrap();
        budget.charge(60_000, 0).unwrap();
        budget.ensure_rows(130_000).unwrap();
        budget.charge(130_000, 0).unwrap();
        assert!(matches!(
            budget.ensure_rows(1),
            Err(RelationalError::Admission(_))
        ));
        assert!(matches!(
            budget.charge(1, 0),
            Err(RelationalError::Admission(_))
        ));
    }

    #[test]
    fn default_payload_budget_admits_cumulative_copies_and_still_bounds_total_work() {
        let mut budget = budget();
        budget.charge(0, 24 * 1024 * 1024).unwrap();
        budget.charge(0, 24 * 1024 * 1024).unwrap();
        budget.charge(0, 16 * 1024 * 1024).unwrap();
        assert!(matches!(
            budget.charge(0, 1),
            Err(RelationalError::Admission(_))
        ));
    }
}
