// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Complete source capture under the existing registered Consumer publication.

use super::*;
use crate::{
    Database, QueryStreamOptions, SearchIndex, SearchProjectionConsumer,
    SearchProjectionConsumerError, SearchProjectionConsumerId, SearchProjectionConsumerOptions,
};
use hawdb_core::{PropertyType, RuntimeMemoryReservation, RuntimeTaskContext, TableKind, Value};
use hawdb_executor::{QueryMemoryAccount, QueryMemoryClass, QueryMemoryLease, QueryMemoryLedger};
use hawdb_search::consumer::RegisteredConsumerLimits;
use hawdb_search::SearchDocument;
use hawdb_storage::relational::RelationalScalarType;
use hawdb_storage::store::{
    ProjectionFeedError, ProjectionFeedLimits, ProjectionFeedResource, ProjectionFullSourceItem,
    ProjectionFullSourceLimits,
};
use std::collections::BTreeMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::Path;

#[cfg(all(test, feature = "vector-search"))]
mod tests;

mod incremental;
pub use incremental::VectorIndexUpdateReport;

#[derive(Debug, Clone)]
pub struct VectorIndexBuildOptions {
    pub distance: VectorDistance,
    pub backend: VectorIndexBackend,
    /// Private source mapping and resident producer envelope, separately funded
    /// from the Consumer publication and retained-reader envelopes.
    /// A larger explicit envelope also raises canonical publication admission;
    /// publication remains a separate host charge and honors the task ceiling.
    /// A rebuild or catch-up also opens the new generation within this budget,
    /// which at 100,000 rows of 768 dimensions takes about 164 MB.
    pub memory_bytes: NonZeroUsize,
    pub max_documents: NonZeroUsize,
    pub max_row_payload_bytes: NonZeroUsize,
    /// Published size of one index generation, which also bounds any single
    /// artifact and the build's temporary files. A set value is applied as
    /// given. When `None`, the limit is at least 256 MiB and grows with the
    /// index: create and rebuild size it from the rows (at most
    /// `max_documents`) and the dimension, catch-up allows twice the current
    /// generation, and rebuild takes the larger of the two. Reopening needs
    /// none. Older HawDB versions cannot open an index above 256 MiB.
    pub max_generation_bytes: Option<NonZeroU64>,
    pub source: ProjectionFullSourceLimits,
    /// Source scan limits. `None` derives work and item limits from
    /// `max_documents`; see [`Self::feed_limits`].
    pub feed: Option<ProjectionFeedLimits>,
    pub task: RuntimeTaskContext,
}

impl Default for VectorIndexBuildOptions {
    fn default() -> Self {
        Self {
            distance: VectorDistance::Cosine,
            backend: VectorIndexBackend::default(),
            memory_bytes: NonZeroUsize::new(32 << 20).unwrap(),
            max_documents: NonZeroUsize::new(100_000).unwrap(),
            max_row_payload_bytes: NonZeroUsize::new(1 << 20).unwrap(),
            max_generation_bytes: None,
            source: ProjectionFullSourceLimits::default(),
            feed: None,
            task: RuntimeTaskContext::default(),
        }
    }
}

fn default_generation_bytes() -> NonZeroU64 {
    RegisteredConsumerLimits::default().generation_bytes
}

/// What catch-up allows when the caller sets no limit.
fn grown_generation_bytes(published: u64) -> NonZeroU64 {
    default_generation_bytes()
        .max(NonZeroU64::new(published.saturating_mul(2)).unwrap_or(NonZeroU64::MIN))
}

/// Say where an exceeded generation limit came from.
fn name_generation_limit(error: VectorIndexBuildError, derived: bool) -> VectorIndexBuildError {
    let annotate = |error: HawDBError| match error {
        HawDBError::ResourceBudgetExceeded(mut budget)
            if budget.budget_option
                == hawdb_core::ResourceBudgetOption::VectorIndexBuildOptionsMaxGenerationBytes =>
        {
            budget.message = format!(
                "{} (the limit of {} bytes was {})",
                budget.message,
                budget.budget,
                if derived {
                    "derived because the option is unset"
                } else {
                    "set by the caller"
                }
            );
            HawDBError::ResourceBudgetExceeded(budget)
        }
        error => error,
    };
    match error {
        VectorIndexBuildError::Query(error) => VectorIndexBuildError::Query(annotate(error)),
        VectorIndexBuildError::Consumer(SearchProjectionConsumerError::Database(error)) => {
            VectorIndexBuildError::Consumer(SearchProjectionConsumerError::Database(annotate(
                error,
            )))
        }
        error => error,
    }
}

#[derive(Debug)]
pub enum VectorIndexBuildError {
    Consumer(SearchProjectionConsumerError),
    Source(ProjectionFeedError),
    Query(HawDBError),
    Admission(hawdb_qos::RuntimeAdmissionError),
}
impl std::fmt::Display for VectorIndexBuildError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Consumer(error) => error.fmt(formatter),
            Self::Source(error) => {
                error.fmt(formatter)?;
                match error {
                    ProjectionFeedError::BudgetExceeded(resource)
                    | ProjectionFeedError::StepTooSmall(resource) => {
                        let field = match resource {
                            ProjectionFeedResource::Work => "work",
                            ProjectionFeedResource::Items => "items",
                            ProjectionFeedResource::Bytes => "bytes",
                        };
                        write!(formatter, "; raise VectorIndexBuildOptions.feed.{field}")
                    }
                    _ => Ok(()),
                }
            }
            Self::Query(error) => error.fmt(formatter),
            Self::Admission(error) => error.fmt(formatter),
        }
    }
}
impl std::error::Error for VectorIndexBuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Consumer(error) => error,
            Self::Source(error) => error,
            Self::Query(error) => error,
            Self::Admission(error) => error,
        })
    }
}
impl From<HawDBError> for VectorIndexBuildError {
    fn from(error: HawDBError) -> Self {
        Self::Query(error)
    }
}
impl From<ProjectionFeedError> for VectorIndexBuildError {
    fn from(error: ProjectionFeedError) -> Self {
        Self::Source(error)
    }
}

impl Database {
    /// Build one declared field from a complete pinned canonical source and
    /// publish it through the registered Consumer's existing native selector.
    pub fn create_vector_index(
        &mut self,
        name: &str,
        field: &VectorIndexField,
        destination: impl AsRef<Path>,
        consumer_options: SearchProjectionConsumerOptions,
        mut build: VectorIndexBuildOptions,
    ) -> std::result::Result<SearchProjectionConsumer, VectorIndexBuildError> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::VectorSearch)?;
        build.bind_memory_limit()?;
        let derived = build.max_generation_bytes.is_none();
        if derived && let Some((rows, dimension)) = self.vector_source_size(field)? {
            build.max_generation_bytes = Some(build.estimated_generation_bytes(rows, dimension));
        }
        let id = SearchProjectionConsumerId::new(name)?;
        let mut input_error = None;
        // Keep the producer envelope after initialization through checkpoint,
        // installation and publication, until the admitted reader owns the data.
        let mut producer_memory = None;
        let limits = build.publication_limits();
        let result = self.create_consumer_with_initializer::<
            { hawdb_search::projection_consumer::MAX_CONSUMERS }, _
        >(id, destination.as_ref(), consumer_options, build.task.clone(), crate::api::search_projection_consumer::ConsumerProducer { projector: hawdb_search::consumer::RegisteredConsumerProjector::CanonicalVectorField, limits }, |source, index, permit| {
            let mapped = (|| {
                producer_memory = Some(permit.reserve_retained_memory(build.memory_bytes.get() as u64)
                    .map_err(VectorIndexBuildError::Admission)?);
                build_source(source, index, name, field, &build, None)
            })();
            mapped.map_err(|error| {
                // Retain the typed input failure across the generic initializer
                // callback and its original-custody cleanup.
                input_error = Some(error);
                HawDBError::Execution("vector index source construction failed".into())
            })
        });
        drop(producer_memory);
        let consumer = match input_error {
            Some(error) => Err(error),
            None => result.map_err(VectorIndexBuildError::Consumer),
        }
        .map_err(|error| name_generation_limit(error, derived))?;
        self.note_reopen_memory(&consumer);
        Ok(consumer)
    }

    /// Rebuild the same target and algorithm from a complete current snapshot.
    /// Deletes, updates and transitions to NULL are reflected in the successor;
    /// previously bound read domains retain their own source and generation.
    /// Retryable pre-effect admission and `BranchBusy` handling follow
    /// [`Self::catch_up_vector_index`]; an uncertain publication requires
    /// Consumer recovery, never an unconditional rebuild retry.
    pub fn rebuild_vector_index(
        &mut self,
        consumer: &mut SearchProjectionConsumer,
        mut build: VectorIndexBuildOptions,
    ) -> std::result::Result<(), VectorIndexBuildError> {
        let scope = build.task.clone();
        let derived = build.max_generation_bytes.is_none();
        hawdb_storage::branch_project::with_catalog_lock_wait(Some(&scope), || {
            self.ensure_runtime_capability(hawdb_core::RuntimeCapability::VectorSearch)?;
            build.bind_memory_limit()?;
            if derived
                && let Some(previous) = consumer.vector_index_descriptor()?
                && let Some((rows, dimension)) =
                    self.vector_source_size(&VectorIndexField::from_target(previous.target()))?
            {
                let published = consumer.projection().published_generation_bytes()?;
                build.max_generation_bytes = Some(
                    build
                        .estimated_generation_bytes(rows, dimension)
                        .max(grown_generation_bytes(published)),
                );
            }
            let mut input_error = None;
            let mut producer_memory = None;
            let mut admission_error = None;
            let result = self.rebuild_consumer_with_initializer(
                consumer,
                build.task.clone(),
                build.publication_limits(),
                &mut admission_error,
                |source, index, permit, previous| {
                    let mapped = (|| {
                        producer_memory = Some(
                            permit
                                .reserve_retained_memory(build.memory_bytes.get() as u64)
                                .map_err(VectorIndexBuildError::Admission)?,
                        );
                        let definition = previous;
                        let field = VectorIndexField::from_target(definition.target());
                        build_source(
                            source,
                            index,
                            definition.name(),
                            &field,
                            &build,
                            Some(definition),
                        )
                    })();
                    mapped.map_err(|error| {
                        input_error = Some(error);
                        HawDBError::Execution("vector index source reconstruction failed".into())
                    })
                },
            );
            drop(producer_memory);
            match (input_error, admission_error) {
                (Some(error), _) => Err(error),
                (None, Some(error)) => Err(VectorIndexBuildError::Admission(error)),
                (None, None) => result.map_err(VectorIndexBuildError::Consumer),
            }
            .map_err(|error| name_generation_limit(error, derived))?;
            self.note_reopen_memory(consumer);
            Ok(())
        })
    }

    /// Rows and dimension of the indexed field, when the target resolves. An
    /// unresolved target is left for the build to report.
    fn vector_source_size(
        &self,
        field: &VectorIndexField,
    ) -> std::result::Result<Option<(usize, u32)>, VectorIndexBuildError> {
        let runtime = self.runtime.get()?;
        Ok(match field {
            VectorIndexField::SqlColumn { table, column } => {
                let state = runtime.store.relational_state();
                state.table_schema(table).and_then(|schema| {
                    schema
                        .columns
                        .iter()
                        .find(|field| &field.name == column)
                        .and_then(|field| match field.scalar_type {
                            RelationalScalarType::Vector(dimension) => {
                                Some((state.row_count(table), dimension.get()))
                            }
                            _ => None,
                        })
                })
            }
            VectorIndexField::NodeProperty { table, property } => {
                let catalog = &runtime.catalog;
                catalog
                    .table_id(TableKind::Node, table)
                    .and_then(|table_id| catalog.property_descriptor_id(table_id, property))
                    .and_then(|id| catalog.property_descriptor(id))
                    .and_then(|field| match field.value_type {
                        PropertyType::Vector(dimension) => catalog.label_id(table).map(|label| {
                            (
                                runtime.store.node_count_for_label(Some(label)),
                                dimension.get(),
                            )
                        }),
                        _ => None,
                    })
            }
        })
    }
}

fn build_source(
    source: &mut DatabaseReadTransaction,
    index: &mut SearchIndex,
    name: &str,
    field: &VectorIndexField,
    options: &VectorIndexBuildOptions,
    previous: Option<&VectorIndexDescriptor>,
) -> std::result::Result<(), VectorIndexBuildError> {
    let ledger = QueryMemoryLedger::new(options.memory_bytes);
    let account = ledger.account(
        QueryMemoryClass::BlockingState,
        "vector index source",
        options.memory_bytes,
    );
    let metadata_bytes = add(
        options.source.metadata_bytes.get(),
        hawdb_core::vector_index::MAX_VECTOR_INDEX_DESCRIPTOR_BYTES * 2,
    )?;
    let _metadata = build_memory(
        account.reserve(metadata_bytes),
        metadata_bytes,
        &account,
        options,
    )?;
    let binding = source.resolve_vector_index(name, field, options.distance, options.backend)?;
    if let Some(previous) = previous
        && (binding.target() != previous.target()
            || binding.dimension() != previous.dimension()
            || binding.distance() != previous.distance()
            || binding.backend() != previous.backend())
    {
        return Err(
            invalid("rebuild cannot change the target identity, dimension or algorithm").into(),
        );
    }
    let hydration_bytes = bound_hydration_memory(source, &binding, options)?;
    let (statement, _statement_memory) = source_statement(source, &binding, &account)?;
    index.bind_vector_index(binding.clone())?;
    let mut documents = DocumentMemory {
        lease: account.reserve(0)?,
        account: &account,
    };
    let mut count = 0usize;
    // Field completeness excludes unrelated schema and data domains.
    let (labels, tables) = match binding.target() {
        VectorIndexTarget::NodeProperty { table, .. } => {
            let label = source.catalog.label_id(table).ok_or_else(|| {
                invalid("vector index label is absent from the canonical catalog")
            })?;
            (vec![label], Vec::new())
        }
        VectorIndexTarget::Relational { table, .. } => (Vec::new(), vec![table.clone()]),
    };
    let mut cursor = source.store.capture_projection_source_domains(
        options.feed_limits(),
        options.source,
        options.task.clone(),
        Some(labels),
        Some(tables),
    )?;
    let row_bytes = add(
        options
            .max_row_payload_bytes
            .get()
            .checked_mul(2)
            .ok_or_else(overflow)?,
        add(
            options
                .source
                .key_bytes
                .get()
                .checked_mul(16)
                .ok_or_else(overflow)?,
            4096,
        )?,
    )?;
    while !cursor.is_complete() {
        cursor.visit_next(options.feed_limits(), |item| {
            checkpoint(&options.task)?;
            let applicable = match (binding.target(), item) {
                (
                    VectorIndexTarget::NodeProperty { .. },
                    ProjectionFullSourceItem::GraphNodeCandidate { .. },
                ) => true,
                (
                    VectorIndexTarget::Relational { table: target, .. },
                    ProjectionFullSourceItem::RelationalKey { table, .. },
                ) => target == table,
                _ => false,
            };
            if !applicable {
                return Ok(());
            }
            let _row_memory =
                build_memory(account.reserve(row_bytes), row_bytes, &account, options)?;
            if let Some(required) = hydration_bytes {
                require_hydration_memory(required, &account, options)?;
            }
            let task = options
                .task
                .clone()
                .with_memory_reservation(RuntimeMemoryReservation::new(
                    account.available_bytes() as u64,
                    options.max_row_payload_bytes.get() as u64,
                ));
            let limits = QueryStreamOptions {
                max_rows: Some(1),
                max_payload_bytes: Some(options.max_row_payload_bytes.get()),
            };
            match item {
                ProjectionFullSourceItem::GraphNodeCandidate { node_id } => {
                    let node = i64::try_from(node_id)
                        .map_err(|_| invalid("node ID exceeds query integer range"))?;
                    let parameters = BTreeMap::from([("node".into(), Value::Int(node))]);
                    source.query_with_params_streaming_context(
                        &statement,
                        &parameters,
                        limits,
                        &task,
                        |row| {
                            append(
                                index,
                                row.get("embedding"),
                                &format!("n:{node_id:016x}"),
                                &binding,
                                options,
                                &mut documents,
                                &mut count,
                            )
                        },
                    )?;
                }
                ProjectionFullSourceItem::RelationalKey { key, .. } => {
                    let encoded = hawdb_storage::relational::encode_relational_primary_key(key)
                        .map_err(|error| HawDBError::Storage(error.to_string()))?;
                    let mut id = String::with_capacity(add(
                        2,
                        encoded.len().checked_mul(2).ok_or_else(overflow)?,
                    )?);
                    id.push_str("r:");
                    use std::fmt::Write;
                    for byte in encoded {
                        write!(&mut id, "{byte:02x}").expect("String write");
                    }
                    let parameters = key
                        .0
                        .iter()
                        .map(super::super::relational_value_to_query_value)
                        .collect::<Result<Vec<_>>>()?;
                    let result = source.query_sql_with_params_options_context(
                        &statement,
                        &parameters,
                        limits,
                        &task,
                    )?;
                    if result.rows.len() != 1 {
                        return Err(HawDBError::StorageIntegrity(
                            "canonical primary key failed to hydrate its vector row".into(),
                        ));
                    }
                    append(
                        index,
                        result.rows[0].get("embedding"),
                        &id,
                        &binding,
                        options,
                        &mut documents,
                        &mut count,
                    )?;
                }
                _ => unreachable!("source kind was checked before hydration"),
            }
            Ok(())
        })?;
    }
    cursor.finish()?;
    index.finish_canonical_vector_source(source.commit_epoch(), None, Vec::new())?;
    Ok(())
}

/// Retained document charges and the account that bounds them.
struct DocumentMemory<'a> {
    lease: QueryMemoryLease,
    account: &'a QueryMemoryAccount,
}

fn append(
    index: &mut SearchIndex,
    value: Option<&Value>,
    id: &str,
    binding: &VectorIndexDescriptor,
    options: &VectorIndexBuildOptions,
    memory: &mut DocumentMemory<'_>,
    count: &mut usize,
) -> Result<()> {
    let vector = match value {
        Some(Value::Null) => return Ok(()),
        Some(Value::Vector(vector)) if vector.dimension() == binding.dimension() => vector,
        _ => {
            return Err(HawDBError::StorageIntegrity(
                "vector source differs from its declared field".into(),
            ))
        }
    };
    binding
        .distance()
        .distance_with_work(vector.as_ref(), vector.as_ref(), || {
            checkpoint(&options.task)
        })?;
    if *count == options.max_documents.get() {
        return Err(hawdb_core::ResourceBudgetError {
            resource: hawdb_core::ResourceBudgetKind::MetadataEntries,
            scope: hawdb_core::ResourceBudgetScope::Operator,
            owner: "vector index documents".into(),
            memory_class: None,
            requested: 1,
            used: *count as u64,
            budget: options.max_documents.get() as u64,
            budget_option: hawdb_core::ResourceBudgetOption::VectorIndexBuildOptionsMaxDocuments,
            message: "complete vector source exceeds document admission".into(),
            retryable: false,
        }
        .into());
    }
    // Conservative B-tree node/split allowance plus actual retained payloads.
    let bytes = add(2048, add(id.len(), vector.encoded().len())?)?;
    build_memory(memory.lease.grow(bytes), bytes, memory.account, options)?;
    let embedding = vector.as_ref().coordinates().collect();
    index.upsert(SearchDocument {
        id: id.into(),
        title: String::new(),
        content: String::new(),
        embedding: Some(embedding),
        metadata: BTreeMap::new(),
    })?;
    *count += 1;
    Ok(())
}

fn source_statement(
    source: &DatabaseReadTransaction,
    binding: &VectorIndexDescriptor,
    account: &QueryMemoryAccount,
) -> Result<(String, QueryMemoryLease)> {
    let (table, field) = match binding.target() {
        VectorIndexTarget::Relational { table, column, .. } => (table, column),
        VectorIndexTarget::NodeProperty {
            table, property, ..
        } => (table, property),
    };
    let mut size = add(
        256,
        add(table.len(), field.len())?
            .checked_mul(2)
            .ok_or_else(overflow)?,
    )?;
    let schema = match binding.target() {
        VectorIndexTarget::Relational { .. } => Some(
            source
                .store
                .relational_state()
                .table_schema(table)
                .ok_or_else(|| invalid("bound relational table disappeared"))?,
        ),
        _ => None,
    };
    if let Some(schema) = schema {
        for key in &schema.primary_key {
            size = add(
                size,
                add(32, key.len().checked_mul(2).ok_or_else(overflow)?)?,
            )?;
        }
    }
    let memory = account.reserve(size.checked_mul(3).ok_or_else(overflow)?)?;
    let mut statement = String::with_capacity(size);
    use std::fmt::Write;
    if let Some(schema) = schema {
        write!(
            &mut statement,
            "SELECT {} AS embedding FROM {} WHERE ",
            sql_name(field),
            sql_name(table)
        )
        .expect("String write");
        for (ordinal, key) in schema.primary_key.iter().enumerate() {
            if ordinal != 0 {
                statement.push_str(" AND ");
            }
            write!(&mut statement, "{} = ${}", sql_name(key), ordinal + 1).expect("String write");
        }
    } else {
        write!(
            &mut statement,
            "MATCH (n:{}) WHERE id(n) = $node RETURN n.{} AS embedding",
            cypher_name(table)?,
            cypher_name(field)?
        )
        .expect("String write");
    }
    if statement.len() > size {
        return Err(overflow());
    }
    Ok((statement, memory))
}

/// Relational hydration reads one row by primary key. Bound its batch ceiling by
/// the row payload limit, otherwise admission asks the build budget for the
/// general query ceiling on every row. Returns the bytes admission will require.
/// Graph node queries have no such up-front admission, so they are left alone.
fn bound_hydration_memory(
    source: &mut DatabaseReadTransaction,
    binding: &VectorIndexDescriptor,
    options: &VectorIndexBuildOptions,
) -> Result<Option<usize>> {
    if !matches!(binding.target(), VectorIndexTarget::Relational { .. }) {
        return Ok(None);
    }
    let bytes = add(
        options
            .max_row_payload_bytes
            .get()
            .checked_mul(2)
            .ok_or_else(overflow)?,
        64 << 10,
    )?;
    let batch = &mut source.config.execution_memory.batch_payload_bytes;
    *batch = (*batch).min(NonZeroUsize::new(bytes).ok_or_else(overflow)?);
    Ok(Some(batch.get()))
}

/// Report exhaustion of the build budget by the option that raises it.
fn build_memory<T>(
    result: Result<T>,
    requested: usize,
    account: &QueryMemoryAccount,
    options: &VectorIndexBuildOptions,
) -> Result<T> {
    result.map_err(|error| match error {
        HawDBError::ResourceBudgetExceeded(_) => {
            build_memory_exhausted(requested, account, options)
        }
        other => other,
    })
}

fn require_hydration_memory(
    required: usize,
    account: &QueryMemoryAccount,
    options: &VectorIndexBuildOptions,
) -> Result<()> {
    if account.available_bytes() < required {
        return Err(build_memory_exhausted(required, account, options));
    }
    Ok(())
}

fn build_memory_exhausted(
    requested: usize,
    account: &QueryMemoryAccount,
    options: &VectorIndexBuildOptions,
) -> HawDBError {
    let budget = options.memory_bytes.get();
    hawdb_core::ResourceBudgetError {
        resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
        scope: hawdb_core::ResourceBudgetScope::Operator,
        owner: "vector index build".into(),
        memory_class: None,
        requested: requested as u64,
        used: budget.saturating_sub(account.available_bytes()) as u64,
        budget: budget as u64,
        budget_option: hawdb_core::ResourceBudgetOption::VectorIndexBuildOptionsMemoryBytes,
        message: "build memory is exhausted; raise VectorIndexBuildOptions.memory_bytes".into(),
        retryable: false,
    }
    .into()
}

fn sql_name(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
fn cypher_name(name: &str) -> Result<&str> {
    let mut characters = name.chars();
    if !characters
        .next()
        .is_some_and(|ch| ch == '_' || ch.is_ascii_alphabetic())
        || !characters.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
    {
        return Err(invalid(
            "target name cannot be expressed by the Cypher identifier grammar",
        ));
    }
    Ok(name)
}
fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(overflow)
}
fn overflow() -> HawDBError {
    HawDBError::Execution("vector source admission size overflow".into())
}
fn checkpoint(task: &RuntimeTaskContext) -> Result<()> {
    task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)
}

impl VectorIndexBuildOptions {
    /// The scan limits in effect: `feed` when set, otherwise work and items
    /// sized for `max_documents`. A scan visits every row of the indexed
    /// table, so a table with many more rows than indexed documents (rows
    /// with a null vector) needs an explicit `feed`.
    pub fn feed_limits(&self) -> ProjectionFeedLimits {
        self.feed.unwrap_or_else(|| {
            let floor = NonZeroUsize::new(1_000_000).unwrap();
            let sized = |per_document| self.max_documents.saturating_mul(per_document).max(floor);
            ProjectionFeedLimits {
                // A row costs about 2 + log2(rows) + key columns work units.
                work: sized(NonZeroUsize::new(64).unwrap()),
                items: sized(NonZeroUsize::new(2).unwrap()),
                bytes: NonZeroUsize::new(64 << 20).unwrap(),
            }
        })
    }

    fn publication_limits(&self) -> RegisteredConsumerLimits {
        let limits = RegisteredConsumerLimits::default();
        match self.max_generation_bytes {
            Some(bytes) => limits.with_generation_bytes(bytes),
            None => limits,
        }
    }

    /// The limit for an index of up to `rows` vectors of `dimension` when the
    /// caller set none: twice an estimate of its size, at least the default.
    /// An index at 128 to 1536 dimensions with integer keys needed 4.4 to 7.2
    /// bytes per dimension and row when measured.
    fn estimated_generation_bytes(&self, rows: usize, dimension: u32) -> NonZeroU64 {
        let rows = match rows {
            0 => self.max_documents.get(),
            rows => rows.min(self.max_documents.get()),
        };
        let per_row = u64::from(dimension).saturating_mul(5).saturating_add(512);
        default_generation_bytes().max(
            NonZeroU64::new((rows as u64).saturating_mul(per_row).saturating_mul(2))
                .unwrap_or(NonZeroU64::MIN),
        )
    }

    fn bind_memory_limit(&mut self) -> Result<()> {
        if self.task.has_resource_controllers() {
            return Err(HawDBError::Semantic(
                "vector index build requires an unbound task".into(),
            ));
        }
        let requested = RuntimeMemoryReservation::new(
            self.memory_bytes.get() as u64,
            self.memory_bytes.get() as u64,
        );
        let effective = self
            .task
            .memory_reservation()
            .map_or(requested, |parent| requested.intersect(parent));
        self.memory_bytes =
            NonZeroUsize::new(usize::try_from(effective.memory_bytes()).map_err(|_| overflow())?)
                .ok_or_else(|| HawDBError::Semantic("vector build has no working memory".into()))?;
        self.task = self.task.clone().with_memory_reservation(effective);
        Ok(())
    }
}
