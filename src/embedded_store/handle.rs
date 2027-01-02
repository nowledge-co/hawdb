// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Original embedded owner, read publications and maintenance admission.

use super::*;
mod projection_query;
pub use projection_query::*;

/// Read-only observations of reclamation debt and retained data.
/// Categories can overlap and must not be summed as free space.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReclaimableStorageInventory {
    /// Obsolete generation scan. May include pinned files and failed removals.
    pub obsolete_graph_generation_bytes: u64,
    /// Pending physical generation reclamation bytes reported by storage pressure.
    pub pending_graph_generation_reclamation_bytes: u64,
    /// Pending immutable objects may still have readers or need a fresh reachability check.
    pub pending_object_reclamation_bytes: u64,
    /// Commit-epoch lag of the oldest active reader pinning obsolete generations (`0` when none).
    pub oldest_reader_lag: u64,
    /// Previous out-of-core search generation retention state (`None` without
    /// incremental search maintenance).
    pub search_previous_retention: Option<crate::search::projection_recovery::PreviousRetention>,
    /// Retained WAL-doctor quarantine audit bytes under the project root.
    /// Quarantine files are operator evidence and are never removed by
    /// [`EmbeddedStoreHandle::reclaim_storage_space`].
    pub doctor_quarantine_bytes: u64,
    /// Latest observed disk-capacity snapshot when `DiskCapacityPolicy` is configured.
    pub disk_capacity: Option<crate::DiskCapacitySnapshot>,
}

impl ReclaimableStorageInventory {
    /// Bytes selected for deletion by the last generation sweep but left
    /// for retry. That sweep already applied physical pins and retention.
    /// The obsolete scan overlaps this debt, object backlog may include
    /// readers, and previous search files still require verification.
    /// This is a retry estimate, not guaranteed free space.
    pub fn estimated_reclaimable_bytes(&self) -> u64 {
        self.pending_graph_generation_reclamation_bytes
    }
}

/// Result of [`EmbeddedStoreHandle::reclaim_storage_space`], combining
/// zero-WAL-allocation graph/branch reclamation, obsolete physical generation
/// retry reclamation, deferred search-projection cleanup, and previous
/// search-generation verification/reclamation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EmbeddedStorageReclamationReport {
    pub branch: crate::BranchReclamationReport,
    /// Bytes unlinked by retrying obsolete physical graph generation and
    /// superseded branch-WAL reclamation without writing WAL records.
    pub graph_generation_reclaimed_bytes: u64,
    pub search_cleanup: Option<crate::SearchProjectionCleanupReport>,
    pub search_previous: Option<crate::search::projection_recovery::PreviousReclaim>,
    pub disk_capacity: Option<crate::DiskCapacitySnapshot>,
}

impl EmbeddedStorageReclamationReport {
    /// Total bytes directly reported as reclaimed by branch/object reclamation,
    /// obsolete physical generation reclamation, and previous search-generation
    /// reclamation.
    pub fn reclaimed_bytes(&self) -> u64 {
        let search_previous_bytes = match &self.search_previous {
            Some(crate::search::projection_recovery::PreviousReclaim::Reclaimed {
                reclaimed_bytes,
                ..
            }) => *reclaimed_bytes,
            _ => 0,
        };
        self.branch
            .reclaimed_bytes
            .saturating_add(self.graph_generation_reclaimed_bytes)
            .saturating_add(search_previous_bytes)
    }
}

fn sum_quarantine_dir_bytes(directory: &Path) -> Result<u64> {
    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::Unsupported
            ) =>
        {
            return Ok(0);
        }
        Err(error) => return Err(error.into()),
    };
    let mut total = 0u64;
    for entry in entries {
        let entry = entry?;
        match entry.metadata() {
            Ok(metadata) if metadata.is_file() => {
                total = total.saturating_add(metadata.len());
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(total)
}

fn doctor_quarantine_bytes_for_root(root: &Path) -> Result<u64> {
    let mut total = sum_quarantine_dir_bytes(&root.join("doctor").join("quarantine"))?;
    let branches_dir = root.join("branches");
    let entries = match std::fs::read_dir(&branches_dir) {
        Ok(entries) => entries,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::Unsupported
            ) =>
        {
            return Ok(total);
        }
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        if entry
            .file_type()
            .map(|file_type| file_type.is_dir())
            .unwrap_or(false)
        {
            let branch_quarantine = entry.path().join("doctor").join("quarantine");
            total = total.saturating_add(sum_quarantine_dir_bytes(&branch_quarantine)?);
        }
    }
    Ok(total)
}

#[derive(Debug, Clone)]
pub struct EmbeddedStoreHandle {
    pub(super) inner: Arc<crate::DatabasePublicationOwner<EmbeddedStore>>,
    pub(super) concurrent: crate::ConcurrentDatabase,
    pub(super) published_read: Arc<RwLock<Option<PublishedCanonicalRead>>>,
    // One-way: a failed or panicking write guard sets this and leaves the
    // last-good publication untouched, so readers fail closed instead of
    // silently serving pre-write state. Mirrors CommitGuard's poison flag.
    pub(super) read_publication_failed: Arc<AtomicBool>,
    // Held by one schema migration apply at a time, across every clone, so a
    // concurrent apply is refused at once instead of timing out on the
    // database lease.
    pub(super) system_schema_apply: Arc<Mutex<()>>,
    pub(super) batch_publish_enabled: bool,
    // Per-handle test hook shared across clones of this EmbeddedStoreHandle
    // only, so concurrent checkpoints on unrelated handles never observe or
    // consume another test's hook.
    #[cfg(test)]
    pub(super) off_lock_checkpoint_after_prepare_hook: Arc<OffLockAfterPrepareHookSlot>,
}

#[cfg(test)]
#[derive(Default)]
pub(super) struct OffLockAfterPrepareHookSlot(Mutex<Option<Box<dyn FnOnce() + Send>>>);

#[cfg(test)]
impl std::fmt::Debug for OffLockAfterPrepareHookSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OffLockAfterPrepareHookSlot").finish()
    }
}

#[derive(Debug)]
pub(super) struct PublishedCanonicalRead {
    pub(super) instance_identity: crate::DatabaseInstanceIdentity,
    pub(super) view: Arc<crate::api::PublishedConcurrentRead>,
    pub(super) governor: RuntimeGovernor,
    pub(super) mode: GraphMode,
    // The publication funds the generation it holds: pinning it reserves
    // nothing new; leases that outlive it are charged when it is retired.
    pub(super) search_projection: Option<PublishedSearchProjection>,
    pub(super) external_seed_io_slots: usize,
}

impl PublishedCanonicalRead {
    pub(super) fn capture(store: &EmbeddedStore) -> Result<Self> {
        Ok(Self {
            instance_identity: store.graph.database().instance_identity()?,
            view: Arc::new(crate::api::PublishedConcurrentRead::capture(
                store.graph.database(),
            )?),
            governor: store.graph.runtime_governor().clone(),
            mode: store.graph.mode,
            search_projection: store
                .active_search_projection
                .as_ref()
                .map(ActiveSearchProjection::publish),
            external_seed_io_slots: store.external_seed_io_slots(),
        })
    }
}

pub(super) struct EmbeddedStoreWriteGuard<'a> {
    pub(super) store: crate::api::publication::DatabasePublicationWriteGuard<'a, EmbeddedStore>,
    pub(super) _exclusive: Option<crate::api::ExclusiveDatabaseLease>,
    pub(super) retired: Option<PublishedCanonicalRead>,
    pub(super) published: &'a RwLock<Option<PublishedCanonicalRead>>,
    pub(super) read_publication_failed: &'a AtomicBool,
    pub(super) dirty: bool,
}

impl std::ops::Deref for EmbeddedStoreWriteGuard<'_> {
    type Target = EmbeddedStore;

    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

impl std::ops::DerefMut for EmbeddedStoreWriteGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.dirty = true;
        &mut self.store
    }
}

impl Drop for EmbeddedStoreWriteGuard<'_> {
    fn drop(&mut self) {
        // A panicking writer or a failed capture must never overwrite the
        // last known-good publication with an empty or stale one. Record the
        // failure so readers fail closed instead of silently serving
        // pre-write state; the committed write itself is not undone.
        if std::thread::panicking() {
            self.read_publication_failed.store(true, Ordering::Release);
            return;
        }
        if !self.dirty {
            return;
        }
        if self.read_publication_failed.load(Ordering::Acquire) {
            return;
        }
        // Capture before publication and before releasing the writer guard.
        // Refresh even when a checkpoint changes only the physical generation.
        let next = match PublishedCanonicalRead::capture(&self.store) {
            Ok(next) => next,
            Err(_) => {
                self.read_publication_failed.store(true, Ordering::Release);
                return;
            }
        };
        let new_resident_generation = match &next.search_projection {
            Some(PublishedSearchProjection::Resident(published)) => {
                Some(published.snapshot().page_generation())
            }
            _ => None,
        };
        let (retired, previous_resident_generation, governor) = {
            let mut published = self
                .published
                .write()
                .unwrap_or_else(|error| error.into_inner());
            let previous =
                published
                    .as_ref()
                    .and_then(|current| match &current.search_projection {
                        Some(PublishedSearchProjection::Resident(published)) => {
                            Some(published.snapshot().page_generation())
                        }
                        _ => None,
                    });
            let governor = next.governor.clone();
            (published.replace(next), previous, governor)
        };
        self.retired = retired;
        // Drop the superseded publication before refreshing host resources,
        // and always outside the publication critical section (#1855).
        if new_resident_generation.is_some()
            && new_resident_generation != previous_resident_generation
        {
            drop(self.retired.take());
            governor.refresh_from_host_if_enabled();
        }
        // Releasing the last generation pin can acquire the pin registry lock.
        // Keep that destructor outside the publication critical section.
    }
}

/// Effective host read ceilings after [`DatabaseConfig`] defaults are applied.
///
/// A host that sizes its own read transactions can clamp its admission
/// estimate to these values instead of duplicating the engine defaults.
/// `None` means the corresponding ceiling is not configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmbeddedReadLimits {
    /// Ceiling on the payload bytes one read may return.
    pub max_read_result_payload_bytes: Option<usize>,
    /// Ceiling on the result rows one read may return.
    pub max_read_result_rows: Option<usize>,
    /// Ceiling on the relational intermediate rows one statement may scan,
    /// join or aggregate. Inherits the result-row ceiling unless configured
    /// separately.
    pub max_read_intermediate_rows: Option<usize>,
}

impl EmbeddedReadLimits {
    fn from_config(config: &DatabaseConfig) -> Self {
        Self {
            max_read_result_payload_bytes: config.max_read_result_payload_bytes,
            max_read_result_rows: config.read_result_row_limit(),
            max_read_intermediate_rows: config.read_intermediate_row_limit(),
        }
    }
}

pub struct EmbeddedReadSnapshot<'a> {
    instance_identity: crate::DatabaseInstanceIdentity,
    transaction: crate::BudgetedReadSnapshot,
    external: SearchProjectionExternalReadOperator<'a>,
    search_projection_source_graph_commit_epoch: Option<u64>,
    search_projection_durable_source_graph_commit_epoch: Option<u64>,
    budget: EmbeddedReadSnapshotBudget,
    task_context: RuntimeTaskContext,
    // The admission bound to `task_context`; search serving borrows it.
    permit: &'a RuntimePermit,
}

impl<'a> EmbeddedReadSnapshot<'a> {
    #[cfg(test)]
    pub(super) fn task_context(&self) -> &RuntimeTaskContext {
        &self.task_context
    }
    pub(super) fn new(
        transaction: crate::DatabaseReadTransaction,
        instance_identity: crate::DatabaseInstanceIdentity,
        budget: EmbeddedReadSnapshotBudget,
        projection: Option<SearchProjectionRef<'a>>,
        task_context: RuntimeTaskContext,
        permit: &'a RuntimePermit,
    ) -> Self {
        let freshness = projection.map(|projection| projection.freshness());
        Self {
            transaction: transaction.into_bounded(crate::ReadSnapshotBudget {
                max_rows: budget.max_rows,
                max_payload_bytes: budget.max_payload_bytes,
            }),
            instance_identity,
            external: SearchProjectionExternalReadOperator {
                projection,
                vector_seed_execution_count: 0,
            },
            search_projection_source_graph_commit_epoch: freshness
                .as_ref()
                .and_then(|value| value.source_graph_commit_epoch),
            search_projection_durable_source_graph_commit_epoch: freshness
                .as_ref()
                .and_then(|value| value.durable_source_graph_commit_epoch),
            budget,
            task_context,
            permit,
        }
    }

    pub fn commit_epoch(&self) -> u64 {
        self.transaction.commit_epoch()
    }

    /// Identity of the database supplying this exact immutable read view.
    pub fn database_instance_identity(&self) -> &crate::DatabaseInstanceIdentity {
        &self.instance_identity
    }

    pub fn query_cypher(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        max_rows: usize,
    ) -> Result<QueryOutput> {
        self.query_request(
            crate::QueryRequest::new(cypher).with_params(parameters),
            max_rows,
        )
    }

    pub fn query_cypher_profiled(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        max_rows: usize,
    ) -> Result<BoundedReadQueryOutput> {
        self.query_request_profiled(
            crate::QueryRequest::new(cypher).with_params(parameters),
            max_rows,
        )
    }

    /// Typed query attachment under the same pinned snapshot and cumulative
    /// result budgets as ordinary Cypher. Scoring does not widen caller caps.
    pub fn query_request(
        &mut self,
        request: crate::QueryRequest<'_>,
        max_rows: usize,
    ) -> Result<QueryOutput> {
        let max_rows = self.statement_row_budget(max_rows)?;
        let max_payload_bytes = self.remaining_payload_bytes()?;
        self.transaction.query_request_with_external(
            request.with_restrictive_output_limits(QueryStreamOptions {
                max_rows: Some(max_rows),
                max_payload_bytes: Some(max_payload_bytes),
            }),
            &mut self.external,
        )
    }

    pub fn query_request_profiled(
        &mut self,
        request: crate::QueryRequest<'_>,
        max_rows: usize,
    ) -> Result<BoundedReadQueryOutput> {
        let max_rows = self.statement_row_budget(max_rows)?;
        let max_payload_bytes = self.remaining_payload_bytes()?;
        let result = self.transaction.query_request_profiled_with_external(
            request.with_restrictive_output_limits(QueryStreamOptions {
                max_rows: Some(max_rows),
                max_payload_bytes: Some(max_payload_bytes),
            }),
            &mut self.external,
        )?;
        Ok(result)
    }

    pub fn query_sql(
        &mut self,
        sql: &str,
        parameters: &[Value],
        max_rows: usize,
    ) -> Result<QueryOutput> {
        let max_rows = self.statement_row_budget(max_rows)?;
        let max_payload_bytes = self.remaining_payload_bytes()?;
        self.transaction.query_sql_request(
            crate::SqlQueryRequest::new(sql)
                .with_params(parameters)
                .with_output_limits(QueryStreamOptions {
                    max_rows: Some(max_rows),
                    max_payload_bytes: Some(max_payload_bytes),
                }),
        )
    }

    pub fn rebind_relationship_search_hits(
        &mut self,
        hits: &[crate::search::SearchHit],
        access_control: Option<&crate::QueryAccessControlContext>,
        max_rows: usize,
    ) -> Result<crate::RelationshipSearchRebindOutput> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let max_rows = self.statement_row_budget(max_rows)?;
        // Fail fast before scanning; BudgetedReadSnapshot enforces and charges
        // the exact remaining payload byte budget on completion.
        let _ = self.remaining_payload_bytes()?;
        self.transaction
            .rebind_relationship_search_hits(hits, access_control, max_rows)
    }

    /// Generates typed Search candidates from the projection generation pinned
    /// by this snapshot and charges the returned hits to its cumulative budget.
    ///
    /// Projection metadata filters are applied before candidate generation by
    /// the Search runtime. The returned hits retain their qualified `kind` and
    /// `external_id`, so callers can hydrate canonical graph data without
    /// parsing projection document IDs. Graph and relational reads performed
    /// after this call keep using the same immutable publication.
    pub fn search_candidates(
        &mut self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_report(request)
    }

    /// The largest number of eligible documents an exact vector-only
    /// candidate read (`SearchCandidateRequest::with_exact_vector_search`) in
    /// this snapshot is guaranteed to serve, for eligible projection document
    /// IDs (`kind:external_id`) of at most `max_document_id_bytes` bytes. It
    /// applies this snapshot's admitted working memory and pinned projection,
    /// so hosts need not reproduce HawDB's per-entry charges. Above it a read
    /// may be refused with a typed budget error; it is never truncated.
    pub fn exact_vector_search_capacity(&self, max_document_id_bytes: usize) -> Result<usize> {
        let working_bytes = self.admitted_working_bytes()?;
        match self.external.projection {
            Some(SearchProjectionRef::Resident(projection)) => {
                Ok(projection.exact_vector_search_capacity(working_bytes, max_document_id_bytes))
            }
            Some(SearchProjectionRef::OutOfCore(projection)) => {
                Ok(projection.exact_vector_search_capacity(working_bytes, max_document_id_bytes))
            }
            None => Err(missing_search_projection_error()),
        }
    }

    /// Looks up search projection documents by id in the projection this
    /// snapshot pinned, without refusing ids it does not contain.
    ///
    /// This is the non-erroring counterpart of
    /// [`EmbeddedStoreHandle::search_projection_documents`], for hosts that
    /// verify a projection against its source. Each requested id appears
    /// exactly once in the result: as a document in `documents` or in
    /// `missing_document_ids`, both in request order. It works the same on
    /// the resident and the out-of-core projection.
    ///
    /// An id is missing when the pinned projection does not contain it: it
    /// was never published, or it was deleted. The lookup takes no access
    /// control context, like hydration by id; it does not apply search
    /// access-control filtering, so a document is reported present whatever
    /// policy would hide it from a filtered search.
    ///
    /// Errors:
    /// - duplicate ids are `HawDBError::Semantic`;
    /// - more ids than this snapshot's remaining `max_rows` is
    ///   `ReadBudgetExceeded` (rows), checked before any read, and found
    ///   documents are charged to the snapshot's rows and payload bytes;
    /// - on the out-of-core path, more ids than
    ///   `SearchOutOfCoreConfig.max_hydrated_documents` is
    ///   `ResourceBudgetExceeded` naming that option, and documents over
    ///   `SearchOutOfCoreConfig.max_hydrated_bytes` are refused as in
    ///   hydration by id;
    /// - an id the projection's index lists whose document cannot be read or
    ///   verified is `HawDBError::Storage`, never reported missing.
    pub fn lookup_search_projection_documents(
        &mut self,
        document_ids: &[String],
    ) -> Result<SearchProjectionDocumentLookup> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        if document_ids.iter().collect::<BTreeSet<_>>().len() != document_ids.len() {
            return Err(HawDBError::Semantic(
                "search projection document lookup ids must be unique".to_string(),
            ));
        }
        // Every id may be present, so the request must fit the rows left.
        let usage = self.transaction.usage();
        let remaining_rows = self.budget.max_rows.saturating_sub(usage.output_rows);
        if document_ids.len() > remaining_rows {
            return Err(HawDBError::read_budget_exceeded(
                ReadBudgetResource::Rows,
                self.budget.max_rows,
                format!(
                    "search projection document lookup requested {} ids, but the bounded read snapshot has {remaining_rows} rows left",
                    document_ids.len()
                ),
            ));
        }
        let remaining_payload_bytes = self
            .budget
            .max_payload_bytes
            .saturating_sub(usage.output_payload_bytes);
        let (documents, missing_document_ids, out_of_core_metrics) = match self.external.projection
        {
            Some(SearchProjectionRef::Resident(projection)) => {
                let mut documents = Vec::new();
                let mut missing_document_ids = Vec::new();
                let mut payload_bytes = 0usize;
                for id in document_ids {
                    let Some(document) = projection.document(id) else {
                        missing_document_ids.push(id.clone());
                        continue;
                    };
                    // Refuse before copying past the snapshot's payload.
                    payload_bytes =
                        payload_bytes.saturating_add(search_document_payload_bytes(document));
                    if payload_bytes > remaining_payload_bytes {
                        return Err(HawDBError::read_budget_exceeded(
                            ReadBudgetResource::PayloadBytes,
                            self.budget.max_payload_bytes,
                            "bounded read snapshot exhausted max_payload_bytes",
                        ));
                    }
                    documents.push(document.clone());
                }
                (documents, missing_document_ids, None)
            }
            Some(SearchProjectionRef::OutOfCore(projection)) => {
                let output = projection.lookup_documents(document_ids)?;
                (
                    output.documents,
                    output.missing_document_ids,
                    Some(output.metrics),
                )
            }
            None => return Err(missing_search_projection_error()),
        };
        let payload_bytes = documents
            .iter()
            .map(search_document_payload_bytes)
            .fold(0usize, usize::saturating_add);
        self.consume(documents.len(), payload_bytes)?;
        Ok(SearchProjectionDocumentLookup {
            documents,
            missing_document_ids,
            out_of_core_metrics,
        })
    }

    /// Reads only lightweight document metadata for `document_ids` on the
    /// pinned snapshot without reading or inflating text bodies or raw vectors
    /// (#2964). Useful for evaluating residual predicates before calling
    /// [`Self::lookup_search_projection_documents`] on the surviving top-k.
    pub fn lookup_search_projection_metadata(
        &mut self,
        document_ids: &[String],
    ) -> Result<SearchProjectionMetadataLookup> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        if document_ids.iter().collect::<BTreeSet<_>>().len() != document_ids.len() {
            return Err(HawDBError::Semantic(
                "search projection metadata lookup ids must be unique".to_string(),
            ));
        }
        let usage = self.transaction.usage();
        let remaining_rows = self.budget.max_rows.saturating_sub(usage.output_rows);
        if document_ids.len() > remaining_rows {
            return Err(HawDBError::read_budget_exceeded(
                ReadBudgetResource::Rows,
                self.budget.max_rows,
                format!(
                    "search projection metadata lookup requested {} ids, but the bounded read snapshot has {remaining_rows} rows left",
                    document_ids.len()
                ),
            ));
        }
        let remaining_payload_bytes = self
            .budget
            .max_payload_bytes
            .saturating_sub(usage.output_payload_bytes);
        let (documents, missing_document_ids, metadata_bytes_read, lookup_batches, ooc_metrics) =
            match self.external.projection {
                Some(SearchProjectionRef::Resident(projection)) => {
                    let mut documents = Vec::with_capacity(document_ids.len());
                    let mut missing_document_ids = Vec::new();
                    let mut payload_bytes = 0usize;
                    for id in document_ids {
                        let Some(document) = projection.document(id) else {
                            missing_document_ids.push(id.clone());
                            continue;
                        };
                        let meta = hawdb_search::SearchDocumentMetadata::from_document(document);
                        payload_bytes = payload_bytes.saturating_add(meta.estimated_bytes());
                        if payload_bytes > remaining_payload_bytes {
                            return Err(HawDBError::read_budget_exceeded(
                                ReadBudgetResource::PayloadBytes,
                                self.budget.max_payload_bytes,
                                "bounded read snapshot exhausted max_payload_bytes",
                            ));
                        }
                        documents.push(meta);
                    }
                    (
                        documents,
                        missing_document_ids,
                        payload_bytes as u64,
                        usize::from(!document_ids.is_empty()),
                        None,
                    )
                }
                Some(SearchProjectionRef::OutOfCore(projection)) => {
                    let output = projection
                        .lookup_document_metadata(document_ids, Some(&self.task_context))?;
                    (
                        output.documents,
                        output.missing_document_ids,
                        output.metadata_bytes_read,
                        output.lookup_batches,
                        Some(output.metrics),
                    )
                }
                None => return Err(missing_search_projection_error()),
            };
        let payload_bytes = documents
            .iter()
            .map(hawdb_search::SearchDocumentMetadata::estimated_bytes)
            .fold(0usize, usize::saturating_add);
        self.consume(documents.len(), payload_bytes)?;
        Ok(SearchProjectionMetadataLookup {
            documents,
            missing_document_ids,
            metadata_bytes_read,
            lookup_batches,
            out_of_core_metrics: ooc_metrics,
        })
    }

    /// Computes a pinned-snapshot [`SharedSearchEligibility`] set once over
    /// `metadata_filters`, optional `typed_predicates`, and optional batched
    /// [`ExternalEligibleIds`] so vector and BM25 legs can share predicate work
    /// without re-evaluating filters (#2964).
    pub fn prepare_shared_search_eligibility(
        &mut self,
        metadata_filters: &BTreeMap<String, String>,
        typed_predicates: Option<&hawdb_search::TypedSearchPredicateSet>,
        external_ids: Option<&ExternalEligibleIds>,
    ) -> Result<SharedSearchEligibility> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let empty_typed = hawdb_search::TypedSearchPredicateSet::empty();
        let typed = typed_predicates.unwrap_or(&empty_typed);
        match self.external.projection {
            Some(SearchProjectionRef::Resident(projection)) => projection
                .prepare_shared_eligibility(
                    metadata_filters,
                    typed,
                    external_ids,
                    None,
                    Some(&self.task_context),
                ),
            Some(SearchProjectionRef::OutOfCore(projection)) => projection
                .prepare_shared_eligibility(
                    metadata_filters,
                    typed,
                    external_ids,
                    None,
                    Some(&self.task_context),
                ),
            None => Err(missing_search_projection_error()),
        }
    }

    /// Executes a vector, BM25, or hybrid candidate request reusing a pinned
    /// [`SharedSearchEligibility`] handle (#2964). Fails closed if the
    /// consistency fence (snapshot generation, commit epoch, policy, or
    /// filters) does not match.
    pub fn search_candidates_with_shared_eligibility(
        &mut self,
        request: &SearchCandidateRequest,
        shared: &SharedSearchEligibility,
    ) -> Result<SearchCandidateOutput> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let _ = self.statement_row_budget(request.limit.max(1))?;
        let _ = self.remaining_payload_bytes()?;
        let max_working_bytes = self.admitted_working_bytes()?;
        let execution =
            VectorSearchExecutionOptions::admitted(max_working_bytes, &self.task_context)
                .with_release_mapped_pages(
                    self.transaction.config().release_mapped_pages_after_search,
                );
        let output = match self.external.projection {
            Some(SearchProjectionRef::Resident(projection)) => projection
                .try_search_with_shared_eligibility_context(request, shared, None, execution)?,
            Some(SearchProjectionRef::OutOfCore(projection)) => projection
                .search_candidates_with_shared_eligibility_admitted(
                    request,
                    shared,
                    None,
                    execution,
                    self.permit,
                )?,
            None => return Err(missing_search_projection_error()),
        };
        let rows = output.accept_bounded().hits.len();
        let payload_bytes = output
            .accept_bounded()
            .hits
            .iter()
            .map(search_hit_payload_bytes)
            .fold(0usize, usize::saturating_add);
        self.consume(rows, payload_bytes)?;
        Ok(output)
    }

    fn admitted_working_bytes(&self) -> Result<usize> {
        self.task_context
            .memory_reservation()
            .map(|reservation| usize::try_from(reservation.memory_bytes()).unwrap_or(usize::MAX))
            .ok_or_else(|| {
                HawDBError::Execution(
                    "bounded Search candidates require admitted working memory".into(),
                )
            })
    }

    /// Pulls vector candidates incrementally through a resumable cursor with
    /// batched residual predicate evaluation on this pinned snapshot (#2965).
    pub fn search_vector_resumable_with_residual(
        &mut self,
        query_embedding: &[f32],
        limit: usize,
        offset: usize,
        mut options: hawdb_search::ResumableVectorCursorOptions,
        residual_batch_eval: impl FnMut(&[hawdb_search::ResumableVectorCandidate]) -> Result<Vec<bool>>,
    ) -> Result<hawdb_search::ResumableVectorFilterResult> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let _ = self.statement_row_budget(limit.max(1))?;
        let _ = self.remaining_payload_bytes()?;
        let max_working_bytes = self.admitted_working_bytes()?;
        options.max_working_bytes = options.max_working_bytes.min(max_working_bytes);
        let result = match self.external.projection {
            Some(SearchProjectionRef::OutOfCore(projection)) => projection
                .search_vector_resumable_with_residual(
                    query_embedding,
                    limit,
                    offset,
                    options,
                    Some(&self.task_context),
                    residual_batch_eval,
                )?,
            Some(SearchProjectionRef::Resident(_)) => {
                return Err(HawDBError::Semantic(
                    "resumable vector cursor is currently supported on out-of-core search projections"
                        .into(),
                ));
            }
            None => return Err(missing_search_projection_error()),
        };
        let rows = result.hits.len();
        let payload_bytes = result
            .hits
            .iter()
            .map(|h| h.id.len() + std::mem::size_of::<hawdb_search::ResumableVectorCandidate>())
            .fold(0usize, usize::saturating_add);
        self.consume(rows, payload_bytes)?;
        Ok(result)
    }

    /// Executes hybrid retrieval under explicit [`hawdb_search::HybridFusionSemantics`]
    /// using adaptive depth control over this pinned snapshot (#2966).
    ///
    /// Preserves existing `search_candidates` defaults; exact early-termination
    /// certification is granted only when both active weighted legs execute
    /// with exact ordering (`request.exact_vector_search == true`).
    pub fn search_hybrid_adaptive_fusion(
        &mut self,
        request: &SearchCandidateRequest,
        semantics: hawdb_search::HybridFusionSemantics,
        options: hawdb_search::AdaptiveFusionOptions,
    ) -> Result<hawdb_search::AdaptiveFusionOutput> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let _ = self.statement_row_budget(options.limit.max(1))?;
        let _ = self.remaining_payload_bytes()?;

        let vec_limit = options.max_vector_depth.clamp(1, 1_024);
        let txt_limit = options.max_text_depth.clamp(1, 1_024);

        let vec_items = if let Some(emb) = request.query_embedding.as_ref() {
            let mut vec_req = SearchCandidateRequest::vector(emb.clone(), vec_limit)
                .with_metadata_filters(request.metadata_filters.clone());
            if request.exact_vector_search {
                vec_req = vec_req.with_exact_vector_search();
            }
            let out = self.search_candidates_with_report(&vec_req)?;
            let is_exact = out.report().exact_vector_search;
            let truncated = out.accept_bounded().truncated;
            let hits = out.into_bounded().result.hits;
            let items: Vec<hawdb_search::RankedFusionItem> = hits
                .into_iter()
                .map(|h| hawdb_search::RankedFusionItem::new(h.id, h.vector_score))
                .collect();
            let src = if is_exact {
                hawdb_search::VecRankedFusionSource::exact(items)
            } else {
                hawdb_search::VecRankedFusionSource::approximate(items)
            };
            if truncated {
                src.with_truncated_end()
            } else {
                src
            }
        } else {
            hawdb_search::VecRankedFusionSource::exact(Vec::new())
        };

        let txt_items = if !request.query_text.trim().is_empty() {
            let txt_req = SearchCandidateRequest::text(request.query_text.clone(), txt_limit)
                .with_metadata_filters(request.metadata_filters.clone());
            let out = self.search_candidates_with_report(&txt_req)?;
            let truncated = out.accept_bounded().truncated;
            let hits = out.into_bounded().result.hits;
            let items: Vec<hawdb_search::RankedFusionItem> = hits
                .into_iter()
                .map(|h| hawdb_search::RankedFusionItem::new(h.id, h.text_score))
                .collect();
            let src = hawdb_search::VecRankedFusionSource::exact(items);
            if truncated {
                src.with_truncated_end()
            } else {
                src
            }
        } else {
            hawdb_search::VecRankedFusionSource::exact(Vec::new())
        };

        let mut vec_src = vec_items;
        let mut txt_src = txt_items;
        let output = hawdb_search::fuse_adaptive(
            &mut vec_src,
            &mut txt_src,
            semantics,
            options,
            Some(&self.task_context),
        )?;
        let rows = output.hits.len();
        let payload_bytes = output
            .hits
            .iter()
            .map(|h| h.id.len() + std::mem::size_of::<hawdb_search::SearchScoredCandidate>())
            .fold(0usize, usize::saturating_add);
        self.consume(rows, payload_bytes)?;
        Ok(output)
    }

    /// Equivalent to [`Self::search_candidates`] and preserves candidate,
    /// truncation, backend, and projection-freshness evidence.
    pub fn search_candidates_with_report(
        &mut self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_hybrid_plan_override(
            request,
            hawdb_search::HybridVectorPlanOverride::Default,
        )
    }

    /// Executes candidate retrieval under an explicit hybrid vector cost-model
    /// plan override (`Default`, `CostBasedAuto`, or `Force(...)`) on this
    /// pinned snapshot (#2963).
    pub fn search_candidates_with_hybrid_plan_override(
        &mut self,
        request: &SearchCandidateRequest,
        plan_override: hawdb_search::HybridVectorPlanOverride,
    ) -> Result<SearchCandidateOutput> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let _ = self.statement_row_budget(request.limit.max(1))?;
        let _ = self.remaining_payload_bytes()?;
        let max_working_bytes = self.admitted_working_bytes()?;
        let execution =
            VectorSearchExecutionOptions::admitted(max_working_bytes, &self.task_context)
                .with_release_mapped_pages(
                    self.transaction.config().release_mapped_pages_after_search,
                )
                .with_hybrid_plan_override(plan_override);
        let output = match self.external.projection {
            Some(SearchProjectionRef::Resident(projection)) => {
                projection.try_search_candidates_with_report_context(request, execution)?
            }
            Some(SearchProjectionRef::OutOfCore(projection)) => projection
                .search_candidates_with_report_admitted(request, execution, self.permit)?,
            None => return Err(missing_search_projection_error()),
        };
        let rows = output.accept_bounded().hits.len();
        let payload_bytes = output
            .accept_bounded()
            .hits
            .iter()
            .map(search_hit_payload_bytes)
            .fold(0usize, usize::saturating_add);
        self.consume(rows, payload_bytes)?;
        Ok(output)
    }

    /// Generates typed Search candidates using additive typed scalar,
    /// interval-overlap, or bitemporal predicates on the pinned snapshot.
    pub fn search_typed_candidates(
        &mut self,
        request: &TypedSearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.search_typed_candidates_with_report(request)
    }

    /// Equivalent to [`Self::search_typed_candidates`] and preserves candidate
    /// and typed-predicate pushdown diagnostics.
    pub fn search_typed_candidates_with_report(
        &mut self,
        request: &TypedSearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let _ = self.statement_row_budget(request.request().limit.max(1))?;
        let _ = self.remaining_payload_bytes()?;
        let max_working_bytes = self.admitted_working_bytes()?;
        let execution =
            VectorSearchExecutionOptions::admitted(max_working_bytes, &self.task_context)
                .with_release_mapped_pages(
                    self.transaction.config().release_mapped_pages_after_search,
                );
        let output = match self.external.projection {
            Some(SearchProjectionRef::Resident(projection)) => {
                projection.try_search_typed_candidates_with_report_context(request, execution)?
            }
            Some(SearchProjectionRef::OutOfCore(projection)) => projection
                .search_typed_candidates_with_report_admitted(request, execution, self.permit)?,
            None => return Err(missing_search_projection_error()),
        };
        let rows = output.accept_bounded().hits.len();
        let payload_bytes = output
            .accept_bounded()
            .hits
            .iter()
            .map(search_hit_payload_bytes)
            .fold(0usize, usize::saturating_add);
        self.consume(rows, payload_bytes)?;
        Ok(output)
    }

    /// Visits the complete current projection under this snapshot's retained pin.
    /// Both resident and out-of-core visitors own an immutable generation and
    /// may overlap writers without retaining the store read guard.
    ///
    /// Order is unspecified. A visitor prefix is not exhaustion evidence: only
    /// the successful returned report certifies completion. Retained copies are
    /// caller-owned and require independent accounting. Encoded-record scratch
    /// has its own finite cap, distinct from cumulative logical output bytes.
    /// Scans charge UTF-8 strings, metadata and four bytes per embedding value;
    /// Cypher/SQL reads charge `Value` payload estimates, including value overhead.
    /// These charges share the cumulative cap but differ by output representation.
    /// Out-of-core scans read all physical payloads twice and probe visible ID
    /// routes during preflight, without retaining the publication lock.
    /// Emit callbacks may precede final checksum validation, so a later error
    /// invalidates completion even after callbacks have run.
    pub fn visit_search_projection(
        &mut self,
        max_encoded_record_bytes: usize,
        mut visitor: impl FnMut(&SearchDocument) -> Result<()>,
    ) -> Result<crate::search::SearchProjectionScanReport> {
        let budget = crate::search::SearchProjectionScanBudget {
            max_rows: self.statement_row_budget(self.budget.max_rows)?,
            max_payload_bytes: self.remaining_payload_bytes()?,
            max_encoded_record_bytes,
        };
        let report = match self.external.projection {
            Some(SearchProjectionRef::Resident(projection)) => {
                projection.visit_projection_documents(budget, &self.task_context, &mut visitor)?
            }
            Some(SearchProjectionRef::OutOfCore(projection)) => {
                projection.visit_projection_documents(budget, &self.task_context, &mut visitor)?
            }
            None => {
                return Err(HawDBError::Execution(
                    "bounded projection scan requires exactly one pinned Search projection".into(),
                ))
            }
        };
        self.consume(report.document_count, report.payload_bytes)?;
        Ok(report)
    }

    pub fn report(&self) -> EmbeddedReadSnapshotReport {
        EmbeddedReadSnapshotReport {
            commit_epoch: self.commit_epoch(),
            search_projection_present: self.external.projection.is_some(),
            search_projection_source_graph_commit_epoch: self
                .search_projection_source_graph_commit_epoch,
            search_projection_durable_source_graph_commit_epoch: self
                .search_projection_durable_source_graph_commit_epoch,
            max_rows: self.budget.max_rows,
            max_payload_bytes: self.budget.max_payload_bytes,
            cypher_statement_count: self.transaction.usage().cypher_statement_count,
            sql_statement_count: self.transaction.usage().sql_statement_count,
            vector_seed_execution_count: self.external.vector_seed_execution_count,
            output_rows: self.transaction.usage().output_rows,
            output_payload_bytes: self.transaction.usage().output_payload_bytes,
            remaining_rows: self
                .budget
                .max_rows
                .saturating_sub(self.transaction.usage().output_rows),
            remaining_payload_bytes: self
                .budget
                .max_payload_bytes
                .saturating_sub(self.transaction.usage().output_payload_bytes),
        }
    }

    /// Effective ceilings for this snapshot: the caller's admitted budget for
    /// result rows and payload bytes, and the database's intermediate-row
    /// ceiling.
    pub fn read_limits(&self) -> EmbeddedReadLimits {
        EmbeddedReadLimits {
            max_read_result_payload_bytes: Some(self.budget.max_payload_bytes),
            max_read_result_rows: Some(self.budget.max_rows),
            max_read_intermediate_rows: self.transaction.config().read_intermediate_row_limit(),
        }
    }

    pub(super) fn statement_row_budget(&self, requested: usize) -> Result<usize> {
        if requested == 0 {
            return Err(HawDBError::Execution(
                "bounded read statement requires max_rows greater than zero".to_string(),
            ));
        }
        let remaining = self
            .budget
            .max_rows
            .saturating_sub(self.transaction.usage().output_rows);
        if remaining == 0 {
            return Err(HawDBError::read_budget_exceeded(
                ReadBudgetResource::Rows,
                self.budget.max_rows,
                "bounded read snapshot exhausted max_rows",
            ));
        }
        Ok(requested.min(remaining))
    }

    pub(super) fn remaining_payload_bytes(&self) -> Result<usize> {
        let remaining = self
            .budget
            .max_payload_bytes
            .saturating_sub(self.transaction.usage().output_payload_bytes);
        if remaining == 0 {
            return Err(HawDBError::read_budget_exceeded(
                ReadBudgetResource::PayloadBytes,
                self.budget.max_payload_bytes,
                "bounded read snapshot exhausted max_payload_bytes",
            ));
        }
        Ok(remaining)
    }

    pub(super) fn consume(&mut self, rows: usize, payload_bytes: usize) -> Result<()> {
        self.transaction.consume_output(rows, payload_bytes)
    }
}

impl EmbeddedStoreHandle {
    pub fn new(store: EmbeddedStore) -> Result<Self> {
        let batch_publish_enabled = store.batch_publish_enabled();
        let published_read = PublishedCanonicalRead::capture(&store)?;
        let inner = Arc::new(crate::DatabasePublicationOwner::new(store));
        let published_read = Arc::new(RwLock::new(Some(published_read)));
        let read_publication_failed = Arc::new(AtomicBool::new(false));
        let concurrent = crate::ConcurrentDatabase::with_shared_owner(Arc::new(
            concurrent_owner::MemDatabaseOwner {
                inner: Arc::clone(&inner),
                published_read: Arc::clone(&published_read),
                read_publication_failed: Arc::clone(&read_publication_failed),
            },
        ))?;
        Ok(Self {
            inner,
            concurrent,
            published_read,
            read_publication_failed,
            system_schema_apply: Arc::new(Mutex::new(())),
            batch_publish_enabled,
            #[cfg(test)]
            off_lock_checkpoint_after_prepare_hook: Arc::new(OffLockAfterPrepareHookSlot::default()),
        })
    }

    pub fn open_with_options(
        options: EmbeddedStoreOpenOptions,
    ) -> Result<(Self, EmbeddedStoreOpenReport)> {
        let (store, report) = EmbeddedStore::open_with_options(options)?;
        Ok((Self::new(store)?, report))
    }

    pub fn open_with_options_and_runtime_governor(
        options: EmbeddedStoreOpenOptions,
        runtime_governor: RuntimeGovernor,
    ) -> Result<(Self, EmbeddedStoreOpenReport)> {
        let (store, report) =
            EmbeddedStore::open_with_options_and_runtime_governor(options, runtime_governor)?;
        Ok((Self::new(store)?, report))
    }

    /// Qualification counters for the actual graph/projection publication owner.
    #[cfg(feature = "qualification")]
    pub fn publication_lock_metrics(&self) -> crate::PublicationLockMetricsSnapshot {
        self.inner.lock_metrics()
    }

    /// [`crate::Database::automatic_checkpoint_stall`] through the admitted
    /// embedded facade: whether the automatic checkpoint owner is repeatedly
    /// refused memory (#2081). `None` when the store has no automatic owner.
    pub fn automatic_checkpoint_stall(&self) -> Result<Option<crate::AutomaticCheckpointStall>> {
        self.read_store()?
            .graph
            .database()
            .automatic_checkpoint_stall()
    }

    pub fn runtime_governor_snapshot(&self) -> Result<RuntimeGovernorSnapshot> {
        Ok(self.read_store()?.runtime_governor_snapshot())
    }

    /// The Background-pool tasks admitted right now (label, kind, start and
    /// elapsed time), oldest first: who holds the Background slots that
    /// maintenance and the automatic checkpoint share. Read-only. See
    /// [`hawdb_qos::RuntimeGovernor::active_background_tasks`].
    pub fn active_background_tasks(&self) -> Result<Vec<hawdb_qos::ActiveBackgroundTask>> {
        Ok(self.read_store()?.active_background_tasks())
    }

    /// Returns a point-in-time storage residency snapshot through the admitted
    /// embedded facade. Qualification uses this to prove cancellation does not
    /// leak cache pins without reaching through to the storage engine.
    pub fn storage_residency_report(&self) -> Result<crate::StorageResidencyReport> {
        self.read_store()?
            .graph
            .database()
            .storage_residency_report()
    }

    /// [`crate::Database::live_overlay_report`] through the shared handle.
    ///
    /// Never waits behind a writer: while a write holds (or is queued for)
    /// the store, it returns the retryable
    /// `HawDBError::BranchBusy { resource: "live overlay report", .. }` at once,
    /// so a host polling it between pages or from a scheduler is not stalled
    /// by a long write transaction. Reading takes only the store's shared
    /// lock for a few counter reads.
    pub fn live_overlay_report(&self) -> Result<crate::LiveOverlayReport> {
        match self.inner.try_read()? {
            Some(store) => store.graph.database().live_overlay_report(),
            None => Err(HawDBError::branch_busy("live overlay report")),
        }
    }

    /// Returns storage debt through the admitted embedded facade, with the
    /// same reader-epoch semantics as [`crate::Database::storage_pressure_snapshot`].
    ///
    /// Hosts read WAL/delta pressure and generation reclamation debt
    /// (`generation_reclamation_pending_files` / `_bytes`) here instead of
    /// listing the store directory. Every live reader pin, including this
    /// handle's own read publication at the current epoch, contributes to
    /// `oldest_reader_commit_epoch`; a held older reader therefore shows as
    /// `oldest_reader_lag` and `obsolete_generation_bytes`.
    pub fn storage_pressure_snapshot(&self) -> Result<crate::StoragePressureSnapshot> {
        self.read_store()?
            .graph
            .database()
            .storage_pressure_snapshot()
    }

    /// Reports whether a fail-closed storage error poisoned this handle.
    pub fn storage_handle_poisoned(&self) -> Result<bool> {
        self.read_store()?
            .graph
            .database()
            .storage_handle_poisoned()
    }

    /// Outcome of an opt-in pre-ready startup search storage format migration
    /// executed during open, if requested on [`EmbeddedStoreOpenOptions`].
    pub fn startup_search_storage_migration_report(
        &self,
    ) -> Result<Option<crate::SearchStorageMigrationReport>> {
        Ok(self
            .read_store()?
            .startup_search_storage_migration_report()
            .cloned())
    }

    /// Explicitly adopts an existing legacy external out-of-core search
    /// projection under this writable store's graph database identity.
    ///
    /// See [`EmbeddedStore::adopt_legacy_search_projection_binding`].
    pub fn adopt_legacy_search_projection_binding(&self) -> Result<bool> {
        self.read_store()?.adopt_legacy_search_projection_binding()
    }

    /// Effective read ceilings this handle enforces after configuration
    /// defaults are applied.
    ///
    /// Use these values to clamp a host-side read admission estimate instead
    /// of hard-coding engine defaults: the estimate must not exceed the
    /// configured payload ceiling. A field is `None` when the host configured
    /// no ceiling; admitted typed reads still require a concrete payload
    /// ceiling. Any separate runtime-governor result budget is reported via
    /// [`Self::runtime_governor_snapshot`].
    pub fn read_limits(&self) -> Result<EmbeddedReadLimits> {
        let published = self.lock_published_read()?;
        let published = published.as_ref().ok_or_else(|| {
            HawDBError::StorageIntegrity("canonical read publication is unavailable".into())
        })?;
        Ok(EmbeddedReadLimits::from_config(
            published.view.snapshot.config(),
        ))
    }

    /// Reports the admitted facade contract. Production hosts must bind this
    /// report to their long-lived runtime identity before using it as evidence.
    pub fn serving_path_readiness(&self) -> EmbeddedServingPathReadiness {
        EmbeddedServingPathReadiness::embedded_store_handle()
    }

    pub fn refresh_runtime_resources(&self) -> Result<bool> {
        Ok(self.read_store()?.refresh_runtime_resources())
    }

    /// Persist the current graph generation through the admitted embedded
    /// maintenance path.
    ///
    /// Import and qualification hosts use this typed boundary instead of
    /// issuing a textual `CHECKPOINT` statement or reaching through the
    /// facade to the storage engine. It is admitted exactly like
    /// [`crate::Database::checkpoint`] and the automatic checkpoint owner
    /// (#2070): a 64 KiB owner charge plus the working-memory floor, so it
    /// needs [`Self::explicit_checkpoint_capacity_required_bytes`] of
    /// governor capacity. An enabled columnar shadow build admits its own
    /// builder reservation (one non-waiting admission) once the checkpoint
    /// is published, as it does after an automatic checkpoint; a refused
    /// shadow admission fails only the shadow build, which the next
    /// checkpoint retries.
    pub fn checkpoint(&self) -> Result<()> {
        self.checkpoint_context(&RuntimeTaskContext::default())
    }

    /// Runs [`Self::checkpoint`] under the caller's admission policy,
    /// cancellation and deadline.
    ///
    /// The task context's admission priority and wait (see
    /// [`RuntimeTaskContext::with_admission_wait`]) apply to the maintenance
    /// admission; no store guard is held while it waits. Cancellation and the
    /// deadline are honoured until the checkpoint starts; a started
    /// checkpoint runs to completion.
    ///
    /// The call admits exactly once (#2070), before the automatic owner is
    /// suspended: a long or unbounded wait never keeps background
    /// checkpoints suspended. Once admitted it suspends the owner and captures the real
    /// source; if that source grew during the wait, the admitted working
    /// ceiling is raised without a second admission. Only an allocation
    /// refused at run time returns `ResourceBudgetExceeded`.
    ///
    /// Working-memory floor (#2081, #2070): the call needs a runtime
    /// governor memory capacity of at least
    /// [`Self::explicit_checkpoint_capacity_required_bytes`], which is
    /// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`], the same requirement
    /// as an automatic checkpoint round on every handle type. The admission
    /// reserves the fixed 64 KiB owner charge plus the rest of that floor up
    /// front and returns the unused part once the checkpoint is published;
    /// memory beyond the floor is admitted incrementally as it is allocated.
    /// Below that capacity the call is refused at once, before planning and
    /// without waiting, with a non-retryable
    /// [`HawDBError::RuntimeAdmissionRefused`] (`memory_saturated`), holding
    /// nothing; hosts must not run in that state (see
    /// `AutomaticCheckpointStall::capacity_below_checkpoint_floor`). A
    /// refusal because other work holds the memory is retryable. While an
    /// automatic checkpoint is running, an explicit checkpoint needs a second
    /// floor of free governor memory to run concurrently, otherwise it is
    /// refused retryably;
    /// [`Self::explicit_checkpoint_capacity_required_bytes`] remains the
    /// minimum capacity at which it can succeed.
    ///
    /// Invariant: while the call waits for admission it holds no runtime
    /// guard or store lock, and the automatic checkpoint is not suspended.
    /// Anyone changing the admission order must keep that (#2070; pinned by
    /// `unbounded_checkpoint_queued_behind_handoff_memory_completes`).
    pub fn checkpoint_context(&self, task_context: &RuntimeTaskContext) -> Result<()> {
        task_context.checkpoint()?;
        // Admit first (#2070): plan on a snapshot and wait for admission with
        // no store guard and without suspending the automatic owner, so a
        // long wait never keeps background checkpoints suspended. The
        // checkpoint then suspends the owner, captures the real source and
        // raises the admitted ceiling if that source grew meanwhile.
        let plan_source = {
            let store = self.read_store()?;
            let database = store.graph.database();
            database.ensure_explicit_maintenance_writable()?;
            database.explicit_checkpoint_plan_source()?
        };
        let mut admission = self.admit_explicit_checkpoint(task_context, plan_source)?;
        task_context.checkpoint()?;
        // No pre-admitted columnar shadow (#2070): like the automatic owner
        // and `Database::checkpoint_context`, an enabled shadow build admits
        // its own builder reservation once the checkpoint is published.
        // Run checkpoint serialization and fsync off `write_store()` (#2203)
        // so concurrent readers and writers are not blocked during preparation.
        self.run_off_lock_checkpoint(task_context, &mut admission, false)?;
        Ok(())
    }

    /// Publishes a pending relational schema checkpoint through the admitted
    /// embedded maintenance path and returns whether a checkpoint ran.
    ///
    /// See [`crate::Database::settle_pending_schema_checkpoints`]: without
    /// it, and without a background maintenance owner that settles it first,
    /// the first commit writing a row to a table changed by empty-table DDL
    /// runs this checkpoint synchronously. Hosts call this from their open
    /// flow to keep that cost off the request path. When nothing is pending
    /// it returns `Ok(false)` without taking maintenance admission.
    pub fn settle_pending_schema_checkpoints(&self) -> Result<bool> {
        self.settle_pending_schema_checkpoints_context(&RuntimeTaskContext::default())
    }

    /// Runs [`Self::settle_pending_schema_checkpoints`] under the caller's
    /// admission policy, cancellation and deadline, admitted and ordered
    /// exactly like [`Self::checkpoint_context`]: the admission wait happens
    /// before the automatic owner is suspended, so an owner attempt may
    /// settle the pending checkpoint meanwhile; it is checked again once
    /// admitted.
    ///
    /// Working-memory floor (#2081, #2070): the call needs a runtime
    /// governor memory capacity of at least
    /// [`Self::explicit_checkpoint_capacity_required_bytes`], which is
    /// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`], the same requirement
    /// as an automatic checkpoint round on every handle type. The admission
    /// reserves the fixed 64 KiB owner charge plus the rest of that floor up
    /// front and returns the unused part once the checkpoint is published;
    /// memory beyond the floor is admitted incrementally as it is allocated.
    /// Below that capacity the call is refused at once, before planning and
    /// without waiting, with a non-retryable
    /// [`HawDBError::RuntimeAdmissionRefused`] (`memory_saturated`), holding
    /// nothing; hosts must not run in that state (see
    /// `AutomaticCheckpointStall::capacity_below_checkpoint_floor`). A
    /// refusal because other work holds the memory is retryable. While an
    /// automatic checkpoint is running, an explicit checkpoint needs a second
    /// floor of free governor memory to run concurrently, otherwise it is
    /// refused retryably;
    /// [`Self::explicit_checkpoint_capacity_required_bytes`] remains the
    /// minimum capacity at which it can succeed.
    ///
    /// Invariant: while the call waits for admission it holds no runtime
    /// guard or store lock, and the automatic checkpoint is not suspended.
    /// Anyone changing the admission order must keep that (#2070; pinned by
    /// `unbounded_checkpoint_queued_behind_handoff_memory_completes`).
    pub fn settle_pending_schema_checkpoints_context(
        &self,
        task_context: &RuntimeTaskContext,
    ) -> Result<bool> {
        task_context.checkpoint()?;
        if !self
            .read_store()?
            .graph
            .database()
            .relational_row_schema_checkpoint_required()?
        {
            return Ok(false);
        }
        // Admit first, as `checkpoint_context` does (#2070). An owner attempt
        // may settle the pending checkpoint while this waits; it is checked
        // again once admitted, and the checkpoint suspends the owner before
        // it captures its source (#2063).
        let plan_source = {
            let store = self.read_store()?;
            let database = store.graph.database();
            database.ensure_explicit_maintenance_writable()?;
            database.explicit_checkpoint_plan_source()?
        };
        let mut admission = self.admit_explicit_checkpoint(task_context, plan_source)?;
        task_context.checkpoint()?;
        self.run_off_lock_checkpoint(task_context, &mut admission, true)
    }

    /// Runs explicit checkpoint preparation off the exclusive `write_store()`
    /// lock (#2203): captures an immutable COW source under a brief write
    /// guard, releases the guard while `source.prepare_with` serializes and
    /// fsyncs artifacts, then reacquires briefly to publish and refresh
    /// `PublishedCanonicalRead`.
    fn run_off_lock_checkpoint(
        &self,
        task_context: &RuntimeTaskContext,
        admission: &mut hawdb_storage::background::ExplicitCheckpointAdmission,
        only_if_schema_pending: bool,
    ) -> Result<bool> {
        let _checkpoint_serial = self.concurrent.lock_checkpoint_serial()?;
        task_context.checkpoint()?;
        let started = hawdb_core::time::Instant::now();
        let (source, durable, pending_epoch, _descriptor_operation) = {
            let mut store = self.lock_store_for_checkpoint()?;
            let database = store.graph_mut().database_mut();
            if only_if_schema_pending && !database.relational_row_schema_checkpoint_required()? {
                admission.release_unused_floor();
                return Ok(false);
            }
            let (source, durable, commit_epoch, descriptor_operation) =
                database.begin_off_lock_checkpoint()?;
            (
                source,
                durable,
                only_if_schema_pending.then_some(commit_epoch),
                descriptor_operation,
            )
        };
        let mut explicit = crate::api::ExplicitCheckpointWork::Admitted(
            crate::api::ExplicitAdmissionRef::Borrowed(admission),
        );
        let prepared = source.prepare_with(&mut explicit)?;
        #[cfg(test)]
        self.fire_off_lock_checkpoint_after_prepare_hook();
        let reclamation_work = explicit.reclamation_work_context();

        let mut store = self.lock_store_for_checkpoint()?;
        let database = store.graph_mut().database_mut();
        let result = match prepared {
            Some(prepared) => database.publish_prepared_checkpoint(prepared),
            None => {
                database.finish_noop_checkpoint(&reclamation_work)?;
                Ok(())
            }
        };
        admission.release_unused_floor();
        database.record_explicit_maintenance(Some(admission))?;
        if durable {
            database.record_checkpoint_telemetry(started, result.is_ok())?;
        }
        result?;
        if let Some(pending_epoch) = pending_epoch
            && database.current_commit_epoch()? == pending_epoch
        {
            database.ensure_schema_checkpoint_settled()?;
        }
        Ok(true)
    }

    /// The single explicit maintenance admission of a typed checkpoint
    /// (#2070): Foreground maintenance with a memory controller, admitted
    /// exactly like `Database::checkpoint_context` and the automatic owner's
    /// rounds: the fixed 64 KiB owner charge
    /// (`EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES`) plus the rest of the
    /// working-memory floor up front, with the planner's estimate as the
    /// incremental ceiling. Every checkpoint allocation is charged to the
    /// controller as it is made, so the requirement is
    /// [`Self::explicit_checkpoint_capacity_required_bytes`]. No store guard
    /// is held here, and no other permit is taken: the call admits exactly
    /// once.
    ///
    /// Before this was aligned, the owner charge was also the
    /// blocking-operator working memory (64 MiB by default) plus the
    /// columnar shadow's builder reservation. Nothing drew on that charge:
    /// incremental checkpoint allocations draw on the floor and the governor,
    /// never on the owner charge, and the checkpoint stages are the same
    /// `Database` code the 64 KiB owner runs.
    fn admit_explicit_checkpoint(
        &self,
        task_context: &RuntimeTaskContext,
        plan_source: crate::store::GraphStore,
    ) -> Result<hawdb_storage::background::ExplicitCheckpointAdmission> {
        let governor = self.read_store()?.graph.runtime_governor().clone();
        // Exactly one governor admission: the scalar planning scan runs
        // before it without a permit of its own.
        // Invariant (#2070): no store guard, runtime guard or suspension is held while queued.
        crate::api::admit_explicit_checkpoint(
            &plan_source,
            &governor,
            task_context,
            hawdb_storage::background::EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES,
            // The typed maintenance permit this replaces was blocking.
            true,
            false,
        )
    }

    /// The runtime governor memory capacity an explicit checkpoint or
    /// schema settle of this handle needs ([`Self::checkpoint_context`],
    /// [`Self::settle_pending_schema_checkpoints_context`]); see
    /// [`crate::Database::explicit_checkpoint_capacity_required_bytes`].
    /// Equal to [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`], the
    /// requirement of an automatic checkpoint round (#2070).
    pub fn explicit_checkpoint_capacity_required_bytes(&self) -> u64 {
        crate::api::explicit_checkpoint_capacity_required_bytes()
    }

    /// Declared property descriptors with their tables, types, states and
    /// defaults, as reported by [`crate::Database::property_schemas`].
    ///
    /// Read-only: takes the store read guard and no runtime admission. Hosts
    /// use it to observe a defaulted descriptor moving from `BACKFILL` through
    /// `VALIDATING` to `PUBLIC`.
    pub fn property_schemas(&self) -> Result<Vec<crate::schema::PropertySchema>> {
        self.read_store()?.graph.database().property_schemas()
    }

    /// Read-only dry run of pending descriptor maintenance, with the same
    /// rows as [`crate::Database::plan_schema_maintenance`]: `object_type`,
    /// `object`, `from_state`, `to_state`, `action` and
    /// `estimated_operations`. An empty result means no table or property
    /// descriptor (including a `BACKFILL` default) awaits maintenance.
    pub fn plan_schema_maintenance(&self) -> Result<QueryOutput> {
        self.read_store()?
            .graph
            .database()
            .plan_schema_maintenance()
    }

    /// Runs one bounded schema maintenance pass through the admitted embedded
    /// maintenance path, with the semantics and result rows of
    /// [`crate::Database::run_bounded_schema_maintenance`]: only actions that
    /// fit `max_estimated_operations` are applied, as one WAL batch, and the
    /// rest stay in their current state for a later call. A property default
    /// backfill fills records lacking the key and keeps explicit NULLs; the
    /// batch that fills the last lacking record advances the descriptor to
    /// `VALIDATING`, and a later pass promotes it to `PUBLIC`. Fills resume
    /// across any budget, but validation is one action per descriptor, so the
    /// pass that promotes it needs at least the `estimated_operations` that
    /// [`Self::plan_schema_maintenance`] reports for it. That validation scans
    /// the whole table while holding the exclusive write guard and blocks
    /// writers meanwhile, so on large tables schedule it like a checkpoint.
    ///
    /// Like [`Self::checkpoint`], the call is admitted as foreground
    /// maintenance and is explicit: it runs whether or not the database's
    /// `RuntimeCapabilities::background_maintenance` is enabled, and HawDB
    /// never runs schema maintenance on its own, so hosts that declare a
    /// default on existing data drive this until
    /// [`Self::plan_schema_maintenance`] is empty.
    pub fn run_bounded_schema_maintenance(
        &self,
        max_estimated_operations: usize,
    ) -> Result<QueryOutput> {
        let _permit = self.admit_typed_maintenance(RuntimeWorkPriority::Foreground, 0, 1)?;
        self.write_store()?
            .graph_mut()
            .database_mut()
            .run_bounded_schema_maintenance(max_estimated_operations)
    }

    /// Reclaims unreachable immutable objects and deleted branch directories
    /// of this project through the admitted embedded maintenance path, like
    /// [`Self::checkpoint`].
    ///
    /// Checkpoints already run a bounded pass automatically after each
    /// publication (#1736); this call lets a host drain remaining debt (for
    /// example `object_reclamation_pending_bytes` in
    /// [`Self::storage_pressure_snapshot`]) or run a pass with its own
    /// per-pass budget. Liveness covers every branch head, recorded creation
    /// base root and registered reader, candidate or job root. A report with
    /// `deferred_for_active_leases` means an unregistered owner is active;
    /// non-zero `pending_objects` means the budget was reached or a removal
    /// failed. Call again in either case.
    pub fn reclaim_branch_storage(
        &self,
        limits: crate::BranchReclamationLimits,
    ) -> Result<crate::BranchReclamationReport> {
        let _permit = self.admit_typed_maintenance(RuntimeWorkPriority::Foreground, 0, 1)?;
        let mut store = self.write_store()?;
        // Retire an idle internal read publication under the writer lock so
        // its cached ReaderPin does not block physical reclamation; active
        // borrowed readers keep their own pins, and dropping `store` publishes
        // a fresh view.
        let retired = {
            let mut published = self
                .published_read
                .write()
                .map_err(|_| read_publication_poisoned())?;
            if published
                .as_ref()
                .and_then(|entry| crate::api::PublishedConcurrentRead::idle_pin_id(&entry.view))
                .is_some()
            {
                published.take()
            } else {
                None
            }
        };
        drop(retired);
        store
            .graph_mut()
            .database_mut()
            .reclaim_branch_storage(limits)
    }

    /// Runs one generation cleanup pass over the open search projection
    /// (resident or out-of-core) with explicit limits, through the admitted
    /// embedded maintenance path, and returns its report (#1755).
    ///
    /// Every resident checkpoint and incremental publication already runs a
    /// pass and reports it in `projection_cleanup` of its
    /// [`SearchCheckpointReport`] or [`crate::SearchProjectionDeltaReport`].
    /// A pass re-hashes the active closure before it deletes anything, except
    /// files this process already verified unchanged; after a restart the
    /// first pass may therefore need more than the default
    /// `max_verification_bytes`. When an earlier report has
    /// `retry_required`, call this with limits that cover the active
    /// generation. Nothing is deleted unless the closure is proven intact.
    ///
    /// Raising `max_verification_bytes` only allows more streaming re-hash
    /// work. A resident snapshot is decoded in memory (to check its vector
    /// count) only under a fixed 128 MiB bound; a larger one is stream-verified
    /// and its standalone vector artifacts are retained.
    ///
    /// The pass holds this handle's store write lock for its whole run, so
    /// writes and publications wait until it finishes; with a large ceiling it
    /// re-reads the active closure. Call it when the store is idle.
    pub fn retry_search_projection_cleanup(
        &self,
        options: crate::SearchProjectionCleanupOptions,
    ) -> Result<crate::SearchProjectionCleanupReport> {
        let _permit = self.admit_typed_maintenance(RuntimeWorkPriority::Foreground, 0, 1)?;
        self.write_store()?.retry_search_projection_cleanup(options)
    }

    /// Reports pending cleanup separately from reader and fallback retention.
    ///
    /// Safe to call while disk capacity is `Low` or `Stopped` (performs zero
    /// writes and takes no maintenance permit).
    pub fn reclaimable_storage_inventory(&self) -> Result<ReclaimableStorageInventory> {
        let (pressure, project_root) = {
            let store = self.read_store()?;
            let db = store.graph.database();
            (
                db.storage_pressure_snapshot()?,
                db.project_root_path().map(Path::to_path_buf),
            )
        };
        let search_previous_retention = self.search_projection_previous_retention()?;
        let doctor_quarantine_bytes = match project_root {
            Some(root) => doctor_quarantine_bytes_for_root(&root)?,
            None => 0,
        };
        Ok(ReclaimableStorageInventory {
            obsolete_graph_generation_bytes: pressure.obsolete_generation_bytes,
            pending_graph_generation_reclamation_bytes: pressure
                .generation_reclamation_pending_bytes,
            pending_object_reclamation_bytes: pressure.object_reclamation_pending_bytes,
            oldest_reader_lag: pressure.oldest_reader_lag,
            search_previous_retention,
            doctor_quarantine_bytes,
            disk_capacity: pressure.disk_capacity,
        })
    }

    /// Runs a coordinated zero-WAL-allocation space reclamation pass across
    /// graph/branch immutable objects, deferred search-projection generation
    /// cleanup, and previous out-of-core search generation verification.
    ///
    /// Designed to run when [`crate::DiskCapacityState::Low`] or
    /// [`crate::DiskCapacityState::Stopped`] is active: it never creates a new
    /// WAL record, checkpoint, or compacted segment, and refreshes the
    /// [`crate::DiskCapacitySnapshot`] at completion so any transition back to
    /// `Healthy` notifies registered [`crate::DiskCapacityObserver`]s
    /// immediately.
    pub fn reclaim_storage_space(
        &self,
        branch_limits: crate::BranchReclamationLimits,
        search_cleanup_options: crate::SearchProjectionCleanupOptions,
    ) -> Result<EmbeddedStorageReclamationReport> {
        let branch = self.reclaim_branch_storage(branch_limits)?;
        let (graph_generation_reclaimed_bytes, search_cleanup, search_previous) =
            match (|| -> Result<_> {
                let graph_generation_reclaimed_bytes = self.reclaim_obsolete_graph_generations()?;
                let (has_search_projection, has_incremental_search) = {
                    let store = self.read_store()?;
                    (
                        store.search_projection().is_some()
                            || store.out_of_core_search_projection().is_some(),
                        store
                            .out_of_core_search_projection()
                            .is_some_and(|projection| projection.maintenance.is_some()),
                    )
                };
                let search_cleanup = if has_search_projection {
                    Some(self.retry_search_projection_cleanup(search_cleanup_options)?)
                } else {
                    None
                };
                let search_previous = if has_incremental_search {
                    Some(self.verify_search_projection_and_reclaim_previous()?)
                } else {
                    None
                };
                Ok((
                    graph_generation_reclaimed_bytes,
                    search_cleanup,
                    search_previous,
                ))
            })() {
                Ok(parts) => parts,
                Err(error) => {
                    // Earlier phases may already have freed space; refresh the
                    // capacity snapshot so observers learn about recovery.
                    let _ = self.disk_capacity_snapshot();
                    return Err(error);
                }
            };
        let disk_capacity = self.disk_capacity_snapshot()?;
        Ok(EmbeddedStorageReclamationReport {
            branch,
            graph_generation_reclaimed_bytes,
            search_cleanup,
            search_previous,
            disk_capacity,
        })
    }

    fn reclaim_obsolete_graph_generations(&self) -> Result<u64> {
        let _permit = self.admit_typed_maintenance(RuntimeWorkPriority::Foreground, 0, 1)?;
        let mut store = self.write_store()?;
        let retired = {
            let mut published = self
                .published_read
                .write()
                .map_err(|_| read_publication_poisoned())?;
            if published
                .as_ref()
                .and_then(|entry| crate::api::PublishedConcurrentRead::idle_pin_id(&entry.view))
                .is_some()
            {
                published.take()
            } else {
                None
            }
        };
        drop(retired);
        store
            .graph_mut()
            .database_mut()
            .reclaim_obsolete_generations()
    }

    /// Runs a Cypher statement under this handle's runtime admission.
    ///
    /// Cypher `CHECKPOINT` runs under the query's own admitted permit with
    /// no nested admission (#2070), so that permit's memory reservation must
    /// be at least [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`]; a
    /// smaller one is refused before any checkpoint work starts with a
    /// non-retryable `HawDBError::ResourceBudgetExceeded`. The typed
    /// [`Self::checkpoint`] has no such dependency on the query permit.
    pub fn query_with_report(&self, cypher: &str) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report(cypher, &BTreeMap::new())
    }

    pub fn set_telemetry_sink(&self, telemetry: Option<Arc<dyn TelemetrySink>>) -> Result<()> {
        self.write_store()?.set_telemetry_sink(telemetry);
        Ok(())
    }

    pub fn disk_capacity_policy(&self) -> Result<Option<crate::DiskCapacityPolicy>> {
        Ok(self.read_store()?.disk_capacity_policy())
    }

    pub fn set_disk_capacity_policy(
        &self,
        policy: Option<crate::DiskCapacityPolicy>,
    ) -> Result<()> {
        self.write_store()?.set_disk_capacity_policy(policy)
    }

    pub fn set_disk_capacity_observer(
        &self,
        observer: Option<Arc<dyn crate::DiskCapacityObserver>>,
    ) -> Result<()> {
        self.write_store()?.set_disk_capacity_observer(observer)
    }

    pub fn disk_capacity_snapshot(&self) -> Result<Option<crate::DiskCapacitySnapshot>> {
        self.read_store()?.disk_capacity_snapshot()
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn set_disk_capacity_sample_override(
        &self,
        sample: Option<Option<(u64, u64)>>,
    ) -> Result<()> {
        self.write_store()?
            .set_disk_capacity_sample_override(sample);
        Ok(())
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn set_destination_capacity_sample_override(
        &self,
        sample: Option<Option<(u64, u64)>>,
    ) -> Result<()> {
        self.write_store()?
            .set_destination_capacity_sample_override(sample);
        Ok(())
    }

    pub fn query_with_report_options(
        &self,
        cypher: &str,
        options: EmbeddedQueryReportOptions,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options(cypher, &BTreeMap::new(), options)
    }

    pub fn query_with_params_with_report(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options(
            cypher,
            parameters,
            EmbeddedQueryReportOptions::default(),
        )
    }

    /// Hydrates an explicitly bounded set of search-projection documents.
    ///
    /// Candidate search intentionally returns compact identities. Embedded
    /// hosts use this method for projection-owned payloads, such as source
    /// chunks, that have no authoritative graph node to hydrate from.
    ///
    /// Documents return in request order, one per id. An id the projection
    /// does not contain refuses the whole request with `HawDBError::Semantic`
    /// on both the resident and the out-of-core projection.
    pub fn search_projection_documents(
        &self,
        document_ids: &[String],
        max_documents: usize,
    ) -> Result<Vec<SearchDocument>> {
        Ok(self
            .search_projection_documents_with_report(document_ids, max_documents)?
            .documents)
    }

    pub fn search_projection_documents_with_report(
        &self,
        document_ids: &[String],
        max_documents: usize,
    ) -> Result<SearchHydrationOutput> {
        self.search_projection_documents_with_report_context(
            document_ids,
            max_documents,
            &RuntimeTaskContext::default(),
        )
    }

    /// Runs [`Self::search_projection_documents_with_report`] under the
    /// caller's admission policy, cancellation and deadline.
    pub fn search_projection_documents_with_report_context(
        &self,
        document_ids: &[String],
        max_documents: usize,
        task_context: &RuntimeTaskContext,
    ) -> Result<SearchHydrationOutput> {
        if document_ids.len() > max_documents {
            return Err(HawDBError::Execution(format!(
                "search projection document hydration requested {} rows, limit is {max_documents}",
                document_ids.len()
            )));
        }
        self.with_admitted_search_context(task_context, |read| read.hydrate(document_ids))
    }

    /// Lists one ordered page of Search projection document IDs for the
    /// requested kinds without retaining the projection across calls.
    ///
    /// `after` is exclusive. A caller must compare `page.generation()` on every
    /// page and restart from `None` if it changes. The returned page retains a
    /// runtime memory charge for its ID/cursor bytes only; resident generations
    /// are read under the short publication lock, and out-of-core generations
    /// are pinned only for this call while decoding their ID mappings.
    pub fn list_search_projection_ids(
        &self,
        kinds: &BTreeSet<SearchProjectionKind>,
        after: Option<&str>,
        limit: usize,
        task_context: &RuntimeTaskContext,
    ) -> Result<crate::search::SearchProjectionIdPage> {
        if limit == 0 {
            return Err(HawDBError::Execution(
                "search projection ID page limit must be greater than zero".into(),
            ));
        }
        task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;

        let (governor, request, expected_generation, result_limit) = {
            let published = self.lock_published_read()?;
            let published = published.as_ref().ok_or_else(|| {
                HawDBError::Execution(
                    "search projection publication changed; retry the page".into(),
                )
            })?;
            published.view.snapshot.ensure_usable()?;
            let config = published.view.snapshot.config();
            if let Some(configured) = config.read_result_row_limit()
                && limit > configured
            {
                return Err(HawDBError::Execution(format!(
                    "search projection ID page limit {limit} exceeds configured row limit {configured}"
                )));
            }
            let result_limit = config.max_read_result_payload_bytes.unwrap_or(usize::MAX);
            let control_bytes = limit
                .checked_add(1)
                .and_then(|rows| {
                    rows.checked_mul(
                        size_of::<String>()
                            .saturating_add(size_of::<hawdb_qos::RuntimeRetainedMemory>())
                            .saturating_mul(2),
                    )
                })
                .ok_or_else(|| {
                    HawDBError::Execution("search projection ID page capacity overflow".into())
                })?;
            let (generation, working_bytes, io_slots) = match published.search_projection.as_ref() {
                Some(PublishedSearchProjection::Resident(projection)) => {
                    (projection.snapshot().page_generation(), control_bytes, 0)
                }
                Some(PublishedSearchProjection::OutOfCore(projection)) => (
                    projection.reader().page_generation(),
                    projection
                        .reader()
                        .projection_id_page_working_memory_bytes(limit)?,
                    published.external_seed_io_slots,
                ),
                None => return Err(missing_search_projection_error()),
            };
            let working_bytes = u64::try_from(working_bytes).unwrap_or(u64::MAX);
            (
                published.governor.clone(),
                RuntimeWorkRequest::foreground_query(working_bytes, 0)
                    .with_io_slots(io_slots)
                    .with_blocking(true),
                generation,
                result_limit,
            )
        };

        let permit = admit_runtime(&governor, request, task_context)?;
        let task = permit.bind_task_context(task_context.clone());
        enum Source {
            Resident(crate::search::SearchProjectionIdBatch),
            OutOfCore(
                Arc<crate::search::SearchOutOfCoreReader>,
                Option<Arc<crate::search::SearchOutOfCoreDeltaOverlay>>,
            ),
        }
        let source = {
            let published = self.lock_published_read()?;
            let published = published.as_ref().ok_or_else(|| {
                HawDBError::Execution(
                    "search projection publication changed; retry the page".into(),
                )
            })?;
            let generation = match published.search_projection.as_ref() {
                Some(PublishedSearchProjection::Resident(projection)) => {
                    projection.snapshot().page_generation()
                }
                Some(PublishedSearchProjection::OutOfCore(projection)) => {
                    projection.reader().page_generation()
                }
                None => return Err(missing_search_projection_error()),
            };
            if generation != expected_generation {
                return Err(HawDBError::Execution(
                    "search projection changed while admitting an ID page; retry the page".into(),
                ));
            }
            match published.search_projection.as_ref() {
                Some(PublishedSearchProjection::Resident(projection)) => Source::Resident(
                    projection
                        .snapshot()
                        .list_projection_ids(kinds, after, limit, &task, &permit)?,
                ),
                Some(PublishedSearchProjection::OutOfCore(projection)) => Source::OutOfCore(
                    Arc::clone(&projection.reader),
                    projection.pending_overlay.clone(),
                ),
                None => unreachable!("validated search projection is present"),
            }
        };
        let batch = match source {
            Source::Resident(batch) => batch,
            Source::OutOfCore(projection, overlay) => projection.list_projection_ids_with_overlay(
                overlay.as_deref(),
                kinds,
                after,
                limit,
                &task,
                &permit,
            )?,
        };
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let next = if batch.has_more {
            let last = batch.ids.last().expect("nonempty continued page");
            let memory = permit
                .reserve_retained_memory(u64::try_from(last.len()).unwrap_or(u64::MAX))
                .map_err(HawDBError::from)?;
            Some((last.clone(), memory))
        } else {
            None
        };
        let retained_id_bytes = batch
            .ids
            .iter()
            .try_fold(0u64, |bytes, id| {
                bytes.checked_add(u64::try_from(id.len()).unwrap_or(u64::MAX))
            })
            .and_then(|bytes| {
                next.as_ref().map_or(Some(bytes), |(next, _)| {
                    bytes.checked_add(u64::try_from(next.len()).unwrap_or(u64::MAX))
                })
            })
            .ok_or_else(|| HawDBError::Execution("projection ID page size overflow".into()))?;
        if retained_id_bytes > u64::try_from(result_limit).unwrap_or(u64::MAX) {
            return Err(HawDBError::read_budget_exceeded(
                ReadBudgetResource::PayloadBytes,
                result_limit,
                "search projection ID page exceeds max_read_result_payload_bytes",
            ));
        }
        let (next, cursor_memory) =
            next.map_or((None, None), |(next, memory)| (Some(next), Some(memory)));
        self.finish_canonical_read(Ok(
            crate::search::SearchProjectionIdPage::from_admitted_ids(
                batch.ids,
                next,
                expected_generation,
                retained_id_bytes,
                batch.memory,
                cursor_memory,
            ),
        ))
    }
}

impl EmbeddedStoreHandle {
    pub fn transaction(
        &self,
        statements: &[NowledgeGraphStatement],
    ) -> Result<crate::NowledgeGraphTransactionOutput> {
        self.transaction_context(&RuntimeTaskContext::default(), statements)
    }

    /// Runs [`Self::transaction`] under the caller's deadline and
    /// cancellation; see [`Self::with_transaction_context`] for where they
    /// are honored and the commit boundary.
    pub fn transaction_context(
        &self,
        task_context: &RuntimeTaskContext,
        statements: &[NowledgeGraphStatement],
    ) -> Result<crate::NowledgeGraphTransactionOutput> {
        task_context.checkpoint()?;
        let permit = self.admit_transaction(statements, task_context)?;
        let _unwind = concurrent_owner::PublicationUnwindGuard(&self.read_publication_failed);
        let mut transaction = self.concurrent.begin_admitted_transaction(
            crate::ConcurrentTransactionOptions::default(),
            permit,
            task_context.clone(),
        )?;
        let mut statement_outputs = Vec::with_capacity(statements.len());
        for statement in statements {
            match transaction.query_with_params(&statement.cypher, &statement.parameters) {
                Ok(output) => statement_outputs.push(output),
                Err(error) => {
                    transaction.rollback();
                    return Err(error);
                }
            }
        }
        let commit_output = transaction.commit()?;
        Ok(crate::NowledgeGraphTransactionOutput {
            statement_outputs,
            commit_output,
        })
    }

    /// Executes caller-owned Cypher and SQL statements in one canonical
    /// graph/relational transaction.
    ///
    /// The callback receives the ordinary query-first transaction surface;
    /// no route-specific mutation API or second durability boundary is
    /// introduced. Returning an error rolls back every staged statement.
    pub fn with_transaction<T>(
        &self,
        operation: impl FnOnce(&mut crate::ConcurrentDatabaseTransaction) -> Result<T>,
    ) -> Result<T> {
        self.with_transaction_context(&RuntimeTaskContext::default(), operation)
    }

    /// Runs [`Self::with_transaction`] under the caller's deadline and
    /// cancellation.
    ///
    /// The context's admission priority and wait apply to the transaction's
    /// runtime admission, as described on
    /// [`Self::with_bounded_read_snapshot_context`]; a waiting writer holds no
    /// store guard and no write locks while queued.
    ///
    /// They are honored up to the commit boundary: before runtime admission,
    /// while waiting for another writer's locks, during each statement, when
    /// the commit is about to run, and while a commit waits for live-overlay
    /// headroom before retrying. A stop there returns the typed, non-poisoning
    /// `HawDBError::RuntimeTaskStopped`, rolls back every staged statement and
    /// leaves the handle usable. Once the commit has started its WAL append it
    /// is never interrupted: a deadline that passes then does not fail or undo
    /// it. A lock wait also still ends at the transaction's own lock timeout.
    pub fn with_transaction_context<T>(
        &self,
        task_context: &RuntimeTaskContext,
        operation: impl FnOnce(&mut crate::ConcurrentDatabaseTransaction) -> Result<T>,
    ) -> Result<T> {
        let mut owned = self.begin_owned_transaction_context(task_context)?;
        let result = {
            let inner = owned.transaction_mut_for_callback();
            operation(inner)
        };
        match result {
            Ok(output) => owned.commit().map(|_| output).map_err(HawDBError::from),
            Err(error) => {
                owned.rollback();
                Err(error)
            }
        }
    }

    /// Begins a caller-owned, runtime-admitted embedded transaction using the
    /// default [`RuntimeTaskContext`].
    ///
    /// Reuses the same admission, single-writer serialization, and
    /// publication-failure poisoning semantics as [`Self::with_transaction`].
    pub fn begin_owned_transaction(&self) -> Result<super::EmbeddedOwnedTransaction> {
        self.begin_owned_transaction_context(&RuntimeTaskContext::default())
    }

    /// Begins a caller-owned, runtime-admitted embedded transaction under the
    /// caller's deadline, cancellation, admission policy, and resource
    /// reservation context.
    ///
    /// Reuses the same admission, single-writer serialization, and
    /// publication-failure poisoning semantics as
    /// [`Self::with_transaction_context`]. The returned
    /// [`super::EmbeddedOwnedTransaction`] retains an owner lease so dropping
    /// handle clones does not tear down the publication owner until the
    /// transaction commits, rolls back, or is dropped.
    pub fn begin_owned_transaction_context(
        &self,
        task_context: &RuntimeTaskContext,
    ) -> Result<super::EmbeddedOwnedTransaction> {
        task_context.checkpoint()?;
        let permit = self.admit_typed_transaction(task_context)?;
        let _unwind = concurrent_owner::PublicationUnwindGuard(&self.read_publication_failed);
        let transaction = self.concurrent.begin_admitted_transaction(
            crate::ConcurrentTransactionOptions::default(),
            permit,
            task_context.clone(),
        )?;
        Ok(super::EmbeddedOwnedTransaction::new(
            transaction,
            Arc::clone(&self.read_publication_failed),
            Arc::clone(&self.inner),
        ))
    }

    /// Executes a caller-owned group of bounded Cypher reads against one
    /// immutable graph snapshot.
    pub fn with_read_transaction<T>(
        &self,
        max_estimated_payload_bytes: usize,
        operation: impl FnOnce(&mut crate::DatabaseReadTransaction) -> Result<T>,
    ) -> Result<T> {
        let (_permit, mut transaction) =
            self.canonical_read_transaction(max_estimated_payload_bytes, None)?;
        let result = operation(&mut transaction);
        self.finish_canonical_read(result)
    }

    /// Executes caller-owned reads on one immutable view under one admission
    /// context. Individual statements retain their configured result limits.
    /// The transaction inherits cancellation, deadline and admitted resources;
    /// callers need not attach them again to each query. Hosts that page must
    /// additionally bound cumulative scan work and discard partial aggregates
    /// when the callback fails. A stopped context cannot publish success.
    pub fn with_read_transaction_context<T>(
        &self,
        max_estimated_payload_bytes: usize,
        task_context: &RuntimeTaskContext,
        operation: impl FnOnce(&mut crate::DatabaseReadTransaction) -> Result<T>,
    ) -> Result<T> {
        task_context.checkpoint()?;
        let (_permit, mut transaction) = self.canonical_read_transaction_with_context(
            max_estimated_payload_bytes,
            None,
            task_context,
        )?;
        task_context.checkpoint()?;
        let result = operation(&mut transaction).and_then(|output| {
            task_context.checkpoint()?;
            Ok(output)
        });
        self.finish_canonical_read(result)
    }

    /// Executes App-owned Cypher and PostgreSQL reads against one immutable
    /// graph/relational snapshot while the search projection is pinned.
    /// Budgets are cumulative across every statement in the callback.
    pub fn with_bounded_read_snapshot<T>(
        &self,
        budget: EmbeddedReadSnapshotBudget,
        operation: impl FnOnce(&mut EmbeddedReadSnapshot<'_>) -> Result<T>,
    ) -> Result<T> {
        self.with_bounded_read_snapshot_context(budget, &RuntimeTaskContext::default(), operation)
    }

    /// Executes one bounded App read snapshot under the caller's cancellation,
    /// deadline, and resource reservation context.
    ///
    /// The context also selects the admission policy: an opportunistic read
    /// can rank behind other work with
    /// [`RuntimeTaskContext::with_admission_queue_priority`] and wait in the
    /// governor's priority queue with
    /// [`RuntimeTaskContext::with_admission_wait`] instead of being refused
    /// at once. Prefer the queue rank to
    /// [`RuntimeTaskContext::with_admission_priority`]: the latter moves a
    /// read into the Background pool, which automatic checkpoints share (one
    /// task below eight CPUs), so a long read there delays the checkpoint
    /// that committing writers may wait for. The context never
    /// moves a transaction into the Background pool; one whose statements all
    /// plan as Background work (or that has none) is admitted there as before.
    ///
    /// Recommended host tiering: user requests use the default context
    /// (immediate, Foreground) on a governor with
    /// `RuntimeGovernor::set_foreground_preempts_queued_background(true)`; a
    /// replay writer and shadow-comparison reads rank `Background` with a
    /// wait. Users then never yield to queued ranked work, the writer is
    /// FIFO with waiting shadow reads, and maintenance keeps
    /// its own pool. The same policy applies to the handle's other context-taking
    /// admissions: bounded and graph read snapshots, admitted queries and
    /// streaming reads, `transaction_context` and `with_transaction_context`,
    /// typed search (`search_candidates_with_report_context`,
    /// `search_projection_documents_with_report_context`), search projection
    /// ID pages, `checkpoint_context` and
    /// `compact_search_projection_segments_with_context`. Other typed
    /// maintenance and context-free methods keep the default (immediate,
    /// operation priority). No store guard or publication lock is held while
    /// queued. An admission wait that ends returns the typed
    /// `RuntimeAdmissionRefused` with `waited` set; cancellation or the task
    /// deadline while queued returns `RuntimeTaskStopped`.
    ///
    /// Do not wait for a nested admission inside the `operation` callback
    /// (or a transaction callback): the outer permit stays held, so on a
    /// one-CPU governor an `Unbounded` nested wait without a task deadline
    /// never returns. Use a bounded wait, or admit sequentially.
    pub fn with_bounded_read_snapshot_context<T>(
        &self,
        budget: EmbeddedReadSnapshotBudget,
        task_context: &RuntimeTaskContext,
        operation: impl FnOnce(&mut EmbeddedReadSnapshot<'_>) -> Result<T>,
    ) -> Result<T> {
        self.with_bounded_read_snapshot_kind(budget, true, task_context, operation)
    }

    /// Executes bounded graph and relational reads from the published committed
    /// view. Acquisition and callback execution can overlap a staging writer.
    ///
    /// External search projections are deliberately unavailable: vector queries
    /// fail and the report contains no projection epochs. Use
    /// `with_bounded_read_snapshot` when a pinned projection is required.
    pub fn with_bounded_graph_read_snapshot<T>(
        &self,
        budget: EmbeddedReadSnapshotBudget,
        operation: impl FnOnce(&mut EmbeddedReadSnapshot<'_>) -> Result<T>,
    ) -> Result<T> {
        self.with_bounded_graph_read_snapshot_context(
            budget,
            &RuntimeTaskContext::default(),
            operation,
        )
    }

    /// Executes one published graph snapshot under the caller's cancellation,
    /// deadline, and resource reservation context.
    pub fn with_bounded_graph_read_snapshot_context<T>(
        &self,
        budget: EmbeddedReadSnapshotBudget,
        task_context: &RuntimeTaskContext,
        operation: impl FnOnce(&mut EmbeddedReadSnapshot<'_>) -> Result<T>,
    ) -> Result<T> {
        self.with_bounded_read_snapshot_kind(budget, false, task_context, operation)
    }

    pub(super) fn with_bounded_read_snapshot_kind<T>(
        &self,
        budget: EmbeddedReadSnapshotBudget,
        pin_projection: bool,
        task_context: &RuntimeTaskContext,
        operation: impl FnOnce(&mut EmbeddedReadSnapshot<'_>) -> Result<T>,
    ) -> Result<T> {
        if budget.max_rows == 0 {
            return Err(HawDBError::Execution(
                "bounded read snapshot requires max_rows greater than zero".to_string(),
            ));
        }
        if budget.max_payload_bytes == 0 {
            return Err(HawDBError::Execution(
                "bounded read snapshot requires max_payload_bytes greater than zero".to_string(),
            ));
        }
        if !pin_projection {
            let (_permit, transaction, instance_identity) = self
                .canonical_read_transaction_with_instance(
                    budget.max_payload_bytes,
                    Some(budget.max_rows),
                    task_context,
                )?;
            let mut snapshot = EmbeddedReadSnapshot::new(
                transaction,
                instance_identity,
                budget,
                None,
                _permit.bind_task_context(task_context.clone()),
                &_permit,
            );
            return self.finish_canonical_read(operation(&mut snapshot));
        }
        let permit = self.admit_typed_read(budget.max_payload_bytes, task_context)?;
        let task_context = permit.bind_task_context(task_context.clone());
        let _permit = permit;
        let (view, identity, captured_projection) = {
            let current = self.lock_published_read()?;
            let current = current.as_ref().ok_or_else(|| {
                HawDBError::StorageIntegrity("canonical read publication is unavailable".into())
            })?;
            (
                Arc::clone(&current.view),
                current.instance_identity.clone(),
                current
                    .search_projection
                    .as_ref()
                    .map(PublishedSearchProjection::capture),
            )
        };
        let retained_projection = captured_projection
            .map(|captured| captured.retain(&_permit))
            .transpose()?;
        let configured_rows = view
            .snapshot
            .config()
            .read_result_row_limit()
            .unwrap_or(usize::MAX);
        if budget.max_rows > configured_rows {
            return Err(HawDBError::Execution(format!(
                "bounded read snapshot row budget {} exceeds configured limit {configured_rows}",
                budget.max_rows
            )));
        }
        let transaction = view.begin_read_transaction_with_context(&task_context)?;
        drop(view);
        let mut snapshot = EmbeddedReadSnapshot::new(
            transaction,
            identity,
            budget,
            retained_projection
                .as_ref()
                .map(RetainedSearchProjection::as_external_ref),
            task_context,
            &_permit,
        );
        self.finish_canonical_read(operation(&mut snapshot))
    }

    pub fn hawdb_lightning_initial_import_apply_with_document_identities(
        &self,
        encoded_graph_stream: &str,
        encoded_relational_stream: &[u8],
        manifest: &HawDBLightningBootstrapManifest,
        projection_freshness: Option<&SearchProjectionFreshness>,
        checkpoint: Option<&HawDBLightningInitialImportCheckpoint>,
        document_identities: &[HawDBLightningInitialImportDocumentIdentity],
    ) -> Result<HawDBLightningInitialImportApplyReport> {
        let estimated_input_bytes = encoded_graph_stream
            .len()
            .saturating_add(encoded_relational_stream.len())
            .saturating_add(
                document_identities
                    .iter()
                    .map(|identity| identity.document_id.len())
                    .sum::<usize>(),
            );
        let _permit = self.admit_typed_maintenance(
            RuntimeWorkPriority::Background,
            estimated_input_bytes,
            1,
        )?;
        self.write_store()?
            .graph_mut()
            .database_mut()
            .hawdb_lightning_initial_import_apply_with_document_identities(
                encoded_graph_stream,
                encoded_relational_stream,
                manifest,
                projection_freshness,
                checkpoint,
                document_identities,
            )
    }

    /// Admits a search projection delta publication up front and returns an
    /// opaque [`SearchMaintenancePermit`] holding the governor slot, working
    /// memory floor, task context and admitted byte budget (#2148).
    ///
    /// Hosts can admit first, then take their own lock, then call
    /// [`Self::apply_search_projection_delta_and_checkpoint_with_permit`] so
    /// the host lock is never held while queued in the governor. Dropping the
    /// permit releases the slot immediately. The task appears as
    /// `"search_delta"` in `active_background_tasks()`.
    pub fn admit_search_projection_maintenance(
        &self,
        input_bytes: usize,
        admission: &SearchMaintenanceAdmission,
    ) -> Result<SearchMaintenancePermit> {
        let task = admission.task_context();
        let priority = admission.priority.work_priority();
        let maintenance = self.admit_search_projection_maintenance_labelled(
            priority,
            input_bytes,
            &task,
            "search_delta",
        )?;
        Ok(SearchMaintenancePermit::new(
            &self.inner,
            maintenance,
            task,
            priority,
            input_bytes,
            "search_delta",
        ))
    }

    /// Applies an externally materialized projection batch under a permit
    /// previously returned by [`Self::admit_search_projection_maintenance`]
    /// without admitting a second time (#2148).
    ///
    /// Refuses (without applying anything and dropping the permit) if the
    /// permit belongs to a different handle, was admitted for another
    /// operation, or if `search_projection_delta_bytes(&delta)` exceeds the
    /// permit's admitted byte budget.
    pub fn apply_search_projection_delta_and_checkpoint_with_permit(
        &self,
        delta: SearchProjectionDelta,
        permit: SearchMaintenancePermit,
    ) -> Result<SearchProjectionDeltaReport> {
        let delta_bytes = search_projection_delta_bytes(&delta);
        permit.validate(&self.inner, "search_delta", delta_bytes)?;
        let task = permit.task();
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let mut store = self.write_store_with_task(task)?;
        if self.batch_publish_enabled {
            let (mut report, should_flush) =
                store.stage_incremental_search_delta(delta, permit.work_priority(), task)?;
            if should_flush
                && let Some(flush_report) =
                    store.flush_incremental_search_with_permit(permit.execution_permit(), task)?
            {
                EmbeddedStore::merge_flush_delta_report(&mut report, flush_report);
            }
            return Ok(report);
        }
        if store.incremental_search_enabled() {
            store.apply_incremental_search_delta_with_estimate(
                delta,
                permit.execution_permit(),
                task,
                Some(u64::try_from(delta_bytes).unwrap_or(u64::MAX)),
            )
        } else {
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
            store.apply_search_projection_delta_and_checkpoint(delta)
        }
    }

    /// Applies an externally materialized projection batch and makes it
    /// durable before returning. This is the library boundary used when Mem
    /// imports a legacy LanceDB projection without rebuilding embeddings.
    /// An empty batch still rewrites a resident projection; use
    /// [`Self::advance_search_projection_source_epoch`] to move only the epoch.
    pub fn apply_search_projection_delta_and_checkpoint(
        &self,
        delta: SearchProjectionDelta,
    ) -> Result<SearchProjectionDeltaReport> {
        self.apply_search_projection_delta_and_checkpoint_with_admission(
            delta,
            &SearchMaintenanceAdmission::default(),
        )
    }

    /// [`Self::apply_search_projection_delta_and_checkpoint`] under a caller
    /// chosen [`SearchMaintenanceAdmission`]: the call may queue in the
    /// Background pool for up to its wait window instead of being refused at
    /// once, and its deadline and cancellation bound the admission wait, the
    /// store lock wait and the build. Stopping while queued returns
    /// `RuntimeTaskStopped` and applies nothing. The pool is Background
    /// unless the admission selects Foreground; pass a wait window at least
    /// as long as the longest single Background hold.
    /// `SearchMaintenanceAdmission::default()` behaves like
    /// the plain entry point; `.foreground()` admits the call in the Foreground
    /// pool instead (see [`SearchMaintenancePriority`]).
    ///
    /// The permit is admitted before the store lock is taken, so a queued
    /// call never blocks the writer whose capacity it waits for. Once
    /// admitted, it waits at most `MAINTENANCE_STORE_LOCK_WAIT` for the store
    /// write lock before releasing the permit so queued Background work (such
    /// as the automatic checkpoint owner) can proceed (#2145). Queued calls
    /// re-enter the admission queue; immediate calls return a retryable
    /// `BranchBusy`.
    pub fn apply_search_projection_delta_and_checkpoint_with_admission(
        &self,
        delta: SearchProjectionDelta,
        admission: &SearchMaintenanceAdmission,
    ) -> Result<SearchProjectionDeltaReport> {
        let task = admission.task_context();
        if self.batch_publish_enabled {
            let (mut report, should_flush) = {
                let mut store = self.write_store_with_task(&task)?;
                store.stage_incremental_search_delta(
                    delta,
                    admission.priority.work_priority(),
                    &task,
                )?
            };
            if should_flush
                && let Some(flush_report) =
                    self.flush_search_projection_with_admission(admission)?
            {
                EmbeddedStore::merge_flush_delta_report(&mut report, flush_report);
            }
            return Ok(report);
        }
        let delta_bytes = search_projection_delta_bytes(&delta);
        let (maintenance, mut store) = self.admit_and_write_store_for_maintenance(
            admission.priority.work_priority(),
            delta_bytes,
            &task,
            "search_delta",
        )?;
        if store.incremental_search_enabled() {
            store.apply_incremental_search_delta_with_estimate(
                delta,
                maintenance.permit(),
                &task,
                Some(u64::try_from(delta_bytes).unwrap_or(u64::MAX)),
            )
        } else {
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
            store.apply_search_projection_delta_and_checkpoint(delta)
        }
    }

    /// Applies one externally materialized initial-import page and records its
    /// immutable source provenance without making either durable. See
    /// [`EmbeddedStore::apply_initial_import_projection_delta`] for the
    /// crash/resume contract: nothing applied here survives a crash until
    /// [`Self::checkpoint_initial_import_projection`] returns `Ok`.
    pub fn apply_initial_import_projection_delta(
        &self,
        delta: SearchProjectionDelta,
        import_source_graph_commit_epoch: u64,
    ) -> Result<SearchProjectionDeltaReport> {
        let _permit = self.admit_typed_maintenance(
            RuntimeWorkPriority::Background,
            search_projection_delta_bytes(&delta),
            1,
        )?;
        self.write_store()?
            .apply_initial_import_projection_delta(delta, import_source_graph_commit_epoch)
    }

    /// [`Self::apply_initial_import_projection_delta`] under a caller-chosen
    /// [`SearchMaintenanceAdmission`] (#1715).
    ///
    /// With [`SearchMaintenanceAdmission::with_wait`], the call queues in the
    /// governor's admission queue (holding no store lock) instead of failing
    /// fast with `background_task_saturated` on single-slot Background hosts.
    /// A wait timeout returns a retryable `RuntimeAdmissionRefused`; a
    /// deadline or cancellation while queued or waiting for the store write
    /// lock returns `RuntimeTaskStopped`. In both error cases nothing is
    /// applied and pending counters stay unchanged.
    pub fn apply_initial_import_projection_delta_with_admission(
        &self,
        delta: SearchProjectionDelta,
        import_source_graph_commit_epoch: u64,
        admission: &SearchMaintenanceAdmission,
    ) -> Result<SearchProjectionDeltaReport> {
        let task = admission.task_context();
        let (_permit, mut store) = self.admit_and_write_store_for_typed_maintenance(
            admission.priority.work_priority(),
            search_projection_delta_bytes(&delta),
            1,
            &task,
        )?;
        store.apply_initial_import_projection_delta(delta, import_source_graph_commit_epoch)
    }

    /// Makes every initial-import page applied so far durable by publishing
    /// one new resident projection generation. Each call rewrites the whole
    /// projection; schedule calls geometrically rather than per page. To move
    /// only the source epoch, use [`Self::advance_search_projection_source_epoch`].
    pub fn checkpoint_initial_import_projection(&self) -> Result<SearchCheckpointReport> {
        let _permit = self.admit_typed_maintenance(RuntimeWorkPriority::Background, 0, 1)?;
        self.write_store()?.checkpoint_initial_import_projection()
    }

    /// [`Self::checkpoint_initial_import_projection`] under a caller-chosen
    /// [`SearchMaintenanceAdmission`] (#1715).
    ///
    /// Queues without holding the store write lock when the admission wait
    /// policy allows waiting. A refused wait or stopped task writes nothing
    /// and preserves all resident pages and pending counters.
    pub fn checkpoint_initial_import_projection_with_admission(
        &self,
        admission: &SearchMaintenanceAdmission,
    ) -> Result<SearchCheckpointReport> {
        let task = admission.task_context();
        let (_permit, mut store) = self.admit_and_write_store_for_typed_maintenance(
            admission.priority.work_priority(),
            0,
            1,
            &task,
        )?;
        store.checkpoint_initial_import_projection()
    }

    /// Reports initial-import pages that are resident but not yet durable.
    pub fn initial_import_projection_pending(
        &self,
    ) -> Result<Option<InitialImportProjectionPending>> {
        Ok(self.read_store()?.initial_import_projection_pending())
    }

    /// Applies one externally materialized import batch, records its immutable
    /// source provenance, and checkpoints both before acknowledging success.
    /// Equivalent to [`Self::apply_initial_import_projection_delta`] followed
    /// by [`Self::checkpoint_initial_import_projection`] under one admission.
    pub fn apply_initial_import_projection_delta_and_checkpoint(
        &self,
        delta: SearchProjectionDelta,
        import_source_graph_commit_epoch: u64,
    ) -> Result<SearchProjectionDeltaReport> {
        let _permit = self.admit_typed_maintenance(
            RuntimeWorkPriority::Background,
            search_projection_delta_bytes(&delta),
            1,
        )?;
        self.write_store()?
            .apply_initial_import_projection_delta_and_checkpoint(
                delta,
                import_source_graph_commit_epoch,
            )
    }

    /// [`Self::apply_initial_import_projection_delta_and_checkpoint`] under a
    /// caller-chosen [`SearchMaintenanceAdmission`] (#1715).
    ///
    /// Queues without holding the store write lock when the admission wait
    /// policy allows waiting. A refused wait or stopped task returns before
    /// touching the store, leaving resident and durable state unchanged.
    pub fn apply_initial_import_projection_delta_and_checkpoint_with_admission(
        &self,
        delta: SearchProjectionDelta,
        import_source_graph_commit_epoch: u64,
        admission: &SearchMaintenanceAdmission,
    ) -> Result<SearchProjectionDeltaReport> {
        let task = admission.task_context();
        let (_permit, mut store) = self.admit_and_write_store_for_typed_maintenance(
            admission.priority.work_priority(),
            search_projection_delta_bytes(&delta),
            1,
            &task,
        )?;
        store.apply_initial_import_projection_delta_and_checkpoint(
            delta,
            import_source_graph_commit_epoch,
        )
    }

    pub fn query_with_params_with_report_options(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options_context(
            cypher,
            parameters,
            options,
            &RuntimeTaskContext::default(),
        )
    }

    pub fn query_with_params_with_report_options_context(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
        task_context: &RuntimeTaskContext,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_admitted_report(cypher, parameters, options, task_context)
    }

    pub fn read_query(
        &self,
        cypher: &str,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        self.read_query_with_params(cypher, &BTreeMap::new(), options)
    }

    pub fn read_query_with_params(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        let mut output = self
            .read_query_with_params_streaming_collect(cypher, parameters, options)
            .map_err(|error| legacy_embedded_read_error(error, options))?;
        output.report.streaming = false;
        Ok(output)
    }

    pub fn read_query_with_params_streaming(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.read_query_with_params_streaming_context(
            cypher,
            parameters,
            options,
            &RuntimeTaskContext::default(),
            consumer,
        )
    }

    pub fn read_query_with_params_streaming_context(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        task_context: &RuntimeTaskContext,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.with_admitted_graph_read(
            cypher,
            parameters,
            options,
            task_context,
            |read, prepared, limits, context, _| {
                read.query_prepared_with_params_streaming_context(
                    prepared,
                    parameters,
                    limits,
                    crate::executor::StreamDelivery::Validated,
                    context,
                    consumer,
                )
            },
        )
    }

    /// Admits and streams owned rows incrementally as batches are produced
    /// while strictly enforcing row and payload limits on every emitted row.
    ///
    /// Unlike [`Self::read_query_with_params_streaming`], this opts into
    /// incremental delivery (`StreamDelivery::Incremental`) without pre-callback
    /// full-result buffering; a late error or limit violation may be returned
    /// after earlier rows were delivered to `consumer`.
    pub fn read_query_with_params_streaming_incremental(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.read_query_with_params_streaming_incremental_context(
            cypher,
            parameters,
            options,
            &RuntimeTaskContext::default(),
            consumer,
        )
    }

    /// Context-aware counterpart of
    /// [`Self::read_query_with_params_streaming_incremental`].
    pub fn read_query_with_params_streaming_incremental_context(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        task_context: &RuntimeTaskContext,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.with_admitted_graph_read(
            cypher,
            parameters,
            options,
            task_context,
            |read, prepared, limits, context, _| {
                read.query_prepared_with_params_streaming_context(
                    prepared,
                    parameters,
                    limits,
                    crate::executor::StreamDelivery::Incremental,
                    context,
                    consumer,
                )
            },
        )
    }

    pub fn read_query_with_params_streaming_collect(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        self.with_admitted_graph_read(
            cypher,
            parameters,
            options,
            &RuntimeTaskContext::default(),
            |read, prepared, limits, context, mode| {
                let bounded = read.query_prepared_with_params_profiled_context(
                    prepared, parameters, limits, context,
                )?;
                let mut output = bounded_embedded_read_output(mode, bounded, options)?;
                output.report.streaming = true;
                Ok(output)
            },
        )
    }
}
impl EmbeddedStoreHandle {
    pub fn search_candidates(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_report(request)
    }

    pub fn search_candidates_with_report(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.with_admitted_search(|read| read.search_candidates(request))
    }

    pub fn search_typed_candidates(
        &self,
        request: &TypedSearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.search_typed_candidates_with_report(request)
    }

    pub fn search_typed_candidates_with_report(
        &self,
        request: &TypedSearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.with_admitted_search(|read| read.search_typed_candidates(request))
    }

    /// Runs [`Self::search_candidates_with_report`] under the caller's
    /// admission policy (priority and wait), cancellation and deadline, so a
    /// shadow-comparison search can run at Background priority.
    pub fn search_candidates_with_report_context(
        &self,
        request: &SearchCandidateRequest,
        task_context: &RuntimeTaskContext,
    ) -> Result<SearchCandidateOutput> {
        self.with_admitted_search_context(task_context, |read| read.search_candidates(request))
    }

    pub fn validate_sampled_vector_recall(
        &self,
        options: VectorRecallValidationOptions,
    ) -> Result<VectorRecallValidationReport> {
        self.read_store()?.validate_sampled_vector_recall(options)
    }

    pub fn qualify_sampled_vector_recall_for_production(
        &self,
        options: VectorRecallValidationOptions,
        evidence_binding: crate::ProductionEvidenceBinding,
        expected_identity: crate::ProductionQualificationIdentity,
    ) -> Result<VectorRecallProductionQualificationReport> {
        self.read_store()?
            .qualify_sampled_vector_recall_for_production(
                options,
                evidence_binding,
                expected_identity,
            )
    }

    pub fn search_candidate_readiness(
        &self,
        request: &SearchCandidateRequest,
        options: &SearchCandidateReadinessOptions,
    ) -> Result<SearchCandidateReadinessReport> {
        Ok(self
            .search_candidates_with_report(request)?
            .readiness_report(options))
    }

    pub fn search_candidate_shadow_evidence_json<I, S>(
        &self,
        request: &SearchCandidateRequest,
        primary_candidate_ids: I,
    ) -> Result<serde_json::Value>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.with_admitted_search(|read| read.shadow_evidence_json(request, primary_candidate_ids))
    }

    pub fn slow_query_report(&self) -> Result<SlowQueryReport> {
        Ok(self.read_store()?.slow_query_report())
    }

    pub fn slow_query_report_json(&self) -> Result<serde_json::Value> {
        Ok(self.read_store()?.slow_query_report_json())
    }

    pub fn runtime_status(&self) -> Result<EmbeddedRuntimeStatus> {
        self.read_store()?.runtime_status()
    }

    /// See [`crate::Database::graph_change_commit_epoch`].
    pub fn graph_change_commit_epoch(&self) -> Result<u64> {
        self.read_store()?
            .graph
            .database()
            .graph_change_commit_epoch()
    }

    /// See [`crate::Database::graph_node_changes`].
    pub fn graph_node_changes(
        &self,
        from_commit_epoch: u64,
        to_commit_epoch: u64,
        max_changes: std::num::NonZeroUsize,
    ) -> Result<crate::GraphNodeChangesRead> {
        self.read_store()?.graph.database().graph_node_changes(
            from_commit_epoch,
            to_commit_epoch,
            max_changes,
        )
    }

    /// Current admitted database instance; does not retain a target fence.
    pub fn database_instance_identity(&self) -> Result<crate::DatabaseInstanceIdentity> {
        self.read_store()?.graph.database().instance_identity()
    }

    pub fn production_resource_profile(
        &self,
        statement: &NowledgeGraphStatement,
        mut limits: StorageResourceProfileLimits,
        evidence_binding: crate::ProductionEvidenceBinding,
        expected_identity: crate::ProductionQualificationIdentity,
    ) -> Result<StorageResourceProfileReport> {
        limits.validate()?;
        evidence_binding.validate_for(&expected_identity)?;
        self.with_admitted_graph_read(
            &statement.cypher,
            &statement.parameters,
            &EmbeddedReadOptions {
                max_rows: Some(limits.max_output_rows),
                max_estimated_payload_bytes: Some(limits.max_output_payload_bytes),
            },
            &RuntimeTaskContext::default(),
            |read, prepared, admitted, context, _| {
                limits.max_output_rows = limits
                    .max_output_rows
                    .min(admitted.max_rows.unwrap_or(usize::MAX));
                limits.max_output_payload_bytes = limits
                    .max_output_payload_bytes
                    .min(admitted.max_payload_bytes.unwrap_or(usize::MAX));
                read.storage_resource_profile_for_production_with_context(
                    prepared,
                    &statement.parameters,
                    limits,
                    evidence_binding,
                    expected_identity,
                    context,
                )
            },
        )
    }

    pub fn production_status(
        &self,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
    ) -> Result<EmbeddedProductionStatus> {
        self.read_store()?.production_status(route_ownership)
    }

    pub fn production_status_json(
        &self,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
    ) -> Result<serde_json::Value> {
        self.read_store()?.production_status_json(route_ownership)
    }

    pub fn cutover_controls_report(
        &self,
        controls: CutoverControls,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
    ) -> Result<CutoverControlsReport> {
        self.read_store()?
            .cutover_controls_report(controls, route_ownership)
    }

    pub fn cutover_controls_report_with_initial_import_cutover_catch_up(
        &self,
        controls: CutoverControls,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
        initial_import_cutover_catch_up: Option<&HawDBLightningInitialImportCutoverCatchUpReport>,
    ) -> Result<CutoverControlsReport> {
        self.read_store()?
            .cutover_controls_report_with_initial_import_cutover_catch_up(
                controls,
                route_ownership,
                initial_import_cutover_catch_up,
            )
    }

    pub fn cutover_controls_report_with_initial_import_recovery(
        &self,
        controls: CutoverControls,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
        initial_import_recovery: Option<&HawDBLightningInitialImportRecoveryReadinessReport>,
    ) -> Result<CutoverControlsReport> {
        self.read_store()?
            .cutover_controls_report_with_initial_import_recovery(
                controls,
                route_ownership,
                initial_import_recovery,
            )
    }

    pub fn cutover_controls_report_json(
        &self,
        controls: CutoverControls,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
    ) -> Result<serde_json::Value> {
        self.read_store()?
            .cutover_controls_report_json(controls, route_ownership)
    }

    pub fn cutover_controls_report_json_with_initial_import_cutover_catch_up(
        &self,
        controls: CutoverControls,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
        initial_import_cutover_catch_up: Option<&HawDBLightningInitialImportCutoverCatchUpReport>,
    ) -> Result<serde_json::Value> {
        self.read_store()?
            .cutover_controls_report_json_with_initial_import_cutover_catch_up(
                controls,
                route_ownership,
                initial_import_cutover_catch_up,
            )
    }

    pub fn library_readiness(&self, options: &ReadinessOptions) -> Result<LibraryReadinessReport> {
        self.read_store()?.library_readiness(options)
    }

    pub fn library_readiness_json(&self, options: &ReadinessOptions) -> Result<serde_json::Value> {
        self.read_store()?.library_readiness_json(options)
    }

    pub fn readiness_dashboard(&self, options: &ReadinessOptions) -> Result<ReadinessDashboard> {
        self.read_store()?.readiness_dashboard(options)
    }

    pub fn readiness_dashboard_json(
        &self,
        options: &ReadinessOptions,
    ) -> Result<serde_json::Value> {
        self.read_store()?.readiness_dashboard_json(options)
    }

    pub fn operations_readiness(
        &self,
        options: &ReadinessOptions,
    ) -> Result<OperationsReadinessReport> {
        self.read_store()?.operations_readiness(options)
    }

    pub fn operations_readiness_json(
        &self,
        options: &ReadinessOptions,
    ) -> Result<serde_json::Value> {
        self.read_store()?.operations_readiness_json(options)
    }

    pub fn query_runtime_preflight(
        &self,
        probes: &[NowledgeQueryRuntimePreflightProbe],
    ) -> Result<NowledgeQueryRuntimePreflightReport> {
        Ok(self.write_store()?.query_runtime_preflight(probes))
    }

    pub fn query_runtime_preflight_json(
        &self,
        probes: &[NowledgeQueryRuntimePreflightProbe],
    ) -> Result<serde_json::Value> {
        Ok(self.write_store()?.query_runtime_preflight_json(probes))
    }

    /// See [`EmbeddedStore::externally_owned_rows_required`].
    pub fn externally_owned_rows_required(&self) -> Result<Option<ExternallyOwnedRowsToken>> {
        self.read_store()?.externally_owned_rows_required()
    }

    /// Acknowledges that the host re-pushed its externally owned rows for
    /// `token`. See [`EmbeddedStore::acknowledge_externally_owned_rows_restored`]:
    /// a stale token returns `Ok(false)` and changes nothing.
    pub fn acknowledge_externally_owned_rows_restored(
        &self,
        token: ExternallyOwnedRowsToken,
    ) -> Result<bool> {
        self.write_store()?
            .acknowledge_externally_owned_rows_restored(token)
    }

    pub fn catch_up_search_projection(
        &self,
        max_operations_per_batch: usize,
        max_batches: usize,
    ) -> Result<SearchProjectionCatchUpReport> {
        let estimated_operations = max_operations_per_batch.saturating_mul(max_batches);
        let estimated_input_bytes =
            estimated_operations.saturating_mul(SEARCH_PROJECTION_CHANGEFEED_OPERATION_BYTES);
        let _permit = self.admit_typed_maintenance(
            RuntimeWorkPriority::Background,
            estimated_input_bytes,
            1,
        )?;
        self.write_store()?
            .catch_up_search_projection(max_operations_per_batch, max_batches)
    }

    /// Runs bounded unified graph-and-relational projection catch-up through
    /// the embedded library handle.
    pub fn catch_up_search_projection_with_relational<F>(
        &self,
        max_operations_per_batch: usize,
        max_batches: usize,
        relational_hydrator: F,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        let estimated_operations = max_operations_per_batch.saturating_mul(max_batches);
        let estimated_input_bytes =
            estimated_operations.saturating_mul(SEARCH_PROJECTION_CHANGEFEED_OPERATION_BYTES);
        let _permit = self.admit_typed_maintenance(
            RuntimeWorkPriority::Background,
            estimated_input_bytes,
            1,
        )?;
        self.write_store()?
            .catch_up_search_projection_with_relational(
                max_operations_per_batch,
                max_batches,
                relational_hydrator,
            )
    }

    /// Runs legacy unified catch-up and invokes the host hydrator per batch.
    /// The selected interval must reach the pinned source epoch; a shorter
    /// prefix is refused before publication. For bounded resumable private work,
    /// use `open_or_create_search_projection_consumer` and `begin_catch_up`.
    /// This compatibility rule applies to both full-residency and incremental
    /// maintenance modes; increasing limits is not a bounded-progress protocol.
    pub fn catch_up_search_projection_with_batch_hydrator<F>(
        &self,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        batch_hydrator: F,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        self.catch_up_search_projection_with_batch_hydrator_inner(
            RuntimeWorkPriority::Background,
            max_change_operations_per_batch,
            max_projection_operations_per_batch,
            max_batches,
            None::<fn(&mut DatabaseReadTransaction) -> Result<()>>,
            batch_hydrator,
        )
    }

    /// Runs bounded Search catch-up in the caller-selected runtime lane.
    ///
    /// Explicit host work may select `Foreground` without competing for the
    /// background maintenance lane. Admission still enforces the selected
    /// lane's task, memory and I/O limits. Existing catch-up methods retain
    /// their background priority; this does not change scheduled maintenance.
    pub fn catch_up_search_projection_with_priority_and_batch_hydrator<F>(
        &self,
        priority: RuntimeWorkPriority,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        batch_hydrator: F,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        self.catch_up_search_projection_with_batch_hydrator_inner(
            priority,
            max_change_operations_per_batch,
            max_projection_operations_per_batch,
            max_batches,
            None::<fn(&mut DatabaseReadTransaction) -> Result<()>>,
            batch_hydrator,
        )
    }

    /// Validates caller-owned target state and runs bounded Search catch-up
    /// under one embedded write owner. A rejected guard cannot publish a
    /// projection batch, and another mutation through this handle cannot
    /// change the guarded Graph state before catch-up completes.
    ///
    /// The guard must use bounded reads and must not reenter this handle.
    pub fn catch_up_search_projection_with_guard_and_batch_hydrator<G, F>(
        &self,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        guard: G,
        batch_hydrator: F,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        G: FnOnce(&mut DatabaseReadTransaction) -> Result<()>,
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        self.catch_up_search_projection_with_batch_hydrator_inner(
            RuntimeWorkPriority::Background,
            max_change_operations_per_batch,
            max_projection_operations_per_batch,
            max_batches,
            Some(guard),
            batch_hydrator,
        )
    }

    /// [`Self::catch_up_search_projection_with_batch_hydrator`] under a
    /// caller chosen [`SearchMaintenanceAdmission`] (see
    /// [`Self::apply_search_projection_delta_and_checkpoint_with_admission`]
    /// for the queueing, deadline and pool rules). The deadline and
    /// cancellation also stop the batch loop between batches.
    ///
    /// One permit covers the whole call, so with `.foreground()` it holds a
    /// Foreground slot, the store write lock and the working-memory
    /// reservation for all its batches: more than
    /// [`SearchMaintenanceAdmission::MAX_FOREGROUND_CATCH_UP_BATCHES`] batches
    /// is refused with `HawDBError::Semantic` before admission.
    pub fn catch_up_search_projection_with_batch_hydrator_and_admission<F>(
        &self,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        admission: &SearchMaintenanceAdmission,
        batch_hydrator: F,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        admission.check_catch_up_batches(max_batches)?;
        self.catch_up_search_projection_with_batch_hydrator_admitted(
            admission.priority.work_priority(),
            (
                max_change_operations_per_batch,
                max_projection_operations_per_batch,
                max_batches,
            ),
            None::<fn(&mut DatabaseReadTransaction) -> Result<()>>,
            batch_hydrator,
            Some(&admission.task_context()),
        )
    }

    /// [`Self::catch_up_search_projection_with_guard_and_batch_hydrator`]
    /// under a caller chosen [`SearchMaintenanceAdmission`].
    pub fn catch_up_search_projection_with_guard_batch_hydrator_and_admission<G, F>(
        &self,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        admission: &SearchMaintenanceAdmission,
        guard: G,
        batch_hydrator: F,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        G: FnOnce(&mut DatabaseReadTransaction) -> Result<()>,
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        admission.check_catch_up_batches(max_batches)?;
        self.catch_up_search_projection_with_batch_hydrator_admitted(
            admission.priority.work_priority(),
            (
                max_change_operations_per_batch,
                max_projection_operations_per_batch,
                max_batches,
            ),
            Some(guard),
            batch_hydrator,
            Some(&admission.task_context()),
        )
    }

    pub(super) fn catch_up_search_projection_with_batch_hydrator_inner<G, F>(
        &self,
        priority: RuntimeWorkPriority,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        guard: Option<G>,
        batch_hydrator: F,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        G: FnOnce(&mut DatabaseReadTransaction) -> Result<()>,
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        self.catch_up_search_projection_with_batch_hydrator_admitted(
            priority,
            (
                max_change_operations_per_batch,
                max_projection_operations_per_batch,
                max_batches,
            ),
            guard,
            batch_hydrator,
            None,
        )
    }

    /// Admits a search projection catch-up up front and returns an opaque
    /// [`SearchMaintenancePermit`] for
    /// [`Self::catch_up_search_projection_with_batch_hydrator_and_permit`]
    /// (#2148). The task appears as `"search_catch_up"` in
    /// `active_background_tasks()`.
    pub fn admit_search_projection_catch_up(
        &self,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        admission: &SearchMaintenanceAdmission,
    ) -> Result<SearchMaintenancePermit> {
        admission.check_catch_up_batches(max_batches)?;
        let estimated_input_bytes = max_change_operations_per_batch
            .max(max_projection_operations_per_batch)
            .saturating_mul(max_batches)
            .saturating_mul(SEARCH_PROJECTION_CHANGEFEED_OPERATION_BYTES);
        let task = admission.task_context();
        let priority = admission.priority.work_priority();
        let maintenance = self.admit_search_projection_maintenance_labelled(
            priority,
            estimated_input_bytes,
            &task,
            "search_catch_up",
        )?;
        Ok(SearchMaintenancePermit::new(
            &self.inner,
            maintenance,
            task,
            priority,
            estimated_input_bytes,
            "search_catch_up",
        ))
    }

    /// [`Self::catch_up_search_projection_with_batch_hydrator`] under a permit
    /// previously returned by [`Self::admit_search_projection_catch_up`]
    /// without admitting a second time (#2148).
    pub fn catch_up_search_projection_with_batch_hydrator_and_permit<F>(
        &self,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        permit: SearchMaintenancePermit,
        batch_hydrator: F,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        let estimated_input_bytes = max_change_operations_per_batch
            .max(max_projection_operations_per_batch)
            .saturating_mul(max_batches)
            .saturating_mul(SEARCH_PROJECTION_CHANGEFEED_OPERATION_BYTES);
        permit.validate(&self.inner, "search_catch_up", estimated_input_bytes)?;
        let task = permit.task();
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let mut store = self.write_store_with_task(task)?;
        Self::run_catch_up_with_store(
            &mut store,
            (
                max_change_operations_per_batch,
                max_projection_operations_per_batch,
                max_batches,
            ),
            None::<fn(&mut DatabaseReadTransaction) -> Result<()>>,
            batch_hydrator,
            permit.execution_permit(),
            task,
        )
    }

    /// `limits` are (change operations per batch, projection operations per
    /// batch, batches). `admission` is `None` for the plain entry points,
    /// which keep their immediate admission and bounded store lock wait.
    fn catch_up_search_projection_with_batch_hydrator_admitted<G, F>(
        &self,
        priority: RuntimeWorkPriority,
        limits: (usize, usize, usize),
        guard: Option<G>,
        batch_hydrator: F,
        admission: Option<&RuntimeTaskContext>,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        G: FnOnce(&mut DatabaseReadTransaction) -> Result<()>,
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        let (max_change_operations_per_batch, max_projection_operations_per_batch, max_batches) =
            limits;
        let estimated_operations = max_change_operations_per_batch
            .max(max_projection_operations_per_batch)
            .saturating_mul(max_batches);
        let estimated_input_bytes =
            estimated_operations.saturating_mul(SEARCH_PROJECTION_CHANGEFEED_OPERATION_BYTES);
        let default_task = RuntimeTaskContext::default();
        let task = admission.unwrap_or(&default_task);
        let (maintenance, mut store) = self.admit_and_write_store_for_maintenance(
            priority,
            estimated_input_bytes,
            task,
            "search_catch_up",
        )?;
        Self::run_catch_up_with_store(
            &mut store,
            limits,
            guard,
            batch_hydrator,
            maintenance.permit(),
            task,
        )
    }

    fn run_catch_up_with_store<G, F>(
        store: &mut EmbeddedStoreWriteGuard<'_>,
        limits: (usize, usize, usize),
        guard: Option<G>,
        batch_hydrator: F,
        execution_permit: Arc<RuntimePermit>,
        task: &RuntimeTaskContext,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        G: FnOnce(&mut DatabaseReadTransaction) -> Result<()>,
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        let (max_change_operations_per_batch, max_projection_operations_per_batch, max_batches) =
            limits;
        if let Some(guard) = guard {
            store.store.validate(guard)?;
        }
        if store.incremental_search_enabled() {
            store.catch_up_incremental_search_with_batch_hydrator(
                max_change_operations_per_batch,
                max_projection_operations_per_batch,
                max_batches,
                batch_hydrator,
                execution_permit,
                task,
            )
        } else {
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
            store.catch_up_search_projection_with_batch_hydrator(
                max_change_operations_per_batch,
                max_projection_operations_per_batch,
                max_batches,
                batch_hydrator,
            )
        }
    }

    pub fn search_projection_changefeed_readiness(
        &self,
        require_restart_recoverable: bool,
        max_operations: Option<usize>,
    ) -> Result<SearchProjectionChangefeedReadiness> {
        self.read_store()?
            .search_projection_changefeed_readiness(require_restart_recoverable, max_operations)
    }

    pub fn catch_up_search_projection_scheduled(
        &self,
        max_operations_per_batch: usize,
        max_batches: usize,
    ) -> Result<ScheduledSearchProjectionCatchUpReport> {
        let estimated_operations = max_operations_per_batch.saturating_mul(max_batches);
        let estimated_input_bytes =
            estimated_operations.saturating_mul(SEARCH_PROJECTION_CHANGEFEED_OPERATION_BYTES);
        let _permit = self.admit_typed_maintenance(
            RuntimeWorkPriority::Background,
            estimated_input_bytes,
            1,
        )?;
        self.write_store()?
            .catch_up_search_projection_scheduled(max_operations_per_batch, max_batches)
    }

    pub(super) fn admit_typed_transaction(
        &self,
        task_context: &RuntimeTaskContext,
    ) -> Result<RuntimePermit> {
        let (governor, request) = {
            let published = self.lock_published_read()?;
            let published = published.as_ref().ok_or_else(|| {
                HawDBError::StorageIntegrity("canonical read publication is unavailable".into())
            })?;
            let config = published.view.snapshot.config();
            let memory_bytes = crate::executor::estimated_mutation_memory_bytes(
                config.mutation_limits,
                config.max_wal_record_bytes,
            )
            .max(
                u64::try_from(config.execution_memory.query_memory_bytes.get()).unwrap_or(u64::MAX),
            );
            let result_bytes = u64::try_from(
                config
                    .max_read_result_payload_bytes
                    .unwrap_or(config.mutation_limits.max_result_payload_bytes.get()),
            )
            .unwrap_or(u64::MAX);
            (
                published.governor.clone(),
                RuntimeWorkRequest::new(RuntimeWorkPriority::Foreground, RuntimeWorkKind::Mutation)
                    .with_cpu_slots(1)
                    .with_memory_bytes(memory_bytes)
                    .with_result_bytes(result_bytes)
                    .with_blocking(true),
            )
        };
        admit_runtime(&governor, request, task_context)
    }

    pub(super) fn admit_typed_read(
        &self,
        max_estimated_payload_bytes: usize,
        task_context: &RuntimeTaskContext,
    ) -> Result<RuntimePermit> {
        let (governor, request) = {
            let publication = self.lock_published_read()?;
            let publication = publication.as_ref().ok_or_else(|| {
                HawDBError::StorageIntegrity("canonical read publication is unavailable".into())
            })?;
            publication.view.snapshot.ensure_usable()?;
            (
                publication.governor.clone(),
                typed_read_request(
                    publication.view.snapshot.config(),
                    max_estimated_payload_bytes,
                )?,
            )
        };
        admit_runtime(&governor, request, task_context)
    }

    fn lock_published_read_raw(
        &self,
    ) -> Result<RwLockReadGuard<'_, Option<PublishedCanonicalRead>>> {
        // A failed or panicking write guard leaves the last-good value in
        // place but poisons future reads, since that value no longer proves
        // it reflects the most recent committed write.
        if self.read_publication_failed.load(Ordering::Acquire) {
            return Err(read_publication_poisoned());
        }
        self.published_read
            .read()
            .map_err(|_| read_publication_poisoned())
    }

    fn try_adopt_read_handoff(&self) -> Result<()> {
        let view = {
            let published = self.lock_published_read_raw()?;
            let Some(published) = published.as_ref() else {
                return Ok(());
            };
            if !published.view.needs_checkpoint_handoff()? {
                return Ok(());
            }
            Arc::clone(&published.view)
        };
        // Cached reads must not block behind a writer or group durability.
        // An idle owner can adopt a completed physical generation instead
        // of keeping the old checkpoint pinned until the next mutation.
        let store = match self.inner.try_write() {
            Ok(store) => store,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(()),
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(read_publication_poisoned()),
        };
        if self.read_publication_failed.load(Ordering::Acquire) {
            return Err(read_publication_poisoned());
        }
        let mut guard = EmbeddedStoreWriteGuard {
            store,
            _exclusive: None,
            retired: None,
            published: &self.published_read,
            read_publication_failed: &self.read_publication_failed,
            dirty: false,
        };
        view.adopt_checkpoint_handoff(guard.graph_mut().database_mut())?;
        drop(guard);
        Ok(())
    }

    pub(super) fn lock_published_read(
        &self,
    ) -> Result<RwLockReadGuard<'_, Option<PublishedCanonicalRead>>> {
        self.try_adopt_read_handoff()?;
        self.lock_published_read_raw()
    }

    pub(super) fn canonical_read_transaction(
        &self,
        max_estimated_payload_bytes: usize,
        max_rows: Option<usize>,
    ) -> Result<(RuntimePermit, crate::DatabaseReadTransaction)> {
        self.canonical_read_transaction_with_context(
            max_estimated_payload_bytes,
            max_rows,
            &RuntimeTaskContext::default(),
        )
    }

    pub(super) fn canonical_read_transaction_with_context(
        &self,
        max_estimated_payload_bytes: usize,
        max_rows: Option<usize>,
        task_context: &RuntimeTaskContext,
    ) -> Result<(RuntimePermit, crate::DatabaseReadTransaction)> {
        self.canonical_read_transaction_with_instance(
            max_estimated_payload_bytes,
            max_rows,
            task_context,
        )
        .map(|(permit, transaction, _)| (permit, transaction))
    }

    pub(super) fn canonical_read_transaction_with_instance(
        &self,
        max_estimated_payload_bytes: usize,
        max_rows: Option<usize>,
        task_context: &RuntimeTaskContext,
    ) -> Result<(
        RuntimePermit,
        crate::DatabaseReadTransaction,
        crate::DatabaseInstanceIdentity,
    )> {
        self.canonical_read_transaction_for_request(max_rows, task_context, |config| {
            typed_read_request(config, max_estimated_payload_bytes)
        })
    }

    /// Fold working/result reservations are independent of ordinary materialized
    /// query output ceilings. Keep admission and immutable publication ownership
    /// identical to the other canonical reads.
    pub(crate) fn with_fold_read_transaction_context<T>(
        &self,
        limits: crate::GraphReadFoldLimits,
        task_context: &RuntimeTaskContext,
        operation: impl FnOnce(&mut crate::DatabaseReadTransaction) -> Result<T>,
    ) -> Result<T> {
        task_context.checkpoint()?;
        let (_permit, mut transaction, _) =
            self.canonical_read_transaction_for_request(None, task_context, |config| {
                let working = limits
                    .memory_bytes
                    .min(config.execution_memory.query_memory_bytes)
                    .get();
                let result = limits.batch_bytes.get().min(working);
                Ok(
                    RuntimeWorkRequest::foreground_query(working as u64, result as u64)
                        .with_io_slots(1)
                        .with_blocking(true),
                )
            })?;
        task_context.checkpoint()?;
        let result = operation(&mut transaction).and_then(|output| {
            task_context.checkpoint()?;
            Ok(output)
        });
        self.finish_canonical_read(result)
    }

    /// Admits execution buffers and one batch slot for a dynamically charged
    /// graph fold without reserving `limits.state_bytes` upfront. The caller's
    /// fold state charges `RuntimeRetainedMemory` against the same governor as
    /// it grows and keeps that lease alive after the execution permit drops.
    pub(crate) fn with_admitted_fold_read_transaction_context<T>(
        &self,
        limits: crate::GraphReadFoldLimits,
        task_context: &RuntimeTaskContext,
        operation: impl FnOnce(
            &mut crate::DatabaseReadTransaction,
            hawdb_qos::RuntimeGovernor,
            hawdb_qos::RuntimeWorkPriority,
        ) -> Result<T>,
    ) -> Result<T> {
        task_context.checkpoint()?;
        let (permit, mut transaction, _) =
            self.canonical_read_transaction_for_request(None, task_context, |config| {
                let requested_execution = limits
                    .memory_bytes
                    .get()
                    .saturating_sub(limits.state_bytes.get());
                if requested_execution == 0 {
                    return Err(HawDBError::Execution(
                        "graph fold memory must leave capacity beyond its state allowance".into(),
                    ));
                }
                let working =
                    requested_execution.min(config.execution_memory.query_memory_bytes.get());
                let result = limits.batch_bytes.get().min(working);
                Ok(
                    RuntimeWorkRequest::foreground_query(working as u64, result as u64)
                        .with_io_slots(1)
                        .with_blocking(true),
                )
            })?;
        let governor = permit.governor();
        let priority = permit.request().priority;
        task_context.checkpoint()?;
        let result = operation(&mut transaction, governor, priority).and_then(|output| {
            task_context.checkpoint()?;
            Ok(output)
        });
        let result = self.finish_canonical_read(result);
        drop(transaction);
        drop(permit);
        result
    }

    fn canonical_read_transaction_for_request(
        &self,
        max_rows: Option<usize>,
        task_context: &RuntimeTaskContext,
        request: impl FnOnce(&DatabaseConfig) -> Result<RuntimeWorkRequest>,
    ) -> Result<(
        RuntimePermit,
        crate::DatabaseReadTransaction,
        crate::DatabaseInstanceIdentity,
    )> {
        // Admission emits host telemetry. Never invoke it while holding the
        // publication lock: a sink may reenter the embedded handle.
        let (governor, request) = {
            let published = self.lock_published_read()?;
            let published = published.as_ref().ok_or_else(read_publication_poisoned)?;
            published.view.snapshot.ensure_usable()?;
            (
                published.governor.clone(),
                request(published.view.snapshot.config())?,
            )
        };
        let permit = admit_runtime(&governor, request, task_context)?;
        // Capture after admission so a write completed during admission is visible.
        // Snapshot construction and observation refresh run after unlocking.
        let (view, identity) = {
            let published = self.lock_published_read()?;
            let published = published.as_ref().ok_or_else(read_publication_poisoned)?;
            (
                Arc::clone(&published.view),
                published.instance_identity.clone(),
            )
        };
        view.snapshot.ensure_usable()?;
        let config = view.snapshot.config();
        if let Some(max_rows) = max_rows {
            let configured_rows = config.read_result_row_limit().unwrap_or(usize::MAX);
            if max_rows > configured_rows {
                return Err(HawDBError::Execution(format!(
                    "bounded read snapshot row budget {max_rows} exceeds configured limit {configured_rows}"
                )));
            }
        }
        let task_context = permit.bind_task_context(task_context.clone());
        let transaction = view.begin_read_transaction_with_context(&task_context)?;
        Ok((permit, transaction, identity))
    }

    pub(super) fn finish_canonical_read<T>(&self, result: Result<T>) -> Result<T> {
        if result.is_ok() {
            let published = self.lock_published_read_raw()?;
            let published = published.as_ref().ok_or_else(read_publication_poisoned)?;
            published.view.needs_checkpoint_handoff()?;
            published.view.snapshot.ensure_usable()?;
        }
        result
    }

    pub(super) fn admit_typed_maintenance(
        &self,
        priority: RuntimeWorkPriority,
        estimated_input_bytes: usize,
        io_slots: usize,
    ) -> Result<RuntimePermit> {
        self.admit_typed_maintenance_context(
            priority,
            estimated_input_bytes,
            io_slots,
            &RuntimeTaskContext::default(),
        )
    }

    /// Lightweight Background admission for metadata-only epoch advances
    /// (writing only a few kilobytes of manifest selector without segment/vector
    /// builds or bulk I/O). Retains `Background` memory-pressure shedding while
    /// avoiding contention against bulk compaction's `background_io_depth = 1`
    /// and 256 MiB working-memory reservation (#2379).
    pub(super) fn admit_metadata_epoch_advance(&self) -> Result<RuntimePermit> {
        self.run_requested_search_projection_checkpoint();
        let governor = {
            let store = self.read_store()?;
            store.graph.runtime_governor().clone()
        };
        let mut request = RuntimeWorkRequest::new(
            RuntimeWorkPriority::Background,
            RuntimeWorkKind::Maintenance,
        )
        .with_cpu_slots(0)
        .with_memory_bytes(64 << 10)
        .with_io_slots(0)
        .with_blocking(false)
        .with_label("embedded_metadata_epoch_advance");
        let task = RuntimeTaskContext::default();
        match admit_runtime(&governor, request, &task) {
            Err(HawDBError::RuntimeAdmissionRefused(refusal))
                if refusal.code
                    == crate::RuntimeAdmissionCode::BackgroundTaskSaturated.as_str()
                    || refusal.code == crate::RuntimeAdmissionCode::QueuedAhead.as_str() => {}
            result => return result,
        }

        // A compaction can own the only background task even when this
        // post-write sync needs no I/O slot. Try the foreground pool once,
        // retaining the memory charge and background pressure guard.
        request.priority = RuntimeWorkPriority::Foreground;
        let check_pressure = || {
            if governor.snapshot().resources.memory.pressure
                == crate::RuntimeMemoryPressure::Critical
            {
                return Err(HawDBError::RuntimeAdmissionRefused(
                    crate::RuntimeAdmissionRefusal::new("memory_pressure", 1, 0, true),
                ));
            }
            Ok(())
        };
        check_pressure()?;
        let permit = admit_runtime(&governor, request, &task)?;
        check_pressure()?;
        Ok(permit)
    }

    pub(super) fn admit_typed_maintenance_context(
        &self,
        priority: RuntimeWorkPriority,
        estimated_input_bytes: usize,
        io_slots: usize,
        task_context: &RuntimeTaskContext,
    ) -> Result<RuntimePermit> {
        // A checkpoint a publication asked for runs here, before any lock.
        self.run_requested_search_projection_checkpoint();
        // Release the store guard before admission: a queued caller must not
        // block the writer whose permit it is waiting for.
        let (governor, working_memory_bytes) = {
            let store = self.read_store()?;
            let config = store.graph.database().config();
            (
                store.graph.runtime_governor().clone(),
                u64::try_from(config.execution_memory.blocking_operator_bytes.get())
                    .unwrap_or(u64::MAX),
            )
        };
        let estimated_input_bytes = u64::try_from(estimated_input_bytes).unwrap_or(u64::MAX);
        admit_runtime(
            &governor,
            RuntimeWorkRequest::new(priority, RuntimeWorkKind::Maintenance)
                .with_cpu_slots(1)
                .with_memory_bytes(working_memory_bytes.saturating_add(estimated_input_bytes))
                .with_io_slots(io_slots)
                .with_blocking(true)
                .with_label("embedded_typed_maintenance"),
            task_context,
        )
    }

    /// Admits typed maintenance and acquires the store write lock in strict
    /// admit-then-lock order (#1715), releasing the permit if the lock wait
    /// hits [`MAINTENANCE_STORE_LOCK_WAIT`] so queued Background work (such as
    /// automatic checkpoints) can proceed.
    pub(super) fn admit_and_write_store_for_typed_maintenance(
        &self,
        priority: RuntimeWorkPriority,
        estimated_input_bytes: usize,
        io_slots: usize,
        task: &RuntimeTaskContext,
    ) -> Result<(RuntimePermit, EmbeddedStoreWriteGuard<'_>)> {
        let started = hawdb_core::time::Instant::now();
        let queued = !matches!(task.admission_wait(), RuntimeAdmissionWait::Refuse);
        loop {
            let permit = self.admit_typed_maintenance_context(
                priority,
                estimated_input_bytes,
                io_slots,
                task,
            )?;
            let mut deadline = hawdb_core::time::Instant::now()
                + super::incremental_search::MAINTENANCE_STORE_LOCK_WAIT;
            if let Some(wait_deadline) = task.wait_deadline() {
                deadline = deadline.min(wait_deadline);
            }
            let store = self.write_store_bounded_with_task(task, deadline)?;
            if let Some(store) = store {
                task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
                return Ok((permit, store));
            }
            drop(permit);
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
            if !queued
                || matches!(
                    task.admission_wait(),
                    RuntimeAdmissionWait::Until(wait_deadline)
                        if hawdb_core::time::Instant::now() >= wait_deadline
                )
            {
                return Err(HawDBError::branch_busy_after(
                    "embedded store write lock",
                    Some(started.elapsed()),
                ));
            }
            std::thread::yield_now();
        }
    }

    pub(super) fn admit_transaction(
        &self,
        statements: &[NowledgeGraphStatement],
        task_context: &RuntimeTaskContext,
    ) -> Result<RuntimePermit> {
        let (governor, request) = {
            let store = self.read_store()?;
            (
                store.graph.runtime_governor().clone(),
                Self::transaction_request(&store, statements)?,
            )
        };
        // The store guard is released: waiting here never blocks a writer.
        admit_runtime(&governor, request, task_context)
    }

    fn transaction_request(
        store: &EmbeddedStore,
        statements: &[NowledgeGraphStatement],
    ) -> Result<RuntimeWorkRequest> {
        let db = store.graph.database();
        let config = db.config();
        let mut priority = RuntimeWorkPriority::Background;
        let mut estimated_memory_bytes = TYPED_CONTROL_STATEMENT_MEMORY_BYTES;
        let mut result_bytes = 0u64;
        let mut io_slots = 0usize;
        for statement in statements {
            let admission = db.runtime_admission_plan(&statement.cypher, &statement.parameters)?;
            if admission.work_request.priority == WorkPriority::Foreground {
                priority = RuntimeWorkPriority::Foreground;
            }
            estimated_memory_bytes = estimated_memory_bytes.max(admission.estimated_memory_bytes);
            io_slots = io_slots.max(admission.required_io_slots);
            let statement_result_bytes = if admission.is_mutation {
                config.mutation_limits.max_result_payload_bytes.get()
            } else {
                config.max_read_result_payload_bytes.ok_or_else(|| {
                    HawDBError::Execution(
                        "admitted transaction requires max_read_result_payload_bytes".to_string(),
                    )
                })?
            };
            result_bytes = result_bytes
                .saturating_add(u64::try_from(statement_result_bytes).unwrap_or(u64::MAX));
        }
        Ok(RuntimeWorkRequest::new(priority, RuntimeWorkKind::Mutation)
            .with_cpu_slots(1)
            .with_memory_bytes(estimated_memory_bytes)
            .with_io_slots(io_slots)
            .with_result_bytes(result_bytes)
            .with_blocking(true))
    }

    pub(super) fn read_store(
        &self,
    ) -> Result<crate::api::publication::DatabasePublicationReadGuard<'_, EmbeddedStore>> {
        self.inner.read().map_err(|_| read_publication_poisoned())
    }

    /// Like [`Self::write_store`], but waits no longer than `task` allows: a
    /// cancelled task or one past its deadline gets
    /// `HawDBError::RuntimeTaskStopped` instead of the guard. Both the
    /// database lease and the store lock are polled under the task.
    pub(super) fn write_store_with_task(
        &self,
        task: &RuntimeTaskContext,
    ) -> Result<EmbeddedStoreWriteGuard<'_>> {
        let poisoned =
            || HawDBError::StorageIntegrity("canonical read publication is poisoned".into());
        if self.read_publication_failed.load(Ordering::Acquire) {
            return Err(poisoned());
        }
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let exclusive = self.concurrent.exclusive_database_lease_with_task(task)?;
        // Join the publication owner's FIFO condvar queue directly while
        // honoring task cancellation/deadlines (no busy-sleep polling).
        let store = self.inner.write_with_task(task)?;
        if self.read_publication_failed.load(Ordering::Acquire) {
            return Err(poisoned());
        }
        Ok(EmbeddedStoreWriteGuard {
            store,
            _exclusive: Some(exclusive),
            retired: None,
            published: &self.published_read,
            read_publication_failed: &self.read_publication_failed,
            dirty: true,
        })
    }

    /// Acquires the exclusive lease and store write lock until `deadline`,
    /// returning `Ok(None)` if `deadline` passes first (#2145).
    pub(super) fn write_store_bounded_with_task(
        &self,
        task: &RuntimeTaskContext,
        deadline: hawdb_core::time::Instant,
    ) -> Result<Option<EmbeddedStoreWriteGuard<'_>>> {
        let poisoned =
            || HawDBError::StorageIntegrity("canonical read publication is poisoned".into());
        if self.read_publication_failed.load(Ordering::Acquire) {
            return Err(poisoned());
        }
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let Some(exclusive) = self
            .concurrent
            .exclusive_database_lease_with_deadline(task, deadline)?
        else {
            return Ok(None);
        };
        let Some(store) = self.inner.write_with_task_and_deadline(task, deadline)? else {
            return Ok(None);
        };
        if self.read_publication_failed.load(Ordering::Acquire) {
            return Err(poisoned());
        }
        Ok(Some(EmbeddedStoreWriteGuard {
            store,
            _exclusive: Some(exclusive),
            retired: None,
            published: &self.published_read,
            read_publication_failed: &self.read_publication_failed,
            dirty: true,
        }))
    }

    /// Admits search maintenance and acquires the store write lock in strict
    /// admit-then-lock order (#2145). If the store write lock is not granted
    /// within [`MAINTENANCE_STORE_LOCK_WAIT`], the permit is dropped so queued
    /// Background work (such as the automatic checkpoint owner) can proceed:
    /// queued callers re-enter admission, while immediate callers return a
    /// retryable `BranchBusy`.
    pub(super) fn admit_and_write_store_for_maintenance(
        &self,
        priority: RuntimeWorkPriority,
        input_bytes: usize,
        task: &RuntimeTaskContext,
        label: &'static str,
    ) -> Result<(
        super::incremental_search::SearchProjectionMaintenanceAdmission,
        EmbeddedStoreWriteGuard<'_>,
    )> {
        let started = hawdb_core::time::Instant::now();
        let queued = !matches!(task.admission_wait(), RuntimeAdmissionWait::Refuse);
        loop {
            let maintenance = self.admit_search_projection_maintenance_labelled(
                priority,
                input_bytes,
                task,
                label,
            )?;
            let mut deadline = hawdb_core::time::Instant::now()
                + super::incremental_search::MAINTENANCE_STORE_LOCK_WAIT;
            if let Some(wait_deadline) = task.wait_deadline() {
                deadline = deadline.min(wait_deadline);
            }
            let store = self.write_store_bounded_with_task(task, deadline)?;
            if let Some(store) = store {
                return Ok((maintenance, store));
            }
            drop(maintenance);
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
            if !queued
                || matches!(
                    task.admission_wait(),
                    RuntimeAdmissionWait::Until(wait_deadline)
                        if hawdb_core::time::Instant::now() >= wait_deadline
                )
            {
                return Err(HawDBError::branch_busy_after(
                    "embedded store write lock",
                    Some(started.elapsed()),
                ));
            }
            // Give other queued Background waiters a chance to take the slot
            // before re-entering the admission queue.
            std::thread::yield_now();
        }
    }

    /// Acquires the short commit-publication write lock (`self.inner`) without
    /// taking `exclusive_database_lease()`, matching `MemDatabaseOwner::lock()`
    /// so concurrent MVCC transactions never wait on or deadlock against a
    /// database-wide lock during checkpoint capture or publication (#2203).
    fn lock_store_for_checkpoint(&self) -> Result<EmbeddedStoreWriteGuard<'_>> {
        let poisoned =
            || HawDBError::StorageIntegrity("canonical read publication is poisoned".into());
        if self.read_publication_failed.load(Ordering::Acquire) {
            return Err(poisoned());
        }
        let store = self.inner.write().map_err(|_| {
            HawDBError::StorageIntegrity(
                "nowledge mem embedded store write lock poisoned".to_string(),
            )
        })?;
        if self.read_publication_failed.load(Ordering::Acquire) {
            return Err(poisoned());
        }
        Ok(EmbeddedStoreWriteGuard {
            store,
            _exclusive: None,
            retired: None,
            published: &self.published_read,
            read_publication_failed: &self.read_publication_failed,
            dirty: true,
        })
    }

    pub(super) fn write_store(&self) -> Result<EmbeddedStoreWriteGuard<'_>> {
        if self.read_publication_failed.load(Ordering::Acquire) {
            return Err(HawDBError::StorageIntegrity(
                "canonical read publication is poisoned".into(),
            ));
        }
        let exclusive = self.concurrent.exclusive_database_lease()?;
        let store = self.inner.write().map_err(|_| {
            HawDBError::StorageIntegrity(
                "nowledge mem embedded store write lock poisoned".to_string(),
            )
        })?;
        if self.read_publication_failed.load(Ordering::Acquire) {
            return Err(HawDBError::StorageIntegrity(
                "canonical read publication is poisoned".into(),
            ));
        }
        Ok(EmbeddedStoreWriteGuard {
            store,
            _exclusive: Some(exclusive),
            retired: None,
            published: &self.published_read,
            read_publication_failed: &self.read_publication_failed,
            dirty: true,
        })
    }
}

fn read_publication_poisoned() -> HawDBError {
    HawDBError::Execution("nowledge mem embedded store read lock poisoned".to_string())
}

pub(super) fn try_admit_runtime(
    governor: &RuntimeGovernor,
    request: RuntimeWorkRequest,
) -> Result<RuntimePermit> {
    governor.try_admit(request).map_err(|error| {
        if error.is_retryable() {
            governor.record_admission_wait(request, error.code, 0);
        }
        HawDBError::from(error)
    })
}

/// Applies the caller's task-context admission policy (#1947).
///
/// The context can only lower the request's priority. With the default
/// [`RuntimeAdmissionWait::Refuse`] policy this is [`try_admit_runtime`];
/// otherwise the calling thread waits in the governor's priority queue.
/// Callers must not hold a store guard or the publication lock here.
pub(super) fn admit_runtime(
    governor: &RuntimeGovernor,
    request: RuntimeWorkRequest,
    task_context: &RuntimeTaskContext,
) -> Result<RuntimePermit> {
    // A request larger than the governor's whole capacity (a small cgroup
    // limit under the default per-request reservations) can never be admitted
    // and would be refused as non-retryable `memory_saturated` (#2003): shrink
    // it to the capacity so it is admitted when idle and refused retryably
    // when busy.
    let request =
        request.fitted_to_memory_capacity(governor.snapshot().limits.memory_capacity_bytes);
    let request = prioritized_request(request, task_context);
    let wait_until = match task_context.admission_wait() {
        RuntimeAdmissionWait::Refuse => {
            let permit = try_admit_runtime_ranked(governor, request, task_context)?;
            task_context.record_admission(std::time::Duration::ZERO);
            return Ok(permit);
        }
        RuntimeAdmissionWait::Until(deadline) => Some(deadline),
        RuntimeAdmissionWait::Unbounded => None,
    };
    // The shared mapping: a refused wait is `RuntimeAdmissionRefused` with
    // its queued time, a stopped one `RuntimeTaskStopped`.
    governor
        .admit_waiting(request, task_context, wait_until)
        .map_err(HawDBError::from)
}

/// Applies the context's resource-pool priority. A mutation stays in its own
/// pool: its commit can wait for Background maintenance (the automatic
/// checkpoint), which must never wait for the slot the writer holds. Its
/// queue rank is still lowered (see [`queue_rank`]).
pub(super) fn prioritized_request(
    mut request: RuntimeWorkRequest,
    task_context: &RuntimeTaskContext,
) -> RuntimeWorkRequest {
    if request.kind != RuntimeWorkKind::Mutation {
        request.priority = request
            .priority
            .lowered_by(task_context.admission_priority());
    }
    request
}

/// The queue rank of an admission: the pool priority lowered by both the
/// context's queue priority and its pool priority.
pub(super) fn queue_rank(
    request: RuntimeWorkRequest,
    task_context: &RuntimeTaskContext,
) -> RuntimeWorkPriority {
    hawdb_qos::RuntimeGovernor::effective_queue_rank(request.priority, task_context)
}

/// [`try_admit_runtime`] at the context's queue rank.
pub(super) fn try_admit_runtime_ranked(
    governor: &RuntimeGovernor,
    request: RuntimeWorkRequest,
    task_context: &RuntimeTaskContext,
) -> Result<RuntimePermit> {
    governor
        .try_admit_ranked(request, queue_rank(request, task_context))
        .map_err(|error| {
            if error.is_retryable() {
                governor.record_admission_wait(request, error.code, 0);
            }
            HawDBError::from(error)
        })
}

pub(super) fn typed_read_request(
    config: &DatabaseConfig,
    max_estimated_payload_bytes: usize,
) -> Result<RuntimeWorkRequest> {
    let configured_result_bytes = config.max_read_result_payload_bytes.ok_or_else(|| {
        HawDBError::Execution(
            "admitted typed read requires max_read_result_payload_bytes".to_string(),
        )
    })?;
    if max_estimated_payload_bytes > configured_result_bytes {
        return Err(HawDBError::Execution(format!(
                "typed read payload budget {max_estimated_payload_bytes} exceeds configured limit {configured_result_bytes}"
            )));
    }
    let result_bytes = u64::try_from(configured_result_bytes).unwrap_or(u64::MAX);
    let working_memory_bytes =
        u64::try_from(config.execution_memory.query_memory_bytes.get()).unwrap_or(u64::MAX);
    Ok(
        RuntimeWorkRequest::foreground_query(working_memory_bytes, result_bytes)
            .with_io_slots(1)
            .with_blocking(true),
    )
}

/// The bytes HawDB charges for `delta` when it admits a search projection
/// delta (`apply_search_projection_delta*`, incremental search maintenance):
/// each upsert's fixed row size plus its id, title, body, source id,
/// embedding (`f32` per dimension) and metadata keys and values, and each
/// delete's fixed `String` size plus its id. Hosts that split deltas to fit a
/// capacity budget should size them with this function rather than a copy of
/// the rule, so the two cannot drift apart.
pub fn search_projection_delta_bytes(delta: &SearchProjectionDelta) -> usize {
    let upsert_bytes = delta.upserts.iter().fold(0usize, |total, row| {
        let embedding_bytes = row.embedding.as_ref().map_or(0, |embedding| {
            embedding.len().saturating_mul(size_of::<f32>())
        });
        let metadata_bytes = row
            .metadata
            .iter()
            .fold(0usize, |metadata_total, (key, value)| {
                metadata_total
                    .saturating_add(key.len())
                    .saturating_add(value.len())
            });
        total
            .saturating_add(size_of::<crate::SearchProjectionRow>())
            .saturating_add(row.external_id.len())
            .saturating_add(row.title.len())
            .saturating_add(row.body.len())
            .saturating_add(row.source_id.as_ref().map_or(0, String::len))
            .saturating_add(embedding_bytes)
            .saturating_add(metadata_bytes)
    });
    delta.deletes.iter().fold(upsert_bytes, |total, id| {
        total
            .saturating_add(size_of::<String>())
            .saturating_add(id.len())
    })
}

#[cfg(test)]
impl EmbeddedStoreHandle {
    pub(super) fn set_off_lock_checkpoint_after_prepare_hook(
        &self,
        hook: Option<Box<dyn FnOnce() + Send>>,
    ) {
        *self
            .off_lock_checkpoint_after_prepare_hook
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = hook;
    }

    fn fire_off_lock_checkpoint_after_prepare_hook(&self) {
        let hook = self
            .off_lock_checkpoint_after_prepare_hook
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

fn search_hit_payload_bytes(hit: &crate::search::SearchHit) -> usize {
    let option_len = |value: &Option<String>| value.as_ref().map_or(0, String::len);
    let slice_len = |values: &[String]| {
        values
            .iter()
            .map(String::len)
            .fold(0usize, usize::saturating_add)
    };
    hit.id
        .len()
        .saturating_add(option_len(&hit.kind))
        .saturating_add(option_len(&hit.external_id))
        .saturating_add(option_len(&hit.source_id))
        .saturating_add(slice_len(&hit.matched_terms))
        .saturating_add(
            hit.matched_spans
                .iter()
                .map(|span| {
                    span.field
                        .len()
                        .saturating_add(span.text.len())
                        .saturating_add(span.term.len())
                })
                .fold(0usize, usize::saturating_add),
        )
        .saturating_add(slice_len(&hit.fallback_reasons))
}
