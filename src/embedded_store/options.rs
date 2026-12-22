// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedStoreOpenOptions {
    pub graph_path: PathBuf,
    pub search_projection_path: Option<PathBuf>,
    pub search_projection_open_mode: SearchProjectionOpenMode,
    pub mode: GraphMode,
    pub database_config: Option<DatabaseConfig>,
    pub compressed_vector_search_mode: CompressedVectorSearchMode,
    pub adaptive_vector_backend_policy: AdaptiveVectorBackendPolicy,
    pub retrieval_projection_advisor: RetrievalProjectionAdvisor,
    pub search_range_read_config: Option<SearchRangeReadConfig>,
    /// Opt-in advisory release (`MADV_DONTNEED` on Unix) of clean resident pages
    /// mapped from immutable read-only vector artifacts (`FileProjection`,
    /// `FileDiskAnn`) after each vector search completes. Default `false`.
    pub release_mapped_pages_after_search: bool,
    /// Policy for lexical queries exceeding `max_lexical_query_terms`.
    ///
    /// Defaults to [`LexicalQueryTermPolicy::MostSelective`] on the embedded
    /// store path so long natural-language queries score the most selective
    /// terms (reported via `SearchCandidateReport::text_query_terms_reduced` and
    /// `"text_query_terms_reduced"` in `fallback_reason_codes`) instead of
    /// failing. Pass [`LexicalQueryTermPolicy::Exact`] to refuse such queries.
    /// Queries exceeding `max_query_analyzed_terms` (`1024`, raised to
    /// `max_lexical_query_terms` when configured larger) remain refused to keep
    /// normalization bounded.
    pub lexical_query_term_policy: LexicalQueryTermPolicy,
    /// Optional override for the maximum scored lexical terms per query on the
    /// embedded store path (`64` by default). When configured above `1024`, the
    /// analyzed-term bound increases to `max(1024, max_terms)`.
    pub max_lexical_query_terms: Option<std::num::NonZeroUsize>,
    /// Optional override for the lexical term admission and oversized-term
    /// policy on the embedded store path.
    ///
    /// When `None` (the default), `EmbeddedStoreOpenOptions` uses
    /// `SearchLexicalTermPolicy::default()` with
    /// [`SearchLexicalOversizedTermPolicy::Skip`] (or
    /// `IncrementalSearchMaintenanceOptions::lexical_term_policy`, which also
    /// defaults to `Skip`). This keeps the 4096-byte encoded term ceiling while
    /// dropping individual oversized tokens (e.g. long base64 or unpunctuated
    /// runs) and preserving valid shorter sub-tokens.
    pub lexical_term_policy: Option<SearchLexicalTermPolicy>,
    pub system_schema_registries: Vec<crate::SchemaMigrationRegistry>,
    /// Relational tables the host declares never feed its search projection.
    /// See [`Self::with_non_projection_relational_tables`].
    pub non_projection_relational_tables: Vec<String>,
    /// Search projection kinds whose documents only the host writes.
    /// See [`Self::with_externally_owned_search_kinds`].
    pub externally_owned_search_kinds: BTreeSet<SearchProjectionKind>,
    /// Rewrite the ownership records at open instead of comparing them.
    /// See [`Self::with_externally_owned_search_kinds_reset`].
    pub externally_owned_search_kinds_reset: bool,
    pub(crate) relational_only_v9_recovery: bool,
    pub(crate) search_storage_format_migration: Option<crate::SearchStorageMigrationOptions>,
    pub(crate) search_vector_quantization: Option<crate::SearchVectorQuantizationMode>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualifiedOutOfCoreSearchOptions {
    pub config: SearchOutOfCoreConfig,
    pub qualification: SearchLexicalProductionQualificationReport,
    pub expected_identity: crate::ProductionQualificationIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SearchProjectionOpenMode {
    FullResidencyMaintenance,
    IncrementalMaintenance(Box<IncrementalSearchMaintenanceOptions>),
    QualifiedOutOfCore(Box<QualifiedOutOfCoreSearchOptions>),
}

impl SearchProjectionOpenMode {
    pub(super) fn role(&self) -> SearchProjectionRole {
        match self {
            Self::FullResidencyMaintenance => SearchProjectionRole::FullResidencyMaintenance,
            Self::IncrementalMaintenance(_) => SearchProjectionRole::IncrementalMaintenance,
            Self::QualifiedOutOfCore(_) => SearchProjectionRole::QualifiedOutOfCore,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchProjectionRole {
    FullResidencyMaintenance,
    IncrementalMaintenance,
    QualifiedOutOfCore,
}

impl SearchProjectionRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FullResidencyMaintenance => "full_residency_maintenance",
            Self::IncrementalMaintenance => "incremental_maintenance",
            Self::QualifiedOutOfCore => "qualified_out_of_core",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EmbeddedStoreOpenDiagnosticOptions {
    pub include_local_paths: bool,
}

impl EmbeddedStoreOpenOptions {
    pub fn graph_only(graph_path: impl Into<PathBuf>, mode: GraphMode) -> Self {
        Self {
            graph_path: graph_path.into(),
            search_projection_path: None,
            search_projection_open_mode: SearchProjectionOpenMode::FullResidencyMaintenance,
            mode,
            database_config: None,
            compressed_vector_search_mode: CompressedVectorSearchMode::Disabled,
            adaptive_vector_backend_policy: AdaptiveVectorBackendPolicy::default(),
            retrieval_projection_advisor: RetrievalProjectionAdvisor::default(),
            search_range_read_config: None,
            release_mapped_pages_after_search: false,
            lexical_query_term_policy: LexicalQueryTermPolicy::MostSelective,
            max_lexical_query_terms: None,
            lexical_term_policy: None,
            system_schema_registries: Vec::new(),
            non_projection_relational_tables: Vec::new(),
            externally_owned_search_kinds: BTreeSet::new(),
            externally_owned_search_kinds_reset: false,
            relational_only_v9_recovery: false,
            search_storage_format_migration: None,
            search_vector_quantization: None,
        }
    }

    /// Opens an existing store strictly read-only for relational recovery,
    /// tolerating planned format-v9 graph checkpoint artifacts (canonical
    /// segments, canonical adjacency, and checkpoint blocks) while still
    /// validating the outer manifest, relational artifacts, and WAL integrity
    /// and replaying non-graph WAL records in memory.
    ///
    /// Writes, search projections, system schema registries, and graph/Cypher
    /// reads are rejected (fail-closed), and no files in the store directory
    /// are created or modified.
    pub fn relational_only_v9_recovery(graph_path: impl Into<PathBuf>) -> Self {
        Self {
            relational_only_v9_recovery: true,
            ..Self::graph_only(graph_path, GraphMode::ShadowReadOnly)
        }
    }

    pub fn is_relational_only_v9_recovery(&self) -> bool {
        self.relational_only_v9_recovery
    }

    pub fn with_search_projection(
        graph_path: impl Into<PathBuf>,
        search_projection_path: impl Into<PathBuf>,
        mode: GraphMode,
    ) -> Self {
        Self {
            graph_path: graph_path.into(),
            search_projection_path: Some(search_projection_path.into()),
            search_projection_open_mode: SearchProjectionOpenMode::FullResidencyMaintenance,
            mode,
            database_config: None,
            compressed_vector_search_mode: CompressedVectorSearchMode::Disabled,
            adaptive_vector_backend_policy: AdaptiveVectorBackendPolicy::default(),
            retrieval_projection_advisor: RetrievalProjectionAdvisor::default(),
            search_range_read_config: None,
            release_mapped_pages_after_search: false,
            lexical_query_term_policy: LexicalQueryTermPolicy::MostSelective,
            max_lexical_query_terms: None,
            lexical_term_policy: None,
            system_schema_registries: Vec::new(),
            non_projection_relational_tables: Vec::new(),
            externally_owned_search_kinds: BTreeSet::new(),
            externally_owned_search_kinds_reset: false,
            relational_only_v9_recovery: false,
            search_storage_format_migration: None,
            search_vector_quantization: None,
        }
    }

    pub fn with_qualified_out_of_core_search_projection(
        graph_path: impl Into<PathBuf>,
        search_projection_path: impl Into<PathBuf>,
        mode: GraphMode,
        qualified: QualifiedOutOfCoreSearchOptions,
    ) -> Self {
        Self {
            graph_path: graph_path.into(),
            search_projection_path: Some(search_projection_path.into()),
            search_projection_open_mode: SearchProjectionOpenMode::QualifiedOutOfCore(Box::new(
                qualified,
            )),
            mode,
            database_config: None,
            compressed_vector_search_mode: CompressedVectorSearchMode::Disabled,
            adaptive_vector_backend_policy: AdaptiveVectorBackendPolicy::default(),
            retrieval_projection_advisor: RetrievalProjectionAdvisor::default(),
            search_range_read_config: None,
            release_mapped_pages_after_search: false,
            lexical_query_term_policy: LexicalQueryTermPolicy::MostSelective,
            max_lexical_query_terms: None,
            lexical_term_policy: None,
            system_schema_registries: Vec::new(),
            non_projection_relational_tables: Vec::new(),
            externally_owned_search_kinds: BTreeSet::new(),
            externally_owned_search_kinds_reset: false,
            relational_only_v9_recovery: false,
            search_storage_format_migration: None,
            search_vector_quantization: None,
        }
    }

    /// Requests an opt-in, explicitly authorized out-of-core search storage
    /// format migration during pre-ready startup before any serving handle is
    /// exposed or background maintenance runs.
    ///
    /// Requires a writable `IncrementalMaintenance` search projection. Leaving
    /// this unset (the default) preserves existing `Compatible` behavior
    /// without rewriting the search projection at startup.
    ///
    /// # Startup preflight and failure recovery
    /// - Deterministic refusals (invalid open mode, unsupported/newer selector,
    ///   format downgrade, missing `authorize_one_way_upgrade`, incompatible or
    ///   corrupt `externally_owned_search_kinds` marker, busy database/reader/
    ///   publisher locks) fail during read-only preflight before either
    ///   `system_schema_registries` or the search format commits.
    /// - Because migration runs before readiness, it streams and spills to keep
    ///   peak memory low (reported via
    ///   [`crate::SearchStorageMigrationReport::peak_working_memory_bytes`])
    ///   without refusing the upgrade when `working_memory_bytes` or the host
    ///   `RuntimeGovernor` memory budget is smaller than the working set.
    /// - When both pending `system_schema_registries` and a search format
    ///   upgrade are requested, schema migrations commit first (atomically
    ///   rolling back on schema error before any one-way search upgrade runs),
    ///   followed by the search rewrite and atomic selector swap. If the search
    ///   rewrite fails or is interrupted after schema commit (e.g., I/O error
    ///   or crash before selector swap), startup fails closed with the upgraded
    ///   graph schema durably committed and the original search generation
    ///   intact and readable. That partially advanced state remains compatible
    ///   with reopening either without migration or with the same startup
    ///   options (already-applied schema migrations are idempotent no-ops and
    ///   the search format upgrade retries cleanly).
    pub fn with_search_storage_format_migration(
        mut self,
        options: crate::SearchStorageMigrationOptions,
    ) -> Self {
        self.search_storage_format_migration = Some(options);
        self
    }

    /// Configures or asserts the expected out-of-core vector quantization mode.
    /// When set without an authorized startup migration to that mode, opening an
    /// existing store using a different precision fails closed with `HawDBError::Semantic`.
    pub fn with_search_vector_quantization(
        mut self,
        mode: crate::SearchVectorQuantizationMode,
    ) -> Self {
        self.search_vector_quantization = Some(mode);
        self
    }

    pub fn with_compressed_vector_search_mode(mut self, mode: CompressedVectorSearchMode) -> Self {
        self.compressed_vector_search_mode = mode;
        self
    }

    /// Overrides resource and storage policy while retaining facade-owned mode
    /// and vector-backend settings.
    /// An explicit namespace durability anchor also applies to the search
    /// projection and must contain both paths. The host must already guarantee
    /// the anchor's namespace durability.
    pub fn with_database_config(mut self, config: DatabaseConfig) -> Self {
        self.database_config = Some(config);
        self
    }

    /// Configures the opt-in volume disk-capacity admission policy without
    /// replacing other fields in [`Self::database_config`].
    pub fn with_disk_capacity_policy(mut self, policy: crate::DiskCapacityPolicy) -> Self {
        self.database_config
            .get_or_insert_with(DatabaseConfig::default)
            .disk_capacity_policy = Some(policy);
        self
    }

    /// Declares, once for this open, the relational tables whose rows never
    /// feed the search projection, for example host import bookkeeping such as
    /// `content_migration_state`. Only
    /// [`EmbeddedStoreHandle::advance_search_projection_source_epoch`] reads
    /// the list: a captured primary-key change to a declared table no longer
    /// refuses a metadata-only epoch advance, and the report counts them in
    /// `allowed_relational_change_count`. Every other relational change, and
    /// every change HawDB cannot attribute to tables (snapshot replacement,
    /// multiple relational transactions, missing capture), still refuses.
    /// The default is empty: no relational change is assumed unaffected.
    ///
    /// The declaration is the host's: HawDB keeps no durable record of which
    /// relational tables the host's catch-up hydrator maps to projection rows,
    /// so it cannot reject a table the host does map. Declaring one makes an
    /// advance skip its rows. Open rejects empty, duplicate and `hawdb_`
    /// reserved names.
    pub fn with_non_projection_relational_tables<I, S>(mut self, tables: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.non_projection_relational_tables = tables.into_iter().map(Into::into).collect();
        self
    }

    /// Declares search projection kinds whose documents the host supplies
    /// itself, for example Memory and Entity rows with host text, metadata
    /// and embeddings applied through
    /// [`EmbeddedStoreHandle::apply_search_projection_delta_and_checkpoint`].
    ///
    /// Graph changefeed catch-up then derives no rows for nodes of these
    /// kinds, so a graph-only update (an access-count bump, a retitle) no
    /// longer replaces the host's document or drops its embedding. Deleting
    /// the graph node still removes the document. Host deltas remain the only
    /// writer: a node created after opt-in has no document until the host
    /// supplies one. Other kinds keep graph-derived rows. Full rebuilds
    /// carry the current document of every live node of these kinds over
    /// instead of deriving it, and metadata repair skips them. The default
    /// is empty, which keeps the graph-derived behaviour for every kind.
    ///
    /// The set is recorded with the projection, in the sidecar file
    /// [`crate::search::EXTERNALLY_OWNED_KINDS_MARKER`] (not the selector
    /// manifest, which earlier readers would refuse). A maintenance open
    /// without a record writes one for a non-empty set; an open whose set
    /// differs from the record, including an empty set against a non-empty
    /// record, is refused with
    /// [`HawDBError::SearchProjectionOwnershipMismatch`]. Every opener must
    /// therefore pass the same set; changing it requires rebuilding the
    /// projection into a new directory. `runtime_status()` reports the
    /// active set and, as
    /// [`EmbeddedStore::externally_owned_rows_required`], when the host
    /// must re-push its rows; see
    /// [`EmbeddedStoreHandle::acknowledge_externally_owned_rows_restored`].
    pub fn with_externally_owned_search_kinds<I>(mut self, kinds: I) -> Self
    where
        I: IntoIterator<Item = SearchProjectionKind>,
    {
        self.externally_owned_search_kinds = kinds.into_iter().collect();
        self
    }

    /// Makes this open rewrite both externally owned records from the set
    /// passed to [`Self::with_externally_owned_search_kinds`] instead of
    /// comparing them, and create a fresh rows-required fence so the host
    /// re-pushes its rows.
    ///
    /// This is the recovery for
    /// [`HawDBError::SearchProjectionOwnershipMarkerCorrupt`]. An unreadable
    /// rows-required state is replaced by a fresh projection incarnation at
    /// epoch 1, so acknowledgements from the unreadable incarnation cannot
    /// clear it. The open needs write access: read-only and qualified
    /// out-of-core opens refuse the reset as `Semantic`. Hosts should reset
    /// only on that error; changing the declared set still calls for a rebuild
    /// into a new directory.
    pub fn with_externally_owned_search_kinds_reset(mut self) -> Self {
        self.externally_owned_search_kinds_reset = true;
        self
    }

    /// A writable open refuses before opening anything when it could not
    /// write the graph root or the maintained search projection directory
    /// (#2054). Without this the open succeeded and the first search write
    /// failed mid-run. Read-only and qualified out-of-core opens write
    /// nothing there and are not checked.
    pub(super) fn ensure_writable_directories(&self) -> Result<()> {
        if matches!(self.mode, GraphMode::ShadowReadOnly) {
            return Ok(());
        }
        hawdb_storage::file_io::ensure_directory_writable(&self.graph_path)?;
        if let Some(path) = &self.search_projection_path
            && !matches!(
                self.search_projection_open_mode,
                SearchProjectionOpenMode::QualifiedOutOfCore(_)
            )
        {
            hawdb_storage::file_io::ensure_directory_writable(path)?;
        }
        Ok(())
    }

    /// Whether an open with these options may record the externally owned
    /// set. Read-only and qualified out-of-core opens only compare (#1845).
    pub(super) fn may_record_externally_owned_search_kinds(&self) -> bool {
        !matches!(self.mode, GraphMode::ShadowReadOnly)
            && !matches!(
                self.search_projection_open_mode,
                SearchProjectionOpenMode::QualifiedOutOfCore(_)
            )
    }

    /// Registers application-owned system schemas that must be current before
    /// the embedded store is returned to its host.
    /// Former name of [`Self::with_schema_migration_registry`]; a plain
    /// alias kept for existing embedders.
    pub fn with_system_schema_registry(self, registry: crate::SchemaMigrationRegistry) -> Self {
        self.with_schema_migration_registry(registry)
    }

    pub fn with_schema_migration_registry(
        mut self,
        registry: crate::SchemaMigrationRegistry,
    ) -> Self {
        self.system_schema_registries.push(registry);
        self
    }

    pub fn with_adaptive_vector_backend_policy(
        mut self,
        policy: AdaptiveVectorBackendPolicy,
    ) -> Self {
        self.adaptive_vector_backend_policy = policy;
        self
    }

    pub fn with_retrieval_projection_advisor(
        mut self,
        advisor: RetrievalProjectionAdvisor,
    ) -> Self {
        self.retrieval_projection_advisor = advisor;
        self
    }

    pub fn with_search_range_read_config(mut self, config: SearchRangeReadConfig) -> Self {
        self.search_range_read_config = Some(config);
        self
    }

    /// Opt-in advisory release (`MADV_DONTNEED` on Unix) of clean resident pages
    /// mapped from immutable read-only vector artifacts after each vector search
    /// completes. Default `false`.
    pub fn with_release_mapped_pages_after_search(
        mut self,
        release_mapped_pages_after_search: bool,
    ) -> Self {
        self.release_mapped_pages_after_search = release_mapped_pages_after_search;
        self
    }

    /// Sets how embedded lexical queries exceeding the scored-term cap are
    /// handled. Defaults to [`LexicalQueryTermPolicy::MostSelective`]; set
    /// [`LexicalQueryTermPolicy::Exact`] to fail instead of dropping less
    /// selective terms.
    pub fn with_lexical_query_term_policy(mut self, policy: LexicalQueryTermPolicy) -> Self {
        self.lexical_query_term_policy = policy;
        self
    }

    /// Overrides the maximum scored lexical terms per embedded query (`64` by
    /// default). Values above `1024` also raise the distinct analyzed-term
    /// bound to `max(1024, max_terms)`; queries past that bound remain refused.
    pub fn with_max_lexical_query_terms(mut self, max_terms: std::num::NonZeroUsize) -> Self {
        self.max_lexical_query_terms = Some(max_terms);
        self
    }

    /// Sets the lexical term policy on the embedded store path.
    ///
    /// Defaults to [`SearchLexicalTermPolicy::default()`] with
    /// [`SearchLexicalOversizedTermPolicy::Skip`].
    pub fn with_lexical_term_policy(mut self, policy: SearchLexicalTermPolicy) -> Self {
        self.lexical_term_policy = Some(policy);
        self
    }

    /// Effective lexical term policy resolved from [`Self::lexical_term_policy`]
    /// or the selected search projection mode's default (`Skip` oversized terms).
    pub fn effective_lexical_term_policy(&self) -> SearchLexicalTermPolicy {
        self.lexical_term_policy
            .unwrap_or_else(|| match &self.search_projection_open_mode {
                SearchProjectionOpenMode::IncrementalMaintenance(maintenance) => {
                    maintenance.lexical_term_policy
                }
                SearchProjectionOpenMode::FullResidencyMaintenance
                | SearchProjectionOpenMode::QualifiedOutOfCore(_) => {
                    default_embedded_lexical_term_policy()
                }
            })
    }

    pub(super) fn apply_out_of_core_lexical_query_options(
        &self,
        config: &mut SearchOutOfCoreConfig,
    ) {
        config.lexical_query_term_policy = self.lexical_query_term_policy;
        if let Some(max_terms) = self.max_lexical_query_terms {
            config.max_lexical_query_terms = max_terms;
        }
    }

    pub(super) fn effective_compressed_vector_search_mode(&self) -> CompressedVectorSearchMode {
        advised_compressed_vector_search_mode(
            self.compressed_vector_search_mode,
            &self.retrieval_projection_advisor,
        )
    }

    pub(super) fn effective_database_config(&self) -> DatabaseConfig {
        let mut config = self.database_config.clone().unwrap_or_default();
        config.read_only = matches!(self.mode, GraphMode::ShadowReadOnly);
        if config.read_only {
            config.recovery_mode = crate::RecoveryMode::Strict;
        }
        if self.relational_only_v9_recovery {
            config.read_only = true;
            config.recovery_mode = crate::RecoveryMode::Strict;
            config.relational_only_v9_recovery = true;
            // Read-only relational recovery never persists WAL index-delta
            // artifacts on disk, so materialize relational indexes in memory
            // rather than failing closed on uncheckpointed WAL under
            // OutOfCore + Authoritative.
            if config
                .relational_index_mode
                .requires_authoritative_indexes()
            {
                config.relational_index_mode =
                    hawdb_storage::config::RelationalIndexMode::Materialized;
            }
        }
        config.compressed_vector_search_mode = self.effective_compressed_vector_search_mode();
        config.adaptive_vector_backend_policy = self.adaptive_vector_backend_policy;
        config.release_mapped_pages_after_search |= self.release_mapped_pages_after_search;
        config
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.relational_only_v9_recovery {
            if !matches!(self.mode, GraphMode::ShadowReadOnly) {
                return Err(HawDBError::Semantic(
                    "relational-only v9 recovery requires GraphMode::ShadowReadOnly".into(),
                ));
            }
            if self.search_projection_path.is_some() {
                return Err(HawDBError::Semantic(
                    "relational-only v9 recovery does not support a search projection".into(),
                ));
            }
            if !self.system_schema_registries.is_empty() {
                return Err(HawDBError::Semantic(
                    "relational-only v9 recovery does not accept system schema registries".into(),
                ));
            }
            if let Some(config) = &self.database_config
                && config.recovery_mode == crate::RecoveryMode::DoctorRepairTornTail
            {
                return Err(HawDBError::Semantic(
                    "relational-only v9 recovery requires RecoveryMode::Strict".into(),
                ));
            }
        }
        non_projection_relational_table_set(&self.non_projection_relational_tables)?;
        match (
            self.search_projection_path.as_ref(),
            &self.search_projection_open_mode,
        ) {
            (None, SearchProjectionOpenMode::IncrementalMaintenance(_)) => {
                return Err(HawDBError::Semantic(
                    "incremental search maintenance requires search_projection_path".into(),
                ));
            }
            (Some(_), SearchProjectionOpenMode::IncrementalMaintenance(options)) => {
                options.validate()?;
                if self.search_range_read_config.is_some() {
                    return Err(HawDBError::Semantic(
                        "incremental search maintenance uses its typed reader configuration".into(),
                    ));
                }
            }
            (None, SearchProjectionOpenMode::QualifiedOutOfCore(_)) => {
                return Err(HawDBError::Semantic(
                    "qualified out-of-core search requires search_projection_path".to_string(),
                ));
            }
            (Some(_), SearchProjectionOpenMode::QualifiedOutOfCore(qualified)) => {
                qualified.expected_identity.validate()?;
                if self.search_range_read_config.is_some() {
                    return Err(HawDBError::Semantic(
                        "search_range_read_config applies only to the full-residency maintenance projection"
                            .to_string(),
                    ));
                }
            }
            _ => {}
        }
        if self.search_projection_path.is_none() && self.search_range_read_config.is_some() {
            return Err(HawDBError::Semantic(
                "search_range_read_config requires search_projection_path".to_string(),
            ));
        }
        if self.search_storage_format_migration.is_some() {
            if self.search_projection_path.is_none() {
                return Err(HawDBError::Semantic(
                    "search storage format migration requires search_projection_path".into(),
                ));
            }
            if matches!(self.mode, GraphMode::ShadowReadOnly) {
                return Err(HawDBError::Semantic(
                    "search storage format migration requires a writable store mode".into(),
                ));
            }
            if !matches!(
                self.search_projection_open_mode,
                SearchProjectionOpenMode::IncrementalMaintenance(_)
            ) {
                return Err(HawDBError::Semantic(
                    "search storage format migration applies only to incremental out-of-core search maintenance"
                        .into(),
                ));
            }
        }
        if let Some(expected_quantization) = self.search_vector_quantization {
            if self.search_projection_path.is_some()
                && !expected_quantization.is_default()
                && matches!(
                    self.search_projection_open_mode,
                    SearchProjectionOpenMode::FullResidencyMaintenance
                )
            {
                return Err(HawDBError::Semantic(
                    "quantized vector modes require IncrementalMaintenance or QualifiedOutOfCore search projection"
                        .into(),
                ));
            }
            if let Some(migration) = &self.search_storage_format_migration
                && migration.vector_quantization != expected_quantization
            {
                return Err(HawDBError::Semantic(format!(
                    "search_vector_quantization ({expected_quantization:?}) disagrees with search_storage_format_migration.vector_quantization ({:?})",
                    migration.vector_quantization
                )));
            }
            if let SearchProjectionOpenMode::IncrementalMaintenance(maintenance) =
                &self.search_projection_open_mode
                && !maintenance.build_options.vector_quantization.is_default()
                && maintenance.build_options.vector_quantization != expected_quantization
            {
                return Err(HawDBError::Semantic(format!(
                    "search_vector_quantization ({expected_quantization:?}) disagrees with IncrementalSearchMaintenanceOptions.build_options.vector_quantization ({:?})",
                    maintenance.build_options.vector_quantization
                )));
            }
        }
        if let Some(migration) = &self.search_storage_format_migration {
            if migration.analyzer_language.is_some()
                && matches!(
                    migration.lexical_analyzer_mode,
                    Some(crate::SearchLexicalAnalyzerMode::Legacy)
                )
            {
                return Err(HawDBError::Semantic(
                    "search_storage_format_migration sets analyzer_language with Legacy lexical_analyzer_mode; UnicodeFold is required"
                        .to_string(),
                ));
            }
            if let SearchProjectionOpenMode::IncrementalMaintenance(maintenance) =
                &self.search_projection_open_mode
            {
                if let Some(target_analyzer) = migration.lexical_analyzer_mode {
                    let configured = maintenance
                        .build_options
                        .analyzer_lexicon
                        .lexical_analyzer_mode();
                    if !configured.is_default() && configured != target_analyzer {
                        return Err(HawDBError::Semantic(format!(
                            "IncrementalSearchMaintenanceOptions.build_options.analyzer_lexicon mode ({configured:?}) disagrees with search_storage_format_migration.lexical_analyzer_mode ({target_analyzer:?})"
                        )));
                    }
                }
                if let Some(target_language) = migration.analyzer_language {
                    let configured = maintenance
                        .build_options
                        .analyzer_lexicon
                        .analyzer_language();
                    if configured.is_some() && configured != Some(target_language) {
                        return Err(HawDBError::Semantic(format!(
                            "IncrementalSearchMaintenanceOptions.build_options.analyzer_lexicon language ({configured:?}) disagrees with search_storage_format_migration.analyzer_language ({target_language:?})"
                        )));
                    }
                }
            }
        }
        let mut schema_owners = BTreeSet::new();
        for registry in &self.system_schema_registries {
            if !schema_owners.insert(registry.owner()) {
                return Err(HawDBError::Semantic(format!(
                    "system schema owner {} is registered more than once",
                    registry.owner()
                )));
            }
        }
        Ok(())
    }

    pub fn sanitized_report(&self) -> EmbeddedStoreOpenReport {
        let effective_compressed_vector_search_mode =
            self.effective_compressed_vector_search_mode();
        EmbeddedStoreOpenReport {
            protocol: OPEN_REPORT_PROTOCOL.to_string(),
            mode: self.mode,
            graph_configured: true,
            search_projection_configured: self.search_projection_path.is_some(),
            search_projection_role: self
                .search_projection_path
                .as_ref()
                .map(|_| self.search_projection_open_mode.role()),
            compressed_vector_search_mode: effective_compressed_vector_search_mode,
            requested_compressed_vector_search_mode: self.compressed_vector_search_mode,
            adaptive_vector_backend_policy: self.adaptive_vector_backend_policy,
            retrieval_projection_advisor: self.retrieval_projection_advisor.clone(),
            retrieval_projection_advisor_blocker_codes: if self.compressed_vector_search_mode
                == effective_compressed_vector_search_mode
            {
                Vec::new()
            } else {
                retrieval_projection_advisor_blocker_codes(&self.retrieval_projection_advisor)
            },
            graph_opened: false,
            search_projection_opened: false,
            search_production_qualification_bound: false,
            system_schema_upgrades: Vec::new(),
        }
    }

    pub fn diagnostic_report_json(
        &self,
        options: EmbeddedStoreOpenDiagnosticOptions,
    ) -> serde_json::Value {
        let mut report = self.sanitized_report().json();
        if let Some(object) = report.as_object_mut() {
            object.insert(
                "debug_local_paths_included".to_string(),
                serde_json::Value::Bool(options.include_local_paths),
            );
            object.insert(
                "local_paths_redacted".to_string(),
                serde_json::Value::Bool(!options.include_local_paths),
            );
            if options.include_local_paths {
                object.insert(
                    "graph_path".to_string(),
                    serde_json::Value::String(self.graph_path.to_string_lossy().into_owned()),
                );
                object.insert(
                    "search_projection_path".to_string(),
                    self.search_projection_path
                        .as_ref()
                        .map(|path| serde_json::Value::String(path.to_string_lossy().into_owned()))
                        .unwrap_or(serde_json::Value::Null),
                );
            }
        }
        report
    }
}
