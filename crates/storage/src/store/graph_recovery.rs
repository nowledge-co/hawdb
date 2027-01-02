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

//! Checkpoint mounting, WAL replay, derived-state loading, and snapshot import paths for [`GraphStore`].

use super::*;

#[cfg(test)]
#[path = "graph_recovery/checkpoint_capture_shadow_tests.rs"]
mod checkpoint_capture_shadow_tests;

#[cfg(test)]
#[path = "graph_recovery/checkpoint_capture_projection_tests.rs"]
mod checkpoint_capture_projection_tests;

#[cfg(test)]
#[path = "graph_recovery/checkpoint_capture_metadata_tests.rs"]
mod checkpoint_capture_metadata_tests;

#[cfg(test)]
#[path = "graph_recovery/checkpoint_delta_tests.rs"]
mod checkpoint_delta_tests;

#[cfg(test)]
#[path = "graph_recovery/checkpoint_delta_related_tests.rs"]
mod checkpoint_delta_related_tests;

#[cfg(test)]
#[path = "graph_recovery/checkpoint_native_read_tests.rs"]
mod checkpoint_native_read_tests;

#[cfg(test)]
#[path = "graph_recovery/checkpoint_native_read_related_tests.rs"]
mod checkpoint_native_read_related_tests;

#[cfg(test)]
#[path = "graph_recovery/checkpoint_native_decode_tests.rs"]
mod checkpoint_native_decode_tests;

#[cfg(test)]
#[path = "graph_recovery/checkpoint_native_decode_related_tests.rs"]
mod checkpoint_native_decode_related_tests;

/// Tracks per-batch ids without allocating a `BTreeSet` when ids arrive in
/// strictly ascending order (#2161). On the first out-of-order id (`id < prev`),
/// backfills every prior id from the caller's slice before inserting `id` so
/// duplicates against earlier items are never missed.
enum BatchIdTracker<T: Copy + Ord> {
    Monotonic { last: Option<T> },
    Set(BTreeSet<T>),
}

impl<T: Copy + Ord> BatchIdTracker<T> {
    fn new() -> Self {
        Self::Monotonic { last: None }
    }

    fn insert_with_backfill<R>(&mut self, id: T, prior_slice: &[R], id_of: fn(&R) -> T) -> bool {
        match self {
            Self::Monotonic { last: None } => {
                *self = Self::Monotonic { last: Some(id) };
                true
            }
            Self::Monotonic { last: Some(prev) } => match id.cmp(prev) {
                std::cmp::Ordering::Greater => {
                    *prev = id;
                    true
                }
                std::cmp::Ordering::Equal => false,
                std::cmp::Ordering::Less => {
                    let mut set: BTreeSet<T> = prior_slice.iter().map(id_of).collect();
                    let inserted = set.insert(id);
                    *self = Self::Set(set);
                    inserted
                }
            },
            Self::Set(set) => set.insert(id),
        }
    }

    fn contains<R>(&self, id: T, all_items: &[R], id_of: fn(&R) -> T) -> bool {
        match self {
            Self::Monotonic { last: None } => false,
            Self::Monotonic { last: Some(prev) } => {
                if id > *prev {
                    false
                } else {
                    all_items.binary_search_by_key(&id, id_of).is_ok()
                }
            }
            Self::Set(set) => set.contains(&id),
        }
    }
}

impl GraphStore {
    fn relationship_exists(&self, id: RelId) -> Result<bool> {
        if self.relationship_tombstones.contains(&id) {
            return Ok(false);
        }
        if self.relationships.contains_key(&id) {
            return Ok(true);
        }
        Ok(self
            .canonical_base
            .as_ref()
            .map(|reader| {
                reader
                    .relationship_identity(id)
                    .map_err(canonical_segment_error)
            })
            .transpose()?
            .flatten()
            .is_some())
    }

    pub fn import_graph_snapshot_rows(
        &mut self,
        catalog: &mut Catalog,
        nodes: Vec<GraphSnapshotNodeImport>,
        relationships: Vec<GraphSnapshotRelationshipImport>,
    ) -> Result<()> {
        if self.basic_statistics.node_count != 0 || self.basic_statistics.relationship_count != 0 {
            return Err(HawDBError::Storage(
                "HawDB Lightning initial import requires an empty target graph".to_string(),
            ));
        }
        self.import_graph_rows(catalog, nodes, relationships, true)
    }

    /// Imports one bounded batch of graph rows with their original ids as a
    /// single durable commit.
    ///
    /// Node and relationship ids must be new to this store. Relationship
    /// endpoints must exist either in this batch or in the store already, so
    /// a caller can stream nodes first and relationships afterwards in
    /// bounded batches. The batch is validated completely before its WAL
    /// record is appended; a refused batch changes nothing.
    ///
    /// Rows are restored exactly as given: declared property defaults are
    /// not applied, so a restored record that lacked a defaulted property
    /// keeps lacking it (a logical dump restores state, it does not create
    /// new records).
    pub fn import_graph_rows_batch(
        &mut self,
        catalog: &mut Catalog,
        nodes: Vec<GraphSnapshotNodeImport>,
        relationships: Vec<GraphSnapshotRelationshipImport>,
    ) -> Result<()> {
        self.import_graph_rows(catalog, nodes, relationships, false)
    }

    fn import_graph_rows(
        &mut self,
        catalog: &mut Catalog,
        nodes: Vec<GraphSnapshotNodeImport>,
        relationships: Vec<GraphSnapshotRelationshipImport>,
        apply_creation_defaults: bool,
    ) -> Result<()> {
        let node_id_of = |row: &GraphSnapshotNodeImport| row.0;
        let rel_id_of = |row: &GraphSnapshotRelationshipImport| row.0;
        let mut node_ids = BatchIdTracker::new();
        for (idx, (id, label, _)) in nodes.iter().enumerate() {
            if label.is_empty() {
                return Err(HawDBError::Storage(
                    "HawDB Lightning initial import node label is empty".to_string(),
                ));
            }
            if !node_ids.insert_with_backfill(*id, &nodes[..idx], node_id_of)
                || self.contains_node(*id)?
            {
                return Err(HawDBError::Storage(format!(
                    "HawDB Lightning initial import duplicate node id {}",
                    id.0
                )));
            }
        }
        let mut relationship_ids = BatchIdTracker::new();
        for (idx, (id, source, target, rel_type, _)) in relationships.iter().enumerate() {
            if rel_type.is_empty() {
                return Err(HawDBError::Storage(
                    "HawDB Lightning initial import relationship type is empty".to_string(),
                ));
            }
            if !relationship_ids.insert_with_backfill(*id, &relationships[..idx], rel_id_of)
                || self.relationship_exists(*id)?
            {
                return Err(HawDBError::Storage(format!(
                    "HawDB Lightning initial import duplicate relationship id {}",
                    id.0
                )));
            }
            if !node_ids.contains(*source, &nodes, node_id_of) && !self.contains_node(*source)? {
                return Err(HawDBError::Storage(format!(
                    "HawDB Lightning initial import relationship {} references missing source node {}",
                    id.0, source.0
                )));
            }
            if !node_ids.contains(*target, &nodes, node_id_of) && !self.contains_node(*target)? {
                return Err(HawDBError::Storage(format!(
                    "HawDB Lightning initial import relationship {} references missing target node {}",
                    id.0, target.0
                )));
            }
        }
        if nodes.is_empty() && relationships.is_empty() {
            return Ok(());
        }

        let mut working_catalog = catalog.clone();
        for (_, label, _) in &nodes {
            working_catalog.get_or_create_label(label);
        }
        for (_, _, _, rel_type, _) in &relationships {
            working_catalog.get_or_create_rel_type(rel_type);
        }
        let mut ops = Vec::with_capacity(nodes.len() + relationships.len());
        ops.extend(
            nodes
                .into_iter()
                .map(|(id, label, properties)| WalOp::CreateNode {
                    id,
                    label,
                    properties,
                }),
        );
        ops.extend(
            relationships
                .into_iter()
                .map(
                    |(id, source, target, rel_type, properties)| WalOp::CreateRelationship {
                        id,
                        source,
                        target,
                        rel_type,
                        properties,
                    },
                ),
        );
        // Initial-import rows lacking a defaulted property get the default;
        // rows that carry the key (even as an explicit NULL) keep their value.
        if apply_creation_defaults {
            fill_creation_defaults(&working_catalog, &mut ops, &mut lazy_creation_clock(None));
        }
        self.validate_constraints_for_ops(&working_catalog, &ops)?;
        self.append_graph_wal_and_capture(&working_catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(())
    }

    #[doc(hidden)]
    pub fn import_hawdb_snapshot_rows_with_source_fingerprint(
        &mut self,
        catalog: &mut Catalog,
        import: HawDBSnapshotRowsImport,
    ) -> Result<()> {
        let HawDBSnapshotRowsImport {
            stable_id_mapping,
            source_fingerprint,
            nodes,
            relationships,
            relational_state,
            target_has_only_engine_bootstrap,
        } = import;
        if self.initial_import_source_fingerprint.is_some()
            || !self.nodes.is_empty()
            || !self.relationships.is_empty()
            || (!self.relational_state.is_empty() && !target_has_only_engine_bootstrap)
            || !catalog.is_empty()
        {
            return Err(HawDBError::Storage(
                "hawdb lightning initial import requires an empty target database".to_string(),
            ));
        }

        let mut node_ids = BTreeSet::new();
        for (id, label, _) in &nodes {
            if label.is_empty() {
                return Err(HawDBError::Storage(
                    "hawdb lightning initial import node label is empty".to_string(),
                ));
            }
            if !node_ids.insert(*id) {
                return Err(HawDBError::Storage(format!(
                    "hawdb lightning initial import duplicate node id {}",
                    id.0
                )));
            }
        }
        let mut relationship_ids = BTreeSet::new();
        for (id, source, target, rel_type, _) in &relationships {
            if rel_type.is_empty() {
                return Err(HawDBError::Storage(
                    "hawdb lightning initial import relationship type is empty".to_string(),
                ));
            }
            if !relationship_ids.insert(*id) {
                return Err(HawDBError::Storage(format!(
                    "hawdb lightning initial import duplicate relationship id {}",
                    id.0
                )));
            }
            if !node_ids.contains(source) || !node_ids.contains(target) {
                return Err(HawDBError::Storage(format!(
                    "hawdb lightning initial import relationship {} references a missing endpoint",
                    id.0
                )));
            }
        }

        let mut working_catalog = catalog.clone();
        for (_, label, _) in &nodes {
            working_catalog.get_or_create_label(label);
        }
        for (_, _, _, rel_type, _) in &relationships {
            working_catalog.get_or_create_rel_type(rel_type);
        }
        let target_commit_epoch = self
            .commit_epoch
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("commit epoch overflow".to_string()))?;
        let relational_record =
            encode_relational_checkpoint(target_commit_epoch, &relational_state)
                .map_err(HawDBError::from_storage_error)?;
        let mut ops = Vec::with_capacity(nodes.len() + relationships.len() + 2);
        ops.push(WalOp::MarkInitialImportSource { source_fingerprint });
        ops.push(WalOp::RelationalSnapshot {
            record: Arc::from(relational_record),
        });
        ops.extend(
            nodes
                .iter()
                .map(|(id, label, properties)| WalOp::CreateNode {
                    id: *id,
                    label: label.clone(),
                    properties: properties.clone(),
                }),
        );
        ops.extend(
            relationships
                .iter()
                .map(
                    |(id, source, target, rel_type, properties)| WalOp::CreateRelationship {
                        id: *id,
                        source: *source,
                        target: *target,
                        rel_type: rel_type.clone(),
                        properties: properties.clone(),
                    },
                ),
        );
        self.validate_constraints_for_ops(&working_catalog, &ops)?;

        let staged_projection_change = self.prepare_search_projection_changes_for_ops(
            &working_catalog,
            target_commit_epoch,
            &ops,
            None,
        )?;
        let staged_relationship_change = self.prepare_relationship_search_changes_for_ops(
            &working_catalog,
            target_commit_epoch,
            &ops,
        )?;
        // The mapping is durable before the WAL batch; recovery never observes imported
        // graph rows without the stable identities required to address them.
        self.replace_stable_id_mapping_for_epoch(stable_id_mapping, target_commit_epoch)?;
        self.append_durable_wal_batch(&ops)?;
        self.install_search_projection_change(staged_projection_change);
        self.install_relationship_search_change(staged_relationship_change);
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(())
    }

    pub(super) fn load_source_scan_manifest(&mut self) -> Result<()> {
        let Some(durable) = &self.durable else {
            return Ok(());
        };
        self.source_scan_manifest = durable.load_source_scan_manifest(self.commit_epoch)?.into();
        Ok(())
    }

    pub(super) fn load_projected_graph_artifacts(&mut self) -> Result<()> {
        // These optional V1 caches own complete CSR/CSC arrays. An out-of-core
        // reader executes from canonical adjacency and must not load an old
        // materialized-mode cache before query admission. Keep the file intact;
        // the authoritative projection definitions still recover normally.
        if self.canonical_base_out_of_core {
            self.projected_graph_artifacts = BTreeMap::new().into();
            return Ok(());
        }
        let Some(durable) = &self.durable else {
            return Ok(());
        };
        // The file is a cache outside the manifest: a checkpoint that failed
        // after replacing it but before publishing its manifest leaves a newer
        // file behind (#2217, `sidecar_publish_failed`). Serving an artifact
        // only when it matches the replayed commit epoch and definition (here
        // and again in `GraphStore::projected_graph_artifact`) is what keeps a
        // reopen consistent with the manifest in that case. Do not relax
        // these epoch checks without adding a manifest-generation check;
        // `partial_sidecar_publication_*_failure_then_write_reopens_like_control`
        // (durable::checkpoint::tests::partial_sidecar_reopen) fail when both
        // are removed.
        self.projected_graph_artifacts = durable
            .load_projected_graph_artifacts()?
            .into_iter()
            .filter(|(name, artifact)| {
                artifact.commit_epoch == self.commit_epoch
                    && self
                        .projected_graphs
                        .get(name)
                        .is_some_and(|definition| definition == &artifact.definition)
            })
            .collect::<BTreeMap<_, _>>()
            .into();
        Ok(())
    }

    pub(super) fn load_stable_id_mapping(&mut self) -> Result<()> {
        let Some(durable) = &mut self.durable else {
            return Ok(());
        };
        durable.load_stable_id_mapping()?;
        self.stable_id_mapping = CowSegment::default();
        Ok(())
    }

    pub(super) fn load_checkpoint(
        &mut self,
        catalog: &mut Catalog,
        config: WalReplayConfig,
    ) -> Result<()> {
        let Some(durable) = &self.durable else {
            return Ok(());
        };
        if !fs::try_exists(&durable.checkpoint_path)? {
            if durable.checkpoint_commit_epoch != 0 {
                return Err(HawDBError::Storage(format!(
                    "manifest checkpoint generation {} is missing",
                    durable.checkpoint_epoch
                )));
            }
            return Ok(());
        }
        let expected_generation = durable.checkpoint_epoch;
        let expected_commit_epoch = durable.checkpoint_commit_epoch;
        let durable_root_path = durable.root_path.clone();
        let text = durable.read_checkpoint_text(config)?;
        let (body, checksum) = split_checkpoint_checksum(&text)?;
        let actual = checksum_bytes(body.as_bytes());
        if checksum != actual {
            return Err(HawDBError::Storage(format!(
                "checkpoint checksum mismatch: expected {checksum}, got {actual}"
            )));
        }
        let relational_checkpoint = relational_checkpoint_metadata(body)?;
        let mut relational_row_dir_chunked = None;
        let canonical_relational_manifest = if config.residency_mode
            == StorageResidencyMode::OutOfCore
            && config
                .relational_index_mode
                .requires_authoritative_indexes()
        {
            let overflow = durable.open_bound_relational_overflow()?;
            let rows = durable.open_bound_relational_row_pages(&overflow)?;
            relational_row_dir_chunked = Some(
                !hawdb_storage::relational::RowPageDirMigrator::needs_migration(rows.manifest()),
            );
            Some(rows.manifest().clone())
        } else {
            None
        };
        // Checkpoints whose relational rows are carried by the canonical row
        // and overflow roots omit the legacy full-row file (#1737). Modes that
        // serve SQL from resident rows rebuild them from those roots; earlier
        // checkpoints that still name a full-row file decode it below.
        let row_root_relational_checkpoint = if relational_checkpoint.is_none()
            && canonical_relational_manifest.is_none()
        {
            let overflow = durable.open_bound_relational_overflow()?;
            let rows = durable.open_bound_relational_row_pages(&overflow)?;
            relational_row_dir_chunked = Some(
                !hawdb_storage::relational::RowPageDirMigrator::needs_migration(rows.manifest()),
            );
            if rows.manifest().tables.is_empty() {
                None
            } else {
                let index_load = if config
                    .relational_index_mode
                    .requires_authoritative_indexes()
                {
                    RelationalCheckpointIndexLoad::OmitMaterializedPostings
                } else {
                    RelationalCheckpointIndexLoad::MaterializedPostings
                };
                Some(
                    decode_relational_checkpoint_from_row_root(
                        &durable_root_path,
                        &rows,
                        &overflow,
                        RelationalDecodeLimits::checkpoint(),
                        index_load,
                    )
                    .map_err(HawDBError::from_storage_error)?,
                )
            }
        } else {
            None
        };
        if let Some(durable) = self.durable.as_mut() {
            durable.relational_row_dir_chunked = relational_row_dir_chunked;
        }
        let mut decoded = hawdb_storage::checkpoint::DecodedCheckpoint::default();
        hawdb_storage::checkpoint::parse_checkpoint(body, catalog, &mut decoded)?;
        self.next_node_id = decoded.next_node_id;
        self.next_rel_id = decoded.next_rel_id;
        if let Some(commit_epoch) = decoded.commit_epoch {
            self.commit_epoch = commit_epoch;
        }
        // The checkpoint does not record the graph change epoch (no format
        // change). Its commit epoch is a conservative upper bound of the last
        // graph change of the surviving history; WAL replay then advances it
        // exactly. It may advance once across a reopen. Commits lost by a
        // crash under SyncOnCheckpoint are not part of that history.
        self.graph_change_commit_epoch = self.commit_epoch;
        self.graph_data_change_commit_epoch = self.commit_epoch;
        self.property_projection_change_commit_epoch = self.commit_epoch;
        self.adjacency_change_commit_epoch = self.commit_epoch;
        if let Some(start_epoch) = decoded.search_projection_change_log_start_epoch {
            self.search_projection_change_log_start_epoch = start_epoch;
        }
        self.search_projection_change_log_retained_bytes =
            decoded.search_projection_change_log_retained_bytes;
        self.search_projection_database_identity = decoded.search_projection_database_identity;
        self.initial_import_source_fingerprint = decoded.initial_import_source_fingerprint;
        self.search_projection_graph_changes = decoded
            .search_projection_graph_changes
            .into_iter()
            .map(Arc::new)
            .collect();
        let loaded_search_projection_relationship_change_log_start_epoch =
            decoded.search_projection_relationship_change_log_start_epoch;
        if let Some(start_epoch) = loaded_search_projection_relationship_change_log_start_epoch {
            self.search_projection_relationship_change_log_start_epoch = start_epoch;
        }
        self.search_projection_relationship_change_log_retained_bytes =
            decoded.search_projection_relationship_change_log_retained_bytes;
        self.search_projection_relationship_changes = decoded
            .search_projection_relationship_changes
            .into_iter()
            .map(Arc::new)
            .collect();
        self.basic_statistics = decoded.basic_statistics.into();
        self.checkpoint_statistics = decoded.checkpoint_statistics.into();
        if !self.relational_only_recovery {
            for (name, definition) in decoded.projected_graphs {
                self.apply_project_graph_definition(name, definition)?;
            }
            if !decoded.nodes.is_empty() || !decoded.relationships.is_empty() {
                // Applying inline records rebuilds the basic counts. The decoded
                // totals must not be counted again during that reconstruction.
                self.basic_statistics = BasicStatisticsState::default();
            }
            for node in decoded.nodes {
                self.apply_create_node_with_labels(catalog, node.id, node.labels, node.properties);
            }
            for relationship in decoded.relationships {
                self.apply_create_relationship(
                    relationship.id,
                    relationship.source,
                    relationship.target,
                    relationship.rel_type,
                    relationship.properties,
                );
            }
        }
        let loaded_search_projection_change_log_start_epoch =
            decoded.search_projection_change_log_start_epoch;
        let loaded_generation = decoded.generation;
        let loaded_commit_epoch = decoded.commit_epoch;
        let loaded_statistics_complete = decoded.statistics_complete;
        let saw_checkpoint_statistics = decoded.saw_checkpoint_statistics;
        let canonical_records = decoded.canonical_records;
        if saw_checkpoint_statistics {
            self.checkpoint_statistics.advanced_statistics_complete =
                loaded_statistics_complete.unwrap_or(true);
            retain_supported_property_statistics(&mut self.checkpoint_statistics, Some(catalog));
            self.checkpoint_statistics
                .retain_valid_index_samples(catalog);
        }
        if loaded_generation != Some(expected_generation) {
            return Err(HawDBError::Storage(format!(
                "checkpoint generation {:?} does not match manifest generation {expected_generation}",
                loaded_generation
            )));
        }
        if loaded_commit_epoch != Some(expected_commit_epoch) {
            return Err(HawDBError::Storage(format!(
                "checkpoint commit epoch {:?} does not match manifest commit epoch {expected_commit_epoch}",
                loaded_commit_epoch
            )));
        }
        if let Some(metadata) = relational_checkpoint {
            let path =
                durable_root_path.join(relational_checkpoint_generation_file(expected_generation));
            let max_bytes = RelationalDecodeLimits::checkpoint().max_record_bytes;
            let file_len = fs::metadata(&path)?.len();
            if file_len > max_bytes as u64 {
                return Err(HawDBError::Storage(format!(
                    "relational checkpoint contains {file_len} bytes, exceeding max_record_bytes {max_bytes}"
                )));
            }
            verify_file_integrity(
                &path,
                metadata.encoded_len,
                metadata.encoded_checksum,
                metadata.encoded_sha256,
                "relational checkpoint",
            )?;
            if canonical_relational_manifest.is_none() {
                let index_load = if config
                    .relational_index_mode
                    .requires_authoritative_indexes()
                {
                    RelationalCheckpointIndexLoad::OmitMaterializedPostings
                } else {
                    RelationalCheckpointIndexLoad::MaterializedPostings
                };
                let checkpoint = decode_relational_checkpoint_file_with_index_load(
                    &path,
                    RelationalDecodeLimits::checkpoint(),
                    index_load,
                )
                .map_err(HawDBError::from_storage_error)?;
                if checkpoint.epoch != self.commit_epoch {
                    return Err(HawDBError::Storage(format!(
                        "relational checkpoint epoch {} does not match graph commit epoch {}",
                        checkpoint.epoch, self.commit_epoch
                    )));
                }
                self.relational_state = checkpoint.state;
            }
        }
        if let Some(checkpoint) = row_root_relational_checkpoint {
            if checkpoint.epoch != self.commit_epoch {
                return Err(HawDBError::Storage(format!(
                    "relational row root epoch {} does not match graph commit epoch {}",
                    checkpoint.epoch, self.commit_epoch
                )));
            }
            self.relational_state = checkpoint.state;
        }
        if let Some(row_root) = canonical_relational_manifest.as_ref() {
            if row_root.source_commit_epoch != self.commit_epoch {
                return Err(HawDBError::Storage(format!(
                    "relational row root epoch {} does not match graph commit epoch {}",
                    row_root.source_commit_epoch, self.commit_epoch
                )));
            }
            self.relational_state = RelationalState::from_canonical_row_root(row_root)
                .map_err(HawDBError::from_storage_error)?;
        }
        match loaded_search_projection_change_log_start_epoch {
            Some(start_epoch) => {
                validate_search_projection_checkpoint_changes(
                    start_epoch,
                    self.commit_epoch,
                    self.search_projection_graph_changes.iter().map(Arc::as_ref),
                )?;
            }
            None => {
                return Err(HawDBError::Storage(
                    "checkpoint search projection changes are missing their start epoch"
                        .to_string(),
                ));
            }
        }
        match loaded_search_projection_relationship_change_log_start_epoch {
            Some(start_epoch) => {
                crate::checkpoint::validate_search_projection_relationship_checkpoint_changes(
                    start_epoch,
                    self.commit_epoch,
                    self.search_projection_relationship_changes
                        .iter()
                        .map(Arc::as_ref),
                )?;
            }
            None if !self.search_projection_relationship_changes.is_empty() => {
                return Err(HawDBError::Storage(
                    "checkpoint search projection relationship changes are missing their start epoch"
                        .to_string(),
                ));
            }
            None => {}
        }
        if !self.capture_relationship_search_changes {
            // Keep disabled stores free of retained entries and start_epoch so
            // subsequent checkpoints stay byte-identical to v1.
            self.search_projection_relationship_changes = Default::default();
            self.search_projection_relationship_change_log_retained_bytes = 0;
            self.search_projection_relationship_change_log_start_epoch = 0;
        } else if loaded_search_projection_relationship_change_log_start_epoch.is_none()
            && self.commit_epoch > 0
        {
            // Reopening a v1 checkpoint with relationship capture enabled must
            // fence off pre-checkpoint uncaptured commits before WAL replay.
            self.search_projection_relationship_change_log_start_epoch = self.commit_epoch;
        }
        if canonical_records && !self.relational_only_recovery {
            let reader = self
                .durable
                .as_ref()
                .and_then(|durable| durable.canonical_segments.clone())
                .ok_or_else(|| {
                    HawDBError::Storage(
                        "checkpoint delegates records to missing canonical segments".to_string(),
                    )
                })?;
            let materialize = match config.residency_mode {
                StorageResidencyMode::Materialized => true,
                StorageResidencyMode::OutOfCore => false,
                StorageResidencyMode::Auto => {
                    reader.manifest().artifact_len <= config.auto_materialize_checkpoint_bytes
                }
            };
            if materialize {
                self.basic_statistics = BasicStatisticsState::default();
                reader
                    .scan_nodes(|node| {
                        self.apply_create_node_with_labels(
                            catalog,
                            node.id,
                            node.labels,
                            node.properties,
                        );
                        Ok(())
                    })
                    .map_err(HawDBError::from_storage_error)?;
                reader
                    .scan_relationships(|relationship| {
                        self.apply_create_relationship(
                            relationship.id,
                            relationship.source,
                            relationship.target,
                            relationship.rel_type,
                            relationship.properties,
                        );
                        Ok(())
                    })
                    .map_err(HawDBError::from_storage_error)?;
            } else {
                self.basic_statistics.node_count = reader.manifest().node_count;
                self.basic_statistics.relationship_count = reader.manifest().relationship_count;
                self.canonical_base = Some(reader);
                self.canonical_adjacency = self
                    .durable
                    .as_ref()
                    .and_then(|durable| durable.canonical_adjacency.clone());
                self.persistent_property_projection = self
                    .durable
                    .as_ref()
                    .and_then(|durable| durable.persistent_property_projection.clone());
                self.canonical_base_out_of_core = true;
            }
        }
        if let Some(durable) = &mut self.durable {
            durable.checkpoint_graph_catalog = Some(catalog.clone());
            durable.relational_checkpoint_encoded_len =
                relational_checkpoint.map(|metadata| metadata.encoded_len);
            durable.relational_checkpoint_encoded_checksum =
                relational_checkpoint.map(|metadata| metadata.encoded_checksum);
            durable.relational_checkpoint_encoded_sha256 =
                relational_checkpoint.map(|metadata| metadata.encoded_sha256);
        }
        Ok(())
    }

    pub(super) fn replay_wal(
        &mut self,
        catalog: &mut Catalog,
        config: WalReplayConfig,
    ) -> Result<StorageRecoveryReport> {
        let Some(durable) = &self.durable else {
            return Ok(StorageRecoveryReport::default());
        };
        let mut source = RelationalRecoverySourceBuilder::new(
            durable.wal_generation,
            durable.wal_replay_start_lsn,
        );
        let report = self.replay_wal_interval(catalog, config, &mut source)?;
        self.finish_wal_recovery(source, report.replayed_wal_entries)?;
        Ok(report)
    }

    pub(super) fn finish_wal_recovery(
        &mut self,
        source: RelationalRecoverySourceBuilder,
        replayed_entries: usize,
    ) -> Result<()> {
        if let Some(durable) = &mut self.durable
            && self.commit_epoch > durable.checkpoint_commit_epoch
        {
            durable
                .wal_uncheckpointed_since
                .get_or_insert_with(std::time::Instant::now);
        }
        let identity = if replayed_entries == 0 {
            None
        } else {
            Some(
                source
                    .finish()
                    .map_err(|reason| HawDBError::Storage(reason.to_string()))?,
            )
        };
        self.finish_relational_row_page_recovery(identity);
        self.finish_relational_index_recovery(identity);
        Ok(())
    }

    pub(super) fn finish_private_wal_recovery(
        &mut self,
        source: &RelationalRecoverySourceBuilder,
        replayed_entries: usize,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<[Option<crate::relational::PreparedRelationalRecoverySelector>; 2]> {
        let identity = if replayed_entries == 0 {
            None
        } else {
            Some(
                source
                    .prefix_identity()
                    .map_err(|reason| HawDBError::Storage(reason.to_string()))?,
            )
        };
        let row = self.finish_private_relational_row_page_recovery(identity, work)?;
        let index = self.finish_private_relational_index_recovery(identity, work)?;
        Ok([row, index])
    }

    // A branch's validated WAL closure may span physical generations. Keep
    // recovery builders alive until the complete contiguous suffix is applied.
    pub(super) fn replay_wal_interval(
        &mut self,
        catalog: &mut Catalog,
        config: WalReplayConfig,
        relational_recovery_source: &mut RelationalRecoverySourceBuilder,
    ) -> Result<StorageRecoveryReport> {
        self.replay_wal_interval_with_file(catalog, config, relational_recovery_source, &mut None)
    }

    /// The recovery result of the header-only WAL anchor that a branch mount
    /// writes for its manifest generation, without reading or writing it: a
    /// read-only admission leaves the disposable runtime unmounted (#2029).
    pub(super) fn replay_virtual_empty_wal_anchor(
        &mut self,
        config: WalReplayConfig,
    ) -> Result<StorageRecoveryReport> {
        let commit_epoch = self.commit_epoch;
        let durable = self.durable.as_mut().ok_or_else(|| {
            HawDBError::Storage("branch admission requires durable storage".to_string())
        })?;
        if !durable.read_only {
            return Err(HawDBError::StorageIntegrity(
                "a virtual WAL anchor requires a read-only branch admission".into(),
            ));
        }
        let checkpoint_present = fs::try_exists(&durable.checkpoint_path)?;
        let wal_replay_start_lsn = durable.wal_replay_start_lsn;
        durable.next_lsn = wal_replay_start_lsn;
        durable.wal_commit_epoch = commit_epoch;
        Ok(StorageRecoveryReport {
            open_timings: Default::default(),
            durable: true,
            recovery_mode: config.recovery_mode,
            max_wal_replay_entries: config.max_entries,
            max_wal_replay_bytes: config.max_bytes,
            max_wal_record_bytes: config.max_record_bytes,
            checkpoint_epoch: checkpoint_present.then_some(durable.checkpoint_epoch),
            checkpoint_commit_epoch: checkpoint_present.then_some(durable.checkpoint_commit_epoch),
            wal_present: true,
            wal_generation: Some(durable.wal_generation),
            wal_replay_start_lsn: Some(wal_replay_start_lsn),
            next_lsn_after_replay: Some(wal_replay_start_lsn),
            replayed_wal_entries: 0,
            replayed_wal_bytes: 0,
            torn_tail_ignored: false,
            torn_tail_repaired: false,
            discarded_wal_tail_bytes: 0,
            torn_tail_reason: None,
            wal_repair: None,
            recovered_commit_epoch: commit_epoch,
        })
    }

    pub(super) fn replay_wal_interval_with_file(
        &mut self,
        catalog: &mut Catalog,
        config: WalReplayConfig,
        relational_recovery_source: &mut RelationalRecoverySourceBuilder,
        captured_file: &mut Option<fs::File>,
    ) -> Result<StorageRecoveryReport> {
        let captured = captured_file.is_some();
        let Some(durable) = &self.durable else {
            return Ok(StorageRecoveryReport::default());
        };
        let wal_path = durable.wal_path.clone();
        let checkpoint_epoch = durable.checkpoint_epoch;
        let checkpoint_commit_epoch = durable.checkpoint_commit_epoch;
        let wal_replay_start_lsn = durable.wal_replay_start_lsn;
        let wal_generation = durable.wal_generation;
        let read_only = durable.read_only;
        let mut tail_repair = durable.wal_tail_repair.clone();
        let mut torn_tail_reason = tail_repair
            .as_ref()
            .map(|_| "resumed interrupted repair of an incomplete final WAL record".to_string());
        let checkpoint_present = fs::try_exists(&durable.checkpoint_path)?;
        let mut replayed_entries = 0_usize;
        let mut replayed_bytes = 0u64;
        let wal_present = captured || wal_path.exists();
        if !wal_present {
            if checkpoint_epoch > 0 {
                return Err(HawDBError::Storage(format!(
                    "manifest WAL generation {wal_generation} is missing"
                )));
            }
            return Ok(StorageRecoveryReport {
                open_timings: Default::default(),
                durable: true,
                recovery_mode: config.recovery_mode,
                max_wal_replay_entries: config.max_entries,
                max_wal_replay_bytes: config.max_bytes,
                max_wal_record_bytes: config.max_record_bytes,
                checkpoint_epoch: checkpoint_present.then_some(checkpoint_epoch),
                checkpoint_commit_epoch: checkpoint_present.then_some(checkpoint_commit_epoch),
                wal_present,
                wal_generation: Some(wal_generation),
                wal_replay_start_lsn: Some(wal_replay_start_lsn),
                next_lsn_after_replay: Some(wal_replay_start_lsn),
                replayed_wal_entries: replayed_entries,
                replayed_wal_bytes: replayed_bytes,
                torn_tail_ignored: false,
                torn_tail_repaired: false,
                discarded_wal_tail_bytes: 0,
                torn_tail_reason: None,
                wal_repair: None,
                recovered_commit_epoch: self.commit_epoch,
            });
        }
        let wal_len = match captured_file.as_ref() {
            Some(file) => file.metadata()?.len(),
            None => fs::metadata(&wal_path)?.len(),
        };
        if config.max_bytes.is_some_and(|limit| wal_len > limit) {
            return Err(HawDBError::Storage(format!(
                "WAL replay byte limit exceeded: max_wal_replay_bytes={}",
                config.max_bytes.unwrap_or_default()
            )));
        }
        let opened = match captured_file.take() {
            Some(file) => WalRecordCursor::from_file(file, config.max_record_bytes)?,
            None => WalRecordCursor::open(&wal_path, config.max_record_bytes)?,
        };
        let cursor = match opened {
            WalOpenOutcome::Cursor(cursor) => *cursor,
            WalOpenOutcome::MissingHeader => {
                return Err(HawDBError::Storage(format!(
                    "WAL generation {wal_generation} is missing its header"
                )));
            }
            WalOpenOutcome::HeaderTorn { reason } => {
                return Err(HawDBError::Storage(reason));
            }
            WalOpenOutcome::HeaderCorrupt { reason } => {
                return reject_wal_source_corruption(
                    captured,
                    &wal_path,
                    wal_generation,
                    read_only,
                    config.max_quarantine_bytes,
                    0,
                    reason,
                );
            }
        };
        if cursor.generation() != wal_generation || cursor.start_lsn() != wal_replay_start_lsn {
            return Err(HawDBError::Storage(format!(
                "WAL header generation/start ({}, {}) does not match manifest ({wal_generation}, {wal_replay_start_lsn})",
                cursor.generation(),
                cursor.start_lsn()
            )));
        }
        let fence = super::wal_fence::WalRecoveryFence::load(
            &wal_path,
            wal_generation,
            wal_replay_start_lsn,
        )?;
        let mut valid_end = super::WAL_BINARY_FILE_HEADER_BYTES as u64;
        let mut cursor = Some(cursor);
        let mut expected_lsn = wal_replay_start_lsn;
        loop {
            let event = cursor.as_mut().expect("active WAL cursor").next()?;
            let event = match event {
                WalCursorEvent::Entry {
                    ref entry,
                    start_offset,
                    ..
                } if entry.lsn != expected_lsn => WalCursorEvent::Corrupt {
                    offset: start_offset,
                    reason: format!(
                        "WAL LSN sequence mismatch: expected {expected_lsn}, got {}",
                        entry.lsn
                    ),
                },
                event => event,
            };
            let event = match event {
                WalCursorEvent::Corrupt { reason, .. }
                    if config.recovery_mode == RecoveryMode::AutoRepairTornTail
                        && !read_only
                        && fence.is_some_and(|fence| {
                            fence.validate_retained(valid_end, expected_lsn).is_ok()
                        }) =>
                {
                    WalCursorEvent::TornTail {
                        valid_prefix_len: valid_end,
                        reason,
                    }
                }
                event => event,
            };
            let (entry, record_start, record_encoded_len, payload_len, payload_sha256) = match event
            {
                WalCursorEvent::Eof => break,
                WalCursorEvent::TornTail { reason, .. }
                    if config.recovery_mode == RecoveryMode::AutoRepairTornTail && !read_only =>
                {
                    let owned = cursor.take().expect("active WAL cursor");
                    if captured {
                        owned.require_native_path(&wal_path)?;
                        // Native captured child opens share reads/writes/delete;
                        // retain custody through the guarded legacy repair.
                        *captured_file = Some(owned.into_file());
                    } else {
                        drop(owned);
                    }
                    let durable = self.durable.as_mut().expect("durable WAL replay");
                    let repair_directory = durable.wal_path.parent().ok_or_else(|| {
                        HawDBError::StorageIntegrity("WAL repair has no parent directory".into())
                    })?;
                    let repair =
                        super::doctor::automatic_wal_tail_repair_locked(repair_directory, config)?;
                    durable.set_synced_wal_bytes(repair.retained_wal_len);
                    durable.wal_tail_repair = Some(repair.clone());
                    tail_repair = Some(repair);
                    torn_tail_reason = Some(reason);
                    break;
                }
                WalCursorEvent::TornTail { reason, .. } => {
                    return Err(HawDBError::Storage(format!(
                        "strict WAL recovery rejected torn tail: {reason}; use DatabaseDoctor to inspect and explicitly repair the incomplete final record"
                    )));
                }
                WalCursorEvent::Corrupt { offset, reason } => {
                    return reject_wal_source_corruption(
                        captured,
                        &wal_path,
                        wal_generation,
                        read_only,
                        config.max_quarantine_bytes,
                        offset,
                        reason,
                    );
                }
                WalCursorEvent::Entry {
                    entry,
                    start_offset,
                    encoded_len,
                    payload_len,
                    payload_sha256,
                } => (
                    entry,
                    start_offset,
                    encoded_len,
                    payload_len,
                    payload_sha256,
                ),
            };
            valid_end = record_start + record_encoded_len;
            if let Some(max_entries) = config.max_entries
                && replayed_entries >= max_entries
            {
                return Err(HawDBError::Storage(format!(
                    "WAL replay entry limit exceeded: max_wal_replay_entries={max_entries}"
                )));
            }
            if let WalOp::Batch(ops) = &entry.op
                && config
                    .max_batch_operations
                    .is_some_and(|limit| ops.len() > limit)
            {
                return Err(HawDBError::Storage(format!(
                    "WAL batch operation limit exceeded: max_wal_batch_operations={}",
                    config.max_batch_operations.unwrap_or_default()
                )));
            }
            replayed_entries += 1;
            replayed_bytes = replayed_bytes.saturating_add(record_encoded_len);
            relational_recovery_source
                .record(entry.lsn, payload_len, payload_sha256)
                .map_err(|reason| HawDBError::Storage(reason.to_string()))?;
            expected_lsn = expected_lsn
                .checked_add(1)
                .ok_or_else(|| HawDBError::Storage("WAL LSN overflow during replay".to_string()))?;
            self.apply_replayed_wal_transaction(catalog, entry.op)?;
        }
        if captured && captured_file.is_none() {
            *captured_file = cursor.map(WalRecordCursor::into_file);
        }
        if let Some(fence) = fence {
            fence.validate_retained(
                tail_repair
                    .as_ref()
                    .map_or(wal_len, |repair| repair.retained_wal_len),
                expected_lsn,
            )?;
        }
        if let Some(durable) = &mut self.durable {
            durable.next_lsn = expected_lsn;
            durable.wal_commit_epoch = self.commit_epoch;
        }
        Ok(StorageRecoveryReport {
            open_timings: Default::default(),
            durable: true,
            recovery_mode: config.recovery_mode,
            max_wal_replay_entries: config.max_entries,
            max_wal_replay_bytes: config.max_bytes,
            max_wal_record_bytes: config.max_record_bytes,
            checkpoint_epoch: checkpoint_present.then_some(checkpoint_epoch),
            checkpoint_commit_epoch: checkpoint_present.then_some(checkpoint_commit_epoch),
            wal_present,
            wal_generation: Some(wal_generation),
            wal_replay_start_lsn: Some(wal_replay_start_lsn),
            next_lsn_after_replay: Some(expected_lsn),
            replayed_wal_entries: replayed_entries,
            replayed_wal_bytes: replayed_bytes,
            torn_tail_ignored: false,
            torn_tail_repaired: tail_repair.is_some(),
            discarded_wal_tail_bytes: tail_repair
                .as_ref()
                .map_or(0, |repair| repair.discarded_wal_tail_bytes),
            torn_tail_reason,
            wal_repair: tail_repair,
            recovered_commit_epoch: self.commit_epoch,
        })
    }

    /// Releases the runtime-governor charge of the values a checkpoint
    /// candidate decoded while catching up (#2124), keeping the values.
    ///
    /// Accounting model: the governor admits the working memory of running
    /// tasks. A candidate's decoded catch-up tail is such working memory while
    /// the candidate is private: it duplicates records the serving store
    /// still holds. Once this store serves those records they are ordinary
    /// resident out-of-core delta, which `max_out_of_core_delta_bytes`
    /// bounds exactly like foreground-written delta, so their governor charge
    /// is released here, in the same step that makes this store serve them.
    /// Without this the charge outlived the data (a later checkpoint folds the
    /// delta into the canonical base) and, inherited by every snapshot and
    /// candidate, starved the checkpoint that would drain it. Snapshots and
    /// retired stores sharing these allocations keep the values, not the
    /// charge. The catch-up's leases are recorded by its work context
    /// ([`crate::background::CheckpointServedCharges`]), so the decoded
    /// values, copied rows and page growth are all released. Returns the
    /// logical bytes released.
    #[doc(hidden)]
    pub fn release_decoded_checkpoint_charges(&mut self) -> u64 {
        let recorded = self
            .checkpoint_served_charges
            .take()
            .map_or(0, |charges| charges.release());
        // Decoded value inventories replayed without a recorded context.
        recorded.saturating_add(self.checkpoint_allocations.release_charges())
    }

    /// The same transaction/epoch boundary is used by ordinary recovery and
    /// private checkpoint candidates. This never appends another WAL record.
    pub(crate) fn retain_decoded_checkpoint_memory(
        &mut self,
        incoming: &mut crate::background::CheckpointAllocationOwner,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<()> {
        self.checkpoint_allocations
            .append_retained(incoming, work)
            .map_err(HawDBError::from_storage_error)
    }

    pub(crate) fn apply_replayed_wal_transaction(
        &mut self,
        catalog: &mut Catalog,
        operation: WalOp,
    ) -> Result<()> {
        self.apply_replayed_wal_transaction_with_work_context(catalog, operation, None, None, None)
    }

    #[cfg(test)]
    pub(crate) fn apply_replayed_checkpoint_wal_transaction(
        &mut self,
        catalog: &mut Catalog,
        operation: WalOp,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<()> {
        self.apply_replayed_checkpoint_wal_transaction_with_boundary(
            catalog, operation, work, &mut false, None,
        )
    }

    pub(crate) fn apply_replayed_checkpoint_wal_transaction_with_boundary(
        &mut self,
        catalog: &mut Catalog,
        operation: WalOp,
        work: &crate::background::CheckpointWorkContext,
        mutation_started: &mut bool,
        replay_memory: Option<&mut crate::background::CheckpointAllocationOwner>,
    ) -> Result<()> {
        self.apply_replayed_wal_transaction_with_work_context(
            catalog,
            operation,
            Some(work),
            Some(mutation_started),
            replay_memory,
        )
    }

    fn apply_replayed_wal_transaction_with_work_context(
        &mut self,
        catalog: &mut Catalog,
        operation: WalOp,
        work: Option<&crate::background::CheckpointWorkContext>,
        mutation_started: Option<&mut bool>,
        replay_memory: Option<&mut crate::background::CheckpointAllocationOwner>,
    ) -> Result<()> {
        let operations = match &operation {
            WalOp::Batch(operations) => operations.as_slice(),
            operation => std::slice::from_ref(operation),
        };
        let changes_graph = operation.changes_graph();
        let changes_graph_data = operation.changes_graph_data();
        let changes_property_projection = operation.changes_property_projection();
        let changes_adjacency = operation.changes_adjacency();
        if let Some(work) = work {
            work.checkpoint().map_err(HawDBError::from_storage_error)?;
        }
        if let Some(work) = work {
            self.ensure_checkpoint_out_of_core_delta_replay_admission(operations, work)?;
        } else if !self.relational_only_recovery {
            self.ensure_out_of_core_delta_replay_admission(operations)?;
        }
        if let Some(work) = work {
            work.checkpoint().map_err(HawDBError::from_storage_error)?;
        }
        let epoch = self.commit_epoch.checked_add(1).ok_or_else(|| {
            HawDBError::StorageIntegrity("commit epoch overflow during WAL replay".into())
        })?;
        let allocations = work.map(|work| crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        });
        let mut relational_records = if let Some(allocations) = &allocations {
            self.prepare_replayed_relational_records(operations, epoch, allocations)?
        } else {
            Vec::new()
        };
        let relational_changes = if let Some(work) = work {
            Self::relational_changes_from_prepared_records(
                operations,
                &mut relational_records,
                work,
            )?
        } else if self.relational_only_recovery {
            None
        } else {
            self.relational_primary_key_changes_from_wal_ops(operations)?
        };
        if let Some(work) = work {
            work.checkpoint().map_err(HawDBError::from_storage_error)?;
        }
        if let Some(work) = work {
            self.prepare_replayed_checkpoint_record_copies(operations, work)?;
        }
        match (replay_memory, allocations.as_ref()) {
            (Some(memory), Some(allocations)) => {
                memory
                    .append_retained(&mut allocations.memory.borrow_mut(), allocations)
                    .map_err(HawDBError::from_storage_error)?;
                self.retain_decoded_checkpoint_memory(memory, allocations)?;
            }
            (None, Some(allocations)) => self.retain_decoded_checkpoint_memory(
                &mut allocations.memory.borrow_mut(),
                allocations,
            )?,
            (None, None) => {}
            (Some(_), None) => unreachable!("decoded checkpoint memory requires a work context"),
        }
        // Earlier admission and preflight leave schema/data intact. Projection
        // bookkeeping below is the first mutation, before the batch's data or
        // catalog writes; any subsequent error makes this private runtime
        // unsafe to reuse, even if its commit epoch has not advanced.
        if let Some(mutation_started) = mutation_started {
            *mutation_started = true;
        }
        if let Some(work) = work {
            self.record_checkpoint_search_projection_changes_for_ops(
                catalog,
                epoch,
                operations,
                relational_changes,
                work,
            )?;
            let mut relational_records = relational_records.into_iter();
            self.apply_replayed_checkpoint_operations(
                catalog,
                operation,
                work,
                &mut relational_records,
            )?;
            if relational_records.next().is_some() {
                return Err(HawDBError::StorageIntegrity(
                    "unused prepared relational WAL record".into(),
                ));
            }
            work.checkpoint().map_err(HawDBError::from_storage_error)?;
        } else if self.relational_only_recovery {
            self.apply_non_graph_wal_op(catalog, operation)?;
        } else {
            self.record_search_projection_changes_for_ops(
                catalog,
                epoch,
                operations,
                relational_changes,
            )?;
            match operation {
                WalOp::Batch(operations) => {
                    for operation in operations {
                        self.apply_wal_op(catalog, operation)?;
                    }
                }
                operation => self.apply_wal_op(catalog, operation)?,
            }
        }
        self.commit_epoch = epoch;
        if changes_graph {
            self.graph_change_commit_epoch = epoch;
        }
        if changes_graph_data {
            self.graph_data_change_commit_epoch = epoch;
        }
        if changes_property_projection {
            self.property_projection_change_commit_epoch = epoch;
        }
        if changes_adjacency {
            self.adjacency_change_commit_epoch = epoch;
        }
        self.advance_relational_row_recovery_epoch(epoch);
        Ok(())
    }

    fn apply_non_graph_wal_op(&mut self, catalog: &mut Catalog, op: WalOp) -> Result<()> {
        match op {
            WalOp::Batch(operations) => {
                for operation in operations {
                    self.apply_non_graph_wal_op(catalog, operation)?;
                }
                Ok(())
            }
            operation if operation.changes_graph() => Ok(()),
            operation => self.apply_wal_op(catalog, operation),
        }
    }

    fn prepare_replayed_checkpoint_record_copies(
        &mut self,
        operations: &[WalOp],
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<()> {
        fn count_insertions(
            operations: &[WalOp],
            work: &crate::background::CheckpointWorkContext,
            count: &mut (usize, usize),
        ) -> Result<()> {
            for operation in operations {
                let unit = work.start_unit().map_err(HawDBError::from_storage_error)?;
                match operation {
                    WalOp::Batch(operations) => {
                        unit.finish();
                        count_insertions(operations, work, count)?;
                        continue;
                    }
                    WalOp::CreateNode { .. } => count.0 += 1,
                    WalOp::CreateRelationship { .. } => count.1 += 1,
                    _ => {}
                }
                unit.finish();
            }
            Ok(())
        }
        let mut insertions = (0, 0);
        count_insertions(operations, work, &mut insertions)?;
        self.prepare_replayed_checkpoint_record_copies_inner(operations, insertions, work)
    }

    fn prepare_replayed_checkpoint_record_copies_inner(
        &mut self,
        operations: &[WalOp],
        insertions: (usize, usize),
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<()> {
        for operation in operations {
            work.checkpoint().map_err(HawDBError::from_storage_error)?;
            match operation {
                WalOp::Batch(operations) => {
                    self.prepare_replayed_checkpoint_record_copies_inner(
                        operations, insertions, work,
                    )?;
                }
                WalOp::CreateNode { id, .. } => {
                    let result = if insertions.0 > 1 {
                        self.nodes
                            .prepare_checkpoint_insertions_for_key(id, insertions.0, work)
                    } else {
                        self.nodes
                            .prepare_checkpoint_insertions_for_key(id, 1, work)
                    };
                    result.map_err(HawDBError::from_storage_error)?;
                }
                WalOp::CreateRelationship { id, .. } => {
                    let result = if insertions.1 > 1 {
                        self.relationships.prepare_checkpoint_insertions_for_key(
                            id,
                            insertions.1,
                            work,
                        )
                    } else {
                        self.relationships
                            .prepare_checkpoint_insertions_for_key(id, 1, work)
                    };
                    result.map_err(HawDBError::from_storage_error)?;
                }
                WalOp::SetNodeProperty { id, .. } | WalOp::DeleteNode { id } => self
                    .nodes
                    .prepare_checkpoint_copy_for_key(id, work)
                    .map_err(HawDBError::from_storage_error)?,
                WalOp::SetRelationshipProperty { id, .. } | WalOp::DeleteRelationship { id } => {
                    self.relationships
                        .prepare_checkpoint_copy_for_key(id, work)
                        .map_err(HawDBError::from_storage_error)?
                }
                _ => {}
            }
        }
        work.checkpoint().map_err(HawDBError::from_storage_error)
    }

    fn relational_changes_from_prepared_records(
        operations: &[WalOp],
        records: &mut [crate::relational::RelationalWalBatch],
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Option<crate::relational::RelationalPrimaryKeyChangeCapture>> {
        use crate::relational::{
            RelationalPrimaryKeyChangeCapture as Capture,
            RelationalPrimaryKeyChangeRebuildReason as Reason,
        };
        fn snapshot_count(
            operations: &[WalOp],
            work: &crate::background::CheckpointWorkContext,
        ) -> Result<usize> {
            let mut count = 0usize;
            for operation in operations {
                let unit = work.start_unit().map_err(HawDBError::from_storage_error)?;
                unit.finish();
                let incoming = match operation {
                    WalOp::Batch(operations) => snapshot_count(operations, work)?,
                    WalOp::RelationalSnapshot { .. } => 1,
                    _ => 0,
                };
                count = count.checked_add(incoming).ok_or_else(|| {
                    HawDBError::StorageIntegrity("relational snapshot count overflow".into())
                })?;
            }
            Ok(count)
        }
        let snapshots = snapshot_count(operations, work)?;
        if records.len().saturating_add(snapshots) > 1 {
            return Ok(Some(Capture::RequiresRebuild {
                reason: Reason::MultipleRelationalTransactions,
            }));
        }
        if snapshots != 0 {
            return Ok(Some(Capture::RequiresRebuild {
                reason: Reason::SnapshotReplacement,
            }));
        }
        Ok(records.first_mut().map(|record| {
            record
                .primary_key_changes
                .take()
                .unwrap_or(Capture::RequiresRebuild {
                    reason: Reason::MissingWalCapture,
                })
        }))
    }

    fn prepare_replayed_relational_records(
        &self,
        operations: &[WalOp],
        epoch: u64,
        allocations: &crate::background::CheckpointDecodeContext,
    ) -> Result<Vec<crate::relational::RelationalWalBatch>> {
        fn count(
            operations: &[WalOp],
            work: &crate::background::CheckpointWorkContext,
        ) -> Result<usize> {
            let mut total = 0usize;
            for operation in operations {
                let unit = work.start_unit().map_err(HawDBError::from_storage_error)?;
                unit.finish();
                let incoming = match operation {
                    WalOp::Batch(operations) => count(operations, work)?,
                    WalOp::Relational { .. } => 1,
                    _ => 0,
                };
                total = total.checked_add(incoming).ok_or_else(|| {
                    HawDBError::StorageIntegrity("relational WAL record count overflow".into())
                })?;
            }
            Ok(total)
        }
        fn decode(
            operations: &[WalOp],
            epoch: u64,
            allocations: &crate::background::CheckpointDecodeContext,
            output: &mut Vec<crate::relational::RelationalWalBatch>,
        ) -> Result<()> {
            for operation in operations {
                allocations
                    .checkpoint()
                    .map_err(HawDBError::from_storage_error)?;
                match operation {
                    WalOp::Batch(operations) => decode(operations, epoch, allocations, output)?,
                    WalOp::Relational { record } => {
                        let batch = crate::relational::decode_relational_wal_batch_owned(
                            record,
                            RelationalDecodeLimits::wal(),
                            allocations,
                        )
                        .map_err(crate::relational::RelationalError::into_wal_recovery_error)?;
                        if batch.epoch != epoch {
                            return Err(HawDBError::StorageIntegrity(format!(
                                "relational WAL epoch mismatch: expected {epoch}, got {}",
                                batch.epoch
                            )));
                        }
                        output.push(batch);
                    }
                    _ => {}
                }
            }
            Ok(())
        }
        let count = count(operations, allocations)?;
        allocations
            .checkpoint()
            .map_err(HawDBError::from_storage_error)?;
        if count == 0 {
            return Ok(Vec::new());
        }
        let mut records = allocations.vector_capacity(count)?;
        decode(operations, epoch, allocations, &mut records)?;
        Ok(records)
    }

    fn apply_replayed_checkpoint_operations(
        &mut self,
        catalog: &mut Catalog,
        operation: WalOp,
        work: &crate::background::CheckpointWorkContext,
        relational_records: &mut std::vec::IntoIter<crate::relational::RelationalWalBatch>,
    ) -> Result<()> {
        match operation {
            WalOp::Batch(operations) => {
                for operation in operations {
                    self.apply_replayed_checkpoint_operations(
                        catalog,
                        operation,
                        work,
                        relational_records,
                    )?;
                }
                Ok(())
            }
            WalOp::Relational { .. } => {
                let batch = relational_records.next().ok_or_else(|| {
                    HawDBError::StorageIntegrity("missing prepared relational WAL record".into())
                })?;
                self.apply_recovered_relational_batch(batch, Some(work))
            }
            operation @ WalOp::ProjectGraph { .. } => {
                self.apply_wal_op_with_work_context(catalog, operation, Some(work))
            }
            operation => {
                let unit = work.start_unit().map_err(HawDBError::from_storage_error)?;
                self.apply_wal_op(catalog, operation)?;
                unit.finish();
                Ok(())
            }
        }
    }
}

// A captured source's original WAL remains the evidence. Do not copy whatever
// a saved pathname names into quarantine after reading a different held file.
fn reject_wal_source_corruption<T>(
    captured: bool,
    path: &Path,
    generation: u64,
    read_only: bool,
    max_quarantine_bytes: u64,
    record_start: u64,
    reason: impl std::fmt::Display,
) -> Result<T> {
    if captured {
        Err(HawDBError::Storage(format!(
            "WAL corruption at byte offset {record_start}: {reason}"
        )))
    } else {
        reject_corrupt_wal_record(
            path,
            generation,
            read_only,
            max_quarantine_bytes,
            record_start,
            reason,
        )
    }
}

#[cfg(test)]
mod batch_id_tracker_tests {
    use super::*;

    fn id_of(row: &u64) -> u64 {
        *row
    }

    #[test]
    fn batch_id_tracker_handles_monotonic_adjacent_and_out_of_order_duplicates() {
        // 1. Strictly ascending, no duplicates (stays Monotonic).
        let asc = [1u64, 3, 7, 10];
        let mut tracker = BatchIdTracker::new();
        for (idx, &id) in asc.iter().enumerate() {
            assert!(tracker.insert_with_backfill(id, &asc[..idx], id_of));
        }
        assert!(matches!(tracker, BatchIdTracker::Monotonic { .. }));
        for &id in &asc {
            assert!(tracker.contains(id, &asc, id_of));
        }
        for missing in [0u64, 2, 5, 11] {
            assert!(!tracker.contains(missing, &asc, id_of));
        }

        // 2. Ascending with adjacent duplicate (stays Monotonic, catches duplicate).
        let adj_dup = [1u64, 3, 3, 7];
        let mut tracker = BatchIdTracker::new();
        assert!(tracker.insert_with_backfill(adj_dup[0], &adj_dup[..0], id_of));
        assert!(tracker.insert_with_backfill(adj_dup[1], &adj_dup[..1], id_of));
        assert!(!tracker.insert_with_backfill(adj_dup[2], &adj_dup[..2], id_of));
        assert!(matches!(tracker, BatchIdTracker::Monotonic { .. }));

        // 3. Out-of-order duplicate against an earlier item (backfills before checking).
        for ooo_dup in [[10u64, 20, 30, 10], [10u64, 20, 30, 20]] {
            let mut tracker = BatchIdTracker::new();
            assert!(tracker.insert_with_backfill(ooo_dup[0], &ooo_dup[..0], id_of));
            assert!(tracker.insert_with_backfill(ooo_dup[1], &ooo_dup[..1], id_of));
            assert!(tracker.insert_with_backfill(ooo_dup[2], &ooo_dup[..2], id_of));
            assert!(!tracker.insert_with_backfill(ooo_dup[3], &ooo_dup[..3], id_of));
            assert!(matches!(tracker, BatchIdTracker::Set(_)));
        }

        // 4. Out-of-order without duplicates (falls back to Set and catches later dup).
        let ooo_ok = [10u64, 20, 5, 15, 25];
        let mut tracker = BatchIdTracker::new();
        for (idx, &id) in ooo_ok.iter().enumerate() {
            assert!(tracker.insert_with_backfill(id, &ooo_ok[..idx], id_of));
        }
        assert!(matches!(tracker, BatchIdTracker::Set(_)));
        for &id in &ooo_ok {
            assert!(tracker.contains(id, &ooo_ok, id_of));
        }
        assert!(!tracker.contains(99, &ooo_ok, id_of));
        assert!(!tracker.insert_with_backfill(5, &ooo_ok, id_of));
        assert!(!tracker.insert_with_backfill(20, &ooo_ok, id_of));
    }

    #[test]
    fn import_graph_rows_rejects_adjacent_and_out_of_order_duplicates_and_accepts_ooo_unique() {
        let dir =
            std::env::temp_dir().join(format!("hawdb-import-monotonic-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&dir, &mut catalog).unwrap();

        let node = |id: u64| (NodeId(id), "Person".to_string(), BTreeMap::new());
        let rel = |id: u64, src: u64, dst: u64| {
            (
                RelId(id),
                NodeId(src),
                NodeId(dst),
                "KNOWS".to_string(),
                BTreeMap::new(),
            )
        };

        // Adjacent duplicate node rejected without mutating store.
        let err = store
            .import_graph_rows_batch(&mut catalog, vec![node(1), node(2), node(2)], vec![])
            .unwrap_err()
            .to_string();
        assert!(err.contains("duplicate node id 2"), "{err}");

        // Out-of-order earlier duplicate node rejected.
        let err = store
            .import_graph_rows_batch(&mut catalog, vec![node(1), node(5), node(1)], vec![])
            .unwrap_err()
            .to_string();
        assert!(err.contains("duplicate node id 1"), "{err}");

        // Out-of-order unique nodes + out-of-order unique rels succeed.
        store
            .import_graph_rows_batch(
                &mut catalog,
                vec![node(10), node(20), node(5)],
                vec![rel(100, 10, 5), rel(50, 20, 10)],
            )
            .unwrap();

        // Duplicate existing relationship rejected via lightweight relationship_exists.
        let err = store
            .import_graph_rows_batch(&mut catalog, vec![], vec![rel(50, 10, 20)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("duplicate relationship id 50"), "{err}");

        // Out-of-order duplicate relationship inside same batch rejected.
        let err = store
            .import_graph_rows_batch(
                &mut catalog,
                vec![],
                vec![rel(200, 10, 20), rel(201, 20, 10), rel(200, 5, 10)],
            )
            .unwrap_err()
            .to_string();
        assert!(err.contains("duplicate relationship id 200"), "{err}");

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn import_graph_rows_after_out_of_core_checkpoint_accepts_new_rel_and_rejects_duplicate() {
        let dir =
            std::env::temp_dir().join(format!("hawdb-import-monotonic-ooc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &dir,
            &mut catalog,
            DurabilityPolicy::SyncOnEveryWrite,
            WalReplayConfig {
                residency_mode: StorageResidencyMode::OutOfCore,
                ..Default::default()
            },
        )
        .unwrap();

        let node = |id: u64| (NodeId(id), "Person".to_string(), BTreeMap::new());
        let rel = |id: u64, src: u64, dst: u64| {
            (
                RelId(id),
                NodeId(src),
                NodeId(dst),
                "KNOWS".to_string(),
                BTreeMap::new(),
            )
        };
        store
            .import_graph_rows_batch(&mut catalog, vec![node(1), node(2)], vec![rel(10, 1, 2)])
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        assert!(store.canonical_base.is_some());

        // New relationship id absent from canonical_base must succeed (not false-positive duplicate).
        store
            .import_graph_rows_batch(&mut catalog, vec![], vec![rel(20, 1, 2)])
            .unwrap();

        // Relationship id already persisted in canonical_base must still fail as duplicate.
        let err = store
            .import_graph_rows_batch(&mut catalog, vec![], vec![rel(10, 1, 2)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("duplicate relationship id 10"), "{err}");

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
