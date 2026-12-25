// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Full baseline input and tracked reads share one immutable source epoch.
use super::projection_feed::with_projection_read;
use super::*;
use hawdb_storage::store::ProjectionFullSourceCursor;
pub use hawdb_storage::store::{ProjectionFullSourceItem, ProjectionFullSourceLimits};

/// Complete input domain of a deterministic projection definition. Bind this
/// scope and the mapper version to the stable Consumer identity. Tracked mapper
/// queries may add dependencies outside this enumeration domain.
#[derive(Debug, Clone, Default)]
pub enum ProjectionSourceScope {
    #[default]
    Database,
    Domains {
        node_labels: Vec<String>,
        relational_tables: Vec<String>,
    },
}

impl ProjectionSourceScope {
    pub(in crate::api) fn retained_bytes(&self) -> usize {
        match self {
            Self::Database => 0,
            Self::Domains {
                node_labels,
                relational_tables,
            } => node_labels.iter().chain(relational_tables).fold(
                node_labels
                    .capacity()
                    .saturating_add(relational_tables.capacity())
                    .saturating_mul(std::mem::size_of::<String>()),
                |bytes, name| bytes.saturating_add(name.capacity()),
            ),
        }
    }
}

/// Exhaustive graph candidates and canonical relational keys for baseline work.
/// Completion is input enumeration, not a verified baseline or stage receipt.
/// Owns source/history pins; source changes conservatively invalidate its reads.
#[derive(Debug)]
#[doc(hidden)]
pub struct PreparedProjectionFullSource {
    prepared: PreparedRead,
    cursor: ProjectionFullSourceCursor,
    failed: bool,
}
impl PreparedProjectionFeed {
    pub(super) fn into_full_source_with_relationships(
        self,
        total: ProjectionFeedLimits,
        source: ProjectionFullSourceLimits,
        task: hawdb_core::RuntimeTaskContext,
        scope: ProjectionSourceScope,
        relationship_types: &[String],
    ) -> std::result::Result<PreparedProjectionFullSource, ProjectionFeedError> {
        let mut prepared = self.into_completed_read()?;
        let rel_bytes = relationship_types.iter().fold(
            relationship_types
                .len()
                .saturating_mul(std::mem::size_of::<String>()),
            |bytes, name| bytes.saturating_add(name.len()),
        );
        let scope_bytes = scope.retained_bytes().saturating_add(rel_bytes);
        let cursor = match scope {
            ProjectionSourceScope::Database => {
                prepared
                    .dependencies
                    .graph
                    .record(VersionKey::Database)
                    .map_err(|e| {
                        ProjectionFeedError::Source(HawDBError::Execution(e.to_string()))
                    })?;
                prepared
                    .read
                    .store
                    .capture_full_projection_source(total, source, task)?
            }
            ProjectionSourceScope::Domains {
                mut node_labels,
                mut relational_tables,
            } => {
                if scope_bytes > source.metadata_bytes.get()
                    || relational_tables.len() > source.max_tables.get()
                {
                    return Err(ProjectionFeedError::BudgetExceeded(
                        ProjectionFeedResource::Bytes,
                    ));
                }
                node_labels.sort();
                node_labels.dedup();
                relational_tables.sort();
                relational_tables.dedup();
                let mut rel_names: Vec<String> = relationship_types.to_vec();
                rel_names.sort();
                rel_names.dedup();
                for key in
                    node_labels
                        .iter()
                        .map(|label| VersionKey::ReadNodeDomain(Some(label.clone())))
                        .chain(
                            relational_tables
                                .iter()
                                .cloned()
                                .map(VersionKey::ReadRelationalTableDomain),
                        )
                        .chain(rel_names.iter().map(|rel_type| {
                            VersionKey::ReadRelationshipDomain(Some(rel_type.clone()))
                        }))
                {
                    prepared.dependencies.graph.record(key).map_err(|e| {
                        ProjectionFeedError::Source(HawDBError::Execution(e.to_string()))
                    })?;
                }
                let labels = node_labels
                    .iter()
                    .filter_map(|name| prepared.read.catalog.label_id(name))
                    .collect();
                let rel_types = (!rel_names.is_empty()).then(|| {
                    rel_names
                        .iter()
                        .filter_map(|name| prepared.read.catalog.rel_type_id(name))
                        .collect()
                });
                prepared
                    .read
                    .store
                    .capture_projection_source_domains_with_relationships(
                        total,
                        source,
                        task,
                        Some(labels),
                        Some(relational_tables),
                        rel_types,
                    )?
            }
        };
        Ok(PreparedProjectionFullSource {
            prepared,
            cursor,
            failed: false,
        })
    }
}
impl Database {
    #[doc(hidden)]
    pub fn begin_prepared_full_projection_source(
        &self,
        reads: PreparedReadLimits,
        total: ProjectionFeedLimits,
        source: ProjectionFullSourceLimits,
        task: hawdb_core::RuntimeTaskContext,
    ) -> std::result::Result<PreparedProjectionFullSource, ProjectionFeedError> {
        task.checkpoint().map_err(|reason| {
            ProjectionFeedError::Source(HawDBError::RuntimeTaskStopped(reason))
        })?;
        let mut prepared = self
            .begin_prepared_read(reads)
            .map_err(ProjectionFeedError::Source)?;
        prepared
            .dependencies
            .graph
            .record(VersionKey::Database)
            .map_err(|e| ProjectionFeedError::Source(HawDBError::Execution(e.to_string())))?;
        prepared.read.task_context = Some(task.clone());
        let cursor = prepared
            .read
            .store
            .capture_full_projection_source(total, source, task)?;
        Ok(PreparedProjectionFullSource {
            prepared,
            cursor,
            failed: false,
        })
    }
}
impl PreparedProjectionFullSource {
    pub fn source_epoch(&self) -> u64 {
        self.cursor.source_epoch()
    }
    pub fn usage(&self) -> ProjectionFeedUsage {
        self.cursor.usage()
    }
    pub fn is_complete(&self) -> bool {
        !self.failed && self.cursor.is_complete()
    }

    /// A step admits actual candidate/key/metadata work and input bytes. Row-page
    /// reads have separate per-seek limits; logical step
    /// counters are not a physical-I/O, RSS or elapsed-time bound. The cursor's
    /// two bounded key slots may retain a measured key across an input-byte yield.
    pub fn visit_next(
        &mut self,
        step: ProjectionFeedLimits,
        mut visitor: impl FnMut(&ProjectionFeedRead<'_>, ProjectionFullSourceItem<'_>) -> Result<()>,
    ) -> std::result::Result<ProjectionFeedStep, ProjectionFeedError> {
        if self.failed {
            return Err(ProjectionFeedError::Failed);
        }
        self.failed = true;
        self.prepared
            .read
            .store
            .ensure_usable()
            .map_err(ProjectionFeedError::Source)?;
        let prepared = &mut self.prepared;
        let result = self.cursor.visit_next(step, |item| {
            with_projection_read(prepared, |context| visitor(context, item))
        });
        if result.is_ok() {
            self.failed = false;
        }
        result
    }

    /// No output coverage is minted: a mapper/stage must still be verified and
    /// bound to the complete baseline by the artifact-owning session protocol.
    pub fn finish(self) -> std::result::Result<PreparedReadDependencies, ProjectionFeedError> {
        if self.failed {
            return Err(ProjectionFeedError::Failed);
        }
        self.cursor.finish()?;
        self.prepared
            .read
            .store
            .ensure_usable()
            .map_err(ProjectionFeedError::Source)?;
        self.prepared.finish().map_err(ProjectionFeedError::Source)
    }
}
