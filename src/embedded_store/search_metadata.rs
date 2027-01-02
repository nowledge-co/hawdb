// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Explicit pre-open descriptor authority for manifest-only Search inspection.

use super::{EmbeddedStoreOpenOptions, HawDBError, Result};
use crate::{RuntimePermit, RuntimeRetainedMemory, RuntimeTaskContext, SearchGenerationAdmission};
use hawdb_storage::file_descriptors::ProjectFileDescriptors;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

pub use crate::search::{
    SearchMetadataInspection, SearchMetadataInspectionLimits, SearchMetadataInspectionReport,
};

/// A pre-open descriptor domain, not an opened Graph or Search projection.
///
/// Construction explicitly establishes or borrows Search's descriptor domain
/// using SDK open's containing-domain, standalone-default and namespace-anchor
/// policy. Inspection never creates a replacement domain implicitly. Retaining
/// this object keeps that domain until the intended SDK open or final drop.
#[derive(Debug)]
pub struct SearchMetadataInspectionResources {
    root: PathBuf,
    project: ProjectFileDescriptors,
    _graph_domain: Option<ProjectFileDescriptors>,
    _memory: Arc<RuntimeRetainedMemory>,
}

impl SearchMetadataInspectionResources {
    /// Prepare resources without creating projection directories, opening Graph,
    /// recovering Search, writing a process lock, or opening artifact payloads.
    /// The supplied execution permit must reserve at least one I/O slot and
    /// sufficient metadata capacity. It is not retained by the returned owner.
    pub fn acquire(
        options: &EmbeddedStoreOpenOptions,
        permit: Arc<RuntimePermit>,
        task: RuntimeTaskContext,
    ) -> Result<Self> {
        options.validate()?;
        if task.has_resource_controllers() {
            return Err(HawDBError::Execution(
                "metadata resources require an unbound task".into(),
            ));
        }
        let root = options.search_projection_path.as_ref().ok_or_else(|| {
            HawDBError::Semantic("metadata resources require a Search projection path".into())
        })?;
        let task = permit.bind_task_context(task);
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        // Match the existing admitted native-path conversion bound. The root
        // copy remains owned after the operation's temporary buffers disappear.
        let bytes = std::mem::size_of::<Self>()
            .checked_add(root.as_os_str().as_encoded_bytes().len())
            .and_then(|bytes| bytes.checked_add(3 * (4 * 32_768 * 3)))
            .ok_or_else(|| HawDBError::Execution("metadata resource size overflow".into()))?;
        let memory = Arc::new(
            permit
                .reserve_retained_memory(bytes as u64 + 2 * std::mem::size_of::<usize>() as u64)
                .map_err(HawDBError::from_execution_error)?,
        );
        let (graph_domain, project) = {
            let io = task
                .acquire_io_wave(NonZeroUsize::MIN)
                .map_err(HawDBError::from_execution_error)?;
            if io.is_none() {
                return Err(HawDBError::Execution(
                    "metadata resources require I/O admission".into(),
                ));
            }
            let config = options.database_config.as_ref();
            let anchor = config.and_then(|config| config.namespace_durability_anchor.as_deref());
            let canonical_search = hawdb_storage::file_io::canonicalize(root)?;
            let canonical_graph = match hawdb_storage::file_io::canonicalize(&options.graph_path) {
                Ok(path) => Some(path),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
            // SDK open establishes Graph's domain first. Search then borrows
            // the nearest existing domain, including a more-specific original
            // Search domain; a sibling retains its independent policy.
            let graph_domain = if canonical_graph
                .as_ref()
                .is_some_and(|graph| canonical_search.starts_with(graph))
            {
                Some(ProjectFileDescriptors::acquire_with_namespace_anchor(
                    &options.graph_path,
                    config.map_or(
                        hawdb_storage::file_descriptors::DEFAULT_MAX_OPEN_FILES,
                        |config| config.max_open_files,
                    ),
                    config.is_some_and(|config| config.strict_capacity_limit),
                    false,
                    anchor,
                )?)
            } else {
                None
            };
            let project = match anchor {
                Some(anchor) => ProjectFileDescriptors::acquire_component_with_namespace_anchor(
                    root, false, anchor,
                )?,
                None => ProjectFileDescriptors::acquire_component(root, false)?,
            };
            (graph_domain, project)
        };
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        Ok(Self {
            root: root.clone(),
            project,
            _graph_domain: graph_domain,
            _memory: memory,
        })
    }

    /// Observe one exact selector under fresh execution admission. The result
    /// provides no continuing current-head, cleanup or publication authority.
    pub fn inspect(
        &self,
        admission: SearchGenerationAdmission,
        limits: SearchMetadataInspectionLimits,
        task: RuntimeTaskContext,
    ) -> Result<SearchMetadataInspection> {
        admission.inspect_metadata_in_project(
            &self.root,
            &self.project,
            limits,
            task,
            Arc::clone(&self._memory),
        )
    }
}

#[cfg(test)]
mod tests;
