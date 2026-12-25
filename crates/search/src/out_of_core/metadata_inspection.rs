// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Manifest-only observations. These never construct a serving reader.

use super::{SearchOutOfCoreManifestBody, OUT_OF_CORE_MANIFEST_FILE};
use crate::build_memory::{
    path::OwnedPath,
    read::{ReadAdmission, ReadPermit, ReaderMemory},
    BuildMemory,
};
use crate::{HawDBError, Result};
use hawdb_core::{
    ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope, RuntimeTaskContext,
};
use hawdb_qos::{RuntimePermit, RuntimeRetainedMemory};
use hawdb_storage::file_descriptors::ProjectFileDescriptors;
use hawdb_storage::file_io::{File, SourceDirectory};
use hawdb_storage::immutable_object::{ObjectKind, ObjectReference, ObjectReferenceWriter};
use std::io::Write;
use std::mem::size_of;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::Path;
use std::sync::Arc;

/// Explicit limits for one manifest-only inspection, before any reader opens.
/// Encoded bytes bound all selector passes; decoded capacity is charged before
/// serde can grow vectors or strings. No referenced artifact is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchMetadataInspectionLimits {
    pub max_manifest_bytes: NonZeroU64,
    pub max_decoded_bytes: NonZeroUsize,
    /// Maximum entries accepted after bounded decoding. The byte limits
    /// protect parsing itself, including malformed and over-entry inputs.
    pub max_manifest_entries: NonZeroUsize,
}

/// A validated selector observation, not reader or maintenance admission.
/// Fields describe exactly one opened selector, not a current-data guarantee.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchMetadataInspectionReport {
    pub generation: u64,
    pub source_graph_commit_epoch: Option<u64>,
    pub document_count: usize,
    pub segment_count: usize,
    pub mutation_run_count: usize,
    pub embedding_dimension: Option<usize>,
    pub manifest_reference: ObjectReference,
    pub manifest_bytes: u64,
    pub admitted_decode_bytes: usize,
}

/// Holds the original directory and opened selector without an active CPU
/// permit. It does not pin referenced artifacts, exclude publication/cleanup,
/// open a reader, or authorize later execution from the observed generation.
#[derive(Debug)]
pub struct SearchMetadataInspection {
    report: SearchMetadataInspectionReport,
    _directory: SourceDirectory,
    _head: File,
    _memory: ReaderMemory,
    _resources: Arc<RuntimeRetainedMemory>,
}

impl SearchMetadataInspection {
    pub fn report(&self) -> &SearchMetadataInspectionReport {
        &self.report
    }

    /// Compare held native directory identities while both captures are live.
    /// This grants no logical-incarnation, current-head or publication proof.
    pub fn same_directory(&self, other: &Self) -> bool {
        self._directory.same_directory(&other._directory)
    }
}

pub(super) fn inspect(
    root: &Path,
    project: &ProjectFileDescriptors,
    permit: Arc<RuntimePermit>,
    limits: SearchMetadataInspectionLimits,
    task: RuntimeTaskContext,
    resources: Arc<RuntimeRetainedMemory>,
) -> Result<SearchMetadataInspection> {
    if task.has_resource_controllers() {
        return Err(HawDBError::Execution(
            "metadata inspection requires an unbound task".into(),
        ));
    }
    let task = permit.bind_task_context(task);
    let mut memory = BuildMemory::new(&task)?;
    memory.host_admission = Some(Arc::clone(&permit).into());
    let admission = ReadAdmission {
        memory: &memory,
        task: &task,
        permit: ReadPermit::Governed(&permit),
    };
    let retained = admission.retained(size_of::<SearchMetadataInspection>())?;
    let canonical = {
        let _io = admission.io().map_err(HawDBError::from_execution_error)?;
        OwnedPath::canonicalize(root, &memory, &task)?
    };
    if !canonical.starts_with(project.root()) {
        return Err(HawDBError::StorageIntegrity(
            "metadata root is outside its supplied project".into(),
        ));
    }
    let context = project.io_context();
    let directory = {
        let _io = admission.io().map_err(HawDBError::from_execution_error)?;
        SourceDirectory::capture(&canonical, &context)?
    };
    let head = {
        let _io = admission.io().map_err(HawDBError::from_execution_error)?;
        directory.open_child(&context, OUT_OF_CORE_MANIFEST_FILE)?
    };
    {
        let _io = admission.io().map_err(HawDBError::from_execution_error)?;
        let length = head.metadata()?.len();
        super::manifest_limit::admit_read_at(Some(&canonical), length)?;
        require_limit(
            ResourceBudgetKind::MemoryBytes,
            length,
            limits.max_manifest_bytes.get(),
            hawdb_core::ResourceBudgetOption::SearchMetadataInspectionLimitsMaxManifestBytes,
        )?;
    }
    let bytes = admission.read_unbound_file(&head, limits.max_manifest_bytes.get())?;
    super::manifest_limit::admit_read_at(Some(&canonical), bytes.len() as u64)?;
    let decode_bytes = SearchOutOfCoreManifestBody::decode_capacity(&bytes, &task)?;
    require_limit(
        ResourceBudgetKind::MemoryBytes,
        decode_bytes as u64,
        limits.max_decoded_bytes.get() as u64,
        hawdb_core::ResourceBudgetOption::SearchMetadataInspectionLimitsMaxDecodedBytes,
    )?;
    let _decode = admission.scratch(decode_bytes)?;
    let manifest = SearchOutOfCoreManifestBody::decode_with_context(&bytes, Some(&task))?;
    let entries = manifest
        .segments
        .len()
        .checked_add(manifest.mutation_runs.len())
        .ok_or_else(|| HawDBError::Execution("metadata entry count overflow".into()))?;
    require_limit(
        ResourceBudgetKind::MetadataEntries,
        entries as u64,
        limits.max_manifest_entries.get() as u64,
        hawdb_core::ResourceBudgetOption::SearchMetadataInspectionLimitsMaxManifestEntries,
    )?;
    crate::build_control::checkpoint(&task)?;
    let report = SearchMetadataInspectionReport {
        generation: manifest.generation,
        source_graph_commit_epoch: manifest.source_graph_commit_epoch,
        document_count: manifest.document_count,
        segment_count: manifest.segments.len(),
        mutation_run_count: manifest.mutation_runs.len(),
        embedding_dimension: manifest.embedding_dimension,
        manifest_reference: manifest_reference(&bytes, &task)?,
        manifest_bytes: bytes.len() as u64,
        admitted_decode_bytes: decode_bytes,
    };
    crate::build_control::checkpoint(&task)?;
    Ok(SearchMetadataInspection {
        report,
        _directory: directory,
        _head: head,
        _memory: retained,
        _resources: resources,
    })
}

fn require_limit(
    resource: ResourceBudgetKind,
    requested: u64,
    budget: u64,
    option: hawdb_core::ResourceBudgetOption,
) -> Result<()> {
    if requested <= budget {
        return Ok(());
    }
    Err(ResourceBudgetError {
        resource,
        scope: ResourceBudgetScope::Query,
        owner: "search metadata inspection".into(),
        memory_class: None,
        requested,
        used: 0,
        budget,
        budget_option: option,
        message: "search metadata inspection exceeds its explicit limit".into(),
        retryable: false,
    }
    .into())
}

fn manifest_reference(bytes: &[u8], task: &RuntimeTaskContext) -> Result<ObjectReference> {
    let mut writer =
        ObjectReferenceWriter::new(ObjectKind::CheckpointArtifact, 1, bytes.len() as u64)
            .map_err(|error| HawDBError::Storage(error.to_string()))?;
    for chunk in bytes.chunks(8192) {
        crate::build_control::checkpoint(task)?;
        writer.write_all(chunk)?;
    }
    crate::build_control::checkpoint(task)?;
    writer
        .finish()
        .map_err(|error| HawDBError::Storage(error.to_string()))
}
