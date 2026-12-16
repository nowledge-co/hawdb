// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! One admitted private Vamana build, sealed by the existing publication owner.

use super::{
    artifact_name::Name, context_memory::OwnedPath, io::GenerationIo,
    SearchOutOfCoreGenerationWriter, VectorGenerationArtifact,
};
use crate::build_control::checkpoint;
use crate::build_memory::{BuildMemory, SPOOL_BUFFER_BYTES};
use crate::{HawDBError, Result};
use hawdb_core::{RuntimeTaskContext, VectorDistance};
use hawdb_executor::QueryMemoryLease;
use hawdb_integrity::IntegrityHasher;
use hawdb_storage::file_io::{File, OpenOptions};
use hawdb_vector_projection::diskann::{
    DiskAnnArtifactIdentity, DiskAnnBuildConfig, DiskAnnIndex, MappedVectors,
};
use std::io::{BufWriter, Write};

pub(super) struct DiskAnnArtifactBuilder {
    /// Raw little-endian `f32` source spilled to the stage directory; the
    /// graph is built over a read-only mapping of it, so the corpus is never
    /// copied onto the heap (the bound below excludes the per-vector copy).
    spill: BufWriter<File>,
    spill_path: OwnedPath,
    pushed: usize,
    _spill_buffer: QueryMemoryLease,
    digest: IntegrityHasher,
    file_name: Name,
    path: OwnedPath,
    config: DiskAnnBuildConfig,
    dimension: usize,
    binding_digest: [u8; 32],
    metric: VectorDistance,
    expected_documents: usize,
    generation: u64,
    source_epoch: u64,
    task: RuntimeTaskContext,
    memory: BuildMemory,
    peak_bytes: usize,
    // Keep the complete source and construction envelope until all data drops.
    _memory: QueryMemoryLease,
}

impl DiskAnnArtifactBuilder {
    pub(super) fn new(input: &SearchOutOfCoreGenerationWriter, generation: u64) -> Result<Self> {
        checkpoint(&input.task_context)?;
        let definition = input.options.vector_index_descriptor.as_ref();
        let mut config = match definition {
            Some(definition) => crate::vector_index::diskann_build_config(
                definition.backend(),
                input.options.rabitq_build_memory_bytes.get(),
            ),
            None => input.options.vector_backend.and_then(|backend| {
                crate::vector_index::diskann_build_config(
                    backend,
                    input.options.rabitq_build_memory_bytes.get(),
                )
            }),
        }
        .ok_or_else(|| HawDBError::Semantic("DiskANN builder has a different backend".into()))?;
        config.max_working_bytes = config
            .max_working_bytes
            .min(input.options.rabitq_build_memory_bytes.get());
        let dimension = input.embedding_dimension.ok_or_else(|| {
            HawDBError::StorageIntegrity("DiskANN source has no embedding dimension".into())
        })?;
        let metric = input.options.vector_scoring.metric(definition);
        let peak_bytes =
            DiskAnnIndex::build_memory_bound_mapped(input.vector_document_count, dimension, config)
                .map_err(error)?;
        let lease = input.memory.retained.reserve(peak_bytes)?;
        let file_name = Name::rabitq(generation, &input.memory, &input.task_context)?;
        let path = OwnedPath::join(
            &input.stage.path,
            file_name.as_ref(),
            &input.memory,
            &input.task_context,
        )?;
        let spill_name = Name::generated(
            "search_diskann_source.",
            generation,
            &input.memory,
            &input.task_context,
        )?;
        let spill_path = OwnedPath::join(
            &input.stage.path,
            spill_name.as_ref(),
            &input.memory,
            &input.task_context,
        )?;
        let spill_buffer = input.memory.spool.reserve(SPOOL_BUFFER_BYTES)?;
        let io = GenerationIo::new(&input.memory, &input.task_context);
        let spill_file = io.native(&[spill_path.as_ref()], || {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(spill_path.as_ref())
        })??;
        let _definition_memory = input
            .memory
            .spool
            .reserve(hawdb_core::vector_index::MAX_VECTOR_INDEX_DESCRIPTOR_BYTES)?;
        let (digest, binding_digest) = crate::diskann_identity::source(
            input.options.embedding_manifest.as_ref(),
            definition,
            input.options.vector_scoring,
            dimension,
            config,
            Some(&input.task_context),
        )?;
        Ok(Self {
            spill: BufWriter::with_capacity(SPOOL_BUFFER_BYTES, spill_file),
            spill_path,
            pushed: 0,
            _spill_buffer: spill_buffer,
            digest,
            file_name,
            path,
            config,
            dimension,
            binding_digest,
            metric,
            expected_documents: input.vector_document_count,
            generation,
            source_epoch: input.options.source_graph_commit_epoch.unwrap_or(0),
            task: input.task_context.clone(),
            memory: input.memory.clone(),
            peak_bytes,
            _memory: lease,
        })
    }

    pub(super) fn push_embedding(&mut self, embedding: Option<&[f32]>) -> Result<()> {
        checkpoint(&self.task)?;
        let Some(embedding) = embedding else {
            return Ok(());
        };
        if self.pushed == self.expected_documents || embedding.len() != self.dimension {
            return Err(HawDBError::StorageIntegrity(
                "DiskANN source count or dimension differs from preflight".into(),
            ));
        }
        let ordinal = self.pushed as u64;
        crate::diskann_identity::push(&mut self.digest, ordinal, embedding, Some(&self.task))?;
        for chunk in embedding.chunks(1024) {
            checkpoint(&self.task)?;
            for coordinate in chunk {
                self.spill.write_all(&coordinate.to_le_bytes())?;
            }
        }
        self.pushed += 1;
        Ok(())
    }

    pub(super) fn finish(mut self) -> Result<Option<VectorGenerationArtifact>> {
        checkpoint(&self.task)?;
        if self.pushed != self.expected_documents {
            return Err(HawDBError::StorageIntegrity(
                "DiskANN source ended before its admitted count".into(),
            ));
        }
        if self.expected_documents == 0 {
            return Ok(None);
        }
        let source_digest = *self.digest.finish().sha256.as_bytes();
        self.spill.flush()?;
        let spill_file = self
            .spill
            .into_inner()
            .map_err(|error| error.into_error())?;
        #[cfg(test)]
        tests::before_map(self.spill_path.as_ref());
        // Map the handle that created and wrote the spill, never a reopened
        // name: a same-sized replacement between close and reopen could
        // otherwise supply other vectors under the finalized source digest.
        // SAFETY: the spill file is private to this stage, created exclusively
        // above, fully written and flushed, and removed only after the mapping
        // is dropped.
        let mapping = unsafe { spill_file.map_read_only()? };
        // SAFETY: same private-immutable-file contract as the mapping above.
        let vectors =
            unsafe { MappedVectors::new(mapping, 0, self.dimension, self.expected_documents) }
                .map_err(error)?;
        let index = DiskAnnIndex::build_mapped(
            self.dimension,
            self.metric,
            vectors,
            self.config,
            Some(&self.task),
        )
        .map_err(error)?;
        let io = GenerationIo::new(&self.memory, &self.task);
        let mut file = io.native(&[&self.path], || {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&self.path)
        })??;
        let _buffer_memory = self.memory.spool.reserve(SPOOL_BUFFER_BYTES)?;
        {
            let mut output = BufWriter::with_capacity(SPOOL_BUFFER_BYTES, &mut file);
            index
                .write_artifact(
                    &mut output,
                    DiskAnnArtifactIdentity {
                        source_digest,
                        binding_digest: self.binding_digest,
                        source_epoch: self.source_epoch,
                        generation: self.generation,
                    },
                    Some(&self.task),
                )
                .map_err(error)?;
            output.flush()?;
        }
        checkpoint(&self.task)?;
        file.sync_all()?;
        drop(file);
        // The graph no longer references the mapping: drop it, then the spill.
        drop(index);
        // Unlink only the file this stage created: a name that now resolves to
        // another native file is a replacement, which is preserved, and either a
        // replacement or a missing name prevents the generation from being
        // published. The stage directory is private to this writer and is
        // removed wholesale by the failed-build cleanup (or, after a crash, by
        // the dead-process stage sweep), so "preserved" means this writer never
        // unlinks the replacement itself, not that it outlives the stage.
        match spill_file.matches_native_path(self.spill_path.as_ref()) {
            Ok(true) => {}
            Ok(false) => {
                return Err(spill_integrity_error(
                    "DiskANN source spill was replaced during the build; replacement preserved",
                    self.spill_path.as_ref(),
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(spill_integrity_error(
                    "DiskANN source spill was removed during the build",
                    self.spill_path.as_ref(),
                ));
            }
            Err(error) => return Err(error.into()),
        }
        drop(spill_file);
        #[cfg(all(test, unix))]
        tests::before_remove(self.spill_path.as_ref());
        match hawdb_storage::file_io::remove_file(self.spill_path.as_ref()) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(spill_integrity_error(
                    "DiskANN source spill was removed before cleanup",
                    self.spill_path.as_ref(),
                ));
            }
            Err(error) => return Err(error.into()),
        }
        let (artifact_bytes, artifact_checksum) =
            super::publication::file_len_checksum_with_context(
                &self.path,
                &self.memory,
                &self.task,
            )?;
        Ok(Some(VectorGenerationArtifact {
            file_name: self.file_name,
            artifact_bytes,
            artifact_checksum,
            source_digest: u64::from_le_bytes(
                source_digest[..8].try_into().expect("source digest prefix"),
            ),
            document_count: self.expected_documents,
            payload_checksum: artifact_checksum as u32,
            peak_build_working_bytes: self.peak_bytes,
            diskann_source_digest: Some(source_digest),
        }))
    }
}

pub(super) fn spill_integrity_error(detail: &str, spill_path: &std::path::Path) -> HawDBError {
    HawDBError::SearchProjectionIntegrity {
        detail: detail.into(),
        artifact: Some(hawdb_core::SearchProjectionArtifact {
            kind: "diskann_source_spill".into(),
            path: spill_path.display().to_string(),
        }),
    }
}

pub(super) fn error(error: hawdb_vector_projection::ProjectionError) -> HawDBError {
    match error {
        hawdb_vector_projection::ProjectionError::ResourceBudgetExceeded {
            required,
            available,
        } => hawdb_core::ResourceBudgetError {
            resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
            scope: hawdb_core::ResourceBudgetScope::Operator,
            owner: "DiskANN construction".into(),
            memory_class: None,
            requested: required as u64,
            used: 0,
            budget: available as u64,
            budget_option: "SearchOutOfCoreGenerationBuildOptions.rabitq_build_memory_bytes",
            message: "DiskANN construction exceeds its admitted vector working memory".into(),
            retryable: false,
        }
        .into(),
        error => crate::rabitq_projection::map_projection_error(error, "search DiskANN graph"),
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::cell::RefCell;
    use std::path::Path;

    type Hook = Box<dyn FnOnce(&Path)>;
    thread_local! {
        static BEFORE_MAP: RefCell<Option<Hook>> = const { RefCell::new(None) };
        #[cfg(unix)]
        static BEFORE_REMOVE: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    /// Run `hook` once with the spill path just before the writer maps it.
    pub(in crate::out_of_core) fn set_before_map(hook: impl FnOnce(&Path) + 'static) {
        BEFORE_MAP.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    }

    pub(super) fn before_map(path: &Path) {
        if let Some(hook) = BEFORE_MAP.with(|slot| slot.borrow_mut().take()) {
            hook(path);
        }
    }

    /// Run `hook` once with the spill path just before the writer unlinks it.
    #[cfg(unix)]
    pub(in crate::out_of_core) fn set_before_remove(hook: impl FnOnce(&Path) + 'static) {
        BEFORE_REMOVE.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    }

    #[cfg(unix)]
    pub(super) fn before_remove(path: &Path) {
        if let Some(hook) = BEFORE_REMOVE.with(|slot| slot.borrow_mut().take()) {
            hook(path);
        }
    }
}
