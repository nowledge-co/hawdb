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
    DiskAnnArtifactIdentity, DiskAnnBaseSource, DiskAnnBuildConfig, DiskAnnIndex, MappedVectors,
};
use std::io::{BufWriter, Write};

#[derive(Debug)]
pub(in crate::out_of_core) struct IncrementalDiskAnnPlan {
    pub(super) base: DiskAnnBaseSource,
    pub(super) base_target_ids: Vec<Option<u64>>,
    pub(super) inserted_target_ids: Vec<u64>,
    pub(super) next_vector_ordinal: u64,
    _base_memory: QueryMemoryLease,
    insert_memory: QueryMemoryLease,
}

impl IncrementalDiskAnnPlan {
    pub(in crate::out_of_core) fn new(
        base: DiskAnnBaseSource,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<Self> {
        checkpoint(task)?;
        let base_len = base.len();
        let target_bytes = base_len
            .checked_mul(std::mem::size_of::<Option<u64>>())
            .ok_or_else(|| {
                HawDBError::Storage("incremental DiskANN target map overflows".into())
            })?;
        let base_memory = memory.retained.reserve(target_bytes)?;
        let insert_memory = memory.retained.reserve(0)?;
        let mut base_target_ids = Vec::new();
        base_target_ids.try_reserve_exact(base_len).map_err(|_| {
            HawDBError::Storage("incremental DiskANN target map allocation failed".into())
        })?;
        base_target_ids.resize(base_len, None);
        Ok(Self {
            base,
            base_target_ids,
            inserted_target_ids: Vec::new(),
            next_vector_ordinal: 0,
            _base_memory: base_memory,
            insert_memory,
        })
    }

    pub(in crate::out_of_core) fn record_base(&mut self, old_ordinal: u64) -> Result<()> {
        let slot = usize::try_from(old_ordinal)
            .ok()
            .and_then(|idx| (idx < self.base_target_ids.len()).then_some(idx));
        let Some(slot) = slot else {
            return Err(HawDBError::SearchProjectionIntegrity {
                detail: format!(
                    "incremental DiskANN base ordinal {old_ordinal} exceeds base graph count {}",
                    self.base_target_ids.len()
                ),
                artifact: None,
            });
        };
        if self.base_target_ids[slot].is_some() {
            return Err(HawDBError::Storage(format!(
                "duplicate base vector ordinal {old_ordinal} during incremental compaction"
            )));
        }
        self.base_target_ids[slot] = Some(self.next_vector_ordinal);
        self.next_vector_ordinal = self
            .next_vector_ordinal
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("incremental DiskANN ordinal overflow".into()))?;
        Ok(())
    }

    pub(in crate::out_of_core) fn record_inserted(&mut self, _memory: &BuildMemory) -> Result<()> {
        crate::build_memory::grow_slots(&mut self.inserted_target_ids, &mut self.insert_memory)?;
        self.inserted_target_ids.push(self.next_vector_ordinal);
        self.next_vector_ordinal = self
            .next_vector_ordinal
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("incremental DiskANN ordinal overflow".into()))?;
        Ok(())
    }
}

struct IncrementalBuilderState {
    base: DiskAnnBaseSource,
    base_target_ids: Vec<Option<u64>>,
    inserted_target_ids: Vec<u64>,
    inserted_cursor: usize,
    _memory: QueryMemoryLease,
}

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
    incremental: Option<IncrementalBuilderState>,
    embedded_rabitq: Option<(hawdb_vector_projection::ProjectionWriter, OwnedPath)>,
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
        config.max_build_threads = config
            .max_build_threads
            .min(input.task_context.admitted_parallelism());
        if input.options.vector_quantization
            == crate::out_of_core::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ
        {
            // Enforce strictly single-threaded build for quantized DiskANN mode.
            config.max_build_threads =
                std::num::NonZeroUsize::new(1).expect("nonzero thread count");
        }
        let dimension = input.embedding_dimension.ok_or_else(|| {
            HawDBError::StorageIntegrity("DiskANN source has no embedding dimension".into())
        })?;
        let metric = input.options.vector_scoring.metric(definition);
        let incremental = if let Some(plan) = input.incremental_diskann.as_ref() {
            let base_meta = plan.base.metadata();
            if plan.next_vector_ordinal as usize != input.vector_document_count {
                return Err(HawDBError::StorageIntegrity(
                    "incremental DiskANN vector count differs from generation count".into(),
                ));
            }
            if base_meta.dimension != dimension
                || base_meta.metric != metric
                || base_meta.max_degree != config.max_degree
                || base_meta.build_beam != config.build_beam
                || base_meta.alpha.to_bits() != config.alpha.to_bits()
                || base_meta.lsg != config.lsg
            {
                return Err(HawDBError::StorageIntegrity(
                    "incremental DiskANN base graph configuration differs from target".into(),
                ));
            }
            let clone_bytes = plan
                .base_target_ids
                .len()
                .checked_mul(std::mem::size_of::<Option<u64>>())
                .and_then(|bytes| {
                    bytes.checked_add(
                        plan.inserted_target_ids
                            .len()
                            .checked_mul(std::mem::size_of::<u64>())?,
                    )
                })
                .ok_or_else(|| HawDBError::Storage("incremental DiskANN state overflow".into()))?;
            let state_lease = input.memory.retained.reserve(clone_bytes)?;
            Some(IncrementalBuilderState {
                base: plan.base.clone(),
                base_target_ids: plan.base_target_ids.clone(),
                inserted_target_ids: plan.inserted_target_ids.clone(),
                inserted_cursor: 0,
                _memory: state_lease,
            })
        } else {
            None
        };
        let peak_bytes = if let Some(inc) = incremental.as_ref() {
            let live_base_count = inc
                .base_target_ids
                .iter()
                .filter(|target| target.is_some())
                .count();
            DiskAnnIndex::build_memory_bound_incremental_mapped(
                inc.base.len(),
                live_base_count,
                inc.inserted_target_ids.len(),
                dimension,
                config,
            )
            .map_err(error)?
        } else {
            DiskAnnIndex::build_memory_bound_mapped(input.vector_document_count, dimension, config)
                .map_err(error)?
        };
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
        let embedded_rabitq = if input.options.vector_quantization
            == crate::out_of_core::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ
            && input.vector_document_count != 0
        {
            let rabitq_stage_name = Name::generated(
                "search_diskann_rabitq_stage.",
                generation,
                &input.memory,
                &input.task_context,
            )?;
            let rabitq_stage_path = OwnedPath::join(
                &input.stage.path,
                rabitq_stage_name.as_ref(),
                &input.memory,
                &input.task_context,
            )?;
            let rabitq_identity = hawdb_vector_projection::ProjectionIdentity {
                generation,
                source_epoch: input.options.source_graph_commit_epoch,
                embedding_model: input
                    .options
                    .embedding_manifest
                    .as_ref()
                    .map(|manifest| manifest.model.clone()),
                embedding_version: input
                    .options
                    .embedding_manifest
                    .as_ref()
                    .and_then(|manifest| manifest.version.clone()),
            };
            let rabitq_config =
                hawdb_vector_projection::ProjectionBuildConfig::new(dimension, rabitq_identity)
                    .with_metric(metric.into())
                    .with_bit_width(hawdb_vector_projection::RaBitQBitWidth::Four)
                    .with_segment_rows(input.options.rabitq_segment_rows.get().max(1024))
                    .with_max_working_bytes(input.options.rabitq_build_memory_bytes.get())
                    .with_transform_seed(input.options.rabitq_transform_seed);
            let writer = hawdb_vector_projection::ProjectionWriter::create_staged(
                &rabitq_stage_path,
                rabitq_config,
            )
            .map_err(|err| {
                crate::rabitq_projection::map_projection_error(err, "embedded RaBitQ")
            })?;
            Some((writer, rabitq_stage_path))
        } else {
            None
        };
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
            incremental,
            embedded_rabitq,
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
        if let Some((writer, _)) = self.embedded_rabitq.as_mut() {
            writer.push(ordinal, embedding).map_err(|err| {
                crate::rabitq_projection::map_projection_error(err, "embedded RaBitQ")
            })?;
        }
        let spill_embedding = match self.incremental.as_mut() {
            Some(inc) => {
                if inc.inserted_target_ids.get(inc.inserted_cursor) == Some(&ordinal) {
                    inc.inserted_cursor += 1;
                    true
                } else {
                    false
                }
            }
            None => true,
        };
        if spill_embedding {
            for chunk in embedding.chunks(1024) {
                checkpoint(&self.task)?;
                for coordinate in chunk {
                    self.spill.write_all(&coordinate.to_le_bytes())?;
                }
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
        let index = if let Some(inc) = self.incremental.take() {
            if inc.inserted_cursor != inc.inserted_target_ids.len() {
                return Err(HawDBError::StorageIntegrity(
                    "incremental DiskANN inserted cursor differs from target count".into(),
                ));
            }
            if inc.inserted_target_ids.is_empty() {
                DiskAnnIndex::merge_incremental(
                    inc.base,
                    &inc.base_target_ids,
                    Vec::new(),
                    self.config,
                    Some(&self.task),
                )
                .map_err(error)?
            } else {
                // SAFETY: same private-immutable-file contract as below; the
                // incremental spill holds only the admitted inserted vectors.
                let mapping = unsafe { spill_file.map_read_only()? };
                // SAFETY: same private-immutable-file contract as the mapping above.
                let vectors = unsafe {
                    MappedVectors::new(mapping, 0, self.dimension, inc.inserted_target_ids.len())
                }
                .map_err(error)?;
                DiskAnnIndex::merge_incremental_mapped(
                    inc.base,
                    &inc.base_target_ids,
                    vectors,
                    &inc.inserted_target_ids,
                    self.config,
                    Some(&self.task),
                )
                .map_err(error)?
            }
        } else {
            // SAFETY: same private-immutable-file contract as the mapping above.
            let mapping = unsafe { spill_file.map_read_only()? };
            // SAFETY: same private-immutable-file contract as the mapping above.
            let vectors =
                unsafe { MappedVectors::new(mapping, 0, self.dimension, self.expected_documents) }
                    .map_err(error)?;
            DiskAnnIndex::build_mapped(
                self.dimension,
                self.metric,
                vectors,
                self.config,
                Some(&self.task),
            )
            .map_err(error)?
        };
        let io = GenerationIo::new(&self.memory, &self.task);
        let mut file = io.native(&[&self.path], || {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&self.path)
        })??;
        let _buffer_memory = self.memory.spool.reserve(SPOOL_BUFFER_BYTES)?;
        let identity = DiskAnnArtifactIdentity {
            source_digest,
            binding_digest: self.binding_digest,
            source_epoch: self.source_epoch,
            generation: self.generation,
        };
        let staged_rabitq_to_remove =
            if let Some((rabitq_writer, staged_path)) = self.embedded_rabitq.take() {
                let (final_rabitq_path, _) = rabitq_writer.finish_staged().map_err(|err| {
                    crate::rabitq_projection::map_projection_error(err, "embedded RaBitQ")
                })?;
                let mut rabitq_file =
                    io.native(&[&final_rabitq_path], || File::open(&final_rabitq_path))??;
                let rabitq_bytes = rabitq_file.metadata()?.len();
                let mut output = BufWriter::with_capacity(SPOOL_BUFFER_BYTES, &mut file);
                index
                    .write_f16_artifact_with_rabitq(
                        &mut output,
                        identity,
                        &mut rabitq_file,
                        rabitq_bytes,
                        Some(&self.task),
                    )
                    .map_err(error)?;
                output.flush()?;
                drop(rabitq_file);
                let _ = staged_path;
                Some(final_rabitq_path)
            } else {
                let mut output = BufWriter::with_capacity(SPOOL_BUFFER_BYTES, &mut file);
                index
                    .write_artifact(&mut output, identity, Some(&self.task))
                    .map_err(error)?;
                output.flush()?;
                None
            };
        checkpoint(&self.task)?;
        file.sync_all()?;
        drop(file);
        if let Some(staged_path) = staged_rabitq_to_remove {
            let _ = hawdb_storage::file_io::remove_file(&staged_path);
        }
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
            budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsRabitqBuildMemoryBytes,
            message: "DiskANN construction exceeds its admitted vector working memory".into(),
            retryable: false,
        }
        .into(),
        hawdb_vector_projection::ProjectionError::CorruptArtifact(detail) => {
            HawDBError::SearchProjectionIntegrity {
                detail: format!("search DiskANN graph: {detail}"),
                artifact: Some(hawdb_core::SearchProjectionArtifact {
                    kind: "diskann_graph".into(),
                    path: String::new(),
                }),
            }
        }
        hawdb_vector_projection::ProjectionError::Io(io_error)
            if io_error.kind() == std::io::ErrorKind::NotFound =>
        {
            HawDBError::SearchProjectionIntegrity {
                detail: format!("search DiskANN graph missing: {io_error}"),
                artifact: Some(hawdb_core::SearchProjectionArtifact {
                    kind: "diskann_graph".into(),
                    path: String::new(),
                }),
            }
        }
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
