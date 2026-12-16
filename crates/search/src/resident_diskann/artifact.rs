// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Resident checkpoints use the same immutable candidate slot and identity recipe.

use super::*;
use hawdb_storage::file_io::File;
use hawdb_vector_projection::diskann::{DiskAnnArtifactIdentity, FileDiskAnn};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

fn configuration(index: &SearchIndex) -> Option<(DiskAnnBuildConfig, VectorDistance)> {
    if let Some(definition) = &index.vector_index_descriptor {
        return crate::vector_index::diskann_build_config(definition.backend(), CACHE_BYTES)
            .map(|config| (config, definition.distance()));
    }
    index
        .rabitq_checkpoint
        .is_none()
        .then_some((DiskAnnBuildConfig::default(), index.vector_metric()))
}

fn shape(
    index: &SearchIndex,
    metric: VectorDistance,
    task: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<Option<(usize, usize)>> {
    let Some(dimension) = index.embedding_dimension else {
        return Ok(None);
    };
    let mut count = 0usize;
    for row in index.documents.values() {
        checkpoint(task)?;
        if let Some(vector) = &row.embedding {
            if vector.len() != dimension {
                return Err(HawDBError::Execution(
                    "invalid resident graph source vector".into(),
                ));
            }
            let mut nonzero = false;
            for chunk in vector.chunks(4096) {
                checkpoint(task)?;
                if chunk.iter().any(|value| !value.is_finite()) {
                    return Err(non_finite_source());
                }
                nonzero |= chunk.iter().any(|value| *value != 0.0);
            }
            if metric == VectorDistance::Cosine && !nonzero {
                // Legacy unbound zero cosine content keeps its compatible codec.
                return Ok(None);
            }
            count += 1;
        }
    }
    Ok((count != 0).then_some((dimension, count)))
}

fn identity(
    index: &SearchIndex,
    config: DiskAnnBuildConfig,
    dimension: usize,
    generation: u64,
    task: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<DiskAnnArtifactIdentity> {
    let _definition_memory = index
        .vector_index_descriptor
        .as_ref()
        .map(|_| {
            reserve(
                task,
                hawdb_core::vector_index::MAX_VECTOR_INDEX_DESCRIPTOR_BYTES,
            )
        })
        .transpose()?;
    let (mut digest, binding_digest) = crate::diskann_identity::source(
        index.embedding_manifest.as_ref(),
        index.vector_index_descriptor.as_ref(),
        index.vector_scoring,
        dimension,
        config,
        task,
    )?;
    for (ordinal, vector) in index
        .documents
        .values()
        .filter_map(|row| row.embedding.as_deref())
        .enumerate()
    {
        crate::diskann_identity::push(&mut digest, ordinal as u64, vector, task)?;
    }
    Ok(DiskAnnArtifactIdentity {
        source_digest: *digest.finish().sha256.as_bytes(),
        binding_digest,
        source_epoch: index.source_graph_commit_epoch.unwrap_or(0),
        generation,
    })
}

/// What one stale-spill sweep did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SpillSweep {
    pub(crate) removed: usize,
    pub(crate) failures: usize,
}

fn is_spill_name(name: &str) -> bool {
    name.strip_prefix("search_rabitq.")
        .and_then(|rest| rest.strip_suffix(".hawdb.source"))
        .is_some_and(|generation| {
            !generation.is_empty() && generation.bytes().all(|byte| byte.is_ascii_digit())
        })
}

/// Removes spill files that an earlier checkpoint left behind when its process
/// died mid-build. Listing and removal go through the directory the exclusive
/// publication lease captured, so the sweep cannot act on a different
/// directory than the lease owns. Failures are counted, never returned: a
/// leftover spill is a disk leak and the next checkpoint retries.
pub(crate) fn sweep_stale_spills(
    publication: &crate::out_of_core::SearchProjectionPublishLease,
) -> SpillSweep {
    let mut sweep = SpillSweep::default();
    let mut names = Vec::new();
    let listed = publication.with_captured_directory(|directory| {
        directory.visit_children(&directory.operation_context(), 1 << 20, |name| {
            if is_spill_name(name) {
                names.push(name.to_owned());
            }
            Ok(())
        })
    });
    if listed.is_err() {
        sweep.failures += 1;
    }
    for name in names {
        let removed = publication.with_captured_directory(|directory| {
            directory.remove_child(&directory.operation_context(), &name)
        });
        match removed {
            Ok(()) => sweep.removed += 1,
            Err(_) => sweep.failures += 1,
        }
    }
    sweep
}

/// Creates the private spill file `name` and runs `body` with it. Cleanup
/// ownership starts only once the exclusive create succeeded: a pre-existing
/// entry of the same name fails the create and is never removed. After a
/// successful create the file is removed whether `body` succeeds, fails or is
/// cancelled; the body must drop everything that maps it before returning.
pub(super) fn with_spill<T>(
    publication: &crate::out_of_core::SearchProjectionPublishLease,
    name: &str,
    body: impl FnOnce(&mut File) -> Result<T>,
) -> Result<T> {
    let mut spill = publication.with_captured_directory(|directory| {
        directory.create_child_new(&directory.operation_context(), name)
    })?;
    let result = body(&mut spill);
    // Unlink only the file this checkpoint created: a name that now resolves
    // to a different native file (a replacement) is preserved, and either a
    // replacement or a missing name is reported as damage to the projection's
    // scratch space, never as a canonical-store failure (neither poisons the
    // host).
    enum SpillCleanup {
        Removed,
        Replaced,
        Missing,
    }
    let cleanup = publication.with_captured_directory(|directory| {
        let context = directory.operation_context();
        let named = match directory.open_child(&context, name) {
            Ok(named) => named,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(SpillCleanup::Missing);
            }
            Err(error) => return Err(error),
        };
        if !spill.same_native_file_as(&named)? {
            return Ok(SpillCleanup::Replaced);
        }
        drop(named);
        #[cfg(all(test, unix))]
        tests::before_unlink(name);
        match directory.remove_child(&context, name) {
            Ok(()) => Ok(SpillCleanup::Removed),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(SpillCleanup::Missing),
            Err(error) => Err(error),
        }
    });
    let value = result?;
    match cleanup? {
        SpillCleanup::Removed => Ok(value),
        SpillCleanup::Replaced => Err(spill_integrity_error(
            "spill file was replaced during the checkpoint; replacement preserved",
            name,
        )),
        SpillCleanup::Missing => Err(spill_integrity_error(
            "spill file was removed during the checkpoint",
            name,
        )),
    }
}

fn spill_integrity_error(detail: &str, name: &str) -> HawDBError {
    HawDBError::SearchProjectionIntegrity {
        detail: detail.into(),
        artifact: Some(hawdb_core::SearchProjectionArtifact {
            kind: "resident_diskann_source_spill".into(),
            path: name.into(),
        }),
    }
}

/// Writes every embedding as raw little-endian `f32` into `spill` and returns a
/// read-only mapping of that same handle (never a reopened name).
fn spill_vectors(
    index: &SearchIndex,
    dimension: usize,
    count: usize,
    spill: &mut File,
    task: &hawdb_core::RuntimeTaskContext,
) -> Result<hawdb_vector_projection::diskann::MappedVectors> {
    // Reserve before allocating: a budget that cannot admit the buffer must
    // refuse here, and the guard outlives the buffer (dropped explicitly below).
    let _buffer_memory = reserve(Some(task), 1 << 20)?;
    let mut buffer = std::io::BufWriter::with_capacity(1 << 20, &mut *spill);
    for row in index.documents.values() {
        checkpoint(Some(task))?;
        if let Some(vector) = &row.embedding {
            for chunk in vector.chunks(1024) {
                checkpoint(Some(task))?;
                for coordinate in chunk {
                    buffer.write_all(&coordinate.to_le_bytes())?;
                }
            }
        }
    }
    buffer.flush()?;
    drop(buffer);
    // SAFETY: the spill file is private to this checkpoint, created exclusively
    // by `with_spill`, fully written and flushed above, and removed only after
    // the mapping is dropped.
    let mapping = unsafe { spill.map_read_only()? };
    // SAFETY: same private-immutable-file contract as the mapping above.
    unsafe { hawdb_vector_projection::diskann::MappedVectors::new(mapping, 0, dimension, count) }
        .map_err(projection_error)
}

pub(crate) fn write(
    index: &SearchIndex,
    path: &Path,
    generation: u64,
    task: &hawdb_core::RuntimeTaskContext,
    publication: &crate::out_of_core::SearchProjectionPublishLease,
) -> Result<Option<crate::out_of_core::ResidentRaBitQArtifact>> {
    let Some((config, metric)) = configuration(index) else {
        return Ok(None);
    };
    let Some((dimension, count)) = shape(index, metric, Some(task))? else {
        return Ok(None);
    };
    // An unbound resident cache is optional, but the persisted graph artifact
    // is not: a source that exceeds the cache envelope (or a bound descriptor
    // whose owned build would exceed its budget) is built over a spilled,
    // read-only mapped copy of the vectors. The bound then excludes the
    // per-vector heap copy, so any corpus size builds under the task's own
    // working-memory reservation. Only a refused reservation of an unbound
    // source skips the graph, and then queries report
    // `diskann_graph_unavailable`.
    let unbound = index.vector_index_descriptor.is_none();
    let mapped = if unbound {
        !index
            .resident_diskann
            .admits_complete_cache(index, dimension, Some(task))?
    } else {
        DiskAnnIndex::build_memory_bound(count, dimension, config).is_err()
    };
    let mapped_config = DiskAnnBuildConfig {
        max_working_bytes: if unbound {
            usize::MAX
        } else {
            config.max_working_bytes
        },
        ..config
    };
    let mapped_peak;
    let _mapped_memory;
    if mapped {
        mapped_peak = DiskAnnIndex::build_memory_bound_mapped(count, dimension, mapped_config)
            .map_err(projection_error)?;
        match reserve(Some(task), mapped_peak) {
            Ok(permit) => _mapped_memory = permit,
            Err(HawDBError::ResourceBudgetExceeded(_)) if unbound => return Ok(None),
            Err(error) => return Err(error),
        }
    } else {
        mapped_peak = 0;
        _mapped_memory = None;
    }
    let identity = identity(index, config, dimension, generation, Some(task))?;
    let options = crate::VectorSearchExecutionOptions::admitted(CACHE_BYTES, task);
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            HawDBError::StorageIntegrity("invalid resident graph artifact name".into())
        })?;
    let mut output = publication.with_captured_directory(|directory| {
        directory.create_child_new(&directory.operation_context(), name)
    })?;
    let peak;
    if unbound && !mapped {
        let projection = index
            .resident_diskann
            .complete_snapshot(index, dimension, options)?;
        projection
            .graph
            .write_artifact(&mut output, identity, Some(task))
            .map_err(projection_error)?;
        peak = projection.memory_bytes;
    } else if mapped {
        peak = mapped_peak;
        let spill_name = format!("{name}.source");
        with_spill(publication, &spill_name, |spill| {
            let vectors = spill_vectors(index, dimension, count, spill, task)?;
            // The graph owns the mapping and drops at the end of this scope,
            // before `with_spill` removes the spill file.
            let graph =
                DiskAnnIndex::build_mapped(dimension, metric, vectors, mapped_config, Some(task))
                    .map_err(projection_error)?;
            graph
                .write_artifact(&mut output, identity, Some(task))
                .map_err(projection_error)?;
            Ok(())
        })?;
    } else {
        peak =
            DiskAnnIndex::build_memory_bound(count, dimension, config).map_err(projection_error)?;
        let _memory = reserve(Some(task), peak)?;
        let mut entries = Vec::with_capacity(count);
        for row in index.documents.values() {
            checkpoint(Some(task))?;
            if let Some(vector) = &row.embedding {
                let mut copied = Vec::with_capacity(dimension);
                for chunk in vector.chunks(4096) {
                    checkpoint(Some(task))?;
                    copied.extend_from_slice(chunk);
                }
                entries.push((entries.len() as u64, copied));
            }
        }
        let graph = DiskAnnIndex::build(dimension, metric, entries, config, Some(task))
            .map_err(projection_error)?;
        graph
            .write_artifact(&mut output, identity, Some(task))
            .map_err(projection_error)?;
    }
    output.flush()?;
    output.sync_all()?;
    let (reference, checksum) = crate::out_of_core::seal_resident_candidate(&mut output, task)?;
    Ok(Some(crate::out_of_core::ResidentRaBitQArtifact {
        reference,
        checksum,
        source_digest: u64::from_le_bytes(
            identity.source_digest[..8]
                .try_into()
                .expect("digest prefix"),
        ),
        vector_document_count: count,
        payload_checksum: checksum as u32,
        peak_build_working_bytes: peak,
        diskann_source_digest: Some(identity.source_digest),
    }))
}

pub(crate) fn validate_file(index: &SearchIndex, path: &Path, generation: u64) -> Result<Restore> {
    validate_open_file(index, &mut File::open(path)?, generation)
}

pub(crate) fn validate_open_file(
    index: &SearchIndex,
    file: &mut File,
    generation: u64,
) -> Result<Restore> {
    let mut magic = [0; 8];
    file.seek(SeekFrom::Start(0))?;
    if file.metadata()?.len() < magic.len() as u64 {
        return Ok(Restore::Other);
    }
    file.read_exact(&mut magic)?;
    file.seek(SeekFrom::Start(0))?;
    if &magic != b"HDANN002" {
        return Ok(Restore::Other);
    }
    let Some((config, metric)) = configuration(index) else {
        return Ok(Restore::Skip);
    };
    let Some((dimension, count)) = shape(index, metric, None)? else {
        return Ok(Restore::Skip);
    };
    let expected = identity(index, config, dimension, generation, None)?;
    let declared = FileDiskAnn::inspect_file(file).map_err(restore_error)?;
    if declared.identity != expected {
        return Ok(Restore::Skip);
    }
    let graph = FileDiskAnn::open_file(file.try_clone()?, expected).map_err(restore_error)?;
    let metadata = graph.metadata();
    if graph.len() != count
        || graph.dimension() != dimension
        || graph.metric() != metric
        || metadata.max_degree != config.max_degree
        || metadata.build_beam != config.build_beam
        || metadata.alpha != config.alpha
        || metadata.lsg != config.lsg
    {
        return Err(HawDBError::StorageIntegrity(
            "graph artifact parameters differ from the resident source".into(),
        ));
    }
    if index.vector_index_descriptor.is_none() {
        index.resident_diskann.restore(index, graph)?;
    }
    file.seek(SeekFrom::Start(0))?;
    Ok(Restore::Ready)
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Restore {
    Other,
    Skip,
    Ready,
}

fn restore_error(error: ProjectionError) -> HawDBError {
    match error {
        ProjectionError::CorruptArtifact(message)
        | ProjectionError::InvalidConfiguration(message)
        | ProjectionError::InvalidVector(message) => {
            HawDBError::StorageIntegrity(format!("resident graph: {message}"))
        }
        ProjectionError::Io(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::InvalidData
            ) =>
        {
            HawDBError::StorageIntegrity(format!("resident graph: {error}"))
        }
        error => projection_error(error),
    }
}

#[cfg(all(test, unix))]
pub(super) mod tests {
    use std::cell::RefCell;

    type Hook = Box<dyn FnOnce(&str)>;
    thread_local! {
        static BEFORE_UNLINK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    /// Run `hook` once with the spill name just before `with_spill` unlinks it.
    pub(in crate::resident_diskann) fn set_before_unlink(hook: impl FnOnce(&str) + 'static) {
        BEFORE_UNLINK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    }

    pub(super) fn before_unlink(name: &str) {
        if let Some(hook) = BEFORE_UNLINK.with(|slot| slot.borrow_mut().take()) {
            hook(name);
        }
    }
}
