// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Source-held graph mappings share the ordinary Consumer file/lease closure.

use super::*;
use hawdb_storage::file_io::File;
use hawdb_vector_projection::diskann::{
    search_diskann_with_scratch, search_diskann_with_scratch_and_excluded, DiskAnnArtifactIdentity,
    DiskAnnDistanceScratch, DiskAnnRaBitQView, DiskAnnRead, DiskAnnScalarType,
    DiskAnnSearchOptions, DiskAnnSearchOutput, DiskAnnSearchScratch, FileDiskAnn,
};
use hawdb_vector_projection::{
    ProjectionError, ProjectionHit, ProjectionIdentity, ProjectionSearchReport,
};

#[cfg(test)]
thread_local! {
    pub(in crate::out_of_core) static RETRACTED_WINDOW_ANSWERS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    pub(in crate::out_of_core) static RETRACTED_EXCLUSION_SEARCHES: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    /// Distance comparisons of each pass: the window, then the exclusion walk.
    pub(in crate::out_of_core) static RETRACTED_PASS_COMPARISONS: std::cell::Cell<(usize, usize)> =
        const { std::cell::Cell::new((0, 0)) };
}

#[derive(Debug)]
pub(in crate::out_of_core) struct GraphProjection<R> {
    graph: FileDiskAnn<R>,
    identity: ProjectionIdentity,
    payload_bytes: u64,
    payload_checksum: u32,
    peak_build_bytes: usize,
    _memory: Option<ReaderMemory>,
}

pub(super) type Parameters = (
    hawdb_core::VectorDistance,
    usize,
    usize,
    u64,
    Option<(usize, usize, u64)>,
);

impl<R> GraphProjection<R> {
    pub(super) fn backend(&self) -> Result<hawdb_core::VectorIndexBackend> {
        let metadata = self.graph.metadata();
        let integer = |value| {
            u32::try_from(value)
                .map_err(|_| invalid("graph settings exceed canonical integer bounds"))
        };
        let milli = |value: f64| -> Result<u32> {
            let scaled = (value * 1000.0).round();
            if !scaled.is_finite()
                || scaled < 0.0
                || scaled > f64::from(u32::MAX)
                || scaled / 1000.0 != value
            {
                return Err(invalid(
                    "graph settings are not canonical integer-scaled values",
                ));
            }
            Ok(scaled as u32)
        };
        Ok(hawdb_core::VectorIndexBackend::DiskAnn {
            max_degree: integer(metadata.max_degree)?,
            build_beam: integer(metadata.build_beam)?,
            alpha_milli: milli(metadata.alpha)?,
            lsg: metadata
                .lsg
                .map(|value| -> Result<_> {
                    Ok(hawdb_core::VectorIndexLsg {
                        sample_size: integer(value.sample_size)?,
                        neighbors: integer(value.neighbors)?,
                        exponent_milli: milli(value.exponent)?,
                    })
                })
                .transpose()?,
        })
    }

    /// Float16 graphs take paths that filter by allowlist only, and the
    /// exclusion bitmap is indexed by vertex, so vertex `n` must be vector `n`.
    pub(super) fn supports_exclusion(&self) -> hawdb_vector_projection::Result<bool> {
        if self.is_float16() || !self.graph.ids_are_sorted() {
            return Ok(false);
        }
        let Some(last) = self.graph.len().checked_sub(1) else {
            return Ok(true);
        };
        // Sorted unique IDs from 0 to `len - 1` are exactly the vertex numbers.
        Ok(self.graph.id(0)? == 0 && self.graph.id(last as u32)? == last as u64)
    }

    /// The nearest live vertices. While most vertices are live, the graph is
    /// searched as it was built and retracted hits are dropped from the beam.
    /// The exclusion traversal instead expands every retracted vertex it meets
    /// whatever its distance, which reaches the whole graph once they connect,
    /// so it is kept for the cases the beam cannot answer.
    fn search_retracted(
        &self,
        query: &[f32],
        top_k: usize,
        retracted: Retracted<'_>,
        options: DiskAnnSearchOptions<'_>,
        scratch: &mut DiskAnnSearchScratch,
    ) -> hawdb_vector_projection::Result<DiskAnnSearchOutput> {
        let len = self.graph.len();
        let live = len.saturating_sub(retracted.count);
        let window = options.beam_width.min(len);
        // Survivors that are a small remainder come from the edge of the
        // window, which the search explores least: a cluster deleted around
        // the query would lose recall without running short.
        let enough = top_k.max(window / 2).min(live);
        // Do not search the window when even evenly spread retractions would
        // leave it short, as with a candidate count near the window.
        let expected = (window as u128 * live as u128 / len.max(1) as u128) as usize;
        let mut spent = None;
        if live >= retracted.count && expected >= enough {
            let mut output = search_diskann_with_scratch(
                &self.graph,
                query,
                window,
                None,
                DiskAnnSearchOptions {
                    // A distance bound from earlier layers ends a search early
                    // only while nearly every vertex can still be a result.
                    result_bound: options.result_bound.filter(|_| retracted.count <= len / 10),
                    ..options
                },
                scratch,
            )?;
            #[cfg(test)]
            RETRACTED_PASS_COMPARISONS.with(|passes| {
                let (window, walk) = passes.get();
                passes.set((window + output.report.distance_comparisons, walk));
            });
            output
                .hits
                .retain(|hit| !retracted.ordinals.contains(hit.id as usize));
            if output.hits.len() >= enough {
                output.hits.truncate(top_k);
                #[cfg(test)]
                RETRACTED_WINDOW_ANSWERS.with(|count| count.set(count.get() + 1));
                return Ok(output);
            }
            spent = Some(output.report);
        }
        #[cfg(test)]
        RETRACTED_EXCLUSION_SEARCHES.with(|count| count.set(count.get() + 1));
        let mut output = search_diskann_with_scratch_and_excluded(
            &self.graph,
            query,
            top_k,
            retracted.ordinals,
            options,
            scratch,
        )?;
        #[cfg(test)]
        RETRACTED_PASS_COMPARISONS.with(|passes| {
            let (window, walk) = passes.get();
            passes.set((window, walk + output.report.distance_comparisons));
        });
        if let Some(spent) = spent {
            // The window that could not answer was still read and scored.
            let report = &mut output.report;
            report.neighbor_reads += spent.neighbor_reads;
            report.visited_nodes += spent.visited_nodes;
            report.distance_comparisons += spent.distance_comparisons;
            report.expanded_nodes += spent.expanded_nodes;
            report.predicate_checks += spent.predicate_checks;
            report.id_lookup_steps += spent.id_lookup_steps;
        }
        Ok(output)
    }

    pub(super) fn is_float16(&self) -> bool {
        self.graph.metadata().scalar_type == DiskAnnScalarType::Float16
    }

    pub(super) fn metric(&self) -> hawdb_core::VectorDistance {
        self.graph.metadata().metric
    }

    pub(super) fn base_source(&self) -> hawdb_vector_projection::diskann::DiskAnnBaseSource {
        self.graph.base_source()
    }

    pub(in crate::out_of_core) fn read_embedding_by_id(
        &self,
        id: u64,
        out: &mut Vec<f32>,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> hawdb_vector_projection::Result<bool> {
        self.graph.read_embedding_by_id(id, out, task)
    }

    pub(in crate::out_of_core) fn open_resumable_cursor(
        &self,
        query: &[f32],
        allowed_ids: Option<Vec<u64>>,
        options: hawdb_vector_projection::diskann::DiskAnnResumableCursorOptions,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> hawdb_vector_projection::Result<hawdb_vector_projection::diskann::DiskAnnResumableCursor>
    {
        hawdb_vector_projection::diskann::DiskAnnResumableCursor::new(
            &self.graph,
            query,
            allowed_ids,
            options,
            task,
        )
    }

    pub(in crate::out_of_core) fn next_resumable_cursor_batch(
        &self,
        cursor: &mut hawdb_vector_projection::diskann::DiskAnnResumableCursor,
        expected_snapshot_identity: &str,
        batch_size: usize,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> hawdb_vector_projection::Result<hawdb_vector_projection::diskann::DiskAnnCursorBatch> {
        cursor.next_batch(&self.graph, expected_snapshot_identity, batch_size, task)
    }

    pub(super) fn release_pages(&self) {
        self.graph.release_pages();
    }

    pub(super) fn parameters(&self) -> Parameters {
        let metadata = self.graph.metadata();
        (
            metadata.metric,
            metadata.max_degree,
            metadata.build_beam,
            metadata.alpha.to_bits(),
            metadata
                .lsg
                .map(|value| (value.sample_size, value.neighbors, value.exponent.to_bits())),
        )
    }

    pub(super) fn manifest(&self) -> Manifest<'_> {
        let metadata = self.graph.metadata();
        Manifest {
            identity: &self.identity,
            algorithm: "diskann",
            format_version: 2,
            dimension: metadata.dimension,
            document_count: metadata.node_count,
            source_digest: u64::from_le_bytes(
                metadata.identity.source_digest[..8]
                    .try_into()
                    .expect("digest prefix"),
            ),
            payload_bytes: self.payload_bytes,
            payload_checksum: self.payload_checksum,
            bit_width: 0,
            transform_seed: 0,
            segment_count: 1,
            requested_segment_rows: metadata.node_count,
            admitted_segment_rows: metadata.node_count,
            configured_build_working_bytes: self.peak_build_bytes,
            peak_build_working_bytes: self.peak_build_bytes,
        }
    }

    pub(super) fn search(
        &self,
        query: &[f32],
        top_k: usize,
        options: ProjectionSearchOptions<'_>,
        walk: GraphWalk<'_>,
        search_scratch: &mut DiskAnnSearchScratch,
    ) -> hawdb_vector_projection::Result<ProjectionSearchOutput> {
        let GraphWalk {
            navigation_beam,
            result_bound,
            retracted,
        } = walk;
        // Validate explicit ISA requests, but report the shared Float64 distance
        // kernel actually used by graph traversal rather than a RaBitQ scanner.
        hawdb_vector_projection::select_scan_kernel(options.kernel)?;
        let kernel =
            match hawdb_core::vector::distance_kernel_name(self.graph.metric(), query.len()) {
                "avx2" => hawdb_vector_projection::ScanKernel::Avx2,
                "neon" => hawdb_vector_projection::ScanKernel::Neon,
                _ => hawdb_vector_projection::ScanKernel::Scalar,
            };
        let conversion_bytes = top_k
            .checked_mul(size_of::<ProjectionHit>())
            .ok_or_else(|| {
                ProjectionError::InvalidConfiguration("DiskANN result size overflow".into())
            })?;
        let max_working_bytes = options
            .max_working_bytes
            .checked_sub(conversion_bytes)
            .ok_or(ProjectionError::ResourceBudgetExceeded {
                required: conversion_bytes,
                available: options.max_working_bytes,
            })?;
        if self.graph.metadata().scalar_type == DiskAnnScalarType::Float16 {
            let coarse_linear_max_eligible = f16_coarse_linear_max_eligible();
            let doc_count = self.graph.len();
            let eligible = options
                .candidates
                .map_or(doc_count, |candidates| candidates.ids.len());
            if top_k > 0 && doc_count > 0 && eligible > 0 && eligible <= top_k {
                #[cfg(test)]
                F16_DIRECT_PREAD_CALLS.with(|count| count.set(count.get() + 1));
                let prepared = hawdb_core::vector::PreparedVectorQuery::new(query)
                    .map_err(|error| ProjectionError::InvalidVector(error.to_string()))?;
                let mut scratch = DiskAnnDistanceScratch::default();
                let mut hits = Vec::with_capacity(eligible);
                let mut pending = [0u32; 4];
                let mut pending_len = 0usize;
                let flush = |pending: &mut [u32; 4],
                             pending_len: &mut usize,
                             scratch: &mut DiskAnnDistanceScratch,
                             hits: &mut Vec<ProjectionHit>|
                 -> hawdb_vector_projection::Result<()> {
                    if *pending_len == 4 {
                        let distances = self.graph.distances_prepared_with_scratch(
                            &prepared,
                            *pending,
                            scratch,
                            options.task_context,
                        )?;
                        for (&ord, dist) in pending.iter().zip(distances) {
                            hits.push(ProjectionHit {
                                id: u64::from(ord),
                                score: projection_score(self.metric(), dist),
                            });
                        }
                    } else {
                        for &ord in &pending[..*pending_len] {
                            let dist = self.graph.distance_prepared_with_scratch(
                                &prepared,
                                ord,
                                scratch,
                                options.task_context,
                            )?;
                            hits.push(ProjectionHit {
                                id: u64::from(ord),
                                score: projection_score(self.metric(), dist),
                            });
                        }
                    }
                    *pending_len = 0;
                    Ok(())
                };
                if let Some(candidates) = options.candidates {
                    for &id in candidates.ids {
                        if (id as usize) < doc_count {
                            pending[pending_len] = id as u32;
                            pending_len += 1;
                            if pending_len == 4 {
                                flush(&mut pending, &mut pending_len, &mut scratch, &mut hits)?;
                            }
                        }
                    }
                } else {
                    for ordinal in 0..doc_count as u32 {
                        pending[pending_len] = ordinal;
                        pending_len += 1;
                        if pending_len == 4 {
                            flush(&mut pending, &mut pending_len, &mut scratch, &mut hits)?;
                        }
                    }
                }
                if pending_len != 0 {
                    flush(&mut pending, &mut pending_len, &mut scratch, &mut hits)?;
                }
                hits.sort_by(|left, right| {
                    right
                        .score
                        .total_cmp(&left.score)
                        .then_with(|| left.id.cmp(&right.id))
                });
                hits.truncate(top_k);
                let candidate_count = hits.len();
                return Ok(ProjectionSearchOutput {
                    hits,
                    report: ProjectionSearchReport {
                        metric: self.metric().into(),
                        kernel,
                        worker_count: 1,
                        segment_count: 1,
                        scanned_segment_count: 1,
                        document_count: doc_count,
                        scored_document_count: candidate_count,
                        filtered_document_count: doc_count.saturating_sub(candidate_count),
                        scanned_block_count: 0,
                        skipped_block_count: 0,
                        adaptive_exact_scan_count: 1,
                        payload_bytes_read: (candidate_count as u64)
                            .saturating_mul((query.len() as u64).saturating_mul(2)),
                        admitted_working_bytes: options.max_working_bytes,
                        candidate_count,
                        candidate_set_exact: options.candidates.map(|value| value.exact),
                    },
                });
            }
            if top_k > 0
                && doc_count > 0
                && eligible > top_k
                && eligible <= coarse_linear_max_eligible
            {
                #[cfg(test)]
                F16_COARSE_LINEAR_CALLS.with(|count| count.set(count.get() + 1));
                let coarse = self.graph.coarse_rabitq()?.ok_or_else(|| {
                    ProjectionError::CorruptArtifact(
                        "float16 DiskANN artifact is missing embedded RaBitQ coarse section".into(),
                    )
                })?;
                let coarse_options =
                    options.with_max_parallelism(std::num::NonZeroUsize::new(1).expect("nonzero"));
                return coarse.search(query, top_k, coarse_options);
            }
            #[cfg(test)]
            F16_GRAPH_TRAVERSAL_CALLS.with(|count| count.set(count.get() + 1));
            let view = DiskAnnRaBitQView::new(&self.graph, query)?;
            let output = search_diskann_with_scratch(
                &view,
                query,
                top_k,
                options.candidates,
                DiskAnnSearchOptions {
                    beam_width: top_k.max(navigation_beam),
                    max_working_bytes,
                    task: options.task_context,
                    // Approximate RaBitQ distances do not obey exact bounds; f16 rerank follows.
                    result_bound: None,
                    ..Default::default()
                },
                search_scratch,
            )?;
            let report = output.report;
            let payload_bytes_read = (report.visited_nodes as u64)
                .saturating_mul(8)
                .saturating_add((report.id_lookup_steps as u64).saturating_mul(8))
                .saturating_add((report.neighbor_reads as u64).saturating_mul(4))
                .saturating_add((report.expanded_nodes as u64).saturating_mul(4));
            let candidate_count = output.hits.len();
            return Ok(ProjectionSearchOutput {
                hits: output
                    .hits
                    .into_iter()
                    .map(|hit| ProjectionHit {
                        id: hit.id,
                        score: projection_score(self.metric(), hit.distance),
                    })
                    .collect(),
                report: ProjectionSearchReport {
                    metric: self.metric().into(),
                    kernel,
                    worker_count: 1,
                    segment_count: 1,
                    scanned_segment_count: usize::from(report.visited_nodes != 0),
                    document_count: self.graph.len(),
                    scored_document_count: report.distance_comparisons,
                    filtered_document_count: report.bridge_nodes,
                    scanned_block_count: report.expanded_nodes,
                    skipped_block_count: 0,
                    adaptive_exact_scan_count: usize::from(report.adaptive_exact_scan),
                    payload_bytes_read,
                    admitted_working_bytes: options.max_working_bytes,
                    candidate_count,
                    candidate_set_exact: options.candidates.map(|value| value.exact),
                },
            });
        }
        let search_options = DiskAnnSearchOptions {
            beam_width: top_k.max(navigation_beam),
            max_working_bytes,
            task: options.task_context,
            result_bound,
            ..Default::default()
        };
        let output = match retracted {
            Some(retracted) => {
                self.search_retracted(query, top_k, retracted, search_options, search_scratch)?
            }
            None => search_diskann_with_scratch(
                &self.graph,
                query,
                top_k,
                options.candidates,
                search_options,
                search_scratch,
            )?,
        };
        let report = output.report;
        let payload_bytes_read = (report.visited_nodes as u64)
            .saturating_mul(8)
            .saturating_add((report.id_lookup_steps as u64).saturating_mul(8))
            .saturating_add((report.neighbor_reads as u64).saturating_mul(4))
            .saturating_add((report.expanded_nodes as u64).saturating_mul(4))
            .saturating_add(
                (report.distance_comparisons as u64).saturating_mul(
                    (self.graph.dimension() as u64)
                        .saturating_mul(8)
                        .saturating_add(4),
                ),
            );
        let candidate_count = output.hits.len();
        Ok(ProjectionSearchOutput {
            hits: output
                .hits
                .into_iter()
                .map(|hit| ProjectionHit {
                    id: hit.id,
                    score: projection_score(self.metric(), hit.distance),
                })
                .collect(),
            report: ProjectionSearchReport {
                metric: self.metric().into(),
                kernel,
                worker_count: 1,
                segment_count: 1,
                scanned_segment_count: usize::from(report.visited_nodes != 0),
                document_count: self.graph.len(),
                scored_document_count: report.distance_comparisons,
                filtered_document_count: report.bridge_nodes,
                scanned_block_count: report.expanded_nodes,
                skipped_block_count: 0,
                adaptive_exact_scan_count: usize::from(report.adaptive_exact_scan),
                payload_bytes_read,
                admitted_working_bytes: options.max_working_bytes,
                candidate_count,
                candidate_set_exact: options.candidates.map(|value| value.exact),
            },
        })
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn open(
    root: &Path,
    active: &SearchOutOfCoreManifestBody,
    manifest: &SearchOutOfCoreSegmentManifest,
    admission: Option<&ReadAdmission<'_>>,
    max_read_bytes: u64,
    captured_file: Option<File>,
    lazy_verify: bool,
) -> Result<Projection> {
    let expected = DiskAnnArtifactIdentity {
        binding_digest: super::embedding_identity_digest(
            active.embedding_model.as_deref(),
            active.embedding_version.as_deref(),
            active.embedding_dimension,
            admission.map(|value| value.task),
        )?,
        source_digest: manifest
            .diskann_source_digest
            .ok_or_else(|| invalid("missing graph source digest"))?,
        source_epoch: manifest.source_graph_commit_epoch.unwrap_or(0),
        generation: manifest.generation,
    };
    let name = manifest
        .rabitq_artifact_file
        .as_deref()
        .ok_or_else(|| invalid("missing graph file"))?;
    let length = manifest
        .rabitq_artifact_len
        .ok_or_else(|| invalid("missing graph length"))?;
    let checksum = manifest
        .rabitq_artifact_checksum
        .ok_or_else(|| invalid("missing graph checksum"))?;
    let identity_bytes = size_of::<GraphProjection<ReaderMemory>>()
        .checked_add(active.embedding_model.as_ref().map_or(0, String::len))
        .and_then(|bytes| {
            bytes.checked_add(active.embedding_version.as_ref().map_or(0, String::len))
        })
        .ok_or_else(|| invalid("graph identity capacity overflow"))?;
    let identity_memory = admission
        .map(|value| value.retained(identity_bytes))
        .transpose()?;
    let identity = ProjectionIdentity {
        generation: manifest.generation,
        source_epoch: manifest.source_graph_commit_epoch,
        embedding_model: active.embedding_model.clone(),
        embedding_version: active.embedding_version.clone(),
    };
    let peak_build_bytes = manifest
        .rabitq_peak_build_working_bytes
        .ok_or_else(|| invalid("missing graph build envelope"))?;
    let projection = if let Some(admission) = admission {
        if admission.is_synchronous() && captured_file.is_none() {
            return Err(invalid(
                "synchronous graph mapping requires a source-held file",
            ));
        }
        let path = OwnedPath::join(root, Path::new(name), admission.memory, admission.task)?;
        let captured_none = captured_file.is_none();
        let file = match captured_file {
            Some(file) => super::validate_captured_vector_file(
                file,
                manifest.objects.rabitq.map(|object| object.reference()),
                length,
                checksum,
                admission,
                max_read_bytes,
            )?,
            None if lazy_verify => admission.open_bound_length(&path, length, max_read_bytes)?,
            None => admission.visit_bound(&path, length, checksum, max_read_bytes, |_| Ok(()))?,
        };
        let file = admission.pin_bound_file(file, length, max_read_bytes)?;
        let graph = if lazy_verify && captured_none {
            FileDiskAnn::open_lazy_admitted_file(file, expected, admission)
        } else {
            FileDiskAnn::open_admitted_file(file, expected, admission)
        }
        .map_err(vector_projection_error)?;
        validate(active, manifest, &graph, Some(admission))?;
        Projection::AdmittedDiskAnn(Box::new(GraphProjection {
            graph,
            identity,
            payload_bytes: length.saturating_sub(156),
            payload_checksum: manifest.rabitq_payload_checksum.unwrap_or(0),
            peak_build_bytes,
            _memory: identity_memory,
        }))
    } else {
        let graph = match captured_file {
            Some(file) => FileDiskAnn::open_file(file, expected),
            None if lazy_verify => {
                let file = File::open(root.join(name))?;
                if file.metadata()?.len() != length {
                    return Err(invalid("graph artifact length differs from its manifest"));
                }
                FileDiskAnn::open_lazy_file(file, expected)
            }
            None => {
                super::super::verify_rabitq_artifact(root, manifest)?;
                FileDiskAnn::open_file(File::open(root.join(name))?, expected)
            }
        }
        .map_err(vector_projection_error)?;
        validate(active, manifest, &graph, None)?;
        Projection::DiskAnn(Box::new(GraphProjection {
            graph,
            identity,
            payload_bytes: length.saturating_sub(156),
            payload_checksum: manifest.rabitq_payload_checksum.unwrap_or(0),
            peak_build_bytes,
            _memory: identity_memory,
        }))
    };
    Ok(projection)
}

fn validate<R>(
    active: &SearchOutOfCoreManifestBody,
    segment: &SearchOutOfCoreSegmentManifest,
    graph: &FileDiskAnn<R>,
    admission: Option<&ReadAdmission<'_>>,
) -> Result<()> {
    let metadata = graph.metadata();
    if Some(metadata.dimension) != active.embedding_dimension
        || Some(metadata.node_count) != segment.rabitq_vector_document_count
        || segment.rabitq_source_digest
            != Some(u64::from_le_bytes(
                metadata.identity.source_digest[..8]
                    .try_into()
                    .expect("digest prefix"),
            ))
    {
        return Err(invalid(
            "graph shape or source digest differs from its manifest",
        ));
    }
    let definition = active
        .vector_index_binding
        .as_deref()
        .map(crate::vector_index::decode)
        .transpose()?;
    if metadata.metric != active.vector_scoring.metric(definition.as_ref()) {
        return Err(invalid(
            "graph metric differs from the projection scoring policy",
        ));
    }
    if let Some(encoded) = &active.vector_index_binding {
        let _scratch = admission
            .map(|value| {
                value.scratch(hawdb_core::vector_index::MAX_VECTOR_INDEX_DESCRIPTOR_BYTES * 2)
            })
            .transpose()?;
        let definition = crate::vector_index::decode(encoded)?;
        let expected = crate::vector_index::diskann_build_config(definition.backend(), usize::MAX)
            .ok_or_else(|| invalid("graph artifact has a different bound backend"))?;
        if metadata.dimension != definition.dimension().get() as usize
            || metadata.metric != definition.distance()
            || metadata.max_degree != expected.max_degree
            || metadata.build_beam != expected.build_beam
            || metadata.alpha != expected.alpha
            || metadata.lsg != expected.lsg
        {
            return Err(invalid("graph settings differ from the bound definition"));
        }
    }
    Ok(())
}

fn invalid(message: &str) -> HawDBError {
    HawDBError::StorageIntegrity(format!("search DiskANN: {message}"))
}

const DEFAULT_F16_COARSE_LINEAR_MAX_ELIGIBLE: usize = 65_536;

#[cfg(test)]
std::thread_local! {
    static F16_COARSE_LINEAR_MAX_ELIGIBLE_OVERRIDE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    static F16_DIRECT_PREAD_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static F16_COARSE_LINEAR_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static F16_GRAPH_TRAVERSAL_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn f16_coarse_linear_max_eligible() -> usize {
    #[cfg(test)]
    if let Some(limit) = F16_COARSE_LINEAR_MAX_ELIGIBLE_OVERRIDE.with(|slot| slot.get()) {
        return limit;
    }
    DEFAULT_F16_COARSE_LINEAR_MAX_ELIGIBLE
}

#[cfg(test)]
pub(in crate::out_of_core) struct F16CoarseLimitGuard(Option<usize>);

#[cfg(test)]
impl Drop for F16CoarseLimitGuard {
    fn drop(&mut self) {
        F16_COARSE_LINEAR_MAX_ELIGIBLE_OVERRIDE.with(|slot| slot.set(self.0));
    }
}

#[cfg(test)]
pub(in crate::out_of_core) fn override_f16_coarse_linear_max_eligible_for_tests(
    limit: usize,
) -> F16CoarseLimitGuard {
    reset_f16_tier_calls_for_tests();
    let previous = F16_COARSE_LINEAR_MAX_ELIGIBLE_OVERRIDE.with(|slot| slot.replace(Some(limit)));
    F16CoarseLimitGuard(previous)
}

#[cfg(test)]
pub(in crate::out_of_core) fn reset_f16_tier_calls_for_tests() {
    F16_DIRECT_PREAD_CALLS.with(|count| count.set(0));
    F16_COARSE_LINEAR_CALLS.with(|count| count.set(0));
    F16_GRAPH_TRAVERSAL_CALLS.with(|count| count.set(0));
}

#[cfg(test)]
pub(in crate::out_of_core) fn f16_tier_calls_for_tests() -> (usize, usize, usize) {
    (
        F16_DIRECT_PREAD_CALLS.with(|count| count.get()),
        F16_COARSE_LINEAR_CALLS.with(|count| count.get()),
        F16_GRAPH_TRAVERSAL_CALLS.with(|count| count.get()),
    )
}
