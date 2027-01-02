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

use super::super::{
    SearchOutOfCoreLayoutBody, SearchOutOfCoreManifestBody, SearchOutOfCoreSegmentManifest,
    MAX_OUT_OF_CORE_MANIFEST_BYTES, OUT_OF_CORE_FORMAT, OUT_OF_CORE_MANIFEST_FILE,
};
use super::{
    artifact_name::Name, VectorGenerationArtifact, STAGE_METADATA_FILE, STAGE_VECTOR_FILE,
};
use crate::build_control::json;
use crate::build_memory::BuildMemory;
use crate::error::{HawDBError, Result};
use crate::lexical_projection::{DocumentsDigest, MANIFEST_FILE as LEXICAL_MANIFEST_FILE};
use crate::{SearchEmbeddingManifest, SEARCH_SEGMENT_DESCRIPTOR_FILE, SEARCH_SEGMENT_PAYLOAD_FILE};
use hawdb_core::RuntimeTaskContext;
use std::path::Path;

use super::io::GenerationIo;

#[derive(Debug)]
pub(super) struct CompactionMutationRewrite {
    pub(super) entries: Vec<crate::out_of_core::mutation_run::SearchMutationRunEntry>,
    pub(super) analyzer_digest: u64,
    pub(super) max_run_bytes: u64,
    pub(super) reopen_budget: crate::out_of_core::mutation_run::MutationRunBudget,
    pub(super) _memory: hawdb_executor::QueryMemoryLease,
}

#[derive(Debug)]
pub(super) enum ActiveManifestUpdate {
    Mutate {
        expected_generation: u64,
    },
    Append {
        expected_generation: u64,
    },
    Compact {
        expected_generation: u64,
        first_segment_id: u64,
        last_segment_id: u64,
        segment_count: usize,
        selected_segment_ids: Vec<u64>,
        expected_mutation_run_generations: Vec<u64>,
        target_level: u32,
        expected_document_count: usize,
        expected_documents_digest: u64,
        mutation_rewrite: Option<CompactionMutationRewrite>,
    },
}

pub(super) struct PreencodedMutation {
    file: Name,
    len: u64,
    checksum: u64,
    reference: hawdb_storage::immutable_object::ObjectReference,
    encoded: json::EncodedManifest,
}

pub(super) struct PresealedStage {
    descriptor_file: Name,
    payload_file: Name,
    metadata_payload_file: Name,
    vector_payload_file: Name,
    layout_file: Name,
    lexical_manifest_file: Name,
    descriptor_seal: super::io::ArtifactSeal,
    descriptor_checksum: u64,
    payload_seal: super::io::ArtifactSeal,
    metadata_seal: super::io::ArtifactSeal,
    vector_seal: super::io::ArtifactSeal,
    lexical_manifest_seal: super::io::ArtifactSeal,
    lexical_manifest_checksum: u64,
    lexical_artifact_seal: super::io::ArtifactSeal,
    rabitq_seal: Option<super::io::ArtifactSeal>,
    layout_len: u64,
    layout_checksum: u64,
    layout_reference: hawdb_storage::immutable_object::ObjectReference,
    layout_bytes: json::EncodedManifest,
    preencoded_mutation: Option<(u64, Option<PreencodedMutation>)>,
}

pub(super) struct PublishGenerationInput<'a> {
    pub(super) root: &'a Path,
    pub(super) stage: &'a Path,
    pub(super) resident_snapshot: Option<super::super::ResidentSnapshot>,
    pub(super) resident_snapshot_absent: bool,
    pub(super) generation: u64,
    pub(super) document_count: usize,
    pub(super) documents_digest: u64,
    pub(super) active_manifest_update: Option<&'a ActiveManifestUpdate>,
    pub(super) active_manifest: Option<super::discovery::ActiveManifest>,
    pub(super) mutations: Option<&'a super::delta::mutation::Prepared>,
    pub(super) source_graph_commit_epoch: Option<u64>,
    pub(super) import_source_graph_commit_epoch: Option<u64>,
    pub(super) embedding_manifest: Option<&'a SearchEmbeddingManifest>,
    pub(super) vector_index_descriptor: Option<&'a hawdb_core::VectorIndexDescriptor>,
    pub(super) vector_scoring: crate::SearchVectorScoring,
    pub(super) embedding_dimension: Option<usize>,
    pub(super) layout: &'a SearchOutOfCoreLayoutBody,
    pub(super) descriptor_version: Option<u16>,
    pub(super) lexical_artifact_name: &'a str,
    pub(super) rabitq: Option<&'a VectorGenerationArtifact>,
    pub(super) payload_bytes: u64,
    pub(super) metadata_payload_bytes: u64,
    pub(super) vector_payload_bytes: u64,
    pub(super) max_generation_bytes: u64,
    pub(super) storage_format: super::super::SearchOutOfCoreStorageFormat,
    pub(super) vector_quantization: crate::out_of_core::SearchVectorQuantizationMode,
    pub(super) lexical_analyzer_mode: crate::SearchLexicalAnalyzerMode,
    pub(super) analyzer_language: Option<crate::SearchLanguage>,
    pub(super) compound_splitting: bool,
    pub(super) min_reader_version_floor: Option<u16>,
}

pub(crate) struct PublishedCleanupHint {
    pub(crate) generations: super::super::PublishedArtifactGenerations,
    pub(crate) has_resident_snapshot: bool,
    pub(crate) resident_snapshot_absent: bool,
}

pub(super) struct PublishedGeneration {
    pub(super) generation: u64,
    pub(super) content_published: bool,
    pub(super) lexical_generation: u64,
    pub(super) source_graph_commit_epoch: Option<u64>,
    pub(super) manifest_bytes: u64,
    pub(super) generation_bytes: u64,
    pub(super) document_count: usize,
    pub(super) documents_digest: u64,
    pub(super) cleanup_hint: PublishedCleanupHint,
}

// Dependency installation is separate from selecting a visible closure. This
// internal value alone owns neither publication exclusion nor cleanup custody;
// a future consumer-installed token must retain both before exposing the split.
pub(super) struct InstalledGeneration {
    head: json::EncodedManifest,
    publication: PublishedGeneration,
}

impl InstalledGeneration {
    fn publish(
        self,
        root: &Path,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<PublishedGeneration> {
        let io = GenerationIo::new(memory, task);
        // Keep the closure being replaced reachable as the previous
        // generation before the new selector takes its place.
        crate::out_of_core::recovery::retain_previous_selector(root, &self.head.bytes);
        io.write(
            &io.path(root, Path::new(OUT_OF_CORE_MANIFEST_FILE))?,
            &self.head.bytes,
        )?;
        Ok(self.publication)
    }
}

pub(super) struct InstalledPartitionSegment {
    pub(super) segment: SearchOutOfCoreSegmentManifest,
    pub(super) content_bytes: u64,
}

/// Seals a single partition's stage artifacts, hard-links them into the
/// writer's private staging directory under unique `generation`-suffixed names,
/// and verifies every installed artifact without touching any shared manifest.
///
/// Safe to invoke concurrently from multiple partition workers because every
/// output filename embeds its unique `generation` (#3079).
pub(super) fn install_partition_segment(
    input: PublishGenerationInput<'_>,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<InstalledPartitionSegment> {
    let io = GenerationIo::new(memory, task);
    let stage_generation = input.generation;
    let presealed = preseal_stage(
        input.stage,
        stage_generation,
        input.layout,
        input.lexical_artifact_name,
        input.rabitq,
        input.payload_bytes,
        input.metadata_payload_bytes,
        input.vector_payload_bytes,
        None,
        None,
        memory,
        task,
    )?;
    let PresealedStage {
        descriptor_file,
        payload_file,
        metadata_payload_file,
        vector_payload_file,
        layout_file,
        lexical_manifest_file,
        descriptor_seal,
        descriptor_checksum,
        payload_seal,
        metadata_seal,
        vector_seal,
        lexical_manifest_seal,
        lexical_manifest_checksum,
        lexical_artifact_seal,
        rabitq_seal,
        layout_len,
        layout_checksum,
        layout_reference,
        layout_bytes,
        preencoded_mutation: _,
    } = presealed;
    let descriptor_len = descriptor_seal.length;
    let payload_len = payload_seal.length;
    let metadata_payload_len = metadata_seal.length;
    let vector_payload_len = vector_seal.length;
    let lexical_manifest_len = lexical_manifest_seal.length;
    let lexical_artifact_len = lexical_artifact_seal.length;

    let descriptor_source = io.path(input.stage, Path::new(SEARCH_SEGMENT_DESCRIPTOR_FILE))?;
    let payload_source = io.path(input.stage, Path::new(SEARCH_SEGMENT_PAYLOAD_FILE))?;
    let metadata_source = io.path(input.stage, Path::new(STAGE_METADATA_FILE))?;
    let vector_source = io.path(input.stage, Path::new(STAGE_VECTOR_FILE))?;
    let lexical_artifact_source = io.path(input.stage, Path::new(input.lexical_artifact_name))?;
    let lexical_manifest_source = io.path(input.stage, Path::new(LEXICAL_MANIFEST_FILE))?;

    let objects = super::super::SegmentObjects {
        lexical_generation: match super::super::artifact_key::ArtifactKey::from_file_name(
            input.lexical_artifact_name,
        ) {
            Some(super::super::artifact_key::ArtifactKey::Lexical(generation)) => generation,
            _ => {
                return Err(HawDBError::StorageIntegrity(
                    "invalid staged lexical name".into(),
                ))
            }
        },
        descriptor: super::super::ArtifactObject::from_reference(descriptor_seal.reference)?,
        payload: super::super::ArtifactObject::from_reference(payload_seal.reference)?,
        metadata: super::super::ArtifactObject::from_reference(metadata_seal.reference)?,
        vector: super::super::ArtifactObject::from_reference(vector_seal.reference)?,
        layout: super::super::ArtifactObject::from_reference(layout_reference)?,
        lexical_manifest: super::super::ArtifactObject::from_reference(
            lexical_manifest_seal.reference,
        )?,
        lexical_payload: super::super::ArtifactObject::from_reference(
            lexical_artifact_seal.reference,
        )?,
        rabitq: rabitq_seal
            .map(|seal| super::super::ArtifactObject::from_reference(seal.reference))
            .transpose()?,
    };
    let segment = SearchOutOfCoreSegmentManifest {
        objects,
        segment_id: 0,
        level: 0,
        generation: stage_generation,
        descriptor_file: descriptor_file.as_str().to_string(),
        descriptor_len,
        descriptor_checksum,
        payload_file: payload_file.as_str().to_string(),
        payload_len,
        metadata_payload_file: metadata_payload_file.as_str().to_string(),
        metadata_payload_len,
        vector_payload_file: vector_payload_file.as_str().to_string(),
        vector_payload_len,
        layout_file: layout_file.as_str().to_string(),
        layout_len,
        layout_checksum,
        lexical_manifest_file: lexical_manifest_file.as_str().to_string(),
        lexical_manifest_len,
        lexical_manifest_checksum,
        rabitq_artifact_file: input
            .rabitq
            .map(|artifact| artifact.file_name.as_str().to_string()),
        rabitq_artifact_len: input.rabitq.map(|artifact| artifact.artifact_bytes),
        rabitq_artifact_checksum: input.rabitq.map(|artifact| artifact.artifact_checksum),
        rabitq_source_digest: input.rabitq.map(|artifact| artifact.source_digest),
        diskann_source_digest: input
            .rabitq
            .and_then(|artifact| artifact.diskann_source_digest),
        rabitq_vector_document_count: input.rabitq.map(|artifact| artifact.document_count),
        rabitq_payload_checksum: input.rabitq.map(|artifact| artifact.payload_checksum),
        rabitq_peak_build_working_bytes: input
            .rabitq
            .map(|artifact| artifact.peak_build_working_bytes),
        document_count: input.document_count,
        documents_digest: input.documents_digest,
        source_graph_commit_epoch: input.source_graph_commit_epoch,
        descriptor_version: input.descriptor_version,
        content_encoding: super::super::content_blocks::written_content_encoding(),
        metadata_encoding: input.storage_format.metadata_encoding(),
        vector_storage: input.storage_format.vector_storage_mode(),
        vector_quantization: input.vector_quantization,
    };
    let content_bytes = [
        descriptor_len,
        payload_len,
        metadata_payload_len,
        vector_payload_len,
        layout_len,
        lexical_manifest_len,
        lexical_artifact_len,
        input.rabitq.map_or(0, |artifact| artifact.artifact_bytes),
    ]
    .into_iter()
    .try_fold(0u64, |total, bytes| total.checked_add(bytes))
    .ok_or_else(|| HawDBError::Storage("search partition size overflow".to_string()))?;

    io.link_no_dir_sync(
        &descriptor_source,
        &io.path(input.root, descriptor_file.as_ref())?,
    )?;
    io.link_no_dir_sync(
        &payload_source,
        &io.path(input.root, payload_file.as_ref())?,
    )?;
    io.link_no_dir_sync(
        &metadata_source,
        &io.path(input.root, metadata_payload_file.as_ref())?,
    )?;
    io.link_no_dir_sync(
        &vector_source,
        &io.path(input.root, vector_payload_file.as_ref())?,
    )?;
    io.link_no_dir_sync(
        &lexical_artifact_source,
        &io.path(input.root, Path::new(input.lexical_artifact_name))?,
    )?;
    if let Some(rabitq) = input.rabitq {
        io.link_no_dir_sync(
            &io.path(input.stage, rabitq.file_name.as_ref())?,
            &io.path(input.root, rabitq.file_name.as_ref())?,
        )?;
    }
    io.link_no_dir_sync(
        &lexical_manifest_source,
        &io.path(input.root, lexical_manifest_file.as_ref())?,
    )?;
    io.write_no_dir_sync(
        &io.path(input.root, layout_file.as_ref())?,
        &layout_bytes.bytes,
    )?;

    #[cfg(test)]
    let after_install_ran = AFTER_CONTENT_INSTALL.with(|hook| {
        let callback = hook.borrow_mut().take();
        if let Some(callback) = callback {
            callback(input.root);
            true
        } else {
            false
        }
    });
    #[cfg(not(test))]
    let after_install_ran = false;
    let allow_cached = !after_install_ran;

    io.verify_artifact_or_cached(
        &io.path(input.root, descriptor_file.as_ref())?,
        descriptor_len,
        objects.descriptor,
        Some(descriptor_checksum),
        "descriptor",
        allow_cached,
    )?;
    if let Some(rabitq) = input.rabitq {
        io.verify_artifact_or_cached(
            &io.path(input.root, rabitq.file_name.as_ref())?,
            rabitq.artifact_bytes,
            objects.rabitq.expect("validated vector reference"),
            Some(rabitq.artifact_checksum),
            "RaBitQ artifact",
            allow_cached,
        )?;
    }
    io.verify_seal_or_cached(
        &io.path(input.root, payload_file.as_ref())?,
        payload_seal,
        "document payload",
        allow_cached,
    )?;
    io.verify_seal_or_cached(
        &io.path(input.root, metadata_payload_file.as_ref())?,
        metadata_seal,
        "metadata payload",
        allow_cached,
    )?;
    io.verify_seal_or_cached(
        &io.path(input.root, vector_payload_file.as_ref())?,
        vector_seal,
        "vector payload",
        allow_cached,
    )?;
    io.verify_artifact_or_cached(
        &io.path(input.root, lexical_manifest_file.as_ref())?,
        lexical_manifest_len,
        objects.lexical_manifest,
        Some(lexical_manifest_checksum),
        "lexical manifest",
        allow_cached,
    )?;
    io.verify_seal_or_cached(
        &io.path(input.root, Path::new(input.lexical_artifact_name))?,
        lexical_artifact_seal,
        "lexical artifact",
        allow_cached,
    )?;
    io.verify_object(&io.path(input.root, layout_file.as_ref())?, objects.layout)?;

    Ok(InstalledPartitionSegment {
        segment,
        content_bytes,
    })
}

pub(super) fn publish_generation(
    input: PublishGenerationInput<'_>,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<PublishedGeneration> {
    let root = input.root;
    install_generation(input, None, memory, task)?.publish(root, memory, task)
}

pub(super) fn publish_presealed_generation(
    input: PublishGenerationInput<'_>,
    presealed: PresealedStage,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<PublishedGeneration> {
    let root = input.root;
    install_generation(input, Some(presealed), memory, task)?.publish(root, memory, task)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn preseal_stage(
    stage: &Path,
    generation: u64,
    layout: &SearchOutOfCoreLayoutBody,
    lexical_artifact_name: &str,
    rabitq: Option<&VectorGenerationArtifact>,
    payload_bytes: u64,
    metadata_payload_bytes: u64,
    vector_payload_bytes: u64,
    mutations: Option<&super::delta::mutation::Prepared>,
    active_manifest_update: Option<&ActiveManifestUpdate>,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<PresealedStage> {
    let io = GenerationIo::new(memory, task);
    let descriptor_file = Name::generated("search_projection_segments.", generation, memory, task)?;
    let payload_file = Name::generated(
        "search_projection_segment_payloads.",
        generation,
        memory,
        task,
    )?;
    let metadata_payload_file = Name::generated(
        "search_projection_metadata_payloads.",
        generation,
        memory,
        task,
    )?;
    let vector_payload_file = Name::generated(
        "search_projection_vector_payloads.",
        generation,
        memory,
        task,
    )?;
    let layout_file = Name::generated(
        "search_projection_out_of_core_layout.",
        generation,
        memory,
        task,
    )?;
    let lexical_manifest_file =
        Name::generated("search_lexical.manifest.", generation, memory, task)?;

    let descriptor_source = io.path(stage, Path::new(SEARCH_SEGMENT_DESCRIPTOR_FILE))?;
    let payload_source = io.path(stage, Path::new(SEARCH_SEGMENT_PAYLOAD_FILE))?;
    let metadata_source = io.path(stage, Path::new(STAGE_METADATA_FILE))?;
    let vector_source = io.path(stage, Path::new(STAGE_VECTOR_FILE))?;
    let lexical_artifact_source = io.path(stage, Path::new(lexical_artifact_name))?;
    let lexical_manifest_source = io.path(stage, Path::new(LEXICAL_MANIFEST_FILE))?;
    let (descriptor_seal, descriptor_checksum) = io.seal_with_checksum(&descriptor_source)?;
    let payload_seal = io.seal(&payload_source)?;
    let metadata_seal = io.seal(&metadata_source)?;
    let vector_seal = io.seal(&vector_source)?;
    for (name, actual, expected) in [
        ("document", payload_seal.length, payload_bytes),
        ("metadata", metadata_seal.length, metadata_payload_bytes),
        ("vector", vector_seal.length, vector_payload_bytes),
    ] {
        if actual != expected {
            return Err(HawDBError::Storage(format!(
                "staged search generation {name} payload length {actual} does not match {expected}"
            )));
        }
    }
    let (lexical_manifest_seal, lexical_manifest_checksum) =
        io.seal_with_checksum(&lexical_manifest_source)?;
    let lexical_artifact_seal = io.seal(&lexical_artifact_source)?;
    let rabitq_seal = rabitq
        .map(|artifact| -> Result<_> {
            let seal = io.seal(&io.path(stage, artifact.file_name.as_ref())?)?;
            #[cfg(feature = "vector-search")]
            super::super::vector_reader::remember_vector_checksum(
                seal.reference,
                artifact.artifact_checksum,
            );
            Ok(seal)
        })
        .transpose()?;
    let prepared_layout = json::prepare(layout, u64::MAX, Some(task), "search out-of-core layout")?;
    let layout_len = prepared_layout.len() as u64;
    let layout_checksum = prepared_layout.checksum();
    let layout_reference = prepared_layout.artifact_reference(task)?;
    let layout_bytes = prepared_layout.encode(memory, task)?;

    let preencoded_mutation = if mutations.is_some()
        || matches!(
            active_manifest_update,
            Some(ActiveManifestUpdate::Compact {
                mutation_rewrite: Some(_),
                ..
            })
        ) {
        Some((
            generation,
            preencode_mutation_body(generation, mutations, active_manifest_update, memory, task)?,
        ))
    } else {
        None
    };

    Ok(PresealedStage {
        descriptor_file,
        payload_file,
        metadata_payload_file,
        vector_payload_file,
        layout_file,
        lexical_manifest_file,
        descriptor_seal,
        descriptor_checksum,
        payload_seal,
        metadata_seal,
        vector_seal,
        lexical_manifest_seal,
        lexical_manifest_checksum,
        lexical_artifact_seal,
        rabitq_seal,
        layout_len,
        layout_checksum,
        layout_reference,
        layout_bytes,
        preencoded_mutation,
    })
}

fn preencode_mutation_body(
    generation: u64,
    mutations: Option<&super::delta::mutation::Prepared>,
    active_manifest_update: Option<&ActiveManifestUpdate>,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<Option<PreencodedMutation>> {
    let compaction_rewrite = match active_manifest_update {
        Some(ActiveManifestUpdate::Compact {
            mutation_rewrite, ..
        }) => mutation_rewrite.as_ref(),
        _ => None,
    };
    let mutation_entries = mutations
        .map(|mutation| mutation.entries.as_slice())
        .or_else(|| compaction_rewrite.map(|rewrite| rewrite.entries.as_slice()));
    let mutation_analyzer_digest = mutations
        .map(|mutation| mutation.analyzer_digest)
        .or_else(|| compaction_rewrite.map(|rewrite| rewrite.analyzer_digest));
    let mutation_max_run_bytes = mutations
        .map(|mutation| mutation.max_run_bytes)
        .or_else(|| compaction_rewrite.map(|rewrite| rewrite.max_run_bytes));
    if mutation_entries.is_some()
        && (mutation_analyzer_digest.is_none() || mutation_max_run_bytes.is_none())
    {
        return Err(HawDBError::Storage(
            "mutation publication is missing its encoding policy".into(),
        ));
    }
    let mutation_analyzer_digest = mutation_analyzer_digest.unwrap_or_default();
    let mutation_max_run_bytes = mutation_max_run_bytes.unwrap_or_default();
    let reopen_budget = mutations
        .map(|mutation| &mutation.reopen_budget)
        .or_else(|| compaction_rewrite.map(|rewrite| &rewrite.reopen_budget));
    if let (Some(budget), Some(entries)) = (reopen_budget, mutation_entries) {
        budget.admit_entries(entries)?;
    }
    let Some(entries) = mutation_entries.filter(|entries| !entries.is_empty()) else {
        return Ok(None);
    };
    #[derive(serde::Serialize)]
    struct MutationBody<'a> {
        format: &'static str,
        generation: u64,
        analyzer_digest: u64,
        entries: &'a [crate::out_of_core::mutation_run::SearchMutationRunEntry],
    }
    let file = Name::generated("search_projection_mutation_run.", generation, memory, task)?;
    let body = MutationBody {
        format: crate::out_of_core::mutation_run::MUTATION_RUN_FORMAT,
        generation,
        analyzer_digest: mutation_analyzer_digest,
        entries,
    };
    let prepared = json::prepare(
        &body,
        mutation_max_run_bytes,
        Some(task),
        "search mutation run",
    )?;
    let len = prepared.len() as u64;
    let checksum = prepared.checksum();
    let reference = prepared.artifact_reference(task)?;
    let encoded = prepared.encode(memory, task)?;
    Ok(Some(PreencodedMutation {
        file,
        len,
        checksum,
        reference,
        encoded,
    }))
}

pub(super) fn install_generation(
    input: PublishGenerationInput<'_>,
    presealed: Option<PresealedStage>,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<InstalledGeneration> {
    let io = GenerationIo::new(memory, task);
    let stage_generation = input.generation;
    let presealed = match presealed {
        Some(presealed) => presealed,
        None => preseal_stage(
            input.stage,
            stage_generation,
            input.layout,
            input.lexical_artifact_name,
            input.rabitq,
            input.payload_bytes,
            input.metadata_payload_bytes,
            input.vector_payload_bytes,
            input.mutations,
            input.active_manifest_update,
            memory,
            task,
        )?,
    };
    let PresealedStage {
        descriptor_file,
        payload_file,
        metadata_payload_file,
        vector_payload_file,
        layout_file,
        lexical_manifest_file,
        descriptor_seal,
        descriptor_checksum,
        payload_seal,
        metadata_seal,
        vector_seal,
        lexical_manifest_seal,
        lexical_manifest_checksum,
        lexical_artifact_seal,
        rabitq_seal,
        layout_len,
        layout_checksum,
        layout_reference,
        layout_bytes,
        mut preencoded_mutation,
    } = presealed;
    let descriptor_len = descriptor_seal.length;
    let payload_len = payload_seal.length;
    let metadata_payload_len = metadata_seal.length;
    let vector_payload_len = vector_seal.length;
    let lexical_manifest_len = lexical_manifest_seal.length;
    let lexical_artifact_len = lexical_artifact_seal.length;

    let descriptor_source = io.path(input.stage, Path::new(SEARCH_SEGMENT_DESCRIPTOR_FILE))?;
    let payload_source = io.path(input.stage, Path::new(SEARCH_SEGMENT_PAYLOAD_FILE))?;
    let metadata_source = io.path(input.stage, Path::new(STAGE_METADATA_FILE))?;
    let vector_source = io.path(input.stage, Path::new(STAGE_VECTOR_FILE))?;
    let lexical_artifact_source = io.path(input.stage, Path::new(input.lexical_artifact_name))?;
    let lexical_manifest_source = io.path(input.stage, Path::new(LEXICAL_MANIFEST_FILE))?;
    // Keep decoded ownership admitted after the branch moves its vectors into
    // the final manifest. This guard precedes every payload it accounts for.
    let mut _active_decode = None;
    let mut prefetched_active = input.active_manifest;
    let mut load_active = |active_decode: &mut Option<hawdb_executor::QueryMemoryLease>| -> Result<SearchOutOfCoreManifestBody> {
        if let Some(active) = prefetched_active.take() {
            *active_decode = Some(active._decode_memory);
            return Ok(active.body);
        }
        let active_bytes = io.read(
            &io.path(input.root, Path::new(OUT_OF_CORE_MANIFEST_FILE))?,
            MAX_OUT_OF_CORE_MANIFEST_BYTES,
        )?;
        *active_decode = Some(memory.spool.reserve(
            SearchOutOfCoreManifestBody::decode_capacity(&active_bytes.bytes, task)?,
        )?);
        SearchOutOfCoreManifestBody::decode_with_context(&active_bytes.bytes, Some(task))
    };
    let max_epoch = |a: Option<u64>, b: Option<u64>| match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    };
    let mut mutation_runs = Vec::new();
    let mut rebased_extra_runs: Vec<(
        super::super::SearchOutOfCoreMutationRunManifest,
        super::super::mutation_run::RebasedRunInspection,
    )> = Vec::new();
    let mut compaction_rebased = false;
    let mut commit_generation = stage_generation;
    let mut published_source_epoch = input.source_graph_commit_epoch;
    let mut published_import_epoch = input.import_source_graph_commit_epoch;
    let resident_snapshot = input.resident_snapshot;
    let resident_snapshot_absent = input.resident_snapshot_absent;
    let (mut segments, document_count, documents_digest, segment_id, level, compact_range) =
        match input.active_manifest_update {
            Some(ActiveManifestUpdate::Mutate {
                expected_generation,
            }) => {
                let active = load_active(&mut _active_decode)?;
                if active.generation != *expected_generation {
                    return Err(super::generation_changed(
                        *expected_generation,
                        active.generation,
                    ));
                }
                let mutation = input.mutations.ok_or_else(|| {
                    HawDBError::Storage("mutation publication has no prepared retractions".into())
                })?;
                let count = active
                    .document_count
                    .checked_sub(mutation.entries.len())
                    .and_then(|count| count.checked_add(input.document_count))
                    .ok_or_else(|| {
                        HawDBError::Storage("mutation publication document count overflows".into())
                    })?;
                let digest =
                    mutation
                        .entries
                        .iter()
                        .fold(active.documents_digest, |digest, entry| {
                            DocumentsDigest::replace(digest, entry.retraction.documents_digest, 0)
                        });
                let segment_id = active
                    .segments
                    .iter()
                    .map(|segment| segment.segment_id)
                    .max()
                    .unwrap_or_default()
                    .checked_add(1)
                    .ok_or_else(|| HawDBError::Storage("search segment id overflow".into()))?;
                mutation_runs = active.mutation_runs;
                (
                    active.segments,
                    count,
                    DocumentsDigest::combine(digest, input.documents_digest),
                    segment_id,
                    0,
                    None,
                )
            }
            Some(ActiveManifestUpdate::Append {
                expected_generation,
            }) => {
                let active = load_active(&mut _active_decode)?;
                if active.generation != *expected_generation {
                    return Err(super::generation_changed(
                        *expected_generation,
                        active.generation,
                    ));
                }
                let document_count = active
                    .document_count
                    .checked_add(input.document_count)
                    .ok_or_else(|| HawDBError::Storage("search document count overflow".into()))?;
                let segment_id = active
                    .segments
                    .iter()
                    .map(|segment| segment.segment_id)
                    .max()
                    .unwrap_or_default()
                    .checked_add(1)
                    .ok_or_else(|| HawDBError::Storage("search segment id overflow".into()))?;
                // The active logical count/digest already include every old
                // retraction. Preserve those exact immutable run references.
                mutation_runs = active.mutation_runs;
                (
                    active.segments,
                    document_count,
                    DocumentsDigest::combine(active.documents_digest, input.documents_digest),
                    segment_id,
                    0,
                    None,
                )
            }
            Some(ActiveManifestUpdate::Compact {
                expected_generation,
                first_segment_id,
                last_segment_id,
                segment_count,
                selected_segment_ids,
                expected_mutation_run_generations,
                target_level,
                expected_document_count,
                expected_documents_digest,
                mutation_rewrite,
            }) => {
                if *segment_count < 2 {
                    return Err(HawDBError::Storage(
                        "search segment compaction requires at least two source segments".into(),
                    ));
                }
                let active = load_active(&mut _active_decode)?;
                let rebased = active.generation != *expected_generation;
                if active.generation < *expected_generation {
                    return Err(super::generation_changed(
                        *expected_generation,
                        active.generation,
                    ));
                }
                if active.lexical_analyzer_mode != input.lexical_analyzer_mode
                    || active.analyzer_language != input.analyzer_language
                    || active.compound_splitting != input.compound_splitting
                {
                    return if rebased {
                        Err(super::generation_changed(
                            *expected_generation,
                            active.generation,
                        ))
                    } else {
                        Err(HawDBError::Semantic(format!(
                            "search compaction lexical analyzer ({:?}, {:?}, compound={}) disagrees with active generation ({:?}, {:?}, compound={})",
                            input.lexical_analyzer_mode,
                            input.analyzer_language,
                            input.compound_splitting,
                            active.lexical_analyzer_mode,
                            active.analyzer_language,
                            active.compound_splitting,
                        )))
                    };
                }
                let Some(start) = active
                    .segments
                    .iter()
                    .position(|segment| segment.segment_id == *first_segment_id)
                else {
                    return if rebased {
                        Err(super::generation_changed(
                            *expected_generation,
                            active.generation,
                        ))
                    } else {
                        Err(HawDBError::Storage(
                            "search segment compaction first source segment is no longer active"
                                .into(),
                        ))
                    };
                };
                let end = start.checked_add(*segment_count).ok_or_else(|| {
                    HawDBError::Storage("search segment compaction range overflows".into())
                })?;
                if end > active.segments.len()
                    || active.segments[end - 1].segment_id != *last_segment_id
                    || !active.segments[start..end]
                        .iter()
                        .map(|segment| segment.segment_id)
                        .eq(selected_segment_ids.iter().copied())
                {
                    return if rebased {
                        Err(super::generation_changed(
                            *expected_generation,
                            active.generation,
                        ))
                    } else {
                        Err(HawDBError::Storage(
                            "search segment compaction selection is no longer active and contiguous"
                                .into(),
                        ))
                    };
                }
                let selected = &active.segments[start..end];
                // Tiered size-ratio, incremental, and crisis selections may cross levels.
                // All paths promote from the highest input without demotion.
                let source_level = selected
                    .iter()
                    .fold(0, |level, segment| level.max(segment.level));
                if *target_level != source_level && *target_level != source_level.saturating_add(1)
                {
                    return Err(HawDBError::Storage(
                        "search segment compaction source levels do not match its target".into(),
                    ));
                }
                if input.document_count != *expected_document_count
                    || input.documents_digest != *expected_documents_digest
                {
                    return Err(HawDBError::Storage(
                        "search segment compaction staged documents do not match the active selection"
                            .into(),
                    ));
                }
                if rebased {
                    compaction_rebased = true;
                    // Reject rebase if any baseline mutation run was rewritten/removed
                    // or if any concurrently added mutation run retracts a document in
                    // the compacted range [first_segment_id..=last_segment_id] (#2379).
                    for expected_run_gen in expected_mutation_run_generations {
                        if !active
                            .mutation_runs
                            .iter()
                            .any(|run| run.generation == *expected_run_gen)
                        {
                            return Err(super::generation_changed(
                                *expected_generation,
                                active.generation,
                            ));
                        }
                    }
                    let selected_set: std::collections::BTreeSet<u64> =
                        selected_segment_ids.iter().copied().collect();
                    for run in &active.mutation_runs {
                        if !expected_mutation_run_generations.contains(&run.generation) {
                            let inspection = super::super::mutation_run::inspect_rebased_run(
                                input.root,
                                run,
                                &selected_set,
                                memory,
                                task,
                            )?;
                            if inspection.targets_selected {
                                return Err(super::generation_changed(
                                    *expected_generation,
                                    active.generation,
                                ));
                            }
                            if mutation_rewrite.is_some() {
                                rebased_extra_runs.push((run.clone(), inspection));
                            }
                        }
                    }
                }
                commit_generation = active
                    .generation
                    .max(stage_generation.saturating_sub(1))
                    .checked_add(1)
                    .ok_or_else(|| {
                        HawDBError::Storage("search out-of-core generation overflow".into())
                    })?;
                published_source_epoch = max_epoch(
                    input.source_graph_commit_epoch,
                    active.source_graph_commit_epoch,
                );
                published_import_epoch = max_epoch(
                    input.import_source_graph_commit_epoch,
                    active.import_source_graph_commit_epoch,
                );
                let segment_id = active
                    .segments
                    .iter()
                    .map(|segment| segment.segment_id)
                    .max()
                    .unwrap_or_default()
                    .checked_add(1)
                    .ok_or_else(|| HawDBError::Storage("search segment id overflow".into()))?;
                // A rewrite marker means at least one target belongs to this
                // range. Its retained entries target segments outside the
                // range; entries for selected segments were absorbed.
                if mutation_rewrite.is_none() {
                    mutation_runs = active.mutation_runs;
                }
                (
                    active.segments,
                    active.document_count,
                    active.documents_digest,
                    segment_id,
                    *target_level,
                    Some((start, end)),
                )
            }
            None => (
                Vec::new(),
                input.document_count,
                input.documents_digest,
                0,
                0,
                None,
            ),
        };
    let new_segment = SearchOutOfCoreSegmentManifest {
        objects: super::super::SegmentObjects {
            lexical_generation: match super::super::artifact_key::ArtifactKey::from_file_name(
                input.lexical_artifact_name,
            ) {
                Some(super::super::artifact_key::ArtifactKey::Lexical(generation)) => generation,
                _ => {
                    return Err(HawDBError::StorageIntegrity(
                        "invalid staged lexical name".into(),
                    ))
                }
            },
            descriptor: super::super::ArtifactObject::from_reference(descriptor_seal.reference)?,
            payload: super::super::ArtifactObject::from_reference(payload_seal.reference)?,
            metadata: super::super::ArtifactObject::from_reference(metadata_seal.reference)?,
            vector: super::super::ArtifactObject::from_reference(vector_seal.reference)?,
            layout: super::super::ArtifactObject::from_reference(layout_reference)?,
            lexical_manifest: super::super::ArtifactObject::from_reference(
                lexical_manifest_seal.reference,
            )?,
            lexical_payload: super::super::ArtifactObject::from_reference(
                lexical_artifact_seal.reference,
            )?,
            rabitq: rabitq_seal
                .map(|seal| super::super::ArtifactObject::from_reference(seal.reference))
                .transpose()?,
        },
        segment_id,
        level,
        generation: stage_generation,
        descriptor_file: descriptor_file.as_str().to_string(),
        descriptor_len,
        descriptor_checksum,
        payload_file: payload_file.as_str().to_string(),
        payload_len,
        metadata_payload_file: metadata_payload_file.as_str().to_string(),
        metadata_payload_len,
        vector_payload_file: vector_payload_file.as_str().to_string(),
        vector_payload_len,
        layout_file: layout_file.as_str().to_string(),
        layout_len,
        layout_checksum,
        lexical_manifest_file: lexical_manifest_file.as_str().to_string(),
        lexical_manifest_len,
        lexical_manifest_checksum,
        rabitq_artifact_file: input
            .rabitq
            .map(|artifact| artifact.file_name.as_str().to_string()),
        rabitq_artifact_len: input.rabitq.map(|artifact| artifact.artifact_bytes),
        rabitq_artifact_checksum: input.rabitq.map(|artifact| artifact.artifact_checksum),
        rabitq_source_digest: input.rabitq.map(|artifact| artifact.source_digest),
        diskann_source_digest: input
            .rabitq
            .and_then(|artifact| artifact.diskann_source_digest),
        rabitq_vector_document_count: input.rabitq.map(|artifact| artifact.document_count),
        rabitq_payload_checksum: input.rabitq.map(|artifact| artifact.payload_checksum),
        rabitq_peak_build_working_bytes: input
            .rabitq
            .map(|artifact| artifact.peak_build_working_bytes),
        document_count: input.document_count,
        documents_digest: input.documents_digest,
        source_graph_commit_epoch: input.source_graph_commit_epoch,
        descriptor_version: input.descriptor_version,
        // Every content artifact staged here was framed by the segment writer.
        content_encoding: super::super::content_blocks::written_content_encoding(),
        metadata_encoding: input.storage_format.metadata_encoding(),
        vector_storage: input.storage_format.vector_storage_mode(),
        vector_quantization: input.vector_quantization,
    };
    let objects = new_segment.objects;
    // A compaction whose selected range holds no visible document publishes
    // nothing in its place (#2116): the range is removed, and the rewritten
    // mutation closure already dropped every entry targeting it. It keeps
    // the empty output only when it would be the last segment, or when the
    // range holds the highest segment ID: the next segment ID is one past the
    // highest active one, and removing it would let a later segment reuse an
    // ID that was already published.
    let drops_empty_compaction = compact_range.is_some_and(|(start, end)| {
        let range_max = segments[start..end]
            .iter()
            .map(|segment| segment.segment_id)
            .max();
        let remaining_max = segments[..start]
            .iter()
            .chain(&segments[end..])
            .map(|segment| segment.segment_id)
            .max();
        input.document_count == 0
            && remaining_max.is_some_and(|remaining| Some(remaining) > range_max)
    });
    let publish_content =
        (input.mutations.is_none() || input.document_count != 0) && !drops_empty_compaction;
    match compact_range {
        Some((start, end)) if publish_content => {
            segments.splice(start..end, std::iter::once(new_segment));
        }
        Some((start, end)) => {
            segments.drain(start..end);
        }
        // Delete-only/no-op mutation publication reuses all immutable content.
        // Empty staging artifacts are discarded with the stage directory.
        None if !publish_content => {}
        None => segments.push(new_segment),
    }
    let mutation_artifact = match preencoded_mutation.take() {
        Some((encoded_gen, encoded)) if encoded_gen == commit_generation => encoded,
        _ => preencode_mutation_body(
            commit_generation,
            input.mutations,
            input.active_manifest_update,
            memory,
            task,
        )?,
    };
    let compaction_rewrite = match input.active_manifest_update {
        Some(ActiveManifestUpdate::Compact {
            mutation_rewrite, ..
        }) => mutation_rewrite.as_ref(),
        _ => None,
    };
    let mutation_entries = input
        .mutations
        .map(|mutation| mutation.entries.as_slice())
        .or_else(|| compaction_rewrite.map(|rewrite| rewrite.entries.as_slice()));
    let mutation_analyzer_digest = input
        .mutations
        .map(|mutation| mutation.analyzer_digest)
        .or_else(|| compaction_rewrite.map(|rewrite| rewrite.analyzer_digest))
        .unwrap_or_default();
    if compaction_rebased
        && let Some(rewrite) = compaction_rewrite
        && (!rebased_extra_runs.is_empty() || !rewrite.entries.is_empty())
    {
        // Re-admit the combined rebased runs, rewritten run and final segment
        // count against max_mutation_working_bytes so reopening the published
        // manifest cannot exceed the reader's configured budget.
        let total_runs = rebased_extra_runs
            .len()
            .checked_add(usize::from(!rewrite.entries.is_empty()))
            .ok_or_else(|| HawDBError::Storage("search mutation-run count overflow".into()))?;
        let mut combined_budget = super::super::mutation_run::MutationRunBudget::new(
            rewrite.reopen_budget.limit(),
            total_runs,
            segments.len(),
        )?;
        for (_, inspection) in &rebased_extra_runs {
            combined_budget
                .admit_existing_run(inspection.open_working_bytes, inspection.retained_bytes)?;
        }
        if !rewrite.entries.is_empty() {
            combined_budget.admit_entries(&rewrite.entries)?;
        }
    }
    for (extra, _) in rebased_extra_runs {
        mutation_runs.push(extra);
    }
    let _mutation_reference_memory = match (&mutation_artifact, mutation_entries) {
        (Some(encoded), Some(entries)) => {
            let capacity = crate::build_memory::checked_add(mutation_runs.len(), 1)?
                .max(mutation_runs.capacity());
            let lease = memory.retained.reserve(crate::build_memory::checked_add(
                crate::build_memory::checked_mul(
                    capacity,
                    std::mem::size_of::<super::super::SearchOutOfCoreMutationRunManifest>(),
                )?,
                encoded.file.as_str().len(),
            )?)?;
            mutation_runs.try_reserve_exact(1).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("cannot grow mutation manifest: {error}"))
                })
            })?;
            if mutation_runs.capacity() > capacity {
                return Err(HawDBError::Execution(
                    "mutation manifest exceeds admission".into(),
                ));
            }
            mutation_runs.push(super::super::SearchOutOfCoreMutationRunManifest {
                object: super::super::ArtifactObject::from_reference(encoded.reference)?,
                generation: commit_generation,
                file: encoded.file.as_str().to_owned(),
                len: encoded.len,
                checksum: encoded.checksum,
                entry_count: entries.len(),
                analyzer_digest: mutation_analyzer_digest,
            });
            Some(lease)
        }
        _ => None,
    };
    // The canonical bytes, retained hex and temporary validation decode must
    // all be admitted before the bound definition is encoded into the manifest.
    let _vector_binding_memory = input
        .vector_index_descriptor
        .map(|_| {
            memory
                .spool
                .reserve(hawdb_core::vector_index::MAX_VECTOR_INDEX_DESCRIPTOR_BYTES * 4)
        })
        .transpose()?;
    let mut manifest = SearchOutOfCoreManifestBody {
        format: OUT_OF_CORE_FORMAT.to_string(),
        format_version: super::super::manifest_version::BASE_VERSION,
        min_reader_version: super::super::manifest_version::BASE_VERSION,
        generation: commit_generation,
        resident_snapshot,
        resident_snapshot_absent,
        segments,
        mutation_runs,
        document_count,
        documents_digest,
        source_graph_commit_epoch: published_source_epoch,
        content_source_graph_commit_epoch: None,
        import_source_graph_commit_epoch: published_import_epoch,
        embedding_model: input
            .embedding_manifest
            .map(|manifest| manifest.model.clone()),
        embedding_version: input
            .embedding_manifest
            .and_then(|manifest| manifest.version.clone()),
        embedding_dimension: input
            .embedding_manifest
            .map(|manifest| manifest.dimension)
            .or(input.embedding_dimension),
        vector_scoring: input.vector_scoring,
        vector_quantization: input.vector_quantization,
        lexical_analyzer_mode: input.lexical_analyzer_mode,
        analyzer_language: input.analyzer_language,
        compound_splitting: input.compound_splitting,
        vector_index_binding: input
            .vector_index_descriptor
            .map(crate::vector_index::encode),
    };
    let _validation = memory.spool.reserve(3 * 128)?;
    manifest.stamp_reader_version_with_floor(input.min_reader_version_floor);
    manifest.validate_names()?;
    let lexical_generation = manifest
        .segments
        .iter()
        .map(|segment| segment.generation)
        .max()
        .ok_or_else(|| HawDBError::Storage("publication has no content closure".into()))?;
    let cleanup_hint = PublishedCleanupHint {
        generations: super::super::artifact_generations_from_manifest(&manifest),
        has_resident_snapshot: manifest.resident_snapshot.is_some(),
        resident_snapshot_absent: manifest.resident_snapshot_absent,
    };
    let manifest = json::prepare(
        &manifest,
        u64::MAX,
        Some(task),
        "search out-of-core manifest",
    )?;
    // Readers admit the same limit: never publish a head they would refuse.
    super::super::manifest_limit::admit_publication(input.root, manifest.len() as u64)?;
    drop(_validation);
    let content_generation_bytes = [
        descriptor_len,
        payload_len,
        metadata_payload_len,
        vector_payload_len,
        layout_len,
        lexical_manifest_len,
        lexical_artifact_len,
        input.rabitq.map_or(0, |artifact| artifact.artifact_bytes),
    ]
    .into_iter()
    .try_fold(0u64, |total, bytes| total.checked_add(bytes))
    .ok_or_else(|| HawDBError::Storage("search generation size overflow".to_string()))?;
    let generation_bytes = (if publish_content {
        content_generation_bytes
    } else {
        0
    })
    .checked_add(manifest.len() as u64)
    .and_then(|bytes| {
        bytes.checked_add(mutation_artifact.as_ref().map_or(0, |encoded| encoded.len))
    })
    .ok_or_else(|| HawDBError::Storage("mutation generation size overflows".into()))?;
    if generation_bytes > input.max_generation_bytes {
        return Err(crate::build_control::ConfiguredBudgetRefusal {
            resource: hawdb_core::ResourceBudgetKind::SpillBytes,
            scope: hawdb_core::ResourceBudgetScope::Operator,
            owner: "search generation publication",
            requested: generation_bytes,
            used: 0,
            budget: input.max_generation_bytes,
            budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxGenerationBytes,
            message: format!(
                "search generation requires {generation_bytes} published bytes, exceeding {}",
                input.max_generation_bytes
            ),
        }
        .into_error());
    }

    let manifest_bytes = manifest.encode(memory, task)?;

    let mut installed_root_entries = false;
    if publish_content {
        io.link_no_dir_sync(
            &descriptor_source,
            &io.path(input.root, descriptor_file.as_ref())?,
        )?;
        io.link_no_dir_sync(
            &payload_source,
            &io.path(input.root, payload_file.as_ref())?,
        )?;
        io.link_no_dir_sync(
            &metadata_source,
            &io.path(input.root, metadata_payload_file.as_ref())?,
        )?;
        io.link_no_dir_sync(
            &vector_source,
            &io.path(input.root, vector_payload_file.as_ref())?,
        )?;
        io.link_no_dir_sync(
            &lexical_artifact_source,
            &io.path(input.root, Path::new(input.lexical_artifact_name))?,
        )?;
        if let Some(rabitq) = input.rabitq {
            io.link_no_dir_sync(
                &io.path(input.stage, rabitq.file_name.as_ref())?,
                &io.path(input.root, rabitq.file_name.as_ref())?,
            )?;
        }
        io.link_no_dir_sync(
            &lexical_manifest_source,
            &io.path(input.root, lexical_manifest_file.as_ref())?,
        )?;
        io.write_no_dir_sync(
            &io.path(input.root, layout_file.as_ref())?,
            &layout_bytes.bytes,
        )?;
        installed_root_entries = true;

        #[cfg(test)]
        let after_install_ran = AFTER_CONTENT_INSTALL.with(|hook| {
            let callback = hook.borrow_mut().take();
            if let Some(callback) = callback {
                callback(input.root);
                true
            } else {
                false
            }
        });
        #[cfg(not(test))]
        let after_install_ran = false;
        let allow_cached = !after_install_ran;

        io.verify_artifact_or_cached(
            &io.path(input.root, descriptor_file.as_ref())?,
            descriptor_len,
            objects.descriptor,
            Some(descriptor_checksum),
            "descriptor",
            allow_cached,
        )?;
        if let Some(rabitq) = input.rabitq {
            io.verify_artifact_or_cached(
                &io.path(input.root, rabitq.file_name.as_ref())?,
                rabitq.artifact_bytes,
                objects.rabitq.expect("validated vector reference"),
                Some(rabitq.artifact_checksum),
                "RaBitQ artifact",
                allow_cached,
            )?;
        }
        io.verify_seal_or_cached(
            &io.path(input.root, payload_file.as_ref())?,
            payload_seal,
            "document payload",
            allow_cached,
        )?;
        io.verify_seal_or_cached(
            &io.path(input.root, metadata_payload_file.as_ref())?,
            metadata_seal,
            "metadata payload",
            allow_cached,
        )?;
        io.verify_seal_or_cached(
            &io.path(input.root, vector_payload_file.as_ref())?,
            vector_seal,
            "vector payload",
            allow_cached,
        )?;
        io.verify_artifact_or_cached(
            &io.path(input.root, lexical_manifest_file.as_ref())?,
            lexical_manifest_len,
            objects.lexical_manifest,
            Some(lexical_manifest_checksum),
            "lexical manifest",
            allow_cached,
        )?;
        io.verify_seal_or_cached(
            &io.path(input.root, Path::new(input.lexical_artifact_name))?,
            lexical_artifact_seal,
            "lexical artifact",
            allow_cached,
        )?;
        io.verify_object(&io.path(input.root, layout_file.as_ref())?, objects.layout)?;
    }
    if let Some(encoded) = &mutation_artifact {
        let staged = io.path(input.stage, encoded.file.as_ref())?;
        let published = io.path(input.root, encoded.file.as_ref())?;
        let mut file = io.native(&[&staged], || {
            hawdb_storage::file_io::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&*staged)
        })??;
        use std::io::Write;
        file.write_all(&encoded.encoded.bytes)?;
        file.sync_all()?;
        drop(file);
        io.link_no_dir_sync(&staged, &published)?;
        installed_root_entries = true;
        io.verify_artifact(
            &published,
            encoded.len,
            super::super::ArtifactObject::from_reference(encoded.reference)?,
            Some(encoded.checksum),
            "mutation run",
        )?;
    }
    if installed_root_entries {
        // Single batched directory sync barrier: every new artifact's data was
        // synced above and all directory entries become durable before the
        // manifest selector atomically switches to this generation.
        io.sync_directory(input.root)?;
    }

    let publication = PublishedGeneration {
        generation: commit_generation,
        content_published: publish_content,
        lexical_generation,
        source_graph_commit_epoch: published_source_epoch,
        manifest_bytes: manifest_bytes.bytes.len() as u64,
        generation_bytes,
        document_count,
        documents_digest,
        cleanup_hint,
    };
    Ok(InstalledGeneration {
        head: manifest_bytes,
        publication,
    })
}

#[cfg(test)]
pub(super) fn file_len_checksum(path: &Path) -> Result<(u64, u64)> {
    let task = RuntimeTaskContext::default();
    let memory = BuildMemory::new(&task)?;
    GenerationIo::new(&memory, &task).checksum(path)
}

#[cfg(feature = "vector-search")]
pub(super) fn file_len_checksum_with_context(
    path: &Path,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<(u64, u64)> {
    GenerationIo::new(memory, task).checksum(path)
}

#[cfg(test)]
type ContentInstallHook = std::cell::RefCell<Option<Box<dyn FnOnce(&Path)>>>;
#[cfg(test)]
thread_local! {
    pub(super) static AFTER_CONTENT_INSTALL: ContentInstallHook = const { std::cell::RefCell::new(None) };
}
