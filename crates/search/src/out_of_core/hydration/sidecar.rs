// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Hit hydration from the metadata and binary vector sidecars only.
//!
//! When a hit needs no matched spans, its stored body is never decoded: the
//! metadata sidecar supplies `kind`/`external_id`/`source_id` and the hit's own
//! vector row supplies the embedding for its vector score. Title and content
//! are left empty.

use super::*;
use crate::build_memory::{checked_add as add, MAP_ENTRY_BYTES, SET_ENTRY_BYTES};
use crate::lexical_projection::QueryContext;
use hawdb_executor::QueryMemoryLease;

fn is_sidecar_metadata_key(key: &str) -> bool {
    matches!(key, "kind" | "external_id" | "source_id")
}

pub(in crate::out_of_core) struct Hits {
    pub(in crate::out_of_core) values: BTreeMap<String, SearchDocument>,
    _memory: Option<QueryMemoryLease>,
}

pub(in crate::out_of_core) fn load(
    reader: &SearchOutOfCoreReader,
    candidates: &[SearchScoredCandidate],
    metrics: &mut SearchOutOfCoreMetrics,
    query: Option<QueryContext<'_>>,
    mode: SearchMode,
) -> Result<Hits> {
    let checkpoint = || query.map_or(Ok(()), |query| query.checkpoint());
    let mut memory = query.map(|query| query.memory.reserve(0)).transpose()?;
    let grow = |memory: &mut Option<QueryMemoryLease>, bytes: usize| -> Result<()> {
        if let Some(memory) = memory {
            memory.grow(bytes)?;
        }
        Ok(())
    };
    let embedding_ids: BTreeSet<&str> = if mode == SearchMode::Text {
        BTreeSet::new()
    } else {
        candidates
            .iter()
            .filter(|candidate| candidate.vector_rank.is_none() && candidate.vector_score == 0.0)
            .map(|candidate| candidate.id.as_str())
            .collect()
    };
    let mut routes = Vec::<((usize, u64), &str)>::with_capacity(candidates.len());
    super::route_candidates(
        reader,
        candidates,
        query,
        metrics,
        |id, artifact_index, segment| {
            grow(&mut memory, add(MAP_ENTRY_BYTES, SET_ENTRY_BYTES)?)?;
            routes.push(((artifact_index, segment.segment_id), id));
            Ok(())
        },
    )?;
    routes.sort_unstable();
    routes.dedup();
    let mut values = BTreeMap::<String, SearchDocument>::new();
    let mut used = 0u64;
    let mut metadata_scratch = super::super::metadata_blocks::MetadataBlockScratch::default();
    let mut segment_ids = Vec::<&str>::with_capacity(routes.len().min(16));
    let mut route_cursor = 0usize;
    while route_cursor < routes.len() {
        checkpoint()?;
        let (layer, segment_id) = routes[route_cursor].0;
        segment_ids.clear();
        while route_cursor < routes.len() && routes[route_cursor].0 == (layer, segment_id) {
            segment_ids.push(routes[route_cursor].1);
            route_cursor += 1;
        }
        let ids = segment_ids.as_slice();
        let artifact = reader
            .segments
            .get(layer)
            .ok_or_else(|| invalid("unknown hydration layer"))?;
        let segment = usize::try_from(segment_id)
            .ok()
            .and_then(|index| artifact.descriptor.segments.get(index))
            .filter(|segment| segment.segment_id == segment_id)
            .ok_or_else(|| invalid("unknown hydration segment"))?;
        let mut ordinals = BTreeSet::new();
        let mut found = 0usize;
        let mut admit_owned = |document: SearchMetadataDocument| -> Result<()> {
            if ids.binary_search(&document.id.as_str()).is_err() {
                return Ok(());
            }
            let hydrated = SearchDocument {
                id: document.id,
                title: String::new(),
                content: String::new(),
                embedding: None,
                metadata: document.metadata,
            };
            let bytes = search_document_bytes(&hydrated);
            charge(reader, &mut used, bytes)?;
            grow(
                &mut memory,
                usize::try_from(bytes.saturating_mul(2)).unwrap_or(usize::MAX),
            )?;
            if embedding_ids.contains(hydrated.id.as_str())
                && !artifact.vector_quantization.drops_raw_vectors()
                && let Some(ordinal) = document.vector_ordinal
            {
                ordinals.insert(ordinal);
            }
            found += 1;
            values.insert(hydrated.id.clone(), hydrated);
            Ok(())
        };
        if artifact.metadata_encoding == super::super::metadata_blocks::MetadataEncoding::Blocks1 {
            let layout =
                SearchOutOfCoreReader::artifact_layout_range(artifact, segment.segment_id)?;
            super::super::metadata_blocks::read_owned_documents_by_sorted_ids_with_keys(
                super::super::metadata_blocks::SegmentRef {
                    artifact,
                    segment,
                    layout,
                    max_uncompressed_bytes: reader.config.max_uncompressed_segment_bytes.get(),
                },
                ids,
                super::super::metadata_blocks::KeyFilter::Pred(is_sidecar_metadata_key),
                metrics,
                query.map(|query| query.memory),
                query,
                &mut metadata_scratch,
                admit_owned,
            )?;
        } else {
            let mut admit = |document: &SearchMetadataDocument| -> Result<()> {
                if ids.binary_search(&document.id.as_str()).is_err() {
                    return Ok(());
                }
                admit_owned(SearchMetadataDocument {
                    id: document.id.clone(),
                    vector_ordinal: document.vector_ordinal,
                    metadata: document.metadata.clone(),
                })
            };
            match query {
                Some(query) => reader.visit_query_metadata_segment(
                    artifact,
                    segment,
                    metrics,
                    query,
                    super::super::metadata_query::MetadataVisit::all(None),
                    admit,
                )?,
                None => {
                    for document in reader.read_metadata_segment(artifact, segment, metrics)? {
                        admit(&document)?;
                    }
                }
            }
        }
        if found != ids.len() {
            return Err(invalid("candidate is missing from its metadata sidecar"));
        }
        if ordinals.is_empty() {
            continue;
        }
        let mut embedded = 0usize;
        reader.visit_vector_segment(
            artifact,
            segment,
            metrics,
            query,
            |ordinal| ordinals.contains(&ordinal),
            |document| {
                let bytes = (document.embedding.len() * std::mem::size_of::<f32>()) as u64;
                charge(reader, &mut used, bytes)?;
                grow(&mut memory, usize::try_from(bytes).unwrap_or(usize::MAX))?;
                let target = values
                    .get_mut(&document.id)
                    .ok_or_else(|| invalid("vector row does not match its metadata"))?;
                target.embedding = Some(document.embedding.clone());
                embedded += 1;
                Ok(())
            },
        )?;
        if embedded != ordinals.len() {
            return Err(invalid("vector rows do not match their metadata"));
        }
    }
    metrics.hydrated_bytes = used;
    checkpoint()?;
    Ok(Hits {
        values,
        _memory: memory,
    })
}

fn charge(reader: &SearchOutOfCoreReader, used: &mut u64, bytes: u64) -> Result<()> {
    let limit = reader.config.max_hydrated_bytes.get();
    let next = used
        .checked_add(bytes)
        .ok_or_else(|| invalid("byte count overflow"))?;
    if next > limit {
        return Err(ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope: ResourceBudgetScope::Operator,
            owner: "search hydration".into(),
            memory_class: None,
            requested: bytes,
            used: *used,
            budget: limit,
            budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedBytes,
            message: "selected hit sidecars exceed hydration byte budget".into(),
            retryable: false,
        }
        .into());
    }
    *used = next;
    Ok(())
}
