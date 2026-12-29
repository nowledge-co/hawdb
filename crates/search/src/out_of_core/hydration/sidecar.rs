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

pub(in crate::out_of_core) struct SidecarHit {
    pub(in crate::out_of_core) id: String,
    pub(in crate::out_of_core) kind: Option<String>,
    pub(in crate::out_of_core) external_id: Option<String>,
    pub(in crate::out_of_core) source_id: Option<String>,
    pub(in crate::out_of_core) embedding: Option<Vec<f32>>,
}

pub(in crate::out_of_core) struct Hits {
    values: Vec<SidecarHit>,
    _memory: Option<QueryMemoryLease>,
}

impl Hits {
    pub(in crate::out_of_core) fn remove(&mut self, id: &str) -> Option<SidecarHit> {
        let index = self
            .values
            .binary_search_by(|hit| hit.id.as_str().cmp(id))
            .ok()?;
        Some(self.values.remove(index))
    }
}

fn sidecar_hit_bytes(hit: &SidecarHit) -> u64 {
    let field_bytes = |key_len: usize, value: Option<&str>| {
        value.map_or(0usize, |value| key_len.saturating_add(value.len()))
    };
    let scalar = hit
        .id
        .len()
        .saturating_add(field_bytes(4, hit.kind.as_deref()))
        .saturating_add(field_bytes(11, hit.external_id.as_deref()))
        .saturating_add(field_bytes(9, hit.source_id.as_deref()));
    let vector = hit.embedding.as_ref().map_or(0usize, |embedding| {
        embedding.len().saturating_mul(std::mem::size_of::<f32>())
    });
    scalar.saturating_add(vector) as u64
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
    let mut values = Vec::<SidecarHit>::with_capacity(routes.len());
    let mut used = 0u64;
    let mut metadata_scratch = super::super::metadata_blocks::MetadataBlockScratch::default();
    let mut decoder_borrowed = false;
    if query.is_none() {
        let mut max_small_blocks_range = 0u64;
        let mut blocks_segments = 0usize;
        let mut prev_segment = None;
        for &((layer, segment_id), _) in &routes {
            if prev_segment == Some((layer, segment_id)) {
                continue;
            }
            prev_segment = Some((layer, segment_id));
            if let Some(artifact) = reader.segments.get(layer)
                && artifact.metadata_encoding
                    == super::super::metadata_blocks::MetadataEncoding::Blocks1
                && let Ok(layout) =
                    SearchOutOfCoreReader::artifact_layout_range(artifact, segment_id)
            {
                blocks_segments += 1;
                if layout.metadata.length
                    <= super::super::metadata_blocks::BLOCK_TARGET_BYTES as u64
                {
                    max_small_blocks_range = max_small_blocks_range.max(layout.metadata.length);
                }
            }
        }
        if blocks_segments >= 2 && max_small_blocks_range > 0 {
            super::super::metadata_blocks::presize_payload_hint(
                &mut metadata_scratch,
                max_small_blocks_range,
                reader.config.max_uncompressed_segment_bytes.get(),
            );
        }
    }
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
        let segment_start = values.len();
        let mut admit_record =
            |record: super::super::metadata_blocks::SidecarMetadataRecord| -> Result<()> {
                if ids.binary_search(&record.id.as_str()).is_err() {
                    return Ok(());
                }
                let hit = SidecarHit {
                    id: record.id,
                    kind: record.kind,
                    external_id: record.external_id,
                    source_id: record.source_id,
                    embedding: None,
                };
                let bytes = sidecar_hit_bytes(&hit);
                charge(reader, &mut used, bytes)?;
                grow(
                    &mut memory,
                    usize::try_from(bytes.saturating_mul(2)).unwrap_or(usize::MAX),
                )?;
                if embedding_ids.contains(hit.id.as_str())
                    && !artifact.vector_quantization.drops_raw_vectors()
                    && let Some(ordinal) = record.vector_ordinal
                {
                    ordinals.insert(ordinal);
                }
                found += 1;
                values.push(hit);
                Ok(())
            };
        if artifact.metadata_encoding == super::super::metadata_blocks::MetadataEncoding::Blocks1 {
            if !decoder_borrowed && !metadata_scratch.has_decoder() {
                metadata_scratch.install_decoder(reader.metadata_decoder_pool.take());
                decoder_borrowed = true;
            }
            let layout =
                SearchOutOfCoreReader::artifact_layout_range(artifact, segment.segment_id)?;
            super::super::metadata_blocks::read_sidecar_records_by_sorted_ids(
                super::super::metadata_blocks::SegmentRef {
                    artifact,
                    segment,
                    layout,
                    max_uncompressed_bytes: reader.config.max_uncompressed_segment_bytes.get(),
                },
                ids,
                metrics,
                query.map(|query| query.memory),
                query,
                &mut metadata_scratch,
                admit_record,
            )?;
        } else {
            let mut admit = |document: &SearchMetadataDocument| -> Result<()> {
                if ids.binary_search(&document.id.as_str()).is_err() {
                    return Ok(());
                }
                admit_record(super::super::metadata_blocks::SidecarMetadataRecord {
                    id: document.id.clone(),
                    vector_ordinal: document.vector_ordinal,
                    kind: document.metadata.get("kind").cloned(),
                    external_id: document.metadata.get("external_id").cloned(),
                    source_id: document.metadata.get("source_id").cloned(),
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
        let segment_values = &mut values[segment_start..];
        if segment_values
            .windows(2)
            .any(|pair| pair[0].id >= pair[1].id)
        {
            segment_values.sort_unstable_by(|left, right| left.id.cmp(&right.id));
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
                let index = segment_values
                    .binary_search_by(|hit| hit.id.as_str().cmp(document.id.as_str()))
                    .map_err(|_| invalid("vector row does not match its metadata"))?;
                segment_values[index].embedding = Some(document.embedding.clone());
                embedded += 1;
                Ok(())
            },
        )?;
        if embedded != ordinals.len() {
            return Err(invalid("vector rows do not match their metadata"));
        }
    }
    if values.windows(2).any(|pair| pair[0].id >= pair[1].id) {
        values.sort_unstable_by(|left, right| left.id.cmp(&right.id));
    }
    metrics.hydrated_bytes = used;
    checkpoint()?;
    reader
        .metadata_decoder_pool
        .put_clean(metadata_scratch.take_decoder());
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sidecar_hit_bytes_matches_search_document_bytes() {
        let cases = [
            SidecarHit {
                id: "doc:empty".into(),
                kind: None,
                external_id: None,
                source_id: None,
                embedding: None,
            },
            SidecarHit {
                id: "doc:full".into(),
                kind: Some("memory".into()),
                external_id: Some("ext-42".into()),
                source_id: Some("src-7".into()),
                embedding: Some(vec![0.25, -0.5, 1.0]),
            },
            SidecarHit {
                id: "doc:partial".into(),
                kind: Some("note".into()),
                external_id: None,
                source_id: Some("s".into()),
                embedding: None,
            },
        ];
        for hit in &cases {
            let mut metadata = BTreeMap::new();
            if let Some(kind) = &hit.kind {
                metadata.insert("kind".into(), kind.clone());
            }
            if let Some(external_id) = &hit.external_id {
                metadata.insert("external_id".into(), external_id.clone());
            }
            if let Some(source_id) = &hit.source_id {
                metadata.insert("source_id".into(), source_id.clone());
            }
            let doc = SearchDocument {
                id: hit.id.clone(),
                title: String::new(),
                content: String::new(),
                embedding: hit.embedding.clone(),
                metadata,
            };
            assert_eq!(sidecar_hit_bytes(hit), search_document_bytes(&doc));
        }
    }

    #[test]
    fn hits_remove_binary_searches_and_preserves_order() {
        let make = |id: &str| SidecarHit {
            id: id.into(),
            kind: None,
            external_id: None,
            source_id: None,
            embedding: None,
        };
        let mut hits = Hits {
            values: vec![make("doc:a"), make("doc:b"), make("doc:c")],
            _memory: None,
        };
        assert!(hits.remove("doc:missing").is_none());
        assert_eq!(hits.remove("doc:b").unwrap().id, "doc:b");
        assert!(hits.remove("doc:b").is_none());
        assert_eq!(hits.remove("doc:a").unwrap().id, "doc:a");
        assert_eq!(hits.remove("doc:c").unwrap().id, "doc:c");
        assert!(hits.values.is_empty());
    }
}
