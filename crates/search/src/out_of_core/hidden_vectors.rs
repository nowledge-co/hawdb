// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Vector ordinals retracted by a generation's mutation runs, as one bitmap per
//! layer, so an unfiltered vector query need not list every visible ID (#3257).

use super::*;
use crate::lexical_projection::QueryContext;
use hawdb_vector_projection::diskann::ExcludedOrdinals;
use vector_reader::Retracted;

/// Built by the first query that needs it and kept for the life of the reader
/// generation. A later generation is another reader and builds its own.
#[derive(Debug)]
pub(super) struct HiddenVectors {
    layers: Vec<Layer>,
}

#[derive(Debug)]
struct Layer {
    words: Vec<u64>,
    len: usize,
    hidden: usize,
}

impl HiddenVectors {
    /// `None` when the layer has nothing to retract.
    pub(super) fn retracted(&self, layer: usize) -> Option<Retracted<'_>> {
        let layer = self.layers.get(layer)?;
        (layer.hidden > 0).then_some(Retracted {
            ordinals: ExcludedOrdinals::Bits {
                words: &layer.words,
                len: layer.len,
            },
            count: layer.hidden,
        })
    }

    pub(super) fn hidden(&self, layer: usize) -> usize {
        self.layers.get(layer).map_or(0, |layer| layer.hidden)
    }

    /// What the bitmaps of `segments` occupy, known before they are built so
    /// an admitted reader can fund them when it opens.
    pub(super) fn retained_bytes(segments: &[SearchOutOfCoreSegmentReader]) -> Result<usize> {
        let mut bytes = std::mem::size_of::<Self>();
        for artifact in segments {
            let words = vector_count(artifact).div_ceil(64);
            bytes = crate::build_memory::checked_add(
                bytes,
                crate::build_memory::checked_add(
                    std::mem::size_of::<Layer>(),
                    crate::build_memory::checked_mul(words, std::mem::size_of::<u64>())?,
                )?,
            )?;
        }
        Ok(bytes)
    }
}

fn vector_count(artifact: &SearchOutOfCoreSegmentReader) -> usize {
    artifact
        .layout
        .segments
        .iter()
        .map(|segment| segment.vectors.entry_count)
        .fold(0, usize::saturating_add)
}

impl SearchOutOfCoreReader {
    /// Whether an unfiltered vector query can leave hidden rows out of each
    /// layer's results instead of listing the visible ones. Only DiskANN layers
    /// with exact stored vectors and vertex numbers equal to vector ordinals
    /// can.
    pub(super) fn hidden_vectors_apply(&self) -> Result<bool> {
        if self.visibility.is_empty() {
            return Ok(false);
        }
        for artifact in &self.segments {
            if vector_count(artifact) == 0 {
                continue;
            }
            let Some(projection) = artifact.rabitq_projection.as_ref() else {
                return Ok(false);
            };
            if !projection
                .supports_exclusion()
                .map_err(vector_serving::vector_projection_error)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn hidden_vectors(
        &self,
        metrics: &mut SearchOutOfCoreMetrics,
        context: Option<QueryContext<'_>>,
    ) -> Result<&HiddenVectors> {
        if let Some(hidden) = self.hidden_vectors.get() {
            return Ok(hidden);
        }
        let mut layers = Vec::with_capacity(self.segments.len());
        for artifact in &self.segments {
            let len = vector_count(artifact);
            let mut layer = Layer {
                words: vec![0; len.div_ceil(64)],
                len,
                hidden: 0,
            };
            if self
                .visibility
                .has_target_segment(artifact.content_segment_id)
            {
                for segment in &artifact.descriptor.segments {
                    if let Some(context) = context {
                        context.checkpoint()?;
                    }
                    self.visit_vector_segment_ids(
                        artifact,
                        segment,
                        metrics,
                        context,
                        |ordinal, id| {
                            if self.visibility.is_visible(artifact.content_segment_id, id) {
                                return Ok(());
                            }
                            let ordinal = usize::try_from(ordinal)
                                .ok()
                                .filter(|&ordinal| ordinal < len)
                                .ok_or_else(|| {
                                    HawDBError::Storage(
                                        "search vector ordinal is outside its layer".into(),
                                    )
                                })?;
                            layer.words[ordinal / 64] |= 1 << (ordinal % 64);
                            layer.hidden += 1;
                            Ok(())
                        },
                    )?;
                }
            }
            layers.push(layer);
        }
        // Concurrent first queries build identical bitmaps; one is kept.
        Ok(self.hidden_vectors.get_or_init(|| HiddenVectors { layers }))
    }
}
