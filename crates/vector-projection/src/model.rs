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

use crate::error::{ProjectionError, Result};
use serde::{Deserialize, Serialize};

pub const PROJECTION_PROTOCOL: &str = "hawdb-rabitq-projection";
pub const PROJECTION_FORMAT_VERSION: u32 = 2;
pub const DEFAULT_PROJECTION_BIT_WIDTH: u8 = 4;
pub const PROJECTION_BIT_WIDTH: u8 = DEFAULT_PROJECTION_BIT_WIDTH;
pub const PROJECTION_ALGORITHM: &str = "rabitq";
pub const PROJECTION_TRANSFORM: &str = "signed_block_hadamard_v2";
pub const PROJECTION_QUANTIZER: &str = "rabitq_sign_then_refinement_scalar_4bit_v1";
const ONE_BIT_PROJECTION_QUANTIZER: &str = "rabitq_sign_then_refinement_scalar_1bit_v1";
pub const PROJECTION_CALIBRATION: &str = "inverse_alignment_v1";
pub const DEFAULT_TRANSFORM_SEED: u64 = 0x534b_4549_4e56_5134;
pub const DEFAULT_SEGMENT_ROWS: usize = 1_024;
pub const DEFAULT_BUILD_MEMORY_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const BUILD_FIXED_WORKING_BYTES: usize = 1_024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum RaBitQBitWidth {
    One = 1,
    #[default]
    Four = 4,
}

impl RaBitQBitWidth {
    pub const fn bits(self) -> u8 {
        self as u8
    }

    pub const fn quantizer(self) -> &'static str {
        match self {
            Self::One => ONE_BIT_PROJECTION_QUANTIZER,
            Self::Four => PROJECTION_QUANTIZER,
        }
    }

    pub(crate) const fn sign_code_bytes(self, dimension: usize) -> usize {
        let _ = self;
        dimension.div_ceil(u8::BITS as usize)
    }

    pub(crate) const fn refinement_bits(self) -> usize {
        self.bits() as usize - 1
    }

    pub(crate) const fn refinement_code_bytes(self, dimension: usize) -> usize {
        dimension
            .saturating_mul(self.refinement_bits())
            .div_ceil(u8::BITS as usize)
    }

    pub fn from_bits(bits: u8) -> Result<Self> {
        match bits {
            1 => Ok(Self::One),
            4 => Ok(Self::Four),
            _ => Err(ProjectionError::CorruptArtifact(format!(
                "unsupported RaBitQ bit width {bits}"
            ))),
        }
    }
}

pub(crate) fn encoded_vector_bytes(dimension: usize, bit_width: RaBitQBitWidth) -> usize {
    bit_width
        .sign_code_bytes(dimension)
        .saturating_add(bit_width.refinement_code_bytes(dimension))
}

/// Candidate ordering metric. Final public relevance is computed from raw vectors.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionMetric {
    #[default]
    Cosine,
    SquaredL2,
}

impl From<hawdb_core::VectorDistance> for ProjectionMetric {
    fn from(metric: hawdb_core::VectorDistance) -> Self {
        match metric {
            hawdb_core::VectorDistance::Cosine => Self::Cosine,
            hawdb_core::VectorDistance::Euclidean => Self::SquaredL2,
        }
    }
}

impl From<ProjectionMetric> for hawdb_core::VectorDistance {
    fn from(metric: ProjectionMetric) -> Self {
        match metric {
            ProjectionMetric::Cosine => Self::Cosine,
            ProjectionMetric::SquaredL2 => Self::Euclidean,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionIdentity {
    pub generation: u64,
    pub source_epoch: Option<u64>,
    pub embedding_model: Option<String>,
    pub embedding_version: Option<String>,
}

impl ProjectionIdentity {
    pub fn new(generation: u64) -> Self {
        Self {
            generation,
            source_epoch: None,
            embedding_model: None,
            embedding_version: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionBuildConfig {
    pub dimension: usize,
    pub bit_width: RaBitQBitWidth,
    pub metric: ProjectionMetric,
    pub segment_rows: usize,
    pub max_working_bytes: usize,
    pub transform_seed: u64,
    pub identity: ProjectionIdentity,
}

impl ProjectionBuildConfig {
    pub fn new(dimension: usize, identity: ProjectionIdentity) -> Self {
        Self {
            dimension,
            bit_width: RaBitQBitWidth::default(),
            metric: ProjectionMetric::Cosine,
            segment_rows: DEFAULT_SEGMENT_ROWS,
            max_working_bytes: DEFAULT_BUILD_MEMORY_BYTES,
            transform_seed: DEFAULT_TRANSFORM_SEED,
            identity,
        }
    }

    pub fn with_metric(mut self, metric: ProjectionMetric) -> Self {
        self.metric = metric;
        self
    }

    pub fn with_segment_rows(mut self, segment_rows: usize) -> Self {
        self.segment_rows = segment_rows;
        self
    }

    pub fn with_bit_width(mut self, bit_width: RaBitQBitWidth) -> Self {
        self.bit_width = bit_width;
        self
    }

    pub fn with_max_working_bytes(mut self, max_working_bytes: usize) -> Self {
        self.max_working_bytes = max_working_bytes;
        self
    }

    pub fn with_transform_seed(mut self, transform_seed: u64) -> Self {
        self.transform_seed = transform_seed;
        self
    }

    pub fn resource_admission(&self) -> Result<ProjectionBuildAdmission> {
        let validated = self.validated()?;
        Ok(ProjectionBuildAdmission {
            configured_working_bytes: validated.max_working_bytes,
            peak_working_bytes: validated.peak_working_bytes,
            quantization_working_bytes: crate::rabitq::scratch_bytes(
                self.dimension,
                self.bit_width,
            ),
            requested_segment_rows: validated.requested_segment_rows,
            admitted_segment_rows: validated.admitted_segment_rows,
        })
    }

    pub(crate) fn validated(&self) -> Result<ValidatedBuildConfig> {
        if self.dimension == 0 {
            return Err(ProjectionError::InvalidConfiguration(
                "dimension must be greater than zero".to_string(),
            ));
        }
        if self.segment_rows == 0 {
            return Err(ProjectionError::InvalidConfiguration(
                "segment_rows must be greater than zero".to_string(),
            ));
        }
        let bytes_per_vector = encoded_vector_bytes(self.dimension, self.bit_width);
        let row_bytes = std::mem::size_of::<u64>()
            .saturating_add(2 * std::mem::size_of::<f32>())
            .saturating_add(std::mem::size_of::<f64>())
            .saturating_add(bytes_per_vector);
        let scratch_bytes = self
            .dimension
            .saturating_mul(std::mem::size_of::<f32>())
            .saturating_add(bytes_per_vector)
            .saturating_add(crate::rabitq::scratch_bytes(self.dimension, self.bit_width))
            .saturating_add(BUILD_FIXED_WORKING_BYTES);
        let available_for_rows = self.max_working_bytes.saturating_sub(scratch_bytes);
        let admitted_rows = (available_for_rows / row_bytes).min(self.segment_rows);
        if admitted_rows == 0 {
            return Err(ProjectionError::ResourceBudgetExceeded {
                required: scratch_bytes.saturating_add(row_bytes),
                available: self.max_working_bytes,
            });
        }
        let peak_working_bytes = scratch_bytes.saturating_add(admitted_rows * row_bytes);
        Ok(ValidatedBuildConfig {
            dimension: self.dimension,
            requested_segment_rows: self.segment_rows,
            admitted_segment_rows: admitted_rows,
            max_working_bytes: self.max_working_bytes,
            peak_working_bytes,
            bytes_per_vector,
            bit_width: self.bit_width,
            metric: self.metric,
            transform_seed: self.transform_seed,
            identity: self.identity.clone(),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectionBuildAdmission {
    pub configured_working_bytes: usize,
    pub peak_working_bytes: usize,
    /// Temporary quantizer capacity already included in `peak_working_bytes`.
    /// Hosts may reserve it only around pushes, retaining the remaining state.
    pub quantization_working_bytes: usize,
    pub requested_segment_rows: usize,
    pub admitted_segment_rows: usize,
}

#[derive(Debug, Clone)]
pub(crate) struct ValidatedBuildConfig {
    pub dimension: usize,
    pub bit_width: RaBitQBitWidth,
    pub metric: ProjectionMetric,
    pub requested_segment_rows: usize,
    pub admitted_segment_rows: usize,
    pub max_working_bytes: usize,
    pub peak_working_bytes: usize,
    pub bytes_per_vector: usize,
    pub transform_seed: u64,
    pub identity: ProjectionIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentDescriptor {
    pub index: usize,
    pub base_ordinal: usize,
    pub row_count: usize,
    pub payload_offset: u64,
    pub payload_bytes: u64,
    pub payload_checksum: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionManifest {
    pub protocol: String,
    pub format_version: u32,
    pub bit_width: u8,
    pub algorithm: String,
    pub metric: ProjectionMetric,
    pub transform: String,
    pub quantizer: String,
    pub calibration: String,
    pub transform_seed: u64,
    pub dimension: usize,
    pub requested_segment_rows: usize,
    pub admitted_segment_rows: usize,
    pub configured_build_working_bytes: usize,
    pub peak_build_working_bytes: usize,
    pub document_count: usize,
    pub source_digest: u64,
    pub payload_bytes: u64,
    pub payload_checksum: u32,
    pub identity: ProjectionIdentity,
    pub segments: Vec<SegmentDescriptor>,
}

impl ProjectionManifest {
    /// Capacity retained by the manifest, excluding vector payloads.
    pub fn retained_capacity_bytes(&self) -> usize {
        let strings = [
            &self.protocol,
            &self.algorithm,
            &self.transform,
            &self.quantizer,
            &self.calibration,
        ];
        strings
            .iter()
            .fold(std::mem::size_of::<Self>(), |bytes, value| {
                bytes.saturating_add(value.capacity())
            })
            .saturating_add(
                self.identity
                    .embedding_model
                    .as_ref()
                    .map_or(0, String::capacity),
            )
            .saturating_add(
                self.identity
                    .embedding_version
                    .as_ref()
                    .map_or(0, String::capacity),
            )
            .saturating_add(
                self.segments
                    .capacity()
                    .saturating_mul(std::mem::size_of::<SegmentDescriptor>()),
            )
    }

    pub(crate) fn new(
        config: &ValidatedBuildConfig,
        document_count: usize,
        source_digest: u64,
        payload_bytes: u64,
        payload_checksum: u32,
        segments: Vec<SegmentDescriptor>,
    ) -> Self {
        Self {
            protocol: PROJECTION_PROTOCOL.to_string(),
            format_version: PROJECTION_FORMAT_VERSION,
            bit_width: config.bit_width.bits(),
            algorithm: PROJECTION_ALGORITHM.to_string(),
            metric: config.metric,
            transform: PROJECTION_TRANSFORM.to_string(),
            quantizer: config.bit_width.quantizer().to_string(),
            calibration: PROJECTION_CALIBRATION.to_string(),
            transform_seed: config.transform_seed,
            dimension: config.dimension,
            requested_segment_rows: config.requested_segment_rows,
            admitted_segment_rows: config.admitted_segment_rows,
            configured_build_working_bytes: config.max_working_bytes,
            peak_build_working_bytes: config.peak_working_bytes,
            document_count,
            source_digest,
            payload_bytes,
            payload_checksum,
            identity: config.identity.clone(),
            segments,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.protocol != PROJECTION_PROTOCOL {
            return Err(ProjectionError::CorruptArtifact(format!(
                "unsupported protocol {}",
                self.protocol
            )));
        }
        if self.format_version > PROJECTION_FORMAT_VERSION {
            return Err(ProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::VECTOR_QUANTIZATION_FORMAT,
                    u16::try_from(self.format_version).unwrap_or(u16::MAX),
                    PROJECTION_FORMAT_VERSION as u16,
                ),
            ));
        }
        if self.format_version != PROJECTION_FORMAT_VERSION {
            return Err(ProjectionError::CorruptArtifact(format!(
                "unsupported format version {}; rebuild the development RaBitQ index from raw vectors",
                self.format_version
            )));
        }
        let bit_width = RaBitQBitWidth::from_bits(self.bit_width)?;
        if self.algorithm != PROJECTION_ALGORITHM
            || self.transform != PROJECTION_TRANSFORM
            || self.quantizer != bit_width.quantizer()
            || self.calibration != PROJECTION_CALIBRATION
        {
            return Err(ProjectionError::CorruptArtifact(
                "unsupported algorithm, metric, transform, quantizer, or calibration".to_string(),
            ));
        }
        if self.dimension == 0
            || self.admitted_segment_rows == 0
            || self.peak_build_working_bytes == 0
            || self.peak_build_working_bytes > self.configured_build_working_bytes
        {
            return Err(ProjectionError::CorruptArtifact(
                "dimension, segment rows, or build resource admission is invalid".to_string(),
            ));
        }

        let mut expected_offset = 0u64;
        let mut expected_ordinal = 0usize;
        for (index, segment) in self.segments.iter().enumerate() {
            if segment.index != index
                || segment.base_ordinal != expected_ordinal
                || segment.payload_offset != expected_offset
                || segment.row_count == 0
                || segment.row_count > self.admitted_segment_rows
            {
                return Err(ProjectionError::CorruptArtifact(format!(
                    "segment {} has an invalid index, ordinal, offset, or row count",
                    segment.index
                )));
            }
            let expected_bytes =
                segment_payload_bytes(self.dimension, bit_width, segment.row_count);
            if segment.payload_bytes != expected_bytes as u64 {
                return Err(ProjectionError::CorruptArtifact(format!(
                    "segment {} payload length mismatch",
                    segment.index
                )));
            }
            expected_offset = expected_offset.saturating_add(segment.payload_bytes);
            expected_ordinal = expected_ordinal.saturating_add(segment.row_count);
        }
        if expected_offset != self.payload_bytes || expected_ordinal != self.document_count {
            return Err(ProjectionError::CorruptArtifact(
                "manifest totals do not match segment descriptors".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionBuildReport {
    pub document_count: usize,
    pub segment_count: usize,
    pub raw_vector_bytes: u64,
    pub projection_payload_bytes: u64,
    pub configured_working_bytes: usize,
    pub peak_working_bytes: usize,
    pub requested_segment_rows: usize,
    pub admitted_segment_rows: usize,
}

#[derive(Debug)]
pub(crate) struct QuantizedSegment {
    pub base_ordinal: usize,
    pub ids: Vec<u64>,
    pub reconstruction_scales: Vec<f32>,
    pub reconstruction_offsets: Vec<f32>,
    pub original_norms: Vec<f64>,
    pub codes: Vec<u8>,
}

impl QuantizedSegment {
    pub(crate) fn payload_len(&self) -> usize {
        self.ids.len() * std::mem::size_of::<u64>()
            + self.reconstruction_scales.len() * std::mem::size_of::<f32>()
            + self.reconstruction_offsets.len() * std::mem::size_of::<f32>()
            + self.original_norms.len() * std::mem::size_of::<f64>()
            + self.codes.len()
    }

    pub fn with_capacity(config: &ValidatedBuildConfig, base_ordinal: usize) -> Self {
        Self {
            base_ordinal,
            ids: Vec::with_capacity(config.admitted_segment_rows),
            reconstruction_scales: Vec::with_capacity(config.admitted_segment_rows),
            reconstruction_offsets: Vec::with_capacity(config.admitted_segment_rows),
            original_norms: Vec::with_capacity(config.admitted_segment_rows),
            codes: Vec::with_capacity(
                config
                    .admitted_segment_rows
                    .saturating_mul(config.bytes_per_vector),
            ),
        }
    }

    pub fn row_count(&self) -> usize {
        self.ids.len()
    }

    pub fn empty(base_ordinal: usize) -> Self {
        Self {
            base_ordinal,
            ids: Vec::new(),
            reconstruction_scales: Vec::new(),
            reconstruction_offsets: Vec::new(),
            original_norms: Vec::new(),
            codes: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }
}

#[derive(Debug)]
pub struct InMemoryProjection {
    pub(crate) manifest: ProjectionManifest,
    pub(crate) segments: Vec<QuantizedSegment>,
    pub(crate) build_report: ProjectionBuildReport,
}

impl InMemoryProjection {
    /// Allocated capacity, including partially filled quantized segments.
    pub fn retained_capacity_bytes(&self) -> usize {
        self.segments.iter().fold(
            self.manifest
                .retained_capacity_bytes()
                .saturating_add(std::mem::size_of::<Self>())
                .saturating_add(
                    self.segments
                        .capacity()
                        .saturating_mul(std::mem::size_of::<QuantizedSegment>()),
                ),
            |bytes, segment| {
                bytes
                    .saturating_add(
                        segment
                            .ids
                            .capacity()
                            .saturating_mul(std::mem::size_of::<u64>()),
                    )
                    .saturating_add(
                        segment
                            .reconstruction_scales
                            .capacity()
                            .saturating_mul(std::mem::size_of::<f32>()),
                    )
                    .saturating_add(
                        segment
                            .reconstruction_offsets
                            .capacity()
                            .saturating_mul(std::mem::size_of::<f32>()),
                    )
                    .saturating_add(
                        segment
                            .original_norms
                            .capacity()
                            .saturating_mul(std::mem::size_of::<f64>()),
                    )
                    .saturating_add(segment.codes.capacity())
            },
        )
    }

    pub fn manifest(&self) -> &ProjectionManifest {
        &self.manifest
    }

    pub fn build_report(&self) -> &ProjectionBuildReport {
        &self.build_report
    }
}

pub(crate) fn segment_payload_bytes(
    dimension: usize,
    bit_width: RaBitQBitWidth,
    rows: usize,
) -> usize {
    rows.saturating_mul(
        std::mem::size_of::<u64>()
            .saturating_add(2 * std::mem::size_of::<f32>())
            .saturating_add(std::mem::size_of::<f64>())
            .saturating_add(encoded_vector_bytes(dimension, bit_width)),
    )
}

pub(crate) fn ids_bytes(rows: usize) -> usize {
    rows.saturating_mul(std::mem::size_of::<u64>())
}

pub(crate) fn reconstruction_factor_bytes(rows: usize) -> usize {
    rows.saturating_mul(std::mem::size_of::<f32>())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_bit_width_favors_recall_over_faiss_standard_rabitq() {
        assert_eq!(DEFAULT_PROJECTION_BIT_WIDTH, 4);
        assert_eq!(RaBitQBitWidth::default(), RaBitQBitWidth::Four);
        assert_eq!(RaBitQBitWidth::default().quantizer(), PROJECTION_QUANTIZER);
    }

    #[test]
    fn manifest_validate_refuses_newer_format_version_as_unsupported_format() {
        let manifest = ProjectionManifest {
            protocol: PROJECTION_PROTOCOL.to_string(),
            format_version: PROJECTION_FORMAT_VERSION + 1,
            bit_width: DEFAULT_PROJECTION_BIT_WIDTH,
            algorithm: PROJECTION_ALGORITHM.to_string(),
            metric: ProjectionMetric::Cosine,
            transform: PROJECTION_TRANSFORM.to_string(),
            quantizer: PROJECTION_QUANTIZER.to_string(),
            calibration: PROJECTION_CALIBRATION.to_string(),
            transform_seed: 1,
            dimension: 4,
            requested_segment_rows: 16,
            admitted_segment_rows: 16,
            configured_build_working_bytes: 1024,
            peak_build_working_bytes: 0,
            document_count: 0,
            source_digest: 0,
            payload_bytes: 0,
            payload_checksum: 0,
            identity: ProjectionIdentity::new(1),
            segments: Vec::new(),
        };
        assert!(matches!(
            manifest.validate(),
            Err(ProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::VECTOR_QUANTIZATION_FORMAT,
                    found: 3,
                    supported: 2,
                }
            ))
        ));
    }
}
