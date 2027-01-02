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

use crate::{
    scan::{FileSegmentRangeReader, SegmentRangeReader, SegmentReadRange},
    snapshot::{SnapshotCommitError, SnapshotCoordinator, SnapshotReadGuard},
};
#[cfg(test)]
use hawdb_core::LogicalType;
use hawdb_core::Uuid;
use hawdb_integrity::Sha256Digest;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::hash::Hash;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::Arc;

pub mod bound_write;
pub use bound_write::{
    BoundBigIntOperand, BoundNumericExpr, BoundParams, BoundPredicate, BoundRelationalWrite,
    BoundUpdateAssignment, BoundUpdateValue, BoundWritePlan, PendingRelationalWrite,
};
mod codec;
pub(crate) use codec::schema_encoding;
mod compaction;
mod constraints;
mod index_range;
mod index_shadow;
mod materialized_view;
mod numeric_expression;
pub(crate) use index_range::EncodedRelationalIndexRange;
pub use index_range::{RelationalIndexBound, RelationalIndexBounds};
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) use index_shadow::relational_schema_digest;
pub(crate) use index_shadow::{
    IndexReadAdmission, IndexReadBudgetDimension, IndexReadBudgetExhausted, IndexReadBudgetScope,
    IndexReadCharge, IndexReadObserver, IndexReadPreflightError,
};
pub(crate) use materialized_view::{
    decode_search_document_ordinal, search_index_bounds_key, search_index_bounds_upper_key,
    search_index_document_key, search_index_filter_bounds_key,
    search_index_filter_bounds_upper_key, search_index_filter_sealed_block_key,
    search_index_sealed_block_key, SparseSearchIndexHydrationTarget,
};
pub use materialized_view::{
    decode_search_sealed_block, decode_search_sealed_block_header, encode_search_index_filter_key,
    encode_search_index_filter_key_into, is_supported_search_filter_type,
    search_index_backfill_key, search_index_block_bounds_range, search_index_block_fence,
    search_index_dictionary_key, search_index_filter_block_bounds_range,
    search_index_filter_dictionary_key, search_index_filter_key_encoded_len,
    search_index_filter_sealed_block_window, search_index_length_block_key,
    search_index_length_block_range, search_index_length_block_start,
    search_index_sealed_block_after_range, search_index_sealed_block_range,
    search_index_sealed_block_window, search_index_statistics_key, MaterializedViewColumn,
    MaterializedViewDefinition, MaterializedViewExpression, SearchBlockBounds, SearchDocumentEntry,
    SearchIndexAnalyzer, SearchIndexBackfillCursor, SearchIndexSpec, SearchIndexStatistics,
    SearchLengthBlock, SearchPosting, SearchPostingBlockHeader, SearchTermDictionary,
    SEARCH_INDEX_BLOCK_POSTINGS, SEARCH_INDEX_COLUMN_COUNT, SEARCH_INDEX_DATA_COLUMN,
    SEARCH_INDEX_KIND_COLUMN, SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS, SEARCH_INDEX_MAX_BLOCK_POSTINGS,
    SEARCH_INDEX_MAX_FILTER_COLUMNS, SEARCH_INDEX_MAX_TOKEN_BYTES, SEARCH_INDEX_NAME_COLUMN,
    SEARCH_INDEX_SLOT_COLUMN, SEARCH_INDEX_TAIL_POSTINGS,
};
pub use numeric_expression::{
    RelationalNumericExpression, MAX_NUMERIC_EXPRESSION_DEPTH, MAX_NUMERIC_EXPRESSION_NODES,
};
mod admitted_point;
mod ordered_key;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) use ordered_key::encode_ordered_relational_key;
mod primary_key_range;
#[doc(hidden)]
pub use admitted_point::{
    RelationalAdmittedPoint, RelationalPointAllocation, RelationalPointReadRequest,
};
use primary_key_range::{equality as mutation_equality, mutation_primary_key_range};
pub use primary_key_range::{RelationalKeyRange, RelationalPrimaryKeyRange};
pub(crate) mod overflow;
mod recovery;
mod resident_rows;
mod row_page;
use resident_rows::RelationalRowPages;

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static ROW_PAGE_PUBLISH_OUTCOME_UNKNOWN: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Test hook (#2217): the next row-page artifact publication on this thread
/// completes its rename and then reports `PublishOutcomeUnknown`, as a lost
/// reply after the rename does. Fires once.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn fail_next_row_page_publication_after_rename() {
    ROW_PAGE_PUBLISH_OUTCOME_UNKNOWN.with(|armed| armed.set(true));
}

/// Consumes the hook armed by [`fail_next_row_page_publication_after_rename`].
fn take_row_page_publish_outcome_unknown() -> bool {
    #[cfg(any(test, feature = "test-support"))]
    {
        ROW_PAGE_PUBLISH_OUTCOME_UNKNOWN.with(|armed| armed.replace(false))
    }
    #[cfg(not(any(test, feature = "test-support")))]
    {
        false
    }
}
pub(crate) use row_page::CheckpointSnapshotPointRequest;
pub use row_page::ReadCacheUse;

pub use codec::{
    decode_relational_checkpoint, decode_relational_checkpoint_file,
    decode_relational_checkpoint_file_with_index_load, decode_relational_checkpoint_from_row_root,
    decode_relational_checkpoint_with_index_load, decode_relational_wal_batch,
    encode_relational_checkpoint, encode_relational_checkpoint_to_writer,
    encode_relational_wal_batch, encode_relational_wal_batch_with_captures,
    encode_relational_wal_batch_with_owned_captures, encode_relational_wal_batch_with_pending,
    encode_relational_wal_batch_with_replay_access, EncodedRelationalWalBatch,
    RelationalCheckpoint, RelationalCheckpointIndexLoad, RelationalDecodeLimits,
    RelationalWalBatch,
};
pub(crate) use codec::{
    decode_relational_checkpoint_file_with_work_context, decode_relational_row_payload,
    decode_relational_table_schema, decode_relational_wal_batch_owned, decode_row_owned,
    decode_schema_owned, encode_relational_checkpoint_with_work_context,
    encode_relational_row_payload, encode_relational_row_payload_with_work_context,
    encode_relational_table_schema, validate_relational_checkpoint_file_format, CheckpointOutputIo,
};
#[doc(hidden)]
pub use compaction::relational_row_page_compaction_publication_config;
pub use compaction::{
    RelationalOverflowCompactionConfig, RelationalOverflowCompactionReport,
    RelationalRowPageCompactionConfig, RelationalRowPageCompactionReport,
};
pub use constraints::RelationalConstraintIndex;
pub use index_shadow::{
    relational_index_recovery_delta_file, relational_index_shadow_artifact_file,
    relational_index_shadow_manifest_generation_file, RelationalIndexArtifactMetadata,
    RelationalIndexGenerationArtifacts, RelationalIndexGenerationIdentity,
    RelationalIndexLiveUnavailable, RelationalIndexPrefixStatistics, RelationalIndexReadLimits,
    RelationalIndexReadReport, RelationalIndexRecoveryBuilder, RelationalIndexRecoveryConfig,
    RelationalIndexRecoveryManifest, RelationalIndexRecoveryReadReport,
    RelationalIndexRecoveryReader, RelationalIndexRecoveryReport, RelationalIndexRootDescriptor,
    RelationalIndexRowSource, RelationalIndexShadowBuildReport,
    RelationalIndexShadowCheckpointReport, RelationalIndexShadowCheckpointStatus,
    RelationalIndexShadowConfig, RelationalIndexShadowError, RelationalIndexShadowManifest,
    RelationalIndexShadowReader, RelationalIndexShadowRecoveryStatus, RelationalIndexShadowState,
    RelationalIndexShadowWriter, RelationalIndexStatistics, DEFAULT_RELATIONAL_INDEX_READ_BYTES,
    DEFAULT_RELATIONAL_INDEX_READ_PAGES, DEFAULT_RELATIONAL_INDEX_READ_ROWS,
    DEFAULT_RELATIONAL_INDEX_READ_TREE_HEIGHT, DEFAULT_RELATIONAL_INDEX_RECOVERY_DIRTY_BYTES,
    DEFAULT_RELATIONAL_INDEX_RECOVERY_DIRTY_ENTRIES,
    DEFAULT_RELATIONAL_INDEX_RECOVERY_MANIFEST_BYTES, DEFAULT_RELATIONAL_INDEX_RECOVERY_PAGES,
    DEFAULT_RELATIONAL_INDEX_SHADOW_BUILD_METADATA_BYTES,
    DEFAULT_RELATIONAL_INDEX_SHADOW_MANIFEST_BYTES, DEFAULT_RELATIONAL_INDEX_SHADOW_ROOTS,
    DEFAULT_RELATIONAL_INDEX_SORT_MEMORY_BYTES, DEFAULT_RELATIONAL_INDEX_SORT_MERGE_FAN_IN,
    DEFAULT_RELATIONAL_INDEX_SORT_RUNS, DEFAULT_RELATIONAL_INDEX_SORT_SPILL_BYTES,
    RELATIONAL_INDEX_RECOVERY_MANIFEST_FILE, RELATIONAL_INDEX_SHADOW_MANIFEST_FILE,
};
pub(crate) use index_shadow::{
    relational_index_recovery_manifest_generation_file, relational_index_recovery_prefix_file,
    schema_digest_for_binding,
};
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) use overflow::{protected_column_positions, StreamingOverflowBulkWriter};
pub use overflow::{
    relational_overflow_descriptor_file, relational_overflow_extent_file,
    relational_overflow_manifest_generation_file, RelationalHydrationBudget,
    RelationalOverflowArtifactMetadata, RelationalOverflowConfig,
    RelationalOverflowExactGenerationRequest, RelationalOverflowExactPublicationReport,
    RelationalOverflowExtentDescriptor, RelationalOverflowExtentInput,
    RelationalOverflowGenerationArtifacts, RelationalOverflowInputs, RelationalOverflowInputsIter,
    RelationalOverflowPublicationConfig, RelationalOverflowPublicationError,
    RelationalOverflowPublicationPhase, RelationalOverflowPublicationReport,
    RelationalOverflowPublisher, RelationalOverflowRef, RelationalOverflowReferenceSet,
    RelationalOverflowReferenceSetBuilder, RelationalOverflowReferenceSortConfig,
    RelationalOverflowReferenceSortReport, RelationalOverflowRootBinding,
    RelationalOverflowRootManifest, RelationalOverflowRootReader,
    DEFAULT_MAX_RELATIONAL_HYDRATION_BYTES, DEFAULT_RELATIONAL_OVERFLOW_EXTENTS,
    DEFAULT_RELATIONAL_OVERFLOW_MANIFEST_BYTES, DEFAULT_RELATIONAL_OVERFLOW_NEW_EXTENT_BYTES,
    DEFAULT_RELATIONAL_OVERFLOW_REFERENCE_OCCURRENCES, DEFAULT_RELATIONAL_OVERFLOW_REFERENCE_RUNS,
    DEFAULT_RELATIONAL_OVERFLOW_REFERENCE_SORT_MEMORY_BYTES,
    DEFAULT_RELATIONAL_OVERFLOW_REFERENCE_SPILL_BYTES, DEFAULT_RELATIONAL_OVERFLOW_THRESHOLD_BYTES,
    RELATIONAL_OVERFLOW_MANIFEST_FILE,
};
pub(crate) use recovery::{PreparedRelationalRecoverySelector, RELATIONAL_RECOVERY_SOURCE_BYTES};
pub use recovery::{
    RelationalRecoveryFence, RelationalRecoverySourceBuilder, RelationalRecoverySourceIdentity,
};
pub(crate) use row_page::relational_row_delta_prefix_file;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) use row_page::{
    encoded_row_len, BulkTableRootInput, StreamingRowPageBulkWriter, ROW_PAGE_HEADER_BYTES,
    ROW_SLOT_BYTES,
};
pub use row_page::{
    relational_row_delta_manifest_generation_file, relational_row_delta_run_file,
    relational_row_page_artifact_file, relational_row_page_dir_blocks_file,
    relational_row_page_manifest_generation_file, relational_row_page_root_descriptor_file,
    relational_row_page_root_key_file, ImmutableRelationalRowPage, PrebuiltChunkedBase,
    RelationalLiveOverlayKind, RelationalLiveOverlayLimitRefusal, RelationalLiveOverlayShortfall,
    RelationalProjectedField, RelationalProjectedFieldRef, RelationalProjectedRow,
    RelationalProjectedRowRef, RelationalProjectedRowView, RelationalRowDeltaBaseBinding,
    RelationalRowDeltaBuilder, RelationalRowDeltaConfig, RelationalRowDeltaError,
    RelationalRowDeltaGeneration, RelationalRowDeltaManifest, RelationalRowDeltaPublicationPhase,
    RelationalRowDeltaReadReport, RelationalRowDeltaReader, RelationalRowDeltaReport,
    RelationalRowDeltaTableMetadata, RelationalRowLiveUnavailable,
    RelationalRowPageArtifactMetadata, RelationalRowPageBootstrap,
    RelationalRowPageBootstrapReport, RelationalRowPageCheckpointError,
    RelationalRowPageCumulativeReadRemaining, RelationalRowPageCumulativeReadReport,
    RelationalRowPageDemandReadError, RelationalRowPageDemandReadLimits,
    RelationalRowPageDemandReadReport, RelationalRowPageDemandReader, RelationalRowPageEntry,
    RelationalRowPageError, RelationalRowPageGenerationArtifacts,
    RelationalRowPageGenerationRequest, RelationalRowPageId, RelationalRowPageIdAllocator,
    RelationalRowPageIntegrity, RelationalRowPageLimits, RelationalRowPageLiveError,
    RelationalRowPageMutationError, RelationalRowPageMutationPlan,
    RelationalRowPageMutationPlanner, RelationalRowPagePartitionAbsenceProof,
    RelationalRowPagePhysicalGeneration, RelationalRowPageProjectedFields,
    RelationalRowPageProjectedRange, RelationalRowPageProjectedRangeFields,
    RelationalRowPagePublicationConfig, RelationalRowPagePublicationError,
    RelationalRowPagePublicationPhase, RelationalRowPagePublicationReport,
    RelationalRowPagePublisher, RelationalRowPageReadView, RelationalRowPageReadViewIdentity,
    RelationalRowPageRecoveredValue, RelationalRowPageRecoveryStatus,
    RelationalRowPageRewriteConfig, RelationalRowPageRootDescriptor, RelationalRowPageRootManifest,
    RelationalRowPageRootReader, RelationalRowPageServingResources,
    RelationalRowPageSnapshotPointReport, RelationalRowPageSnapshotPointsReport,
    RelationalRowPageSnapshotRangeReport, RelationalRowPageSnapshotReadError,
    RelationalRowPageSnapshotReadLimits, RelationalRowPageSnapshotReader,
    RelationalRowPageSnapshotRowSource, RelationalRowPageState, RelationalRowPageTableDelta,
    RelationalRowPageTableRoot, RelationalRowPageView, RelationalRowSchemaRewrite,
    RowPageDirMigrateStep, RowPageDirMigrator, DEFAULT_MIGRATE_LEAVES_PER_STEP,
    DEFAULT_RELATIONAL_ROW_DELTA_CHECKPOINT_RUNS, DEFAULT_RELATIONAL_ROW_DELTA_DIRTY_BYTES,
    DEFAULT_RELATIONAL_ROW_DELTA_DIRTY_ENTRIES, DEFAULT_RELATIONAL_ROW_DELTA_MANIFEST_BYTES,
    DEFAULT_RELATIONAL_ROW_DELTA_RUNS, DEFAULT_RELATIONAL_ROW_DELTA_RUN_BYTES,
    DEFAULT_RELATIONAL_ROW_PAGE_BYTES, DEFAULT_RELATIONAL_ROW_PAGE_COLUMNS,
    DEFAULT_RELATIONAL_ROW_PAGE_DIRTY_BYTES, DEFAULT_RELATIONAL_ROW_PAGE_DIRTY_PAGES,
    DEFAULT_RELATIONAL_ROW_PAGE_INLINE_VALUE_BYTES, DEFAULT_RELATIONAL_ROW_PAGE_KEY_BYTES,
    DEFAULT_RELATIONAL_ROW_PAGE_MANIFEST_BYTES, DEFAULT_RELATIONAL_ROW_PAGE_READ_BYTES,
    DEFAULT_RELATIONAL_ROW_PAGE_READ_PAGES, DEFAULT_RELATIONAL_ROW_PAGE_READ_PINS,
    DEFAULT_RELATIONAL_ROW_PAGE_READ_ROWS, DEFAULT_RELATIONAL_ROW_PAGE_READ_TREE_HEIGHT,
    DEFAULT_RELATIONAL_ROW_PAGE_ROOT_KEY_BYTES, DEFAULT_RELATIONAL_ROW_PAGE_ROOT_PAGES,
    DEFAULT_RELATIONAL_ROW_PAGE_ROWS, DEFAULT_RELATIONAL_ROW_PAGE_ROW_BYTES,
    DEFAULT_RELATIONAL_ROW_PAGE_TABLES, DEFAULT_RELATIONAL_ROW_PAGE_TARGET_BYTES,
    DEFAULT_RELATIONAL_ROW_PAGE_VALUE_BYTES, DEFAULT_RELATIONAL_ROW_SNAPSHOT_OVERLAY_BYTES,
    DEFAULT_RELATIONAL_ROW_SNAPSHOT_OVERLAY_ENTRIES, RELATIONAL_ROW_DELTA_MANIFEST_FILE,
    RELATIONAL_ROW_PAGE_MANIFEST_FILE, ROW_DIR_MIGRATE_DIR,
};

pub const DEFAULT_MAX_RELATIONAL_MUTATION_ROWS: usize = 250_000;
pub const DEFAULT_MAX_RELATIONAL_MUTATION_BYTES: usize = 64 * 1024 * 1024;
pub const MOBILE_EMBEDDED_MAX_RELATIONAL_MUTATION_ROWS: usize = 25_000;
pub const MOBILE_EMBEDDED_MAX_RELATIONAL_MUTATION_BYTES: usize = 8 * 1024 * 1024;
pub const DEFAULT_MAX_RELATIONAL_INDEX_CHANGES: usize = 500_000;
pub const DEFAULT_MAX_RELATIONAL_INDEX_CHANGE_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_MAX_RELATIONAL_ROW_CHANGES: usize = 100_000;
pub const DEFAULT_MAX_RELATIONAL_ROW_CHANGE_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_MAX_RELATIONAL_PRIMARY_KEY_CHANGES: usize = 4_096;
pub const DEFAULT_MAX_RELATIONAL_PRIMARY_KEY_CHANGE_BYTES: usize = 256 * 1024;
pub const RELATIONAL_PRIMARY_INDEX_NAME: &str = "__primary__";
const RELATIONAL_UNIQUE_INDEX_PREFIX: &str = "__unique_";
const RELATIONAL_FOREIGN_KEY_INDEX_PREFIX: &str = "__foreign_key_";

/// Typed foreground relational-work policy shared by database configuration,
/// resource profiles, SQL staging, and foreground commit admission (#1332).
///
/// Tightening this policy never alters WAL decode limits or blocks recovery,
/// reclamation, or checkpoint replay of already-committed transactions, which
/// continue to use [`RelationalMutationLimits::for_recovery`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalWorkPolicy {
    pub max_mutation_rows: NonZeroUsize,
    pub max_mutation_payload_bytes: NonZeroUsize,
}

impl RelationalWorkPolicy {
    pub const fn new(
        max_mutation_rows: NonZeroUsize,
        max_mutation_payload_bytes: NonZeroUsize,
    ) -> Self {
        Self {
            max_mutation_rows,
            max_mutation_payload_bytes,
        }
    }

    /// Default shared-host policy preserving the 250,000-row / 64 MiB ceiling.
    pub const fn shared_host() -> Self {
        Self {
            max_mutation_rows: match NonZeroUsize::new(DEFAULT_MAX_RELATIONAL_MUTATION_ROWS) {
                Some(value) => value,
                None => panic!("default relational mutation row limit is non-zero"),
            },
            max_mutation_payload_bytes: match NonZeroUsize::new(
                DEFAULT_MAX_RELATIONAL_MUTATION_BYTES,
            ) {
                Some(value) => value,
                None => panic!("default relational mutation byte limit is non-zero"),
            },
        }
    }

    /// Tighter default for memory-constrained embedded hosts, aligned with the
    /// `MobileEmbedded` mutation operation budget (25,000 rows / 8 MiB payload).
    pub const fn mobile_embedded() -> Self {
        Self {
            max_mutation_rows: match NonZeroUsize::new(MOBILE_EMBEDDED_MAX_RELATIONAL_MUTATION_ROWS)
            {
                Some(value) => value,
                None => panic!("mobile embedded relational mutation row limit is non-zero"),
            },
            max_mutation_payload_bytes: match NonZeroUsize::new(
                MOBILE_EMBEDDED_MAX_RELATIONAL_MUTATION_BYTES,
            ) {
                Some(value) => value,
                None => panic!("mobile embedded relational mutation byte limit is non-zero"),
            },
        }
    }

    /// Validates that the configured byte ceiling is representable as an
    /// allocation size and returns the corresponding mutation limits.
    pub fn validate(&self) -> Result<RelationalMutationLimits, hawdb_core::HawDBError> {
        if self.max_mutation_payload_bytes.get() > isize::MAX as usize {
            return Err(hawdb_core::HawDBError::Semantic(format!(
                "relational work policy max_mutation_payload_bytes ({}) exceeds isize::MAX",
                self.max_mutation_payload_bytes.get()
            )));
        }
        Ok(self.mutation_limits())
    }

    pub const fn mutation_limits(&self) -> RelationalMutationLimits {
        RelationalMutationLimits {
            max_rows: self.max_mutation_rows,
            max_payload_bytes: self.max_mutation_payload_bytes,
        }
    }
}

impl Default for RelationalWorkPolicy {
    fn default() -> Self {
        Self::shared_host()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalMutationLimits {
    pub max_rows: NonZeroUsize,
    pub max_payload_bytes: NonZeroUsize,
}

impl RelationalMutationLimits {
    pub(crate) fn for_recovery() -> Self {
        // Durable transactions were already admitted. Replaying them must not
        // depend on the host's current foreground work policy. Decode bounds,
        // allocation reservations and integrity checks still apply.
        Self {
            max_rows: NonZeroUsize::MAX,
            max_payload_bytes: NonZeroUsize::MAX,
        }
    }
}

impl Default for RelationalMutationLimits {
    fn default() -> Self {
        RelationalWorkPolicy::default().mutation_limits()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalIndexChangeCaptureLimits {
    pub max_entries: NonZeroUsize,
    pub max_bytes: NonZeroUsize,
}

impl Default for RelationalIndexChangeCaptureLimits {
    fn default() -> Self {
        Self {
            max_entries: NonZeroUsize::new(DEFAULT_MAX_RELATIONAL_INDEX_CHANGES)
                .expect("default relational index change limit is non-zero"),
            max_bytes: NonZeroUsize::new(DEFAULT_MAX_RELATIONAL_INDEX_CHANGE_BYTES)
                .expect("default relational index change byte limit is non-zero"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalRowChangeCaptureLimits {
    pub max_entries: NonZeroUsize,
    pub max_bytes: NonZeroUsize,
}

impl Default for RelationalRowChangeCaptureLimits {
    fn default() -> Self {
        Self {
            max_entries: NonZeroUsize::new(DEFAULT_MAX_RELATIONAL_ROW_CHANGES)
                .expect("default relational row change limit is non-zero"),
            max_bytes: NonZeroUsize::new(DEFAULT_MAX_RELATIONAL_ROW_CHANGE_BYTES)
                .expect("default relational row change byte limit is non-zero"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalPrimaryKeyChangeCaptureLimits {
    pub max_entries: NonZeroUsize,
    pub max_bytes: NonZeroUsize,
}

impl Default for RelationalPrimaryKeyChangeCaptureLimits {
    fn default() -> Self {
        Self {
            max_entries: NonZeroUsize::new(DEFAULT_MAX_RELATIONAL_PRIMARY_KEY_CHANGES)
                .expect("default relational primary-key change limit is non-zero"),
            max_bytes: NonZeroUsize::new(DEFAULT_MAX_RELATIONAL_PRIMARY_KEY_CHANGE_BYTES)
                .expect("default relational primary-key change byte limit is non-zero"),
        }
    }
}

pub use hawdb_storage_contracts::relational::{
    RelationalKey, RelationalScalarType, RelationalValue, RelationalValueRef,
};

pub(crate) trait RelationalValueRefCheckpointExt {
    fn to_owned_value_with_allocations(
        self,
        context: &crate::background::CheckpointDecodeContext,
    ) -> Result<RelationalValue, RelationalError>;
}

impl RelationalValueRefCheckpointExt for RelationalValueRef<'_> {
    fn to_owned_value_with_allocations(
        self,
        context: &crate::background::CheckpointDecodeContext,
    ) -> Result<RelationalValue, RelationalError> {
        let admission = RelationalError::from_admission;
        let value = match self {
            Self::Text(value) => RelationalValue::Text(context.string(value).map_err(admission)?),
            Self::Bytea(_) | Self::Vector(_) => {
                let (value, vector) = match self {
                    Self::Bytea(value) => (value, false),
                    Self::Vector(value) => (value.encoded(), true),
                    _ => unreachable!(),
                };
                let mut bytes = context.vector_capacity(value.len()).map_err(admission)?;
                for chunk in value.chunks(64 * 1024) {
                    let unit = context.start_unit().map_err(RelationalError::from_work)?;
                    bytes.extend_from_slice(chunk);
                    unit.finish();
                }
                if vector {
                    RelationalValue::Vector(
                        crate::background::decode_vector(bytes, Some(&context.work))
                            .map_err(admission)?,
                    )
                } else {
                    RelationalValue::Bytea(bytes)
                }
            }
            _ => self.to_owned_value(),
        };
        context.checkpoint().map_err(RelationalError::from_work)?;
        Ok(value)
    }
}

pub(crate) trait RelationalKeyCheckpointExt: Sized {
    fn clone_with_allocations(
        &self,
        context: &crate::background::CheckpointDecodeContext,
    ) -> Result<Self, RelationalError>;
}

impl RelationalKeyCheckpointExt for RelationalKey {
    fn clone_with_allocations(
        &self,
        context: &crate::background::CheckpointDecodeContext,
    ) -> Result<Self, RelationalError> {
        let mut values = context
            .vector_capacity(self.0.len())
            .map_err(RelationalError::from_admission)?;
        for value in &self.0 {
            let value = value.as_ref().to_owned_value_with_allocations(context)?;
            let unit = context.start_unit().map_err(RelationalError::from_work)?;
            values.push(value);
            unit.finish();
        }
        context.checkpoint().map_err(RelationalError::from_work)?;
        Ok(Self(values))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalColumnSchema {
    pub name: String,
    pub scalar_type: RelationalScalarType,
    pub nullable: bool,
    pub default: Option<RelationalColumnDefault>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalIdentitySpec {
    pub always: bool,
    pub start: i64,
    pub increment: i64,
    /// Next value to allocate, or `None` once the sequence has emitted its
    /// final representable `BIGINT` value and is exhausted.
    pub next_value: Option<i64>,
}

pub(crate) fn identity_default_bytes(spec: RelationalIdentitySpec) -> [u8; 26] {
    let mut out = [0u8; 26];
    out[0] = u8::from(spec.always);
    out[1..9].copy_from_slice(&spec.start.to_le_bytes());
    out[9..17].copy_from_slice(&spec.increment.to_le_bytes());
    match spec.next_value {
        Some(next_value) => {
            out[17] = 1;
            out[18..26].copy_from_slice(&next_value.to_le_bytes());
        }
        None => {
            out[17] = 0;
        }
    }
    out
}

pub(crate) fn decode_identity_default(
    bytes: [u8; 26],
) -> Result<RelationalColumnDefault, RelationalError> {
    let always = match bytes[0] {
        0 => false,
        1 => true,
        tag => {
            return Err(RelationalError::Corruption(format!(
                "invalid identity always tag {tag}"
            )));
        }
    };
    let start = i64::from_le_bytes(bytes[1..9].try_into().expect("8 bytes"));
    let increment = i64::from_le_bytes(bytes[9..17].try_into().expect("8 bytes"));
    let raw_next = i64::from_le_bytes(bytes[18..26].try_into().expect("8 bytes"));
    let next_value = match bytes[17] {
        0 => {
            if raw_next != 0 {
                return Err(RelationalError::Corruption(
                    "invalid exhausted identity default with non-zero payload".into(),
                ));
            }
            None
        }
        1 => Some(raw_next),
        tag => {
            return Err(RelationalError::Corruption(format!(
                "invalid identity state tag {tag}"
            )));
        }
    };
    if increment == 0 {
        return Err(RelationalError::Corruption(
            "invalid identity default with zero increment".into(),
        ));
    }
    if (increment > 0 && (start < 1 || next_value.is_some_and(|v| v < 1)))
        || (increment < 0 && (start > -1 || next_value.is_some_and(|v| v > -1)))
    {
        return Err(RelationalError::Corruption(
            "invalid identity default outside direction bounds".into(),
        ));
    }
    Ok(RelationalColumnDefault::Identity(RelationalIdentitySpec {
        always,
        start,
        increment,
        next_value,
    }))
}

pub(crate) fn validate_identity_default(
    column: &RelationalColumnSchema,
    spec: RelationalIdentitySpec,
) -> Result<(), RelationalError> {
    if column.scalar_type != RelationalScalarType::BigInt {
        return Err(RelationalError::Schema(format!(
            "identity column {} must be BIGINT",
            column.name
        )));
    }
    if column.nullable {
        return Err(RelationalError::Schema(format!(
            "identity column {} must be NOT NULL",
            column.name
        )));
    }
    if spec.increment == 0 {
        return Err(RelationalError::Schema(format!(
            "identity column {} increment must not be zero",
            column.name
        )));
    }
    if spec.increment > 0 && (spec.start < 1 || spec.next_value.is_some_and(|v| v < 1)) {
        return Err(RelationalError::Schema(format!(
            "identity column {} START value ({}) cannot be less than minimum value (1)",
            column.name, spec.start
        )));
    }
    if spec.increment < 0 && (spec.start > -1 || spec.next_value.is_some_and(|v| v > -1)) {
        return Err(RelationalError::Schema(format!(
            "identity column {} START value ({}) cannot be greater than maximum value (-1)",
            column.name, spec.start
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalColumnDefault {
    Literal(RelationalValue),
    UuidV7,
    /// `CURRENT_TIMESTAMP[(p)]`/`now()` (zoned) or `LOCALTIMESTAMP[(p)]`
    /// (local), materialized for each inserted row before it is logged.
    CurrentTimestamp(hawdb_core::sql_timestamp::TimestampType),
    /// PostgreSQL 18.0 `GENERATED { BY DEFAULT | ALWAYS } AS IDENTITY` or `BIGSERIAL`/`SERIAL`.
    Identity(RelationalIdentitySpec),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalReferentialAction {
    NoAction,
    Restrict,
    Cascade,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalForeignKeySchema {
    pub columns: Vec<String>,
    pub referenced_table: String,
    pub referenced_columns: Vec<String>,
    pub on_delete: RelationalReferentialAction,
    pub on_update: RelationalReferentialAction,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalIndexSchema {
    pub name: String,
    pub columns: Vec<String>,
    pub included_columns: Vec<String>,
    pub unique: bool,
    pub predicate: Option<RelationalPredicate>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalTableSchema {
    pub name: String,
    pub columns: Vec<RelationalColumnSchema>,
    pub primary_key: Vec<String>,
    pub unique_constraints: Vec<Vec<String>>,
    pub foreign_keys: Vec<RelationalForeignKeySchema>,
    pub indexes: Vec<RelationalIndexSchema>,
    pub materialized_view: Option<Box<MaterializedViewDefinition>>,
}

#[derive(Debug)]
struct RelationalSchemaData {
    schema: RelationalTableSchema,
    _memory: crate::background::CheckpointAllocationOwner,
}

impl PartialEq for RelationalSchemaData {
    fn eq(&self, other: &Self) -> bool {
        self.schema == other.schema
    }
}
impl Eq for RelationalSchemaData {}

impl RelationalSchemaData {
    fn checkpoint_copy(
        schema: &RelationalTableSchema,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Arc<Self>, RelationalError> {
        let context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        context
            .reserve(std::mem::size_of::<Self>() + 2 * std::mem::size_of::<usize>())
            .map_err(RelationalError::from_admission)?;
        let schema = clone_schema_with_allocations(schema, &context)?;
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let output = Arc::new(Self {
            schema,
            _memory: context.memory.into_inner(),
        });
        unit.finish();
        work.checkpoint().map_err(RelationalError::from_work)?;
        Ok(output)
    }

    fn checkpoint_edit(
        &self,
        work: &crate::background::CheckpointWorkContext,
        edit: impl FnOnce(
            &mut RelationalTableSchema,
            &crate::background::CheckpointDecodeContext,
        ) -> Result<(), RelationalError>,
    ) -> Result<Arc<Self>, RelationalError> {
        let context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        context
            .reserve(std::mem::size_of::<Self>() + 2 * std::mem::size_of::<usize>())
            .map_err(RelationalError::from_admission)?;
        let mut schema = clone_schema_with_allocations(&self.schema, &context)?;
        edit(&mut schema, &context)?;
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let output = Arc::new(Self {
            schema,
            _memory: context.memory.into_inner(),
        });
        unit.finish();
        work.checkpoint().map_err(RelationalError::from_work)?;
        Ok(output)
    }
}

fn clone_schema_strings(
    values: &[String],
    context: &crate::background::CheckpointDecodeContext,
) -> Result<Vec<String>, RelationalError> {
    collect_results_with_allocations(
        values
            .iter()
            .map(|value| clone_string_with_allocations(value, Some(context))),
        values.len(),
        Some(context),
    )
}

fn clone_column_with_allocations(
    column: &RelationalColumnSchema,
    context: &crate::background::CheckpointDecodeContext,
) -> Result<RelationalColumnSchema, RelationalError> {
    let default = match &column.default {
        Some(RelationalColumnDefault::Literal(value)) => Some(RelationalColumnDefault::Literal(
            value.as_ref().to_owned_value_with_allocations(context)?,
        )),
        Some(RelationalColumnDefault::UuidV7) => Some(RelationalColumnDefault::UuidV7),
        Some(RelationalColumnDefault::CurrentTimestamp(kind)) => {
            Some(RelationalColumnDefault::CurrentTimestamp(*kind))
        }
        Some(RelationalColumnDefault::Identity(spec)) => {
            Some(RelationalColumnDefault::Identity(*spec))
        }
        None => None,
    };
    Ok(RelationalColumnSchema {
        name: clone_string_with_allocations(&column.name, Some(context))?,
        scalar_type: column.scalar_type,
        nullable: column.nullable,
        default,
    })
}

fn clone_index_schema_with_allocations(
    index: &RelationalIndexSchema,
    context: &crate::background::CheckpointDecodeContext,
) -> Result<RelationalIndexSchema, RelationalError> {
    Ok(RelationalIndexSchema {
        name: clone_string_with_allocations(&index.name, Some(context))?,
        columns: clone_schema_strings(&index.columns, context)?,
        included_columns: clone_schema_strings(&index.included_columns, context)?,
        unique: index.unique,
        predicate: index
            .predicate
            .as_ref()
            .map(|predicate| materialized_view::clone_predicate(predicate, context))
            .transpose()?,
    })
}

fn clone_schema_with_allocations(
    schema: &RelationalTableSchema,
    context: &crate::background::CheckpointDecodeContext,
) -> Result<RelationalTableSchema, RelationalError> {
    Ok(RelationalTableSchema {
        materialized_view: schema
            .materialized_view
            .as_deref()
            .map(|view| materialized_view::clone_definition(view, context))
            .transpose()?,
        name: clone_string_with_allocations(&schema.name, Some(context))?,
        columns: collect_results_with_allocations(
            schema
                .columns
                .iter()
                .map(|column| clone_column_with_allocations(column, context)),
            schema.columns.len(),
            Some(context),
        )?,
        primary_key: clone_schema_strings(&schema.primary_key, context)?,
        unique_constraints: collect_results_with_allocations(
            schema
                .unique_constraints
                .iter()
                .map(|columns| clone_schema_strings(columns, context)),
            schema.unique_constraints.len(),
            Some(context),
        )?,
        foreign_keys: collect_results_with_allocations(
            schema.foreign_keys.iter().map(|key| {
                Ok(RelationalForeignKeySchema {
                    columns: clone_schema_strings(&key.columns, context)?,
                    referenced_table: clone_string_with_allocations(
                        &key.referenced_table,
                        Some(context),
                    )?,
                    referenced_columns: clone_schema_strings(&key.referenced_columns, context)?,
                    on_delete: key.on_delete,
                    on_update: key.on_update,
                })
            }),
            schema.foreign_keys.len(),
            Some(context),
        )?,
        indexes: collect_results_with_allocations(
            schema
                .indexes
                .iter()
                .map(|index| clone_index_schema_with_allocations(index, context)),
            schema.indexes.len(),
            Some(context),
        )?,
    })
}

impl Clone for RelationalSchemaData {
    fn clone(&self) -> Self {
        Self::from(self.schema.clone())
    }
}

impl From<RelationalTableSchema> for RelationalSchemaData {
    fn from(schema: RelationalTableSchema) -> Self {
        Self {
            schema,
            _memory: Default::default(),
        }
    }
}

impl std::ops::Deref for RelationalSchemaData {
    type Target = RelationalTableSchema;
    fn deref(&self) -> &Self::Target {
        &self.schema
    }
}

impl std::ops::DerefMut for RelationalSchemaData {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.schema
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RelationalIndexRole {
    Primary,
    UniqueConstraint,
    DeclaredUnique,
    Secondary,
    ForeignKeySupport,
}

impl RelationalIndexRole {
    pub const fn is_unique(self) -> bool {
        matches!(
            self,
            Self::Primary | Self::UniqueConstraint | Self::DeclaredUnique
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalIndexDefinition {
    pub name: String,
    pub columns: Vec<String>,
    pub included_columns: Vec<String>,
    pub role: RelationalIndexRole,
    pub predicate: Option<RelationalPredicate>,
}

impl RelationalTableSchema {
    pub fn column_position(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|column| column.name == name)
    }

    /// A non-NULL equality-bound prefix covers all matching rows only if
    /// nullable suffixes cannot be omitted by the unique-index NULL policy.
    pub fn index_prefix_covers_matches(
        &self,
        columns: &[String],
        prefix_len: usize,
        unique: bool,
    ) -> bool {
        prefix_len > 0
            && prefix_len <= columns.len()
            && columns
                .iter()
                .all(|name| self.column_position(name).is_some())
            && (!unique
                || columns[prefix_len..].iter().all(|name| {
                    self.column_position(name)
                        .is_some_and(|p| !self.columns[p].nullable)
                }))
    }

    pub fn required_index_definitions(&self) -> Vec<RelationalIndexDefinition> {
        let mut definitions = Vec::with_capacity(
            1 + self.unique_constraints.len() + self.indexes.len() + self.foreign_keys.len(),
        );
        if !self.primary_key.is_empty() {
            definitions.push(RelationalIndexDefinition {
                name: RELATIONAL_PRIMARY_INDEX_NAME.to_string(),
                columns: self.primary_key.clone(),
                included_columns: Vec::new(),
                role: RelationalIndexRole::Primary,
                predicate: None,
            });
        }
        definitions.extend(
            self.unique_constraints
                .iter()
                .enumerate()
                .map(|(ordinal, columns)| RelationalIndexDefinition {
                    name: relational_unique_index_name(ordinal),
                    columns: columns.clone(),
                    included_columns: Vec::new(),
                    role: RelationalIndexRole::UniqueConstraint,
                    predicate: None,
                }),
        );
        definitions.extend(self.indexes.iter().map(|index| RelationalIndexDefinition {
            name: index.name.clone(),
            columns: index.columns.clone(),
            included_columns: index.included_columns.clone(),
            role: if index.unique {
                RelationalIndexRole::DeclaredUnique
            } else {
                RelationalIndexRole::Secondary
            },
            predicate: index.predicate.clone(),
        }));
        definitions.extend(
            self.foreign_keys
                .iter()
                .enumerate()
                .map(|(ordinal, foreign_key)| RelationalIndexDefinition {
                    name: relational_foreign_key_index_name(ordinal),
                    columns: foreign_key.columns.clone(),
                    included_columns: Vec::new(),
                    role: RelationalIndexRole::ForeignKeySupport,
                    predicate: None,
                }),
        );
        definitions
    }

    pub(crate) fn required_index_definition_count(&self) -> usize {
        usize::from(!self.primary_key.is_empty())
            + self.unique_constraints.len()
            + self.indexes.len()
            + self.foreign_keys.len()
    }

    pub(crate) fn required_index_columns_and_role(
        &self,
        index_name: &str,
    ) -> Option<(&[String], RelationalIndexRole)> {
        if !self.primary_key.is_empty() && index_name == RELATIONAL_PRIMARY_INDEX_NAME {
            return Some((&self.primary_key, RelationalIndexRole::Primary));
        }
        if let Some(rest) = index_name.strip_prefix(RELATIONAL_UNIQUE_INDEX_PREFIX)
            && let Ok(ordinal) = rest.parse::<usize>()
            && relational_unique_index_name(ordinal) == index_name
            && let Some(columns) = self.unique_constraints.get(ordinal)
        {
            return Some((columns, RelationalIndexRole::UniqueConstraint));
        }
        if let Some(index) = self.indexes.iter().find(|index| index.name == index_name) {
            let role = if index.unique {
                RelationalIndexRole::DeclaredUnique
            } else {
                RelationalIndexRole::Secondary
            };
            return Some((&index.columns, role));
        }
        if let Some(rest) = index_name.strip_prefix(RELATIONAL_FOREIGN_KEY_INDEX_PREFIX)
            && let Ok(ordinal) = rest.parse::<usize>()
            && relational_foreign_key_index_name(ordinal) == index_name
            && let Some(foreign_key) = self.foreign_keys.get(ordinal)
        {
            return Some((&foreign_key.columns, RelationalIndexRole::ForeignKeySupport));
        }
        None
    }

    pub(crate) fn unique_index_name(&self, columns: &[String]) -> Option<String> {
        if !columns.is_empty() && columns == self.primary_key {
            return Some(RELATIONAL_PRIMARY_INDEX_NAME.to_string());
        }
        if let Some((ordinal, _)) = self
            .unique_constraints
            .iter()
            .enumerate()
            .find(|(_, candidate)| candidate.as_slice() == columns)
        {
            return Some(relational_unique_index_name(ordinal));
        }
        self.indexes
            .iter()
            .find(|index| index.unique && index.predicate.is_none() && index.columns == columns)
            .map(|index| index.name.clone())
    }

    pub fn unique_index_definition(&self, columns: &[String]) -> Option<RelationalIndexDefinition> {
        if !columns.is_empty() && columns == self.primary_key {
            return Some(RelationalIndexDefinition {
                name: RELATIONAL_PRIMARY_INDEX_NAME.to_string(),
                columns: self.primary_key.clone(),
                included_columns: Vec::new(),
                role: RelationalIndexRole::Primary,
                predicate: None,
            });
        }
        if let Some((ordinal, columns)) = self
            .unique_constraints
            .iter()
            .enumerate()
            .find(|(_, candidate)| candidate.as_slice() == columns)
        {
            return Some(RelationalIndexDefinition {
                name: relational_unique_index_name(ordinal),
                columns: columns.clone(),
                included_columns: Vec::new(),
                role: RelationalIndexRole::UniqueConstraint,
                predicate: None,
            });
        }
        self.indexes
            .iter()
            .find(|index| index.unique && index.predicate.is_none() && index.columns == columns)
            .map(|index| RelationalIndexDefinition {
                name: index.name.clone(),
                columns: index.columns.clone(),
                included_columns: index.included_columns.clone(),
                role: RelationalIndexRole::DeclaredUnique,
                predicate: None,
            })
    }
}

/// A clock default (`CURRENT_TIMESTAMP`, `now()`, `LOCALTIMESTAMP`) requires a
/// TIMESTAMP or TIMESTAMPTZ column.
pub(crate) fn validate_clock_default(
    column: &RelationalColumnSchema,
) -> Result<(), RelationalError> {
    if matches!(
        column.scalar_type,
        RelationalScalarType::Timestamp(_) | RelationalScalarType::TimestampTz(_)
    ) {
        Ok(())
    } else {
        Err(RelationalError::Schema(format!(
            "column {} uses a CURRENT_TIMESTAMP or LOCALTIMESTAMP default but is not TIMESTAMP or TIMESTAMPTZ",
            column.name
        )))
    }
}

/// Encodes a clock default's function type: zoned flag, then precision.
pub(crate) const fn clock_default_bytes(kind: hawdb_core::sql_timestamp::TimestampType) -> [u8; 2] {
    [kind.zoned as u8, kind.precision.get()]
}

/// Decodes [`clock_default_bytes`].
pub(crate) fn decode_clock_default(
    zoned: u8,
    precision: u8,
) -> Result<RelationalColumnDefault, RelationalError> {
    let zoned = match zoned {
        0 => false,
        1 => true,
        tag => {
            return Err(RelationalError::Corruption(format!(
                "invalid clock default zone flag {tag}"
            )))
        }
    };
    let precision = hawdb_core::TimestampPrecision::new(precision)
        .ok_or_else(|| RelationalError::Corruption("invalid clock default precision".into()))?;
    Ok(RelationalColumnDefault::CurrentTimestamp(
        hawdb_core::sql_timestamp::TimestampType { zoned, precision },
    ))
}

/// Decodes a durable TIMESTAMP (scalar tag 9) or TIMESTAMPTZ (10) type.
pub(crate) fn decode_timestamp_type(
    tag: u8,
    precision: u8,
) -> Result<RelationalScalarType, RelationalError> {
    let precision = hawdb_core::TimestampPrecision::new(precision)
        .ok_or_else(|| RelationalError::Corruption("invalid TIMESTAMP precision".into()))?;
    match tag {
        9 => Ok(RelationalScalarType::Timestamp(precision)),
        10 => Ok(RelationalScalarType::TimestampTz(precision)),
        _ => Err(RelationalError::Corruption(format!(
            "invalid TIMESTAMP scalar type tag {tag}"
        ))),
    }
}

/// Decodes a durable TIMESTAMP (value tag 10) or TIMESTAMPTZ (11) value,
/// rejecting microsecond counts outside the supported range as corruption.
pub(crate) fn decode_timestamp_value(
    tag: u8,
    micros: i128,
) -> Result<RelationalValue, RelationalError> {
    let micros = hawdb_core::sql_timestamp::checked(micros)
        .map_err(|_| RelationalError::Corruption("TIMESTAMP value is out of range".into()))?;
    match tag {
        10 => Ok(RelationalValue::Timestamp(micros.into())),
        11 => Ok(RelationalValue::TimestampTz(micros.into())),
        _ => Err(RelationalError::Corruption(format!(
            "invalid TIMESTAMP value tag {tag}"
        ))),
    }
}

pub fn relational_unique_index_name(ordinal: usize) -> String {
    format!("{RELATIONAL_UNIQUE_INDEX_PREFIX}{ordinal}")
}

pub fn relational_foreign_key_index_name(ordinal: usize) -> String {
    format!("{RELATIONAL_FOREIGN_KEY_INDEX_PREFIX}{ordinal}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalIndexScanDirection {
    Forward,
    Backward,
}

/// One ordered composite-index range constrained by a leading equality prefix.
///
/// `exclusive_bound`, when present, is a complete index key. Forward scans
/// visit keys greater than the bound; backward scans visit keys less than it.
/// `bounds` intersect that cursor with inclusive/exclusive leading-key bounds;
/// a short boundary applies to every complete key sharing its trailing prefix.
/// An empty equality prefix permits a range on the first index column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalIndexRangeScan {
    pub prefix: RelationalKey,
    pub bounds: Option<Box<RelationalIndexBounds>>,
    pub exclusive_bound: Option<RelationalKey>,
    pub direction: RelationalIndexScanDirection,
}

pub fn encode_relational_primary_key(key: &RelationalKey) -> Result<Vec<u8>, RelationalError> {
    ordered_key::encode_ordered_relational_key(key)
        .map_err(|error| RelationalError::Corruption(error.to_string()))
}

pub(crate) use ordered_key::{CheckpointKeyEncodeError, CheckpointKeyEncoding};

pub(crate) fn encode_relational_primary_key_with_checkpoint_work(
    key: &RelationalKey,
    work: &crate::background::CheckpointWorkContext,
) -> Result<Vec<u8>, CheckpointKeyEncodeError> {
    ordered_key::encode_ordered_relational_key_with_work_context(key, work)
}

pub fn decode_relational_primary_key(encoded: &[u8]) -> Result<RelationalKey, RelationalError> {
    ordered_key::decode_ordered_relational_key(encoded)
        .map_err(|error| RelationalError::Corruption(error.to_string()))
}

pub(crate) fn decode_relational_primary_key_owned(
    encoded: &[u8],
    allocations: &crate::background::CheckpointDecodeContext,
) -> Result<RelationalKey, RelationalError> {
    ordered_key::decode_ordered_relational_key_owned(encoded, allocations).map_err(|error| {
        match error {
            ordered_key::OrderedRelationalKeyError::Admission(message) => {
                RelationalError::Admission(message)
            }
            ordered_key::OrderedRelationalKeyError::Stopped(reason) => {
                RelationalError::Stopped(reason)
            }
            error => RelationalError::Corruption(error.to_string()),
        }
    })
}

#[derive(Debug, Clone)]
pub struct RelationalRow {
    values: Arc<Vec<RelationalValue>>,
    _memory: crate::background::CheckpointAllocationOwner,
}

impl PartialEq for RelationalRow {
    fn eq(&self, other: &Self) -> bool {
        self.values == other.values
    }
}
impl Eq for RelationalRow {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalIndexChangeKind {
    Delete,
    Insert,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalIndexChange {
    pub table: String,
    pub index: String,
    pub index_key: RelationalKey,
    pub primary_key: RelationalKey,
    pub kind: RelationalIndexChangeKind,
}

impl RelationalIndexChange {
    /// Returns the bounded wire footprint used by index-change capture and
    /// derived live overlays.
    pub fn estimated_encoded_bytes(&self) -> Option<usize> {
        estimated_index_change_encoding_bytes(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalIndexChangeCapture {
    Captured {
        changes: Vec<RelationalIndexChange>,
        encoded_bytes: usize,
    },
    Invalidated {
        reason: String,
        /// Set when the commit alone exceeds the capture limits (#2057).
        limit: Option<Box<hawdb_core::error::LiveOverlayLimitError>>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowChange {
    pub table: String,
    pub primary_key: RelationalKey,
    pub row: Option<RelationalRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalTablePrimaryKeyChanges {
    pub table: String,
    pub primary_keys: Vec<RelationalKey>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalPrimaryKeyChangeRebuildReason {
    SchemaRewrite,
    CaptureLimitExceeded,
    UnsupportedKeyEncoding,
    WalEncodingLimitExceeded,
    MissingWalCapture,
    SnapshotReplacement,
    MultipleRelationalTransactions,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalPrimaryKeyChangeCapture {
    Captured {
        tables: Vec<RelationalTablePrimaryKeyChanges>,
        encoded_bytes: usize,
    },
    RequiresRebuild {
        reason: RelationalPrimaryKeyChangeRebuildReason,
    },
}

impl RelationalPrimaryKeyChangeCapture {
    pub fn operation_count(&self) -> usize {
        match self {
            Self::Captured { tables, .. } => tables
                .iter()
                .map(|table| table.primary_keys.len())
                .fold(0usize, usize::saturating_add),
            Self::RequiresRebuild { .. } => 0,
        }
    }

    pub const fn encoded_bytes(&self) -> usize {
        match self {
            Self::Captured { encoded_bytes, .. } => *encoded_bytes,
            Self::RequiresRebuild { .. } => 1,
        }
    }

    pub fn estimated_retained_bytes(&self) -> usize {
        let mut bytes = std::mem::size_of::<Self>();
        let Self::Captured { tables, .. } = self else {
            return bytes;
        };
        bytes = bytes.saturating_add(
            tables
                .capacity()
                .saturating_mul(std::mem::size_of::<RelationalTablePrimaryKeyChanges>()),
        );
        for table in tables {
            bytes = bytes.saturating_add(table.table.capacity());
            bytes = bytes.saturating_add(
                table
                    .primary_keys
                    .capacity()
                    .saturating_mul(std::mem::size_of::<RelationalKey>()),
            );
            for key in &table.primary_keys {
                bytes = bytes.saturating_add(
                    key.0
                        .capacity()
                        .saturating_mul(std::mem::size_of::<RelationalValue>()),
                );
                for value in &key.0 {
                    bytes = bytes.saturating_add(match value {
                        RelationalValue::Text(value) => value.capacity(),
                        RelationalValue::Bytea(value) => value.capacity(),
                        _ => 0,
                    });
                }
            }
        }
        bytes
    }

    pub const fn requires_rebuild(&self) -> bool {
        matches!(self, Self::RequiresRebuild { .. })
    }

    pub fn exceeds_limits(&self, limits: RelationalPrimaryKeyChangeCaptureLimits) -> bool {
        match self {
            Self::Captured { encoded_bytes, .. } => {
                self.operation_count() > limits.max_entries.get()
                    || *encoded_bytes > limits.max_bytes.get()
            }
            Self::RequiresRebuild { .. } => false,
        }
    }
}

#[doc(hidden)]
pub struct RelationalPendingStageOptions<'a> {
    pub limits: RelationalMutationLimits,
    pub overflow_config: RelationalOverflowConfig,
    pub index_capture_limits: Option<RelationalIndexChangeCaptureLimits>,
    pub row_capture_limits: Option<RelationalRowChangeCaptureLimits>,
    pub primary_key_capture_limits: RelationalPrimaryKeyChangeCaptureLimits,
    pub constraint_index: Option<&'a dyn RelationalConstraintIndex>,
    pub capture_mutation_rows: bool,
}

#[derive(Debug)]
pub struct RelationalTransactionStageResult {
    pub state: RelationalState,
    pub index_capture: Option<RelationalIndexChangeCapture>,
    pub row_capture: Option<RelationalRowChangeCapture>,
    pub replay_access: Option<RelationalReplayAccessSet>,
    pub primary_key_changes: RelationalPrimaryKeyChangeCapture,
    pub mutation_outcomes: Vec<RelationalMutationOutcome>,
}

/// Deterministic result of one relational write after it has been staged.
///
/// Rows contain the logical values affected by the write before overflow
/// externalization: inserted/final rows for INSERT, UPSERT, and UPDATE, and
/// removed rows for DELETE. Conflict no-ops contribute to `conflict_rows`,
/// never to `rows` or `affected_rows`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalMutationOutcome {
    pub table: String,
    pub affected_rows: usize,
    pub conflict_rows: usize,
    pub rows: Vec<RelationalRow>,
}

/// The exact primary-key working set used by one durable relational DML
/// transaction.
///
/// Entries are strictly ordered by table and primary key. Unlike the final row
/// change capture, this set retains every row evaluated by predicate DML, keys
/// whose values changed transiently and returned to their original value, and
/// conflict rows read by a no-op `UPSERT`. Recovery can therefore hydrate only
/// this bounded set before replaying predicate DML instead of scanning rows
/// that were not authenticated by the WAL record.
#[derive(Debug)]
pub struct RelationalReplayAccessSet {
    entries: Vec<RelationalReplayAccess>,
    _memory: crate::background::CheckpointAllocationOwner,
}

impl Clone for RelationalReplayAccessSet {
    fn clone(&self) -> Self {
        Self {
            entries: self.entries.clone(),
            _memory: Default::default(),
        }
    }
}

impl PartialEq for RelationalReplayAccessSet {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}
impl Eq for RelationalReplayAccessSet {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RelationalReplayAccess {
    pub table: String,
    pub primary_key: RelationalKey,
}

/// One exactly authenticated WAL access after bounded row hydration.
///
/// Missing rows are explicit so a sparse recovery caller cannot accidentally
/// omit a key that the durable transaction evaluated. Present rows must be
/// fully hydrated logical values; the sparse workspace externalizes large
/// values again only when replay mutates them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalSparseRecoveryRow {
    pub table: String,
    pub primary_key: RelationalKey,
    pub row: Option<RelationalRow>,
}

/// Incrementally admitted live hydration workspace.
///
/// Admission is atomic per key: a failed entry or byte reservation leaves the
/// workspace unchanged. The byte accounting deliberately includes the later
/// replay-access ledger because sparse preparation and final staging retain
/// both views at the same time.
pub(crate) struct RelationalMaterializedRecoveryStage {
    pub(crate) transaction: RelationalTransaction,
    pub(crate) mutation_limits: RelationalMutationLimits,
    pub(crate) overflow_config: RelationalOverflowConfig,
    pub(crate) index_capture_limits: Option<RelationalIndexChangeCaptureLimits>,
    pub(crate) row_capture_limits: Option<RelationalRowChangeCaptureLimits>,
}

pub(crate) struct RelationalResidentRecoveryStage<'a> {
    pub(crate) transaction: RelationalTransaction,
    pub(crate) mutation_limits: RelationalMutationLimits,
    pub(crate) overflow_config: RelationalOverflowConfig,
    pub(crate) index_capture_limits: RelationalIndexChangeCaptureLimits,
    pub(crate) row_capture_limits: RelationalRowChangeCaptureLimits,
    pub(crate) expected_replay_access: &'a RelationalReplayAccessSet,
}

#[derive(Debug)]
pub struct RelationalSparseWorkspaceBuilder {
    rows: BTreeMap<RelationalReplayAccess, Option<RelationalRow>>,
    resident_bytes: usize,
    limits: RelationalRowChangeCaptureLimits,
}

impl RelationalSparseWorkspaceBuilder {
    pub fn new(limits: RelationalRowChangeCaptureLimits) -> Self {
        Self {
            rows: BTreeMap::new(),
            resident_bytes: 0,
            limits,
        }
    }

    pub fn contains(&self, access: &RelationalReplayAccess) -> bool {
        self.rows.contains_key(access)
    }

    pub(crate) fn get(&self, access: &RelationalReplayAccess) -> Option<&RelationalRow> {
        self.rows.get(access).and_then(Option::as_ref)
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn resident_bytes(&self) -> usize {
        self.resident_bytes
    }

    pub fn remaining_entries(&self) -> usize {
        self.limits
            .max_entries
            .get()
            .saturating_sub(self.rows.len())
    }

    pub fn insert(
        &mut self,
        hydrated: RelationalSparseRecoveryRow,
    ) -> Result<bool, RelationalError> {
        let access = RelationalReplayAccess {
            table: hydrated.table.clone(),
            primary_key: hydrated.primary_key.clone(),
        };
        if let Some(existing) = self.rows.get(&access) {
            if existing == &hydrated.row {
                return Ok(false);
            }
            return Err(RelationalError::Corruption(format!(
                "sparse relational live hydration returned conflicting values for {:?} in table {}",
                access.primary_key, access.table
            )));
        }
        let next_entries = self.rows.len().checked_add(1).ok_or_else(|| {
            RelationalError::Admission(
                "sparse relational live workspace entry count overflow".to_string(),
            )
        })?;
        if next_entries > self.limits.max_entries.get() {
            return Err(RelationalError::Admission(format!(
                "sparse relational live workspace requires {next_entries} entries, exceeding limit {}",
                self.limits.max_entries
            )));
        }
        let entry_bytes = relational_sparse_recovery_entry_bytes(&hydrated).ok_or_else(|| {
            RelationalError::Admission(
                "sparse relational live workspace byte count overflow".to_string(),
            )
        })?;
        let access_bytes = relational_replay_access_resident_bytes(&access).ok_or_else(|| {
            RelationalError::Admission(
                "sparse relational live workspace byte count overflow".to_string(),
            )
        })?;
        let next_bytes = self
            .resident_bytes
            .checked_add(entry_bytes)
            .and_then(|bytes| bytes.checked_add(access_bytes))
            .ok_or_else(|| {
                RelationalError::Admission(
                    "sparse relational live workspace byte count overflow".to_string(),
                )
            })?;
        if next_bytes > self.limits.max_bytes.get() {
            return Err(RelationalError::Admission(format!(
                "sparse relational live workspace requires {next_bytes} bytes, exceeding limit {}",
                self.limits.max_bytes
            )));
        }
        self.rows.insert(access, hydrated.row);
        self.resident_bytes = next_bytes;
        Ok(true)
    }

    pub fn snapshot(&self) -> Vec<RelationalSparseRecoveryRow> {
        self.rows
            .iter()
            .map(|(access, row)| RelationalSparseRecoveryRow {
                table: access.table.clone(),
                primary_key: access.primary_key.clone(),
                row: row.clone(),
            })
            .collect()
    }
}

#[derive(Debug)]
pub struct RelationalSparseRecoveryStage<'a> {
    pub transaction: RelationalTransaction,
    pub hydrated_access: Vec<RelationalSparseRecoveryRow>,
    pub mutation_limits: RelationalMutationLimits,
    pub overflow_config: RelationalOverflowConfig,
    pub index_capture_limits: RelationalIndexChangeCaptureLimits,
    pub row_capture_limits: RelationalRowChangeCaptureLimits,
    pub expected_replay_access: &'a RelationalReplayAccessSet,
}

/// One schema-stable live transaction staged against a bounded hydrated
/// workspace and a generation-pinned authoritative constraint index.
///
/// The workspace may contain unchanged rows needed only to validate unique or
/// foreign-key postings. Every primary key actually evaluated or changed by
/// the transaction must still be represented explicitly as present or
/// missing; staging fails closed if the resulting replay-access set escapes
/// that supplied workspace.
pub struct RelationalSparseLiveStage<'a> {
    pub transaction: RelationalTransaction,
    pub hydrated_workspace: Vec<RelationalSparseRecoveryRow>,
    pub mutation_limits: RelationalMutationLimits,
    pub overflow_config: RelationalOverflowConfig,
    pub index_capture_limits: RelationalIndexChangeCaptureLimits,
    pub row_capture_limits: RelationalRowChangeCaptureLimits,
    pub constraint_index: &'a dyn RelationalConstraintIndex,
}

/// One exact persistent-index probe required while preparing a bounded live
/// relational workspace.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RelationalSparseIndexProbe {
    pub table: String,
    pub index: String,
    pub index_key: RelationalKey,
}

/// One primary-key-ordered insert batch that may prove all target keys absent
/// from immutable page descriptors and live-overlay bounds.
///
/// The partition is the primary-key prefix excluding its final component. An
/// empty prefix therefore represents a table with a single-column primary key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RelationalMonotonicAppendHydration {
    pub table: String,
    pub partition_prefix: RelationalKey,
    pub primary_keys: Vec<RelationalKey>,
}

/// Schema-derived hydration needed before a live transaction can be prepared.
///
/// Point accesses include explicit absence checks for direct keys. Predicate
/// tables require a bounded canonical range scan because every evaluated row
/// belongs to the authenticated WAL access set. UPSERT conflict probes are
/// resolved through the generation-pinned authoritative index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalSparseMutationHydrationPlan {
    point_access: Vec<RelationalReplayAccess>,
    monotonic_appends: Vec<RelationalMonotonicAppendHydration>,
    scan_tables: Vec<String>,
    ranges: Vec<(String, RelationalPrimaryKeyRange)>,
    index_probes: Vec<RelationalSparseIndexProbe>,
}

impl RelationalSparseMutationHydrationPlan {
    pub fn point_access(&self) -> &[RelationalReplayAccess] {
        &self.point_access
    }

    pub fn monotonic_appends(&self) -> &[RelationalMonotonicAppendHydration] {
        &self.monotonic_appends
    }

    pub fn scan_tables(&self) -> &[String] {
        &self.scan_tables
    }

    pub fn ranges(&self) -> &[(String, RelationalPrimaryKeyRange)] {
        &self.ranges
    }

    pub fn index_probes(&self) -> &[RelationalSparseIndexProbe] {
        &self.index_probes
    }
}

#[derive(Debug)]
pub struct RelationalSparseLivePreparationStage {
    pub transaction: RelationalTransaction,
    pub hydrated_workspace: Vec<RelationalSparseRecoveryRow>,
    pub mutation_limits: RelationalMutationLimits,
    pub overflow_config: RelationalOverflowConfig,
    pub index_capture_limits: RelationalIndexChangeCaptureLimits,
    pub row_capture_limits: RelationalRowChangeCaptureLimits,
}

/// Exact access and constraint probes discovered by replaying one live
/// transaction in a bounded, unpublished workspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalSparseLivePreparation {
    replay_access: RelationalReplayAccessSet,
    constraint_probes: Vec<RelationalSparseIndexProbe>,
}

impl RelationalSparseLivePreparation {
    pub fn replay_access(&self) -> &RelationalReplayAccessSet {
        &self.replay_access
    }

    pub fn constraint_probes(&self) -> &[RelationalSparseIndexProbe] {
        &self.constraint_probes
    }
}

impl RelationalReplayAccessSet {
    pub fn entries(&self) -> &[RelationalReplayAccess] {
        &self.entries
    }

    pub(crate) fn from_decoded_entries(
        entries: Vec<RelationalReplayAccess>,
    ) -> Result<Self, RelationalError> {
        if entries.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(RelationalError::Corruption(
                "relational WAL replay access set is not strictly ordered".to_string(),
            ));
        }
        Ok(Self {
            entries,
            _memory: Default::default(),
        })
    }
}

struct RelationalReplayAccessTracker {
    entries: BTreeMap<String, BTreeSet<RelationalKey>>,
    entry_count: usize,
    encoded_bytes: usize,
    limits: RelationalRowChangeCaptureLimits,
    allocations: Option<crate::background::CheckpointDecodeContext>,
}

impl RelationalReplayAccessTracker {
    fn new(
        limits: RelationalRowChangeCaptureLimits,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Self {
        Self {
            allocations: allocations.map(|context| crate::background::CheckpointDecodeContext {
                work: context.work.clone(),
                memory: Default::default(),
            }),
            entries: BTreeMap::new(),
            entry_count: 0,
            encoded_bytes: 0,
            limits,
        }
    }

    fn record(&mut self, table: &str, primary_key: &RelationalKey) -> Result<(), RelationalError> {
        if self
            .entries
            .get(table)
            .is_some_and(|keys| keys.contains(primary_key))
        {
            return Ok(());
        }
        let entry_bytes =
            estimated_replay_access_encoding_bytes(table, primary_key).ok_or_else(|| {
                RelationalError::Admission(
                    "relational WAL replay access-set byte count overflow".to_string(),
                )
            })?;
        let encoded_bytes = self.encoded_bytes.checked_add(entry_bytes).ok_or_else(|| {
            RelationalError::Admission(
                "relational WAL replay access-set byte count overflow".to_string(),
            )
        })?;
        if self.entry_count >= self.limits.max_entries.get()
            || encoded_bytes > self.limits.max_bytes.get()
        {
            return Err(RelationalError::Admission(format!(
                "relational WAL replay access set exceeds max_entries {} or max_bytes {} before WAL append",
                self.limits.max_entries, self.limits.max_bytes
            )));
        }
        let (owned_table, owned_key) = if let Some(context) = &self.allocations {
            // One node per insertion conservatively covers B-tree splits.
            let mut bytes = crate::cow::checkpoint_tree_node_bytes::<RelationalKey, ()>();
            if !self.entries.contains_key(table) {
                bytes = bytes
                    .checked_add(crate::cow::checkpoint_tree_node_bytes::<
                        String,
                        BTreeSet<RelationalKey>,
                    >())
                    .ok_or_else(|| {
                        RelationalError::Admission("replay access node capacity overflow".into())
                    })?;
            }
            context
                .reserve(bytes)
                .map_err(RelationalError::from_admission)?;
            let key = primary_key.clone_with_allocations(context)?;
            let name = if self.entries.contains_key(table) {
                None
            } else {
                Some(
                    context
                        .string(table)
                        .map_err(RelationalError::from_admission)?,
                )
            };
            context.checkpoint().map_err(RelationalError::from_work)?;
            (name, key)
        } else {
            let owned_table = if self.entries.contains_key(table) {
                None
            } else {
                Some(table.to_string())
            };
            (owned_table, primary_key.clone())
        };
        let unit = self
            .allocations
            .as_ref()
            .map(|context| context.start_unit())
            .transpose()
            .map_err(RelationalError::from_work)?;
        if let Some(keys) = self.entries.get_mut(table) {
            keys.insert(owned_key);
        } else {
            self.entries.insert(
                owned_table.expect("new table has an owned name"),
                BTreeSet::from([owned_key]),
            );
        }
        self.entry_count += 1;
        self.encoded_bytes = encoded_bytes;
        if let Some(unit) = unit {
            unit.finish();
        }
        Ok(())
    }

    fn record_changed_keys(
        &mut self,
        changed_keys: &ChangedKeysMap,
    ) -> Result<(), RelationalError> {
        for (table, keys) in changed_keys.iter() {
            for primary_key in keys.iter() {
                self.record(table, primary_key)?;
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<RelationalReplayAccessSet, RelationalError> {
        let allocations = self.allocations;
        let tables = self.entries;
        let entry_count = self.entry_count;
        // Keep the inventory alive through every temporary and error path.
        let mut entries = match &allocations {
            Some(context) => context
                .vector_capacity(entry_count)
                .map_err(RelationalError::from_admission)?,
            None => Vec::with_capacity(entry_count),
        };
        for (table, keys) in tables {
            for primary_key in keys {
                let table = match &allocations {
                    Some(context) => context
                        .string(&table)
                        .map_err(RelationalError::from_admission)?,
                    None => table.clone(),
                };
                let unit = allocations
                    .as_ref()
                    .map(|context| context.start_unit())
                    .transpose()
                    .map_err(RelationalError::from_work)?;
                entries.push(RelationalReplayAccess { table, primary_key });
                if let Some(unit) = unit {
                    unit.finish();
                }
            }
        }
        if let Some(context) = &allocations {
            context.checkpoint().map_err(RelationalError::from_work)?;
        }
        // The conservative tree allowance stays with the moved keys until
        // the access set is destroyed; it cannot refund live key backing.
        Ok(RelationalReplayAccessSet {
            entries,
            _memory: allocations
                .map(|context| context.memory.into_inner())
                .unwrap_or_default(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalRowChangeCapture {
    Captured {
        changes: Vec<RelationalRowChange>,
        encoded_bytes: usize,
    },
    /// A schema change in `tables` requires a canonical row checkpoint.
    RequiresCheckpoint {
        tables: Vec<String>,
        /// The same commit's changes to every other table, when they fit
        /// the capture limits. The schema checkpoint then rewrites only
        /// `tables`; `None` requires a full rebuild (#1593).
        unaffected: Option<RelationalRowUnaffectedChanges>,
    },
    Invalidated {
        reason: String,
        /// Set when the commit alone exceeds the capture limits (#2057).
        limit: Option<Box<hawdb_core::error::LiveOverlayLimitError>>,
    },
}

/// Row changes captured outside the tables a schema change rewrites.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowUnaffectedChanges {
    pub changes: Vec<RelationalRowChange>,
    pub encoded_bytes: usize,
}

impl RelationalIndexChangeCapture {
    fn changes(&self) -> Result<&[RelationalIndexChange], RelationalError> {
        match self {
            Self::Captured { changes, .. } => Ok(changes),
            Self::Invalidated { reason, limit } => {
                let message = format!(
                    "authoritative relational index change capture is unavailable: {reason}"
                );
                Err(match limit {
                    Some(limit) => RelationalError::LiveOverlayLimit {
                        message,
                        limit: limit.clone(),
                    },
                    None => RelationalError::Admission(message),
                })
            }
        }
    }
}

impl RelationalRow {
    pub fn new(mut values: Vec<RelationalValue>) -> Self {
        // Do not retain arbitrary spare capacity supplied by a host caller.
        // Private decoding already constructs the vector at its admitted size.
        values.shrink_to_fit();
        Self::from_checkpoint_values(values)
    }

    /// Whether another live owner, such as a live-overlay batch or resident
    /// canonical state, retains these values. Cloning such a row allocates
    /// nothing, so resource accounting must not charge its values again.
    pub(crate) fn shares_values(&self) -> bool {
        Arc::strong_count(&self.values) > 1
    }

    fn from_checkpoint_values(values: Vec<RelationalValue>) -> Self {
        // Share the owned vector without an Arc-slice allocation and complete
        // value-array copy. The vector's actual retained capacity still needs
        // accounting in the checkpoint resource ledger.
        Self {
            values: Arc::new(values),
            _memory: Default::default(),
        }
    }

    fn reconstruct_with_allocations<'a>(
        source: &'a RelationalRow,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
        select: impl FnMut(usize) -> Result<RelationalValueRef<'a>, RelationalError>,
    ) -> Result<Self, RelationalError> {
        Self::reconstruct_values_with_allocations(source.values().len(), allocations, select)
    }

    fn reconstruct_values_with_allocations<'a>(
        count: usize,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
        mut select: impl FnMut(usize) -> Result<RelationalValueRef<'a>, RelationalError>,
    ) -> Result<Self, RelationalError> {
        let owned = allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
        let mut values = match &owned {
            Some(context) => context
                .vector_capacity(count)
                .map_err(RelationalError::from_admission)?,
            None => Vec::with_capacity(count),
        };
        for ordinal in 0..count {
            let value = select(ordinal)?;
            let value = match &owned {
                Some(context) => value.to_owned_value_with_allocations(context)?,
                None => value.to_owned_value(),
            };
            let unit = owned
                .as_ref()
                .map(|context| context.start_unit())
                .transpose()
                .map_err(RelationalError::from_work)?;
            values.push(value);
            if let Some(unit) = unit {
                unit.finish();
            }
        }
        if let Some(context) = owned {
            context
                .reserve(
                    std::mem::size_of::<Vec<RelationalValue>>() + 2 * std::mem::size_of::<usize>(),
                )
                .map_err(RelationalError::from_admission)?;
            context.checkpoint().map_err(RelationalError::from_work)?;
            Ok(Self {
                values: Arc::new(values),
                _memory: context.memory.into_inner(),
            })
        } else {
            Ok(Self::new(values))
        }
    }

    fn with_memory(mut self, memory: crate::background::CheckpointAllocationOwner) -> Self {
        self._memory = memory;
        self
    }

    pub fn values(&self) -> &[RelationalValue] {
        &self.values
    }

    fn estimated_payload_bytes(&self) -> usize {
        self.values
            .iter()
            .map(RelationalValue::estimated_payload_bytes)
            .sum()
    }
}

#[derive(Debug, Default)]
struct RelationalTableSegment {
    last_row_id: i64,
    rows: RelationalRowPages,
    indexes: BTreeMap<String, RelationalIndexPages>,
    _memory: crate::background::CheckpointAllocationOwner,
}

impl Clone for RelationalTableSegment {
    fn clone(&self) -> Self {
        Self {
            last_row_id: self.last_row_id,
            rows: self.rows.clone(),
            indexes: self.indexes.clone(),
            _memory: Default::default(),
        }
    }
}

impl RelationalTableSegment {
    fn allocate_row_handle(
        &mut self,
        row: &RelationalRow,
        primary_positions: &[usize],
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<RelationalKey, RelationalError> {
        if !primary_positions.is_empty() {
            return row_key_with_allocations(row, primary_positions, allocations);
        }
        let id = self
            .last_row_id
            .checked_add(1)
            .ok_or_else(|| RelationalError::Admission("hidden row ID space exhausted".into()))?;
        let key = clone_key_with_allocations(
            &RelationalKey(vec![RelationalValue::BigInt(id)]),
            allocations,
        )?;
        self.last_row_id = id;
        Ok(key)
    }

    fn checkpoint_empty(
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Arc<Self>, RelationalError> {
        let context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        context
            .reserve(std::mem::size_of::<Self>() + 2 * std::mem::size_of::<usize>())
            .map_err(RelationalError::from_admission)?;
        let directory_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        directory_context
            .reserve(RelationalRowDirectory::checkpoint_ownership_bytes())
            .map_err(RelationalError::from_admission)?;
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let rows = RelationalRowPages::from_empty_directory(
            RelationalRowDirectory::from_checkpoint_value(
                Vec::new(),
                directory_context.memory.into_inner(),
            ),
        );
        let output = Arc::new(Self {
            last_row_id: 0,
            rows,
            indexes: BTreeMap::new(),
            _memory: context.memory.into_inner(),
        });
        unit.finish();
        work.checkpoint().map_err(RelationalError::from_work)?;
        Ok(output)
    }

    fn checkpoint_clone(
        &self,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Arc<Self>, RelationalError> {
        let context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        context
            .reserve(std::mem::size_of::<Self>() + 2 * std::mem::size_of::<usize>())
            .map_err(RelationalError::from_admission)?;
        let mut indexes = BTreeMap::new();
        for (name, pages) in &self.indexes {
            context
                .reserve(crate::cow::checkpoint_tree_node_bytes::<
                    String,
                    RelationalIndexPages,
                >())
                .map_err(RelationalError::from_admission)?;
            let name = context
                .string(name)
                .map_err(RelationalError::from_admission)?;
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            indexes.insert(name, pages.clone());
            unit.finish();
        }
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let output = Arc::new(Self {
            last_row_id: self.last_row_id,
            rows: self.rows.clone(),
            indexes,
            _memory: context.memory.into_inner(),
        });
        unit.finish();
        work.checkpoint().map_err(RelationalError::from_work)?;
        Ok(output)
    }

    fn checkpoint_without_indexes(
        &self,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Arc<Self>, RelationalError> {
        let context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        context
            .reserve(std::mem::size_of::<Self>() + 2 * std::mem::size_of::<usize>())
            .map_err(RelationalError::from_admission)?;
        let unit = context.start_unit().map_err(RelationalError::from_work)?;
        let output = Arc::new(Self {
            last_row_id: self.last_row_id,
            rows: self.rows.clone(),
            indexes: BTreeMap::new(),
            _memory: context.memory.into_inner(),
        });
        unit.finish();
        Ok(output)
    }
}

fn mutable_segment_with_allocations<'a>(
    segment: &'a mut Arc<RelationalTableSegment>,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<&'a mut RelationalTableSegment, RelationalError> {
    if let Some(context) = allocations
        && Arc::strong_count(segment) > 1
    {
        *segment = segment.checkpoint_clone(&context.work)?;
    }
    Ok(Arc::make_mut(segment))
}

const RELATIONAL_ROW_PAGE_MAX_ENTRIES: usize = 256;
const RELATIONAL_ROW_PAGE_TARGET_BYTES: usize = 1024 * 1024;

/// One immutable COW page of a [`RelationalRowPages`] map.
type RelationalRowPage = crate::cow::CowSegment<BTreeMap<Arc<RelationalKey>, RelationalRow>>;
type RelationalRowDirectory = crate::cow::CowSegment<Vec<RelationalRowPage>>;

fn relational_row_entry_bytes(key: &RelationalKey, row: &RelationalRow) -> usize {
    #[cfg(test)]
    row_entry_byte_probe::record();
    let mut payload = 0usize;
    for value in key.0.iter().chain(row.values.iter()) {
        payload = payload.saturating_add(value.estimated_payload_bytes());
    }
    std::mem::size_of::<RelationalKey>()
        .saturating_add(std::mem::size_of::<RelationalRow>())
        .saturating_add(std::mem::size_of::<Vec<RelationalValue>>())
        .saturating_add(payload)
}

/// Test-only count of row entries sized on the current thread. Regression
/// tests use it to prove that per-commit work does not walk resident rows.
#[cfg(test)]
pub(crate) mod row_entry_byte_probe {
    use std::cell::Cell;

    thread_local! {
        static VISITS: Cell<u64> = const { Cell::new(0) };
        static SUPPRESSED: Cell<bool> = const { Cell::new(false) };
    }

    pub(crate) fn visits() -> u64 {
        VISITS.get()
    }

    pub(super) fn record() {
        if !SUPPRESSED.get() {
            VISITS.set(VISITS.get().saturating_add(1));
        }
    }

    pub(super) fn suppressed<T>(f: impl FnOnce() -> T) -> T {
        let previous = SUPPRESSED.replace(true);
        let output = f();
        SUPPRESSED.set(previous);
        output
    }
}

/// Runs debug-only verification folds without charging them to the test
/// probe, so the probe observes production work only.
#[cfg(any(test, debug_assertions))]
fn without_row_entry_byte_probe<T>(f: impl FnOnce() -> T) -> T {
    #[cfg(test)]
    {
        row_entry_byte_probe::suppressed(f)
    }
    #[cfg(not(test))]
    {
        f()
    }
}

fn relational_key_payload_bytes(key: &RelationalKey) -> Option<usize> {
    key.0.iter().try_fold(0usize, |bytes, value| {
        bytes.checked_add(value.estimated_payload_bytes())
    })
}

fn relational_sparse_recovery_entry_bytes(entry: &RelationalSparseRecoveryRow) -> Option<usize> {
    let key_payload_bytes = entry
        .primary_key
        .0
        .iter()
        .try_fold(0usize, |bytes, value| {
            bytes.checked_add(value.estimated_payload_bytes())
        })?;
    let key_bytes = std::mem::size_of::<RelationalKey>().checked_add(key_payload_bytes)?;
    let row_bytes = entry.row.as_ref().map_or(Some(0), |row| {
        let value_slots = row
            .values()
            .len()
            .checked_mul(std::mem::size_of::<RelationalValue>())?;
        let value_payload = row.values().iter().try_fold(0usize, |bytes, value| {
            bytes.checked_add(value.estimated_payload_bytes())
        })?;
        std::mem::size_of::<RelationalRow>()
            .checked_add(value_slots)?
            .checked_add(value_payload)
    })?;
    std::mem::size_of::<RelationalSparseRecoveryRow>()
        .checked_add(entry.table.len())?
        .checked_add(key_bytes)?
        .checked_add(row_bytes)
}

fn relational_replay_access_resident_bytes(entry: &RelationalReplayAccess) -> Option<usize> {
    relational_replay_access_resident_bytes_parts(&entry.table, &entry.primary_key)
}

fn relational_replay_access_resident_bytes_parts(
    table: &str,
    primary_key: &RelationalKey,
) -> Option<usize> {
    let key_payload_bytes = primary_key.0.iter().try_fold(0usize, |bytes, value| {
        bytes.checked_add(value.estimated_payload_bytes())
    })?;
    std::mem::size_of::<RelationalReplayAccess>()
        .checked_add(table.len())?
        .checked_add(std::mem::size_of::<RelationalKey>())?
        .checked_add(key_payload_bytes)
}

const RELATIONAL_INDEX_PAGE_MAX_KEYS: usize = 256;
const RELATIONAL_POSTING_PAGE_MAX_KEYS: usize = 256;

const RELATIONAL_ARC_KEY_CONTROL_BYTES: usize =
    2 * std::mem::size_of::<usize>() + std::mem::size_of::<RelationalKey>();

type RelationalPostingPage = crate::cow::CowSegment<BTreeSet<Arc<RelationalKey>>>;
type RelationalPostingDirectory = crate::cow::CowSegment<Vec<RelationalPostingPage>>;

#[derive(Debug, Clone, Default)]
struct RelationalKeySetPages {
    pages: RelationalPostingDirectory,
    len: usize,
}

impl RelationalKeySetPages {
    fn checkpoint_singleton(
        key: &RelationalKey,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Self, RelationalError> {
        let context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        context
            .reserve(RelationalPostingDirectory::checkpoint_ownership_bytes())
            .map_err(RelationalError::from_admission)?;
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let mut output = Self {
            pages: RelationalPostingDirectory::from_checkpoint_value(
                Vec::new(),
                context.memory.into_inner(),
            ),
            len: 0,
        };
        unit.finish();
        output.change_with_work_context(key, true, work)?;
        Ok(output)
    }

    fn page_index(&self, key: &RelationalKey) -> Option<usize> {
        if self.pages.is_empty() {
            return None;
        }
        let index = self
            .pages
            .partition_point(|page| page.last().is_some_and(|last_key| last_key.as_ref() < key));
        Some(index.min(self.pages.len() - 1))
    }

    #[cfg(test)]
    fn insert(&mut self, key: RelationalKey) -> bool {
        self.insert_with_allocations(key, None)
            .expect("ordinary posting insertion has no allocation refusal")
    }

    #[cfg(test)]
    fn insert_with_allocations(
        &mut self,
        key: RelationalKey,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<bool, RelationalError> {
        match allocations {
            Some(context) => self.change_with_work_context(&key, true, &context.work),
            None => Ok(self.insert_ordinary(Arc::new(key))),
        }
    }

    fn remove(&mut self, key: &RelationalKey) -> bool {
        self.remove_with_allocations(key, None)
            .expect("ordinary posting removal has no allocation refusal")
    }

    fn remove_with_allocations(
        &mut self,
        key: &RelationalKey,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<bool, RelationalError> {
        match allocations {
            Some(context) => self.change_with_work_context(key, false, &context.work),
            None => Ok(self.remove_ordinary(key)),
        }
    }

    fn change_with_work_context(
        &mut self,
        key: &RelationalKey,
        insert: bool,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<bool, RelationalError> {
        let target = self.page_index(key);
        let present = target.is_some_and(|index| self.pages[index].contains(key));
        if present == insert {
            return Ok(false);
        }
        let directory_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let page_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let split_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let capacity = self.pages.len().checked_add(1).ok_or_else(|| {
            RelationalError::Admission("posting directory capacity overflow".into())
        })?;
        let mut directory = directory_context
            .vector_capacity(capacity)
            .map_err(RelationalError::from_admission)?;
        directory_context
            .reserve(RelationalPostingDirectory::checkpoint_ownership_bytes())
            .map_err(RelationalError::from_admission)?;
        for page in self.pages.iter() {
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            directory.push(page.clone());
            unit.finish();
        }
        let index = target.unwrap_or(0);
        let previous_len = target.map_or(0, |index| self.pages[index].len());
        let node_bytes = previous_len
            .checked_add(3)
            .and_then(|count| {
                let per_entry = crate::cow::checkpoint_tree_node_bytes::<Arc<RelationalKey>, ()>()
                    .checked_add(RELATIONAL_ARC_KEY_CONTROL_BYTES)?;
                count.checked_mul(per_entry)
            })
            .and_then(|bytes| {
                bytes.checked_add(2 * RelationalPostingPage::checkpoint_ownership_bytes())
            })
            .ok_or_else(|| RelationalError::Admission("posting page capacity overflow".into()))?;
        page_context
            .reserve(node_bytes)
            .map_err(RelationalError::from_admission)?;
        let mut page = BTreeSet::new();
        if let Some(index) = target {
            for old in self.pages[index].iter() {
                let owned = old.clone_with_allocations(&page_context)?;
                let unit = work.start_unit().map_err(RelationalError::from_work)?;
                page.insert(Arc::new(owned));
                unit.finish();
            }
        }
        let incoming = if insert {
            Some(key.clone_with_allocations(&page_context)?)
        } else {
            None
        };
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        if let Some(incoming) = incoming {
            page.insert(Arc::new(incoming));
        } else {
            page.remove(key);
        }
        unit.finish();
        let right = if page.len() > RELATIONAL_POSTING_PAGE_MAX_KEYS {
            let split = page
                .iter()
                .nth(page.len() / 2)
                .expect("oversized posting page")
                .clone_with_allocations(&split_context)?;
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            let right = page.split_off(&split);
            unit.finish();
            Some(right)
        } else {
            None
        };
        if page.is_empty() {
            directory.remove(index);
        } else {
            let memory = page_context.memory.into_inner();
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            let page = RelationalPostingPage::from_checkpoint_value(page, memory.clone());
            if target.is_some() {
                directory[index] = page;
            } else {
                directory.push(page);
            }
            if let Some(right) = right {
                directory.insert(
                    index + 1,
                    RelationalPostingPage::from_checkpoint_value(right, memory),
                );
            }
            unit.finish();
        }
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let output = RelationalPostingDirectory::from_checkpoint_value(
            directory,
            directory_context.memory.into_inner(),
        );
        unit.finish();
        work.checkpoint().map_err(RelationalError::from_work)?;
        self.pages = output;
        self.len = if insert {
            self.len.saturating_add(1)
        } else {
            self.len.saturating_sub(1)
        };
        Ok(true)
    }

    fn insert_ordinary(&mut self, key: Arc<RelationalKey>) -> bool {
        if self.pages.is_empty() {
            self.pages = vec![BTreeSet::from([key]).into()].into();
            self.len = 1;
            return true;
        }
        let index = self
            .page_index(&key)
            .expect("non-empty posting pages have a target page");
        if self.pages[index].contains(&key) {
            return false;
        }
        let pages = &mut *self.pages;
        let inserted = pages[index].insert(key);
        if inserted {
            self.len = self.len.saturating_add(1);
        }
        if pages[index].len() > RELATIONAL_POSTING_PAGE_MAX_KEYS {
            let page = &mut *pages[index];
            let split_key = page
                .iter()
                .nth(page.len() / 2)
                .cloned()
                .expect("oversized posting page is non-empty");
            let right = page.split_off(&split_key);
            pages.insert(index + 1, right.into());
        }
        inserted
    }

    fn remove_ordinary(&mut self, key: &RelationalKey) -> bool {
        let Some(index) = self.page_index(key) else {
            return false;
        };
        if !self.pages[index].contains(key) {
            return false;
        }
        let pages = &mut *self.pages;
        let removed = pages[index].remove(key);
        if removed {
            self.len = self.len.saturating_sub(1);
            if pages[index].is_empty() {
                pages.remove(index);
            }
        }
        removed
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn iter(&self) -> impl DoubleEndedIterator<Item = &RelationalKey> {
        self.pages
            .iter()
            .flat_map(|page| page.iter().map(Arc::as_ref))
    }

    #[cfg(test)]
    fn page_count(&self) -> usize {
        self.pages.len()
    }

    #[cfg(test)]
    fn shared_page_count(&self, other: &Self) -> usize {
        self.pages
            .iter()
            .filter(|left| {
                other
                    .pages
                    .iter()
                    .any(|right| left.shares_storage_with(right))
            })
            .count()
    }
}

const LIVE_INDEX_SUBPAGE_MAX_KEYS: usize = 16;
const LIVE_INDEX_BUCKET_MAX_SUBPAGES: usize =
    RELATIONAL_INDEX_PAGE_MAX_KEYS / LIVE_INDEX_SUBPAGE_MAX_KEYS;

type RelationalIndexPage =
    crate::cow::CowSegment<BTreeMap<Arc<RelationalKey>, RelationalKeySetPages>>;
type RelationalIndexDirectory = crate::cow::CowSegment<Vec<RelationalIndexPage>>;

type LiveIndexSubPage = crate::cow::CowSegment<Vec<(Arc<RelationalKey>, RelationalKeySetPages)>>;
type LiveIndexBucket = crate::cow::CowSegment<Vec<LiveIndexSubPage>>;
type LiveIndexDirectory = crate::cow::CowSegment<Vec<LiveIndexBucket>>;

#[derive(Debug, Clone, Default)]
struct RelationalIndexPages {
    // Cloning a segment must give it its own initialization cell. Sharing an
    // empty cell would let a newer snapshot publish postings into an older one.
    deferred: Option<DeferredSecondaryIndex>,
    pages: RelationalIndexDirectory,
    /// Two-level compact sorted CoW directory used on ordinary (non-checkpoint)
    /// mutations (#2163):
    /// - Outer bucket directory: ~128..256 keys per bucket (matches `pages` fanout).
    /// - Inner sub-page directory: at most 16 sorted sub-pages per bucket.
    /// - Leaf sub-page: at most 16 sorted `(Arc<RelationalKey>, RelationalKeySetPages)` entries.
    ///
    /// Invariant: when `live_pages.is_some()`, `pages` is empty, and every
    /// directory, bucket, and sub-page is non-empty and strictly sorted with
    /// disjoint key ranges.
    live_pages: Option<LiveIndexDirectory>,
}

#[derive(Debug, Clone)]
struct DeferredSecondaryIndex {
    positions: Arc<[usize]>,
    built: std::sync::OnceLock<Arc<RelationalIndexPages>>,
}

impl RelationalTableSegment {
    fn read_index(&self, name: &str) -> Option<&RelationalIndexPages> {
        let index = self.indexes.get(name)?;
        let Some(deferred) = &index.deferred else {
            return Some(index);
        };
        Some(deferred.built.get_or_init(|| {
            let mut pages = RelationalIndexPages::default();
            for (primary, row) in self.rows.iter() {
                pages.insert_posting(row_key(row, &deferred.positions), primary.clone());
            }
            Arc::new(pages)
        }))
    }
}

fn live_bucket_first(bucket: &[LiveIndexSubPage]) -> Option<&RelationalKey> {
    bucket
        .first()
        .and_then(|sub| sub.first())
        .map(|(k, _)| k.as_ref())
}

fn live_bucket_last(bucket: &[LiveIndexSubPage]) -> Option<&RelationalKey> {
    bucket
        .last()
        .and_then(|sub| sub.last())
        .map(|(k, _)| k.as_ref())
}

fn live_bucket_index(buckets: &[LiveIndexBucket], key: &RelationalKey) -> Option<usize> {
    if buckets.is_empty() {
        return None;
    }
    let idx = buckets.partition_point(|bucket| live_bucket_last(bucket).is_some_and(|k| k < key));
    Some(idx.min(buckets.len() - 1))
}

fn live_subpage_index(bucket: &[LiveIndexSubPage], key: &RelationalKey) -> Option<usize> {
    if bucket.is_empty() {
        return None;
    }
    let idx = bucket.partition_point(|sub| sub.last().is_some_and(|(last, _)| last.as_ref() < key));
    Some(idx.min(bucket.len() - 1))
}

fn live_subpage_slot(
    subpage: &[(Arc<RelationalKey>, RelationalKeySetPages)],
    key: &RelationalKey,
) -> Result<usize, usize> {
    subpage.binary_search_by(|(stored, _)| stored.as_ref().cmp(key))
}

impl RelationalIndexPages {
    // Before first use the rows alone define this index, including WAL
    // changes. Afterwards promote the snapshot's pages and apply normal deltas.
    fn needs_posting_changes(&mut self) -> bool {
        if let Some(deferred) = &mut self.deferred {
            let Some(built) = deferred.built.take() else {
                return false;
            };
            *self = Arc::unwrap_or_clone(built);
        }
        true
    }

    fn checkpoint_empty(
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Self, RelationalError> {
        let context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        context
            .reserve(RelationalIndexDirectory::checkpoint_ownership_bytes())
            .map_err(RelationalError::from_admission)?;
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let output = Self {
            pages: RelationalIndexDirectory::from_checkpoint_value(
                Vec::new(),
                context.memory.into_inner(),
            ),
            live_pages: None,
            deferred: None,
        };
        unit.finish();
        Ok(output)
    }

    /// Converts compact two-level `live_pages` into checkpoint-layout `pages`
    /// so every checkpoint-accounted path retains exact `CheckpointDecodeContext`
    /// reservations and page-boundary invariants.
    #[cfg(test)]
    fn materialize_checkpoint_pages(&mut self) {
        let Some(live) = self.live_pages.take() else {
            return;
        };
        let mut pages = Vec::new();
        let mut page = BTreeMap::new();
        for bucket in live.iter() {
            for subpage in bucket.iter() {
                for (key, postings) in subpage.iter() {
                    if page.len() == RELATIONAL_INDEX_PAGE_MAX_KEYS {
                        pages.push(std::mem::take(&mut page).into());
                    }
                    page.insert(Arc::clone(key), postings.clone());
                }
            }
        }
        if !page.is_empty() {
            pages.push(page.into());
        }
        self.pages = pages.into();
    }

    fn page_index(&self, key: &RelationalKey) -> Option<usize> {
        if self.pages.is_empty() {
            return None;
        }
        let index = self.pages.partition_point(|page| {
            page.last_key_value()
                .is_some_and(|(last_key, _)| last_key.as_ref() < key)
        });
        Some(index.min(self.pages.len() - 1))
    }

    fn get(&self, key: &RelationalKey) -> Option<&RelationalKeySetPages> {
        if let Some(live) = &self.live_pages {
            let b_idx = live_bucket_index(live, key)?;
            let bucket = &live[b_idx];
            let s_idx = live_subpage_index(bucket, key)?;
            let subpage = &bucket[s_idx];
            let slot = live_subpage_slot(subpage, key).ok()?;
            return Some(&subpage[slot].1);
        }
        self.page_index(key)
            .and_then(|index| self.pages[index].get(key))
    }

    fn logical_posting(&self, prefix: &RelationalKey) -> Option<RelationalIndexPosting<'_>> {
        if let Some(live) = &self.live_pages {
            let start_bucket = live_bucket_index(live, prefix)?;
            let first_bucket = &live[start_bucket];
            let first_sub_idx = live_subpage_index(first_bucket, prefix)?;
            let first_sub = &first_bucket[first_sub_idx];
            let first_slot = first_sub.partition_point(|(k, _)| k.as_ref() < prefix);
            let first = first_sub.get(first_slot)?.0.as_ref();
            if !relational_key_has_prefix(first, prefix) {
                return None;
            }
            let buckets = &live[start_bucket..];
            let end_bucket = buckets.partition_point(|bucket| {
                live_bucket_first(bucket)
                    .is_some_and(|key| key <= prefix || relational_key_has_prefix(key, prefix))
            });
            let buckets = &buckets[..end_bucket];
            let last_bucket = buckets.last()?;
            let last = last_bucket
                .iter()
                .rev()
                .flat_map(|sub| sub.iter().rev())
                .find(|(key, _)| key.as_ref() >= first && relational_key_has_prefix(key, prefix))?
                .0
                .as_ref();
            return Some(RelationalIndexPosting(
                RelationalIndexPostingSource::LiveLogical {
                    buckets,
                    first,
                    last,
                },
            ));
        }
        let start = self.page_index(prefix)?;
        let first = self.pages[start]
            .range::<RelationalKey, _>((
                std::ops::Bound::Included(prefix),
                std::ops::Bound::Unbounded,
            ))
            .next()?
            .0
            .as_ref();
        if !relational_key_has_prefix(first, prefix) {
            return None;
        }
        let pages = &self.pages[start..];
        let end = pages.partition_point(|page| {
            page.first_key_value().is_some_and(|(key, _)| {
                key.as_ref() <= prefix || relational_key_has_prefix(key, prefix)
            })
        });
        let pages = &pages[..end];
        let last = pages
            .last()?
            .range::<RelationalKey, _>((
                std::ops::Bound::Included(first),
                std::ops::Bound::Unbounded,
            ))
            .rfind(|(key, _)| relational_key_has_prefix(key, prefix))?
            .0
            .as_ref();
        Some(RelationalIndexPosting(
            RelationalIndexPostingSource::Logical { pages, first, last },
        ))
    }

    fn insert_posting(&mut self, index_key: RelationalKey, primary_key: RelationalKey) -> bool {
        self.insert_posting_with_allocations(index_key, primary_key, None)
            .expect("ordinary index insertion has no allocation refusal")
    }

    fn insert_posting_with_allocations(
        &mut self,
        index_key: RelationalKey,
        primary_key: RelationalKey,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<bool, RelationalError> {
        match allocations {
            Some(context) => {
                self.change_posting_with_work_context(&index_key, &primary_key, true, &context.work)
            }
            None => Ok(self.insert_posting_ordinary(index_key, Arc::new(primary_key))),
        }
    }

    fn remove_posting(&mut self, index_key: &RelationalKey, primary_key: &RelationalKey) {
        self.remove_posting_with_allocations(index_key, primary_key, None)
            .expect("ordinary index removal has no allocation refusal");
    }

    fn remove_posting_with_allocations(
        &mut self,
        index_key: &RelationalKey,
        primary_key: &RelationalKey,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<(), RelationalError> {
        match allocations {
            Some(context) => self
                .change_posting_with_work_context(index_key, primary_key, false, &context.work)
                .map(|_| ()),
            None => {
                self.remove_posting_ordinary(index_key, primary_key);
                Ok(())
            }
        }
    }

    #[cfg(test)]
    fn iter_entries(&self) -> impl Iterator<Item = (&RelationalKey, &RelationalKeySetPages)> {
        let live = self.live_pages.as_ref().map(|dir| {
            dir.iter().flat_map(|bucket| {
                bucket
                    .iter()
                    .flat_map(|sub| sub.iter().map(|(k, v)| (k.as_ref(), v)))
            })
        });
        let pages = if self.live_pages.is_none() {
            Some(
                self.pages
                    .iter()
                    .flat_map(|page| page.iter().map(|(k, v)| (k.as_ref(), v))),
            )
        } else {
            None
        };
        live.into_iter()
            .flatten()
            .chain(pages.into_iter().flatten())
    }

    fn change_posting_with_work_context(
        &mut self,
        index_key: &RelationalKey,
        primary_key: &RelationalKey,
        insert: bool,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<bool, RelationalError> {
        let present = self.get(index_key).is_some_and(|postings| {
            postings
                .page_index(primary_key)
                .is_some_and(|index| postings.pages[index].contains(primary_key))
        });
        if present == insert {
            return Ok(false);
        }
        // Build the new checkpoint-layout directory without mutating `self`
        // until `work.checkpoint()` succeeds so cancellation or admission
        // refusal preserves `self` (and any shared `live_pages` snapshot)
        // intact (#2163).
        if let Some(live) = self.live_pages.as_ref().filter(|live| !live.is_empty()) {
            let directory_context = crate::background::CheckpointDecodeContext {
                work: work.clone(),
                memory: Default::default(),
            };
            let capacity = live.len().checked_add(1).ok_or_else(|| {
                RelationalError::Admission("index directory capacity overflow".into())
            })?;
            let mut directory = directory_context
                .vector_capacity(capacity)
                .map_err(RelationalError::from_admission)?;
            directory_context
                .reserve(RelationalIndexDirectory::checkpoint_ownership_bytes())
                .map_err(RelationalError::from_admission)?;
            let target_idx = live_bucket_index(live, index_key).unwrap_or(0);
            for (b_idx, bucket) in live.iter().enumerate() {
                let bucket_len: usize = bucket.iter().map(|sub| sub.len()).sum();
                let (extra, ownership_pages) = if b_idx == target_idx { (3, 2) } else { (0, 1) };
                let node_bytes = bucket_len
                    .checked_add(extra)
                    .and_then(|count| {
                        let per_entry = crate::cow::checkpoint_tree_node_bytes::<
                            Arc<RelationalKey>,
                            RelationalKeySetPages,
                        >()
                        .checked_add(RELATIONAL_ARC_KEY_CONTROL_BYTES)?;
                        count.checked_mul(per_entry)
                    })
                    .and_then(|bytes| {
                        let ownership = RelationalIndexPage::checkpoint_ownership_bytes()
                            .checked_mul(ownership_pages)?;
                        bytes.checked_add(ownership)
                    })
                    .ok_or_else(|| {
                        RelationalError::Admission("index page capacity overflow".into())
                    })?;
                if b_idx == target_idx {
                    let page_context = crate::background::CheckpointDecodeContext {
                        work: work.clone(),
                        memory: Default::default(),
                    };
                    let split_context = crate::background::CheckpointDecodeContext {
                        work: work.clone(),
                        memory: Default::default(),
                    };
                    page_context
                        .reserve(node_bytes)
                        .map_err(RelationalError::from_admission)?;
                    let mut target_page = BTreeMap::new();
                    for sub in bucket.iter() {
                        for (key, postings) in sub.iter() {
                            let key = key.clone_with_allocations(&page_context)?;
                            let unit = work.start_unit().map_err(RelationalError::from_work)?;
                            target_page.insert(Arc::new(key), postings.clone());
                            unit.finish();
                        }
                    }
                    if let Some(postings) = target_page.get_mut(index_key) {
                        postings.change_with_work_context(primary_key, insert, work)?;
                        if postings.is_empty() {
                            target_page.remove(index_key);
                        }
                    } else {
                        let postings =
                            RelationalKeySetPages::checkpoint_singleton(primary_key, work)?;
                        let key = index_key.clone_with_allocations(&page_context)?;
                        let unit = work.start_unit().map_err(RelationalError::from_work)?;
                        target_page.insert(Arc::new(key), postings);
                        unit.finish();
                    }
                    let right = if target_page.len() > RELATIONAL_INDEX_PAGE_MAX_KEYS {
                        let split = target_page
                            .keys()
                            .nth(target_page.len() / 2)
                            .expect("oversized index page")
                            .clone_with_allocations(&split_context)?;
                        let unit = work.start_unit().map_err(RelationalError::from_work)?;
                        let right = target_page.split_off(&split);
                        unit.finish();
                        Some(right)
                    } else {
                        None
                    };
                    if !target_page.is_empty() {
                        let memory = page_context.memory.into_inner();
                        let unit = work.start_unit().map_err(RelationalError::from_work)?;
                        directory.push(RelationalIndexPage::from_checkpoint_value(
                            target_page,
                            memory.clone(),
                        ));
                        if let Some(right) = right {
                            directory
                                .push(RelationalIndexPage::from_checkpoint_value(right, memory));
                        }
                        unit.finish();
                    }
                } else {
                    let other_context = crate::background::CheckpointDecodeContext {
                        work: work.clone(),
                        memory: Default::default(),
                    };
                    other_context
                        .reserve(node_bytes)
                        .map_err(RelationalError::from_admission)?;
                    let mut other = BTreeMap::new();
                    for sub in bucket.iter() {
                        for (key, postings) in sub.iter() {
                            let key = key.clone_with_allocations(&other_context)?;
                            let unit = work.start_unit().map_err(RelationalError::from_work)?;
                            other.insert(Arc::new(key), postings.clone());
                            unit.finish();
                        }
                    }
                    let unit = work.start_unit().map_err(RelationalError::from_work)?;
                    directory.push(RelationalIndexPage::from_checkpoint_value(
                        other,
                        other_context.memory.into_inner(),
                    ));
                    unit.finish();
                }
            }
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            let output = RelationalIndexDirectory::from_checkpoint_value(
                directory,
                directory_context.memory.into_inner(),
            );
            unit.finish();
            work.checkpoint().map_err(RelationalError::from_work)?;
            self.pages = output;
            self.live_pages = None;
            return Ok(true);
        }
        let target = self.page_index(index_key);
        let directory_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let page_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let split_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let capacity = self.pages.len().checked_add(1).ok_or_else(|| {
            RelationalError::Admission("index directory capacity overflow".into())
        })?;
        let mut directory = directory_context
            .vector_capacity(capacity)
            .map_err(RelationalError::from_admission)?;
        directory_context
            .reserve(RelationalIndexDirectory::checkpoint_ownership_bytes())
            .map_err(RelationalError::from_admission)?;
        for page in self.pages.iter() {
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            directory.push(page.clone());
            unit.finish();
        }
        let index = target.unwrap_or(0);
        let previous_len = target.map_or(0, |index| self.pages[index].len());
        let node_bytes = previous_len
            .checked_add(3)
            .and_then(|count| {
                let per_entry = crate::cow::checkpoint_tree_node_bytes::<
                    Arc<RelationalKey>,
                    RelationalKeySetPages,
                >()
                .checked_add(RELATIONAL_ARC_KEY_CONTROL_BYTES)?;
                count.checked_mul(per_entry)
            })
            .and_then(|bytes| {
                bytes.checked_add(2 * RelationalIndexPage::checkpoint_ownership_bytes())
            })
            .ok_or_else(|| RelationalError::Admission("index page capacity overflow".into()))?;
        page_context
            .reserve(node_bytes)
            .map_err(RelationalError::from_admission)?;
        let mut page = BTreeMap::new();
        if let Some(index) = target {
            for (key, postings) in self.pages[index].iter() {
                let key = key.clone_with_allocations(&page_context)?;
                let unit = work.start_unit().map_err(RelationalError::from_work)?;
                page.insert(Arc::new(key), postings.clone());
                unit.finish();
            }
        }
        if let Some(postings) = page.get_mut(index_key) {
            postings.change_with_work_context(primary_key, insert, work)?;
            if postings.is_empty() {
                page.remove(index_key);
            }
        } else {
            let postings = RelationalKeySetPages::checkpoint_singleton(primary_key, work)?;
            let key = index_key.clone_with_allocations(&page_context)?;
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            page.insert(Arc::new(key), postings);
            unit.finish();
        }
        let right = if page.len() > RELATIONAL_INDEX_PAGE_MAX_KEYS {
            let split = page
                .keys()
                .nth(page.len() / 2)
                .expect("oversized index page")
                .clone_with_allocations(&split_context)?;
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            let right = page.split_off(&split);
            unit.finish();
            Some(right)
        } else {
            None
        };
        if page.is_empty() {
            directory.remove(index);
        } else {
            let memory = page_context.memory.into_inner();
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            let page = RelationalIndexPage::from_checkpoint_value(page, memory.clone());
            if target.is_some() {
                directory[index] = page;
            } else {
                directory.push(page);
            }
            if let Some(right) = right {
                directory.insert(
                    index + 1,
                    RelationalIndexPage::from_checkpoint_value(right, memory),
                );
            }
            unit.finish();
        }
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let output = RelationalIndexDirectory::from_checkpoint_value(
            directory,
            directory_context.memory.into_inner(),
        );
        unit.finish();
        work.checkpoint().map_err(RelationalError::from_work)?;
        self.pages = output;
        Ok(true)
    }

    fn insert_posting_ordinary(
        &mut self,
        index_key: RelationalKey,
        primary_key: Arc<RelationalKey>,
    ) -> bool {
        if self.live_pages.is_none() && self.pages.is_empty() {
            let mut postings = RelationalKeySetPages::default();
            postings.insert_ordinary(primary_key);
            let subpage = LiveIndexSubPage::from(vec![(Arc::new(index_key), postings)]);
            let bucket = LiveIndexBucket::from(vec![subpage]);
            self.live_pages = Some(LiveIndexDirectory::from(vec![bucket]));
            return true;
        }
        if let Some(live_dir) = &mut self.live_pages {
            let b_idx = live_bucket_index(live_dir, &index_key).expect("non-empty live buckets");
            let bucket = &live_dir[b_idx];
            let s_idx = live_subpage_index(bucket, &index_key).expect("non-empty bucket");
            let subpage = &bucket[s_idx];
            let slot = live_subpage_slot(subpage, &index_key);
            if let Ok(existing) = slot
                && subpage[existing]
                    .1
                    .page_index(&primary_key)
                    .is_some_and(|p| subpage[existing].1.pages[p].contains(&primary_key))
            {
                return false;
            }
            let live = &mut **live_dir;
            let bucket = &mut *live[b_idx];
            let subpage = &mut *bucket[s_idx];
            let inserted = match slot {
                Ok(existing) => subpage[existing].1.insert_ordinary(primary_key),
                Err(pos) => {
                    let mut postings = RelationalKeySetPages::default();
                    let inserted = postings.insert_ordinary(primary_key);
                    subpage.insert(pos, (Arc::new(index_key), postings));
                    inserted
                }
            };
            if subpage.len() > LIVE_INDEX_SUBPAGE_MAX_KEYS {
                let mid = subpage.len() / 2;
                let right = subpage.split_off(mid);
                bucket.insert(s_idx + 1, right.into());
                if bucket.len() > LIVE_INDEX_BUCKET_MAX_SUBPAGES {
                    let b_mid = bucket.len() / 2;
                    let right_bucket = bucket.split_off(b_mid);
                    live.insert(b_idx + 1, right_bucket.into());
                }
            }
            return inserted;
        }
        let index = self
            .page_index(&index_key)
            .expect("non-empty index pages have a target page");
        if self.pages[index].get(&index_key).is_some_and(|postings| {
            postings
                .page_index(&primary_key)
                .is_some_and(|p| postings.pages[p].contains(&primary_key))
        }) {
            return false;
        }
        let pages = &mut *self.pages;
        let page = &mut *pages[index];
        let inserted = if let Some(postings) = page.get_mut(&index_key) {
            postings.insert_ordinary(primary_key)
        } else {
            let mut postings = RelationalKeySetPages::default();
            let inserted = postings.insert_ordinary(primary_key);
            page.insert(Arc::new(index_key), postings);
            inserted
        };
        if page.len() > RELATIONAL_INDEX_PAGE_MAX_KEYS {
            let split_key = page
                .keys()
                .nth(page.len() / 2)
                .cloned()
                .expect("oversized index page is non-empty");
            let right = page.split_off(&split_key);
            pages.insert(index + 1, right.into());
        }
        inserted
    }

    fn remove_posting_ordinary(&mut self, index_key: &RelationalKey, primary_key: &RelationalKey) {
        if let Some(live_dir) = &mut self.live_pages {
            let Some(b_idx) = live_bucket_index(live_dir, index_key) else {
                return;
            };
            let bucket = &live_dir[b_idx];
            let Some(s_idx) = live_subpage_index(bucket, index_key) else {
                return;
            };
            let subpage = &bucket[s_idx];
            let Ok(slot) = live_subpage_slot(subpage, index_key) else {
                return;
            };
            if !subpage[slot]
                .1
                .page_index(primary_key)
                .is_some_and(|p| subpage[slot].1.pages[p].contains(primary_key))
            {
                return;
            }
            let becomes_empty = {
                let live = &mut **live_dir;
                let bucket = &mut *live[b_idx];
                let subpage = &mut *bucket[s_idx];
                let remove_key = subpage[slot].1.remove(primary_key) && subpage[slot].1.is_empty();
                if remove_key {
                    subpage.remove(slot);
                }
                if subpage.is_empty() {
                    bucket.remove(s_idx);
                }
                if bucket.is_empty() {
                    live.remove(b_idx);
                }
                live.is_empty()
            };
            if becomes_empty {
                self.live_pages = None;
            }
            return;
        }
        let Some(index) = self.page_index(index_key) else {
            return;
        };
        if !self.pages[index].contains_key(index_key) {
            return;
        }
        let pages = &mut *self.pages;
        let page = &mut *pages[index];
        let remove_key = page
            .get_mut(index_key)
            .is_some_and(|postings| postings.remove(primary_key) && postings.is_empty());
        if remove_key {
            page.remove(index_key);
        }
        if page.is_empty() {
            pages.remove(index);
        }
    }

    fn prefix_cardinality(&self, prefix: &RelationalKey) -> usize {
        self.prefix_cardinality_at_most(prefix, usize::MAX)
    }

    fn prefix_cardinality_at_most(&self, prefix: &RelationalKey, max_count: usize) -> usize {
        if max_count == 0 {
            return 0;
        }
        let mut cardinality = 0usize;
        self.visit_prefix(prefix, |postings| {
            cardinality = cardinality.saturating_add(postings.len);
            cardinality < max_count
        });
        cardinality.min(max_count)
    }

    fn prefix_primary_keys<'a>(
        &'a self,
        prefix: &RelationalKey,
        max_keys: usize,
    ) -> Vec<&'a RelationalKey> {
        if max_keys == 0 {
            return Vec::new();
        }
        let mut keys = Vec::new();
        self.visit_prefix(prefix, |postings| {
            for key in postings.iter() {
                keys.push(key);
                if keys.len() >= max_keys {
                    return false;
                }
            }
            true
        });
        keys
    }

    fn visit_prefix<'a>(
        &'a self,
        prefix: &RelationalKey,
        mut visit: impl FnMut(&'a RelationalKeySetPages) -> bool,
    ) {
        if let Some(live) = &self.live_pages {
            let Some(start_b) = live_bucket_index(live, prefix) else {
                return;
            };
            'buckets: for (b_ord, bucket) in live[start_b..].iter().enumerate() {
                let start_s = if b_ord == 0 {
                    let Some(idx) = live_subpage_index(bucket, prefix) else {
                        continue;
                    };
                    idx
                } else {
                    0
                };
                for (s_ord, subpage) in bucket[start_s..].iter().enumerate() {
                    let lo = if b_ord == 0 && s_ord == 0 {
                        subpage.partition_point(|(k, _)| k.as_ref() < prefix)
                    } else {
                        0
                    };
                    for (key, postings) in &subpage[lo..] {
                        if !relational_key_has_prefix(key, prefix) {
                            break 'buckets;
                        }
                        if !visit(postings) {
                            break 'buckets;
                        }
                    }
                }
            }
            return;
        }
        let Some(start) = self.page_index(prefix) else {
            return;
        };
        'pages: for page in &self.pages[start..] {
            for (key, postings) in page.range::<RelationalKey, _>((
                std::ops::Bound::Included(prefix),
                std::ops::Bound::Unbounded,
            )) {
                if !relational_key_has_prefix(key, prefix) {
                    break 'pages;
                }
                if !visit(postings) {
                    break 'pages;
                }
            }
        }
    }

    fn visit_prefix_entries<'a>(
        &'a self,
        prefix: &RelationalKey,
        mut visit: impl FnMut(&'a RelationalKey, &'a RelationalKey) -> bool,
    ) {
        if let Some(live) = &self.live_pages {
            let Some(start_b) = live_bucket_index(live, prefix) else {
                return;
            };
            'buckets: for (b_ord, bucket) in live[start_b..].iter().enumerate() {
                let start_s = if b_ord == 0 {
                    let Some(idx) = live_subpage_index(bucket, prefix) else {
                        continue;
                    };
                    idx
                } else {
                    0
                };
                for (s_ord, subpage) in bucket[start_s..].iter().enumerate() {
                    let lo = if b_ord == 0 && s_ord == 0 {
                        subpage.partition_point(|(k, _)| k.as_ref() < prefix)
                    } else {
                        0
                    };
                    for (index_key, postings) in &subpage[lo..] {
                        if !relational_key_has_prefix(index_key, prefix) {
                            break 'buckets;
                        }
                        for primary_key in postings.iter() {
                            if !visit(index_key, primary_key) {
                                break 'buckets;
                            }
                        }
                    }
                }
            }
            return;
        }
        let Some(start) = self.page_index(prefix) else {
            return;
        };
        'pages: for page in &self.pages[start..] {
            for (index_key, postings) in page.range::<RelationalKey, _>((
                std::ops::Bound::Included(prefix),
                std::ops::Bound::Unbounded,
            )) {
                if !relational_key_has_prefix(index_key, prefix) {
                    break 'pages;
                }
                for primary_key in postings.iter() {
                    if !visit(index_key, primary_key) {
                        break 'pages;
                    }
                }
            }
        }
    }

    fn visit_range_entries<'a>(
        &'a self,
        scan: &RelationalIndexRangeScan,
        mut visit: impl FnMut(&'a RelationalKey, &'a RelationalKey) -> bool,
    ) {
        if scan.bounds().empty {
            return;
        }
        if let Some(live) = &self.live_pages {
            match scan.direction {
                RelationalIndexScanDirection::Forward => {
                    let start_b = live.partition_point(|bucket| {
                        live_bucket_last(bucket).is_some_and(|key| scan.before(key))
                    });
                    'buckets: for (b_ord, bucket) in live[start_b..].iter().enumerate() {
                        let start_s = if b_ord == 0 {
                            bucket.partition_point(|sub| {
                                sub.last().is_some_and(|(key, _)| scan.before(key))
                            })
                        } else {
                            0
                        };
                        for (s_ord, subpage) in bucket[start_s..].iter().enumerate() {
                            let lo = if b_ord == 0 && s_ord == 0 {
                                subpage.partition_point(|(k, _)| k.as_ref() < scan.lower_seek())
                            } else {
                                0
                            };
                            for (key, postings) in &subpage[lo..] {
                                if scan.before(key) {
                                    continue;
                                }
                                if scan.after(key) {
                                    break 'buckets;
                                }
                                for primary in postings.iter() {
                                    if !visit(key, primary) {
                                        break 'buckets;
                                    }
                                }
                            }
                        }
                    }
                }
                RelationalIndexScanDirection::Backward => {
                    let end_b = live.partition_point(|bucket| {
                        live_bucket_first(bucket).is_none_or(|key| !scan.after(key))
                    });
                    'buckets: for (b_ord, bucket) in live[..end_b].iter().rev().enumerate() {
                        let end_s = if b_ord == 0 {
                            bucket.partition_point(|sub| {
                                sub.first().is_none_or(|(key, _)| !scan.after(key))
                            })
                        } else {
                            bucket.len()
                        };
                        for (s_ord, subpage) in bucket[..end_s].iter().rev().enumerate() {
                            let hi = if b_ord == 0 && s_ord == 0 {
                                scan.exclusive_bound
                                    .as_ref()
                                    .map_or(subpage.len(), |bound| {
                                        subpage.partition_point(|(k, _)| k.as_ref() < bound)
                                    })
                            } else {
                                subpage.len()
                            };
                            for (key, postings) in subpage[..hi].iter().rev() {
                                if scan.after(key) {
                                    continue;
                                }
                                if scan.before(key) {
                                    break 'buckets;
                                }
                                for primary in postings.iter() {
                                    if !visit(key, primary) {
                                        break 'buckets;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            return;
        }
        match scan.direction {
            RelationalIndexScanDirection::Forward => {
                let start = self.pages.partition_point(|page| {
                    page.last_key_value()
                        .is_some_and(|(key, _)| scan.before(key))
                });
                'pages: for (ordinal, page) in self.pages[start..].iter().enumerate() {
                    let lower = if ordinal == 0 {
                        std::ops::Bound::Included(scan.lower_seek())
                    } else {
                        std::ops::Bound::Unbounded
                    };
                    for (key, postings) in
                        page.range::<RelationalKey, _>((lower, std::ops::Bound::Unbounded))
                    {
                        if scan.before(key) {
                            continue;
                        }
                        if scan.after(key) {
                            break 'pages;
                        }
                        for primary in postings.iter() {
                            if !visit(key, primary) {
                                break 'pages;
                            }
                        }
                    }
                }
            }
            RelationalIndexScanDirection::Backward => {
                let end = self.pages.partition_point(|page| {
                    page.first_key_value()
                        .is_none_or(|(key, _)| !scan.after(key))
                });
                'pages: for (ordinal, page) in self.pages[..end].iter().rev().enumerate() {
                    let upper = if ordinal == 0 {
                        scan.exclusive_bound
                            .as_ref()
                            .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded)
                    } else {
                        std::ops::Bound::Unbounded
                    };
                    for (key, postings) in page
                        .range::<RelationalKey, _>((std::ops::Bound::Unbounded, upper))
                        .rev()
                    {
                        if scan.after(key) {
                            continue;
                        }
                        if scan.before(key) {
                            break 'pages;
                        }
                        for primary in postings.iter() {
                            if !visit(key, primary) {
                                break 'pages;
                            }
                        }
                    }
                }
            }
        }
    }
}

fn relational_key_has_prefix(key: &RelationalKey, prefix: &RelationalKey) -> bool {
    key.0.len() >= prefix.0.len() && key.0[..prefix.0.len()] == prefix.0
}

#[derive(Debug, Clone, Copy)]
pub struct RelationalIndexPosting<'a>(RelationalIndexPostingSource<'a>);

enum IndexEitherDoubleEnded<A, B> {
    Left(A),
    Right(B),
}

impl<A, B> Iterator for IndexEitherDoubleEnded<A, B>
where
    A: Iterator,
    B: Iterator<Item = A::Item>,
{
    type Item = A::Item;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Left(iter) => iter.next(),
            Self::Right(iter) => iter.next(),
        }
    }
}

impl<A, B> DoubleEndedIterator for IndexEitherDoubleEnded<A, B>
where
    A: DoubleEndedIterator,
    B: DoubleEndedIterator<Item = A::Item>,
{
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Left(iter) => iter.next_back(),
            Self::Right(iter) => iter.next_back(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum RelationalIndexPostingSource<'a> {
    Exact(&'a RelationalKeySetPages),
    Logical {
        pages: &'a [RelationalIndexPage],
        first: &'a RelationalKey,
        last: &'a RelationalKey,
    },
    LiveLogical {
        buckets: &'a [LiveIndexBucket],
        first: &'a RelationalKey,
        last: &'a RelationalKey,
    },
}

impl<'a> RelationalIndexPosting<'a> {
    pub fn len(self) -> usize {
        self.posting_sets().map(|set| set.len).sum()
    }

    pub fn is_empty(self) -> bool {
        self.posting_sets().all(RelationalKeySetPages::is_empty)
    }

    pub fn contains(self, key: &RelationalKey) -> bool {
        self.posting_sets().any(|postings| {
            postings
                .page_index(key)
                .is_some_and(|index| postings.pages[index].contains(key))
        })
    }

    pub fn iter(self) -> impl DoubleEndedIterator<Item = &'a RelationalKey> {
        self.posting_sets().flat_map(RelationalKeySetPages::iter)
    }

    fn posting_sets(self) -> impl DoubleEndedIterator<Item = &'a RelationalKeySetPages> {
        let (exact, pages, bounds) = match self.0 {
            RelationalIndexPostingSource::LiveLogical {
                buckets,
                first,
                last,
            } => {
                return IndexEitherDoubleEnded::Left(buckets.iter().flat_map(move |bucket| {
                    bucket.iter().flat_map(move |subpage| {
                        let lo = subpage.partition_point(|(k, _)| k.as_ref() < first);
                        let hi = subpage.partition_point(|(k, _)| k.as_ref() <= last);
                        let slice = if lo < hi { &subpage[lo..hi] } else { &[] };
                        slice.iter().map(|(_, postings)| postings)
                    })
                }));
            }
            RelationalIndexPostingSource::Exact(postings) => (Some(postings), &[][..], None),
            RelationalIndexPostingSource::Logical { pages, first, last } => (
                None,
                pages,
                Some((
                    std::ops::Bound::Included(first),
                    std::ops::Bound::Included(last),
                )),
            ),
        };
        IndexEitherDoubleEnded::Right(exact.into_iter().chain(pages.iter().flat_map(move |page| {
            page.range::<RelationalKey, _>(bounds.expect("logical posting has bounds"))
                .map(|(_, postings)| postings)
        })))
    }
}

fn next_relational_schema_epoch() -> u64 {
    static NEXT_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT_EPOCH.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

#[derive(Debug)]
pub struct RelationalState {
    schemas: crate::cow::CowSegment<BTreeMap<String, Arc<RelationalSchemaData>>>,
    schema_epoch: u64,
    segments: crate::cow::CowSegment<BTreeMap<Arc<str>, Arc<RelationalTableSegment>>>,
    overflow_segments: crate::cow::CowSegment<BTreeMap<Sha256Digest, RelationalOverflowSegment>>,
    materialized_index_postings_resident: bool,
    materialized_rows_resident: bool,
    canonical_row_metadata_only: bool,
    detached_row_counts: crate::cow::CowSegment<BTreeMap<String, usize>>,
    detached_total_row_count: usize,
    detached_row_bytes: u64,
    _metadata_memory: crate::background::CheckpointAllocationOwner,
}

impl Clone for RelationalState {
    fn clone(&self) -> Self {
        Self {
            schemas: self.schemas.clone(),
            schema_epoch: self.schema_epoch,
            segments: self.segments.clone(),
            overflow_segments: self.overflow_segments.clone(),
            materialized_index_postings_resident: self.materialized_index_postings_resident,
            materialized_rows_resident: self.materialized_rows_resident,
            canonical_row_metadata_only: self.canonical_row_metadata_only,
            detached_row_counts: self.detached_row_counts.clone(),
            detached_total_row_count: self.detached_total_row_count,
            detached_row_bytes: self.detached_row_bytes,
            _metadata_memory: Default::default(),
        }
    }
}

impl Default for RelationalState {
    fn default() -> Self {
        Self {
            schemas: BTreeMap::new().into(),
            schema_epoch: next_relational_schema_epoch(),
            segments: BTreeMap::new().into(),
            overflow_segments: BTreeMap::new().into(),
            materialized_index_postings_resident: true,
            materialized_rows_resident: true,
            canonical_row_metadata_only: false,
            detached_row_counts: BTreeMap::new().into(),
            detached_total_row_count: 0,
            detached_row_bytes: 0,
            _metadata_memory: Default::default(),
        }
    }
}

#[derive(Debug, Clone)]
enum RelationalOverflowSegment {
    Inline(Arc<[u8]>),
    CheckpointInline(crate::background::CheckpointSharedBytes),
    FileRange {
        reader: Arc<FileSegmentRangeReader>,
        range: SegmentReadRange,
    },
}

impl RelationalOverflowSegment {
    fn read(&self) -> Result<RelationalOverflowRead<'_>, RelationalError> {
        self.read_with_work_context(None)
    }

    fn read_with_work_context(
        &self,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<RelationalOverflowRead<'_>, RelationalError> {
        if let (Self::FileRange { reader, range }, Some(work)) = (self, work) {
            return reader
                .checkpoint_range_with_work_context(range, work)
                .map(RelationalOverflowRead::Checkpoint)
                .map_err(|error| match error {
                    crate::scan::CheckpointRangeReadError::Read(error) => {
                        RelationalError::Corruption(format!(
                            "failed to read file-backed overflow segment: {error}"
                        ))
                    }
                    crate::scan::CheckpointRangeReadError::Work(error) => {
                        RelationalError::from_work(error)
                    }
                });
        }
        match self {
            Self::Inline(bytes) => Ok(RelationalOverflowRead::Inline(bytes)),
            Self::CheckpointInline(bytes) => Ok(RelationalOverflowRead::Inline(bytes)),
            Self::FileRange { reader, range } => reader
                .read_range(range)
                .map(RelationalOverflowRead::FileRange)
                .map_err(|error| {
                    RelationalError::Corruption(format!(
                        "failed to read file-backed overflow segment: {error}"
                    ))
                }),
        }
    }

    fn is_file_backed(&self) -> bool {
        matches!(self, Self::FileRange { .. })
    }
}

enum RelationalOverflowRead<'a> {
    Inline(&'a [u8]),
    FileRange(crate::cache::SegmentBytes),
    Checkpoint(crate::background::CheckpointBytes),
}

impl std::ops::Deref for RelationalOverflowRead<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Inline(bytes) => bytes,
            Self::FileRange(bytes) => bytes,
            Self::Checkpoint(bytes) => bytes,
        }
    }
}

impl AsRef<[u8]> for RelationalOverflowRead<'_> {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl RelationalState {
    /// Returns the shared table-name handle stored in `segments`, if present.
    pub fn table_name_arc(&self, table: &str) -> Option<&Arc<str>> {
        self.segments.get_key_value(table).map(|(name, _)| name)
    }

    /// Attaches one statement-scoped relation to a cloned query snapshot.
    ///
    /// This does not use the mutation path and must never be published, logged,
    /// or checkpointed. Query runtimes identify the attached table separately
    /// and read its resident rows instead of the snapshot row backend.
    #[doc(hidden)]
    pub fn attach_ephemeral_query_table(
        &mut self,
        schema: RelationalTableSchema,
        rows: Vec<RelationalRow>,
    ) -> Result<(), RelationalError> {
        validate_table_schema(&schema)?;
        if !schema.primary_key.is_empty()
            || !schema.unique_constraints.is_empty()
            || !schema.foreign_keys.is_empty()
            || !schema.indexes.is_empty()
            || schema.materialized_view.is_some()
        {
            return Err(RelationalError::Schema(
                "ephemeral query tables cannot declare storage constraints".into(),
            ));
        }
        let last_row_id = i64::try_from(rows.len()).map_err(|_| {
            RelationalError::Admission(format!(
                "ephemeral query table {} exceeds the hidden row ID range",
                schema.name
            ))
        })?;
        let mut keyed = BTreeMap::new();
        for (ordinal, row) in rows.into_iter().enumerate() {
            validate_row(&schema, &row)?;
            let row_id = i64::try_from(ordinal)
                .ok()
                .and_then(|ordinal| ordinal.checked_add(1))
                .ok_or_else(|| {
                    RelationalError::Admission(format!(
                        "ephemeral query table {} exceeds the hidden row ID range",
                        schema.name
                    ))
                })?;
            keyed.insert(RelationalKey(vec![RelationalValue::BigInt(row_id)]), row);
        }
        let row_count = keyed.len();
        let name = schema.name.clone();
        self.schemas.insert(name.clone(), Arc::new(schema.into()));
        self.bump_schema_epoch();
        self.segments.insert(
            Arc::from(name.as_str()),
            Arc::new(RelationalTableSegment {
                last_row_id,
                rows: RelationalRowPages::from_map(keyed),
                ..Default::default()
            }),
        );
        if !self.materialized_rows_resident {
            let previous = self
                .detached_row_counts
                .insert(name, row_count)
                .unwrap_or_default();
            self.detached_total_row_count = self
                .detached_total_row_count
                .saturating_sub(previous)
                .checked_add(row_count)
                .ok_or_else(|| {
                    RelationalError::Admission(
                        "ephemeral query row count exceeds platform capacity".into(),
                    )
                })?;
        }
        Ok(())
    }

    pub(crate) fn clone_metadata_with_work_context(
        &self,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Self, RelationalError> {
        let admission = RelationalError::from_admission;
        let allocations = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        fn reserve_tree<K, V>(
            len: usize,
            context: &crate::background::CheckpointDecodeContext,
        ) -> Result<(), RelationalError> {
            if len == 0 {
                return Ok(());
            }
            let bytes = (len / 4 + 2)
                .checked_mul(crate::cow::checkpoint_tree_node_bytes::<K, V>())
                .ok_or_else(|| {
                    RelationalError::Admission("relational metadata tree capacity overflow".into())
                })?;
            context
                .reserve(bytes)
                .map_err(RelationalError::from_admission)?;
            Ok(())
        }
        let schema_allocations = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        reserve_tree::<String, Arc<RelationalSchemaData>>(self.schemas.len(), &schema_allocations)?;
        schema_allocations
            .reserve(crate::cow::CowSegment::<
                BTreeMap<String, Arc<RelationalSchemaData>>,
            >::checkpoint_ownership_bytes())
            .map_err(admission)?;
        let segment_allocations = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        reserve_tree::<Arc<str>, Arc<RelationalTableSegment>>(
            self.segments.len(),
            &segment_allocations,
        )?;
        segment_allocations
            .reserve(crate::cow::CowSegment::<
                BTreeMap<Arc<str>, Arc<RelationalTableSegment>>,
            >::checkpoint_ownership_bytes())
            .map_err(admission)?;
        reserve_tree::<Sha256Digest, RelationalOverflowSegment>(
            self.overflow_segments.len(),
            &allocations,
        )?;
        let count_allocations = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        reserve_tree::<String, usize>(self.detached_row_counts.len(), &count_allocations)?;
        count_allocations
            .reserve(
                crate::cow::CowSegment::<BTreeMap<String, usize>>::checkpoint_ownership_bytes(),
            )
            .map_err(admission)?;
        let mut row_counts = BTreeMap::new();
        for (name, count) in self.detached_row_counts.iter() {
            let name = count_allocations.string(name).map_err(admission)?;
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            row_counts.insert(name, *count);
            unit.finish();
        }
        let detached_row_counts = crate::cow::CowSegment::from_checkpoint_value(
            row_counts,
            count_allocations.memory.into_inner(),
        );
        let mut schemas = BTreeMap::new();
        let mut segments = BTreeMap::new();
        let mut overflow_segments = BTreeMap::new();
        for (name, schema) in self.schemas.iter() {
            let name = schema_allocations.string(name).map_err(admission)?;
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            schemas.insert(name, schema.clone());
            unit.finish();
        }
        let schemas = crate::cow::CowSegment::from_checkpoint_value(
            schemas,
            schema_allocations.memory.into_inner(),
        );
        for (name, segment) in self.segments.iter() {
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            segments.insert(Arc::clone(name), segment.clone());
            unit.finish();
        }
        let segments = crate::cow::CowSegment::from_checkpoint_value(
            segments,
            segment_allocations.memory.into_inner(),
        );
        for (digest, segment) in self.overflow_segments.iter() {
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            overflow_segments.insert(*digest, segment.clone());
            unit.finish();
        }
        let overflow_segments = overflow_segments.into();
        work.checkpoint().map_err(RelationalError::from_work)?;
        Ok(Self {
            schemas,
            schema_epoch: self.schema_epoch,
            segments,
            overflow_segments,
            materialized_index_postings_resident: self.materialized_index_postings_resident,
            materialized_rows_resident: self.materialized_rows_resident,
            canonical_row_metadata_only: self.canonical_row_metadata_only,
            detached_row_counts,
            detached_total_row_count: self.detached_total_row_count,
            detached_row_bytes: self.detached_row_bytes,
            _metadata_memory: allocations.memory.into_inner(),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.schemas.is_empty()
    }

    pub fn materialized_index_postings_resident(&self) -> bool {
        self.materialized_index_postings_resident
    }

    pub fn materialized_rows_resident(&self) -> bool {
        self.materialized_rows_resident
    }

    pub fn canonical_row_metadata_only(&self) -> bool {
        self.canonical_row_metadata_only
    }

    pub fn materialized_row_count(&self) -> usize {
        if !self.materialized_rows_resident {
            return 0;
        }
        self.segments
            .values()
            .map(|segment| segment.rows.len())
            .sum()
    }

    /// Estimated bytes of all resident materialized rows.
    ///
    /// O(tables): each row map maintains its exact entry-byte total on every
    /// mutation, so durable commit admission does not walk resident rows
    /// (nowledge-co/hawdb#1519). The value equals the saturating per-row fold
    /// in [`Self::recomputed_materialized_row_bytes`]; debug builds check it.
    pub fn estimated_materialized_row_bytes(&self) -> u64 {
        if !self.materialized_rows_resident {
            return 0;
        }
        let total = self.segments.values().fold(0u128, |bytes, segment| {
            bytes.saturating_add(segment.rows.entry_bytes())
        });
        let bytes = u64::try_from(total).unwrap_or(u64::MAX);
        #[cfg(debug_assertions)]
        debug_assert_eq!(
            bytes,
            without_row_entry_byte_probe(|| self.recomputed_materialized_row_bytes()),
            "maintained relational row byte total diverged from its rows"
        );
        bytes
    }

    /// Reference O(rows) fold for [`Self::estimated_materialized_row_bytes`].
    #[cfg(any(test, debug_assertions))]
    pub(crate) fn recomputed_materialized_row_bytes(&self) -> u64 {
        if !self.materialized_rows_resident {
            return 0;
        }
        self.segments.values().fold(0u64, |bytes, segment| {
            segment.rows.iter().fold(bytes, |bytes, (key, row)| {
                bytes.saturating_add(relational_row_entry_bytes(key, row) as u64)
            })
        })
    }

    /// Releases the transitional checkpoint-row oracle after a current
    /// canonical row and authoritative index view have been pinned by the
    /// caller. Schemas, exact logical counts, and overflow resolvers remain
    /// available to the bounded SQL serving path.
    pub fn omit_materialized_rows(&mut self) {
        if !self.materialized_rows_resident {
            return;
        }
        let counts = self
            .segments
            .iter()
            .map(|(table, segment)| (table.as_ref().to_owned(), segment.rows.len()))
            .collect::<BTreeMap<_, _>>();
        self.detached_total_row_count = counts.values().copied().sum();
        self.detached_row_bytes = self.estimated_materialized_row_bytes();
        self.detached_row_counts = counts.into();
        for segment in self.segments.values_mut() {
            *segment = Arc::new(RelationalTableSegment {
                last_row_id: segment.last_row_id,
                ..Default::default()
            });
        }
        self.materialized_rows_resident = false;
        self.materialized_index_postings_resident = false;
    }

    /// Builds the canonical metadata-only relational catalog directly from a
    /// validated row root without decoding the transitional row checkpoint.
    pub fn from_canonical_row_root(
        manifest: &RelationalRowPageRootManifest,
    ) -> Result<Self, RelationalError> {
        let mut schemas = BTreeMap::new();
        let mut segments = BTreeMap::new();
        let mut row_counts = BTreeMap::new();
        let mut total_rows = 0usize;
        for table in &manifest.tables {
            if table.schema.materialized_view.is_some() && table.schema.search_index().is_none() {
                return Err(RelationalError::Admission("materialized views require resident relational rows; authoritative out-of-core storage is unsupported".into()));
            }
            if table.last_row_id < 0
                || (!table.schema.primary_key.is_empty() && table.last_row_id != 0)
                || (table.schema.primary_key.is_empty()
                    && table.row_count > table.last_row_id as u64)
            {
                return Err(RelationalError::Corruption(format!(
                    "canonical row root table {} has an invalid hidden row ID allocator",
                    table.table
                )));
            }
            if table.table != table.schema.name {
                return Err(RelationalError::Corruption(format!(
                    "canonical row root table {} carries schema {}",
                    table.table, table.schema.name
                )));
            }
            validate_table_schema(&table.schema).map_err(|error| {
                RelationalError::Corruption(format!(
                    "canonical row root table {} has invalid schema: {error}",
                    table.table
                ))
            })?;
            let schema_digest = index_shadow::schema_digest_for_binding(
                &table.schema,
                Some(table.schema_digest),
                None,
            )
            .map_err(|error| RelationalError::Corruption(error.to_string()))?;
            if schema_digest != table.schema_digest {
                return Err(RelationalError::Corruption(format!(
                    "canonical row root table {} schema digest mismatch",
                    table.table
                )));
            }
            if table.schema.columns.len() != table.column_count.get() as usize {
                return Err(RelationalError::Corruption(format!(
                    "canonical row root table {} declares {} columns for a {}-column schema",
                    table.table,
                    table.column_count,
                    table.schema.columns.len()
                )));
            }
            let row_count = usize::try_from(table.row_count).map_err(|_| {
                RelationalError::Admission(format!(
                    "canonical row root table {} row count {} exceeds platform capacity",
                    table.table, table.row_count
                ))
            })?;
            total_rows = total_rows.checked_add(row_count).ok_or_else(|| {
                RelationalError::Admission(
                    "canonical row root total row count exceeds platform capacity".to_string(),
                )
            })?;
            if schemas
                .insert(table.table.clone(), Arc::new(table.schema.clone().into()))
                .is_some()
            {
                return Err(RelationalError::Corruption(format!(
                    "canonical row root repeats table {}",
                    table.table
                )));
            }
            segments.insert(
                Arc::from(table.table.as_str()),
                Arc::new(RelationalTableSegment {
                    last_row_id: table.last_row_id,
                    ..Default::default()
                }),
            );
            row_counts.insert(table.table.clone(), row_count);
        }
        Ok(Self {
            schemas: schemas.into(),
            schema_epoch: next_relational_schema_epoch(),
            segments: segments.into(),
            overflow_segments: BTreeMap::new().into(),
            materialized_index_postings_resident: false,
            materialized_rows_resident: false,
            canonical_row_metadata_only: true,
            detached_row_counts: row_counts.into(),
            detached_total_row_count: total_rows,
            detached_row_bytes: manifest.page_artifact.encoded_len,
            _metadata_memory: Default::default(),
        })
    }

    /// Advances the logical counts of a metadata-only state from an exact,
    /// source-fenced recovery artifact without materializing checkpoint rows.
    pub fn adopt_recovered_row_counts<'a>(
        &mut self,
        row_counts: impl IntoIterator<Item = (&'a str, u64, i64)>,
    ) -> Result<(), RelationalError> {
        if self.materialized_rows_resident || !self.canonical_row_metadata_only {
            return Err(RelationalError::Corruption(
                "recovered row counts require a canonical metadata-only relational state"
                    .to_string(),
            ));
        }
        let mut counts = BTreeMap::new();
        let mut total = 0usize;
        let mut allocators = BTreeMap::new();
        for (table, row_count, last_row_id) in row_counts {
            if !self.schemas.contains_key(table) {
                return Err(RelationalError::Corruption(format!(
                    "recovered row counts contain unknown table {table}"
                )));
            }
            if last_row_id < self.last_row_id(table)
                || (!self.schemas[table].primary_key.is_empty() && last_row_id != 0)
                || (self.schemas[table].primary_key.is_empty() && row_count > last_row_id as u64)
            {
                return Err(RelationalError::Corruption(
                    "invalid recovered row ID allocator".into(),
                ));
            }
            allocators.insert(table.to_string(), last_row_id);
            let row_count = usize::try_from(row_count).map_err(|_| {
                RelationalError::Admission(format!(
                    "recovered row count {row_count} for table {table} exceeds platform capacity"
                ))
            })?;
            total = total.checked_add(row_count).ok_or_else(|| {
                RelationalError::Admission(
                    "recovered total row count exceeds platform capacity".to_string(),
                )
            })?;
            if counts.insert(table.to_string(), row_count).is_some() {
                return Err(RelationalError::Corruption(format!(
                    "recovered row counts repeat table {table}"
                )));
            }
        }
        if counts.len() != self.schemas.len()
            || self.schemas.keys().any(|table| !counts.contains_key(table))
        {
            return Err(RelationalError::Corruption(
                "recovered row counts do not cover the canonical schema set".to_string(),
            ));
        }
        for (table, last_row_id) in allocators {
            Arc::make_mut(
                self.segments
                    .get_mut(table.as_str())
                    .expect("validated table"),
            )
            .last_row_id = last_row_id;
        }
        self.detached_total_row_count = total;
        self.detached_row_counts = counts.into();
        Ok(())
    }

    pub fn require_materialized_rows(&self, context: &str) -> Result<(), RelationalError> {
        if self.materialized_rows_resident {
            return Ok(());
        }
        Err(RelationalError::Admission(format!(
            "{context} requires materialized relational rows; this out-of-core state is served by canonical row pages"
        )))
    }

    /// Drops the transitional in-memory posting maps while preserving rows,
    /// schema, and overflow values. Ordinary materialized mutations fail
    /// closed afterward; callers must provide the authoritative index path.
    pub fn omit_materialized_index_postings(&mut self) {
        if !self.materialized_index_postings_resident {
            return;
        }
        for segment in self.segments.values_mut() {
            Arc::make_mut(segment).indexes.clear();
        }
        self.materialized_index_postings_resident = false;
    }

    fn omit_materialized_index_postings_with_work_context(
        &mut self,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<(), RelationalError> {
        if !self.materialized_index_postings_resident {
            return Ok(());
        }
        for segment in self.segments.values_mut() {
            *segment = segment.checkpoint_without_indexes(work)?;
        }
        self.materialized_index_postings_resident = false;
        work.checkpoint().map_err(RelationalError::from_work)?;
        Ok(())
    }

    /// Stages one canonical transaction and derives every bounded live-view
    /// capture from the same before/after state.
    ///
    /// The primary-key capture contains identities only. It is safe to persist
    /// beside the logical transaction without making any derived projection
    /// payload part of canonical storage.
    #[allow(clippy::too_many_arguments)]
    pub fn stage_transaction_with_primary_key_changes(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: Option<RelationalIndexChangeCaptureLimits>,
        row_capture_limits: Option<RelationalRowChangeCaptureLimits>,
        primary_key_capture_limits: RelationalPrimaryKeyChangeCaptureLimits,
        constraint_index: Option<&dyn RelationalConstraintIndex>,
    ) -> Result<RelationalTransactionStageResult, RelationalError> {
        self.stage_transaction_with_primary_key_changes_and_row_capture(
            transaction,
            limits,
            overflow_config,
            index_capture_limits,
            row_capture_limits,
            primary_key_capture_limits,
            constraint_index,
            true,
        )
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn stage_transaction_with_primary_key_changes_and_row_capture(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: Option<RelationalIndexChangeCaptureLimits>,
        row_capture_limits: Option<RelationalRowChangeCaptureLimits>,
        primary_key_capture_limits: RelationalPrimaryKeyChangeCaptureLimits,
        constraint_index: Option<&dyn RelationalConstraintIndex>,
        capture_mutation_rows: bool,
    ) -> Result<RelationalTransactionStageResult, RelationalError> {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        let index_mode = if constraint_index.is_some() {
            if index_capture_limits.is_none() {
                return Err(RelationalError::Corruption(
                    "authoritative relational constraints require index change capture".to_string(),
                ));
            }
            if transaction.changes_index_schema() {
                return Err(RelationalError::Admission(
                    "authoritative relational indexes reject schema-changing transactions until new canonical row and index generations are published"
                        .to_string(),
                ));
            }
            TransactionIndexMode::Authoritative
        } else {
            TransactionIndexMode::Materialized
        };
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            primary_key_changes,
            mutation_outcomes,
            ..
        } = apply_transaction_inner_source(
            self,
            RelationalWriteSource::Owned(transaction),
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits,
                row_capture_limits,
                replay_access_limits: row_capture_limits,
                primary_key_capture_limits: Some(primary_key_capture_limits),
                constraint_index,
                index_mode,
                capture_mutation_outcomes: true,
                capture_mutation_rows,
                checkpoint_allocations: None,
                checkpoint_access: None,
                task_context: None,
            },
        )?;
        Ok(RelationalTransactionStageResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            primary_key_changes: primary_key_changes
                .expect("primary-key change capture was requested for this transaction"),
            mutation_outcomes,
        })
    }

    pub fn stage_transaction_with_outcomes(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
    ) -> Result<(Self, Vec<RelationalMutationOutcome>), RelationalError> {
        self.stage_transaction_with_outcomes_and_row_capture(
            transaction,
            limits,
            overflow_config,
            true,
        )
    }

    #[doc(hidden)]
    pub fn stage_transaction_with_outcomes_and_row_capture(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_mutation_rows: bool,
    ) -> Result<(Self, Vec<RelationalMutationOutcome>), RelationalError> {
        self.stage_transaction_with_outcomes_row_capture_and_context(
            transaction,
            limits,
            overflow_config,
            capture_mutation_rows,
            None,
        )
    }

    /// Stages a relational transaction with foreground runtime-task context
    /// wired into synchronous materialized-view maintenance live-memory
    /// reservations and cancellation checks.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn stage_transaction_with_primary_key_changes_and_row_capture_ref(
        &self,
        transaction: &RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: Option<RelationalIndexChangeCaptureLimits>,
        row_capture_limits: Option<RelationalRowChangeCaptureLimits>,
        primary_key_capture_limits: RelationalPrimaryKeyChangeCaptureLimits,
        constraint_index: Option<&dyn RelationalConstraintIndex>,
        capture_mutation_rows: bool,
    ) -> Result<RelationalTransactionStageResult, RelationalError> {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(transaction, limits)?;
        let index_mode = if constraint_index.is_some() {
            if index_capture_limits.is_none() {
                return Err(RelationalError::Corruption(
                    "authoritative relational constraints require index change capture".to_string(),
                ));
            }
            if transaction.changes_index_schema() {
                return Err(RelationalError::Admission(
                    "authoritative relational indexes reject schema-changing transactions until new canonical row and index generations are published"
                        .to_string(),
                ));
            }
            TransactionIndexMode::Authoritative
        } else {
            TransactionIndexMode::Materialized
        };
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            primary_key_changes,
            mutation_outcomes,
            ..
        } = apply_transaction_inner_source(
            self,
            RelationalWriteSource::Borrowed(transaction),
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits,
                row_capture_limits,
                replay_access_limits: row_capture_limits,
                primary_key_capture_limits: Some(primary_key_capture_limits),
                constraint_index,
                index_mode,
                capture_mutation_outcomes: true,
                capture_mutation_rows,
                checkpoint_allocations: None,
                checkpoint_access: None,
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok(RelationalTransactionStageResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            primary_key_changes: primary_key_changes
                .expect("primary key change capture was requested for this transaction"),
            mutation_outcomes,
        })
    }

    #[doc(hidden)]
    pub fn stage_transaction_with_outcomes_row_capture_and_context_ref(
        &self,
        transaction: &RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_mutation_rows: bool,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<(Self, Vec<RelationalMutationOutcome>), RelationalError> {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(transaction, limits)?;
        let result = apply_transaction_inner_source(
            self,
            RelationalWriteSource::Borrowed(transaction),
            limits,
            overflow_config,
            TransactionApplyOptions {
                capture_mutation_outcomes: true,
                capture_mutation_rows,
                checkpoint_allocations: None,
                checkpoint_access: None,
                task_context,
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((result.state, result.mutation_outcomes))
    }

    #[doc(hidden)]
    pub fn stage_pending_write_with_outcomes_row_capture_and_context(
        &self,
        write: &PendingRelationalWrite,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_mutation_rows: bool,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<(Self, Vec<RelationalMutationOutcome>), RelationalError> {
        self.require_materialized_rows("relational transaction")?;
        let writes = std::slice::from_ref(write);
        admit_pending_writes(writes, limits)?;
        let result = apply_transaction_inner_source(
            self,
            RelationalWriteSource::Pending(writes),
            limits,
            overflow_config,
            TransactionApplyOptions {
                capture_mutation_outcomes: true,
                capture_mutation_rows,
                checkpoint_allocations: None,
                checkpoint_access: None,
                task_context,
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((result.state, result.mutation_outcomes))
    }

    /// Attempts to stage one simple resident `BoundRelationalWrite` directly
    /// onto `&mut self` without cloning `RelationalState` on every statement
    /// in a multi-statement transaction (#2163).
    ///
    /// Keeps full snapshot isolation: `Arc::make_mut` automatically CoW-detaches
    /// `segments` and each touched table segment the first time this transaction
    /// writes them, leaving any external snapshot or savepoint untouched. All
    /// schema, row, primary-key, unique-constraint/unique-index, overflow,
    /// `max_rows`, and cancellation checks execute read-only before mutating
    /// `&mut self`, with explicit undo rollback if a secondary index update
    /// fails unexpectedly.
    ///
    /// Returns `Ok(None)` when the write requires the general clone-based
    /// staging path (e.g., `RETURNING`, non-resident rows, foreign keys,
    /// materialized views, overflow externalization, PK updates, `DELETE`, or
    /// multi-row updates on tables with unique constraints).
    #[doc(hidden)]
    pub fn has_overflow_segments(&self) -> bool {
        !self.overflow_segments.is_empty()
    }

    pub fn try_stage_pending_write_in_place(
        &mut self,
        write: &PendingRelationalWrite,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        max_affected_rows: Option<NonZeroUsize>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Option<Vec<RelationalMutationOutcome>>, RelationalError> {
        self.try_stage_pending_write_in_place_with_changed_key(
            write,
            limits,
            overflow_config,
            max_affected_rows,
            task_context,
            false,
        )
        .map(|opt| opt.map(|(outcomes, _)| outcomes))
    }

    #[doc(hidden)]
    pub fn try_stage_pending_write_in_place_with_changed_key(
        &mut self,
        write: &PendingRelationalWrite,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        max_affected_rows: Option<NonZeroUsize>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        track_key: bool,
    ) -> Result<Option<(Vec<RelationalMutationOutcome>, InPlaceChangedKey)>, RelationalError> {
        if !self.materialized_rows_resident
            || !self.materialized_index_postings_resident
            || self.canonical_row_metadata_only
        {
            return Ok(None);
        }
        let PendingRelationalWrite::Bound(bound) = write else {
            return Ok(None);
        };
        if let Some(context) = task_context {
            context.checkpoint().map_err(RelationalError::Stopped)?;
        }
        let writes = std::slice::from_ref(write);
        admit_pending_writes(writes, limits)?;
        let table = bound.table();
        if self
            .schemas
            .values()
            .any(|s| s.schema.materialized_view.is_some())
        {
            return Ok(None);
        }
        let Some(schema_data) = self.schemas.get(table) else {
            return Err(RelationalError::Schema(format!("unknown table {table}")));
        };
        let schema = Arc::clone(schema_data);
        if schema.primary_key.is_empty()
            || !schema.foreign_keys.is_empty()
            || self.schemas.values().any(|s| {
                s.schema
                    .foreign_keys
                    .iter()
                    .any(|fk| fk.referenced_table == table)
            })
        {
            return Ok(None);
        }
        if schema.indexes.iter().any(|index| index.predicate.is_some()) {
            return Ok(None);
        }
        if !self.overflow_segments.is_empty() {
            return Ok(None);
        }
        let value_needs_overflow = |value: &RelationalValue| {
            matches!(value, RelationalValue::Overflow(_))
                || matches!(value, RelationalValue::Text(t) if t.len() >= overflow_config.threshold_bytes)
                || matches!(value, RelationalValue::Bytea(b) if b.len() >= overflow_config.threshold_bytes)
        };
        let unique_row_included = |row: &RelationalRow, positions: &[usize]| {
            !positions
                .iter()
                .any(|&pos| matches!(row.values().get(pos), Some(RelationalValue::Null)))
        };
        let has_secondary_indexes =
            !schema.unique_constraints.is_empty() || !schema.indexes.is_empty();
        let has_unique_secondary =
            !schema.unique_constraints.is_empty() || schema.indexes.iter().any(|idx| idx.unique);

        match bound.plan.as_ref() {
            BoundWritePlan::Insert {
                mode: RelationalInsertMode::Error,
                ..
            } => {
                let Some(source_row) = bound.insert_row.as_ref() else {
                    return Ok(Some((
                        vec![RelationalMutationOutcome {
                            table: table.to_string(),
                            affected_rows: 0,
                            conflict_rows: 0,
                            rows: Vec::new(),
                        }],
                        InPlaceChangedKey::None,
                    )));
                };
                if source_row.values().iter().any(value_needs_overflow) {
                    return Ok(None);
                }
                let row = source_row.clone();
                validate_row(&schema, &row)?;
                let primary_key =
                    small_column_positions_with_allocations(&schema, &schema.primary_key, None)?;
                let key = row_key_with_allocations(&row, primary_key.as_slice(), None)?;
                let max_extra_index_inserts = schema
                    .unique_constraints
                    .len()
                    .saturating_add(schema.indexes.len())
                    .saturating_sub(1);
                let mut first_index_insert: Option<(std::borrow::Cow<'_, str>, RelationalKey)> =
                    None;
                let mut extra_index_inserts: Vec<(std::borrow::Cow<'_, str>, RelationalKey)> =
                    Vec::new();
                {
                    let segment = self.segments.get(table).ok_or_else(|| {
                        RelationalError::Schema(format!("missing row segment for table {table}"))
                    })?;
                    if segment.rows.contains_key(&key) {
                        return Err(RelationalError::Constraint(format!(
                            "duplicate primary key in table {table}"
                        )));
                    }
                    if has_secondary_indexes {
                        for (ordinal, columns) in schema.unique_constraints.iter().enumerate() {
                            let name = relational_unique_index_name(ordinal);
                            let positions =
                                small_column_positions_with_allocations(&schema, columns, None)?;
                            let postings = segment.indexes.get(&name).ok_or_else(|| {
                                RelationalError::Corruption(format!(
                                    "table {table} is missing materialized index {name}"
                                ))
                            })?;
                            if !unique_row_included(&row, positions.as_slice()) {
                                continue;
                            }
                            let index_key =
                                row_key_with_allocations(&row, positions.as_slice(), None)?;
                            if postings
                                .prefix_primary_keys(&index_key, 2)
                                .into_iter()
                                .any(|existing| existing != &key)
                            {
                                return Err(RelationalError::Constraint(format!(
                                    "unique index {name} on table {table} has a duplicate key"
                                )));
                            }
                            let entry = (std::borrow::Cow::Owned(name), index_key);
                            if first_index_insert.is_none() {
                                first_index_insert = Some(entry);
                            } else {
                                if extra_index_inserts.is_empty() {
                                    extra_index_inserts.reserve_exact(max_extra_index_inserts);
                                }
                                extra_index_inserts.push(entry);
                            }
                        }
                        for index in &schema.indexes {
                            let positions = small_column_positions_with_allocations(
                                &schema,
                                &index.columns,
                                None,
                            )?;
                            let included_positions = small_column_positions_with_allocations(
                                &schema,
                                &index.included_columns,
                                None,
                            )?;
                            let postings = segment.indexes.get(&index.name).ok_or_else(|| {
                                RelationalError::Corruption(format!(
                                    "table {table} is missing materialized index {}",
                                    index.name
                                ))
                            })?;
                            if index.unique {
                                if !unique_row_included(&row, positions.as_slice()) {
                                    continue;
                                }
                                let logical_key =
                                    row_key_with_allocations(&row, positions.as_slice(), None)?;
                                if postings
                                    .prefix_primary_keys(&logical_key, 2)
                                    .into_iter()
                                    .any(|existing| existing != &key)
                                {
                                    return Err(RelationalError::Constraint(format!(
                                        "unique index {} on table {table} has a duplicate key",
                                        index.name
                                    )));
                                }
                                let index_key = if included_positions.as_slice().is_empty() {
                                    logical_key
                                } else {
                                    index_storage_key_with_allocations(
                                        &row,
                                        positions.as_slice(),
                                        included_positions.as_slice(),
                                        None,
                                    )?
                                };
                                let entry =
                                    (std::borrow::Cow::Borrowed(index.name.as_str()), index_key);
                                if first_index_insert.is_none() {
                                    first_index_insert = Some(entry);
                                } else {
                                    if extra_index_inserts.is_empty() {
                                        extra_index_inserts.reserve_exact(max_extra_index_inserts);
                                    }
                                    extra_index_inserts.push(entry);
                                }
                            } else {
                                let index_key = index_storage_key_with_allocations(
                                    &row,
                                    positions.as_slice(),
                                    included_positions.as_slice(),
                                    None,
                                )?;
                                let entry =
                                    (std::borrow::Cow::Borrowed(index.name.as_str()), index_key);
                                if first_index_insert.is_none() {
                                    first_index_insert = Some(entry);
                                } else {
                                    if extra_index_inserts.is_empty() {
                                        extra_index_inserts.reserve_exact(max_extra_index_inserts);
                                    }
                                    extra_index_inserts.push(entry);
                                }
                            }
                        }
                    }
                }
                if let Some(context) = task_context {
                    context.checkpoint().map_err(RelationalError::Stopped)?;
                }
                let segment = self.segments.get_mut(table).ok_or_else(|| {
                    RelationalError::Schema(format!("missing row segment for table {table}"))
                })?;
                let segment = Arc::make_mut(segment);
                let changed_key = if let Some(first) = first_index_insert {
                    let index_count = 1 + extra_index_inserts.len();
                    for (name, _) in std::iter::once(&first).chain(extra_index_inserts.iter()) {
                        if !segment.indexes.contains_key(name.as_ref()) {
                            return Err(RelationalError::Corruption(format!(
                                "table {table} is missing materialized index {name}"
                            )));
                        }
                    }
                    let row_key = key.clone();
                    segment.rows.insert(row_key, row);
                    let mut remaining = index_count;
                    let mut key_slot = Some(key);
                    for (name, index_key) in std::iter::once(first).chain(extra_index_inserts) {
                        remaining -= 1;
                        let postings = segment
                            .indexes
                            .get_mut(name.as_ref())
                            .expect("validated materialized index exists");
                        let pk = if remaining == 0 && !track_key {
                            key_slot.take().expect("key available for final posting")
                        } else {
                            key_slot.as_ref().expect("key retained").clone()
                        };
                        if postings.needs_posting_changes() {
                            postings.insert_posting(index_key, pk);
                        }
                    }
                    if track_key {
                        InPlaceChangedKey::One(key_slot.expect("key retained for changed_key"))
                    } else {
                        InPlaceChangedKey::None
                    }
                } else {
                    let saved = track_key.then(|| key.clone());
                    segment.rows.insert(key, row);
                    saved.map_or(InPlaceChangedKey::None, InPlaceChangedKey::One)
                };
                Ok(Some((
                    vec![RelationalMutationOutcome {
                        table: table.to_string(),
                        affected_rows: 1,
                        conflict_rows: 0,
                        rows: Vec::new(),
                    }],
                    changed_key,
                )))
            }
            BoundWritePlan::UpdateWhere {
                assignments,
                predicate,
                ..
            } => {
                if assignments.is_empty() {
                    return Err(RelationalError::Schema(
                        "UPDATE requires at least one assignment".to_string(),
                    ));
                }
                bound_write::validate_bound_predicate(&schema, predicate, &bound.params)?;
                let resolved = if assignments.len() > SMALL_UPDATE_ASSIGNMENTS {
                    let mut items = Vec::with_capacity(assignments.len());
                    for assignment in assignments.iter() {
                        items.push(resolve_bound_update_assignment(
                            &schema,
                            assignment,
                            &bound.params,
                        )?);
                    }
                    SmallUpdateItems::Heap(items)
                } else {
                    let mut items = SmallUpdateItems::new(assignments.len());
                    for assignment in assignments.iter() {
                        items.push(resolve_bound_update_assignment(
                            &schema,
                            assignment,
                            &bound.params,
                        )?);
                    }
                    items
                };
                let touches_primary_key = resolved.as_slice_iter().any(|(target, _)| {
                    let target_name = &schema.columns[*target].name;
                    schema.primary_key.iter().any(|pk| pk == target_name)
                });
                if touches_primary_key {
                    return Ok(None);
                }
                let primary_key_lookup = source_uses_primary_key_predicate_lookup(
                    self,
                    &RelationalWriteSource::Pending(writes),
                    TransactionIndexMode::Materialized,
                    None,
                );
                type InPlaceIndexOp<'a> = (
                    std::borrow::Cow<'a, str>,
                    Option<RelationalKey>,
                    Option<RelationalKey>,
                    RelationalKey,
                );
                let mut updates = SmallUpdateEntries::Empty;
                let mut matched_count = 0usize;
                let mut index_ops_inline: Option<InPlaceIndexOp<'_>> = None;
                let mut index_ops_heap: Vec<InPlaceIndexOp<'_>> = Vec::new();
                {
                    let segment = self
                        .segments
                        .get(table)
                        .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                    let mut matched_rows: Vec<(RelationalKey, &RelationalRow)> = Vec::new();
                    let mut matched_inline: Option<(RelationalKey, &RelationalRow)> = None;
                    let mut fallback = false;
                    visit_bound_mutation_candidate_rows(
                        segment,
                        &schema,
                        predicate,
                        &bound.params,
                        primary_key_lookup,
                        |old_key, row| {
                            if bound_write::bound_predicate_truth(
                                &schema,
                                row,
                                predicate,
                                &bound.params,
                            )? != Some(true)
                            {
                                return Ok(true);
                            }
                            matched_count += 1;
                            if matched_count > limits.max_rows.get() {
                                return Err(RelationalError::Admission(format!(
                                    "relational UPDATE affects more than max_rows {}",
                                    limits.max_rows
                                )));
                            }
                            if max_affected_rows.is_some_and(|limit| matched_count > limit.get())
                                || (has_unique_secondary && matched_count > 1)
                            {
                                fallback = true;
                                return Ok(false);
                            }
                            if matched_count == 1 {
                                matched_inline = Some((old_key.clone(), row));
                            } else {
                                if let Some(first) = matched_inline.take() {
                                    matched_rows.push(first);
                                }
                                matched_rows.push((old_key.clone(), row));
                            }
                            Ok(true)
                        },
                    )?;
                    if fallback {
                        return Ok(None);
                    }
                    if matched_count == 0 {
                        return Ok(Some((
                            vec![RelationalMutationOutcome {
                                table: table.to_string(),
                                affected_rows: 0,
                                conflict_rows: 0,
                                rows: Vec::new(),
                            }],
                            InPlaceChangedKey::None,
                        )));
                    }
                    let mut build_updated =
                        |old_key: RelationalKey,
                         row: &RelationalRow|
                         -> Result<Option<UpdateEntry>, RelationalError> {
                            let mut replacements: SmallUpdateItems<(
                                usize,
                                RelationalValueRef<'_>,
                            )> = SmallUpdateItems::new(assignments.len());
                            for (target, value) in resolved.as_slice_iter() {
                                let evaluated = match value {
                                    ResolvedUpdateValue::Numeric(expression) => expression
                                        .assignment(row, schema.columns[*target].scalar_type)?,
                                    ResolvedUpdateValue::Column(source) => {
                                        row.values()[*source].as_ref()
                                    }
                                    ResolvedUpdateValue::Value(value) => value.as_ref(),
                                    ResolvedUpdateValue::BigIntArithmetic {
                                        left,
                                        operator,
                                        right,
                                    } => RelationalValueRef::BigInt(evaluate_bigint_arithmetic(
                                        row, left, *operator, right,
                                    )?),
                                };
                                replacements.push((*target, evaluated));
                            }
                            let updated = RelationalRow::reconstruct_with_allocations(
                                row,
                                None,
                                |ordinal| {
                                    let mut chosen = None;
                                    for (target, value) in replacements.as_slice_iter() {
                                        if *target == ordinal {
                                            chosen = Some(*value);
                                        }
                                    }
                                    Ok(chosen.unwrap_or_else(|| row.values()[ordinal].as_ref()))
                                },
                            )?;
                            validate_row(&schema, &updated)?;
                            if updated.values().iter().any(value_needs_overflow) {
                                return Ok(None);
                            }
                            if has_secondary_indexes {
                                let max_extra_index_ops = schema
                                    .unique_constraints
                                    .len()
                                    .saturating_add(schema.indexes.len())
                                    .saturating_mul(matched_count)
                                    .saturating_sub(1);
                                let mut check_index = |name: &str,
                                                       schema_index: Option<usize>,
                                                       columns: &[String],
                                                       included: &[String],
                                                       unique: bool|
                                 -> Result<(), RelationalError> {
                                    let positions = small_column_positions_with_allocations(
                                        &schema, columns, None,
                                    )?;
                                    let included_positions =
                                        small_column_positions_with_allocations(
                                            &schema, included, None,
                                        )?;
                                    let old_included =
                                        !unique || unique_row_included(row, positions.as_slice());
                                    let new_included = !unique
                                        || unique_row_included(&updated, positions.as_slice());
                                    if !old_included && !new_included {
                                        return Ok(());
                                    }
                                    let unchanged = positions
                                        .as_slice()
                                        .iter()
                                        .chain(included_positions.as_slice().iter())
                                        .all(|&pos| {
                                            matches!(
                                                (row.values().get(pos), updated.values().get(pos)),
                                                (Some(prev_val), Some(next_val))
                                                    if resident_rows::values_bit_identical(prev_val, next_val)
                                            )
                                        });
                                    if old_included && new_included && unchanged {
                                        return Ok(());
                                    }
                                    let postings =
                                        segment.indexes.get(name).ok_or_else(|| {
                                            RelationalError::Corruption(format!(
                                                "table {table} is missing materialized index {name}"
                                            ))
                                        })?;
                                    if unique && new_included {
                                        let logical_key = row_key_with_allocations(
                                            &updated,
                                            positions.as_slice(),
                                            None,
                                        )?;
                                        if postings
                                            .prefix_primary_keys(&logical_key, 2)
                                            .into_iter()
                                            .any(|existing| existing != &old_key)
                                        {
                                            return Err(RelationalError::Constraint(format!(
                                                "unique index {name} on table {table} has a duplicate key"
                                            )));
                                        }
                                    }
                                    let old_idx_key = if old_included {
                                        Some(index_storage_key_with_allocations(
                                            row,
                                            positions.as_slice(),
                                            included_positions.as_slice(),
                                            None,
                                        )?)
                                    } else {
                                        None
                                    };
                                    let new_idx_key = if new_included {
                                        Some(index_storage_key_with_allocations(
                                            &updated,
                                            positions.as_slice(),
                                            included_positions.as_slice(),
                                            None,
                                        )?)
                                    } else {
                                        None
                                    };
                                    let op_name = match schema_index {
                                        Some(idx) => {
                                            std::borrow::Cow::Borrowed(schema.indexes[idx].name.as_str())
                                        }
                                        None => std::borrow::Cow::Owned(name.to_string()),
                                    };
                                    let op = (op_name, old_idx_key, new_idx_key, old_key.clone());
                                    if index_ops_inline.is_none() {
                                        index_ops_inline = Some(op);
                                    } else {
                                        if index_ops_heap.is_empty() {
                                            index_ops_heap.reserve_exact(max_extra_index_ops.max(1));
                                        }
                                        index_ops_heap.push(op);
                                    }
                                    Ok(())
                                };
                                for (ordinal, columns) in
                                    schema.unique_constraints.iter().enumerate()
                                {
                                    let name = relational_unique_index_name(ordinal);
                                    check_index(&name, None, columns, &[], true)?;
                                }
                                for (idx, index) in schema.indexes.iter().enumerate() {
                                    check_index(
                                        &index.name,
                                        Some(idx),
                                        &index.columns,
                                        &index.included_columns,
                                        index.unique,
                                    )?;
                                }
                            }
                            Ok(Some(UpdateEntry {
                                old_key: None,
                                new_key: old_key,
                                row: updated,
                            }))
                        };
                    if let Some((old_key, row)) = matched_inline {
                        let Some(entry) = build_updated(old_key, row)? else {
                            return Ok(None);
                        };
                        updates.push(entry);
                    } else {
                        for (old_key, row) in matched_rows {
                            let Some(entry) = build_updated(old_key, row)? else {
                                return Ok(None);
                            };
                            updates.push(entry);
                        }
                    }
                }
                if let Some(context) = task_context {
                    context.checkpoint().map_err(RelationalError::Stopped)?;
                }
                let segment = self
                    .segments
                    .get_mut(table)
                    .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                let segment = Arc::make_mut(segment);
                let mut changed_key = if track_key && matched_count > 1 {
                    InPlaceChangedKey::Multiple
                } else {
                    InPlaceChangedKey::None
                };
                if let Some(first_op) = index_ops_inline {
                    for (name, _, _, _) in std::iter::once(&first_op).chain(index_ops_heap.iter()) {
                        if !segment.indexes.contains_key(name.as_ref()) {
                            return Err(RelationalError::Corruption(format!(
                                "table {table} is missing materialized index {name}"
                            )));
                        }
                    }
                    for entry in updates.into_entries() {
                        let replaced = segment.rows.replace_existing(&entry.new_key, entry.row);
                        debug_assert!(replaced.is_some());
                        if track_key && matched_count == 1 {
                            changed_key = InPlaceChangedKey::One(entry.new_key);
                        }
                    }
                    for (name, old_idx_key, new_idx_key, pk) in
                        std::iter::once(first_op).chain(index_ops_heap)
                    {
                        let postings = segment
                            .indexes
                            .get_mut(name.as_ref())
                            .expect("validated materialized index exists");
                        if !postings.needs_posting_changes() {
                            continue;
                        }
                        if let Some(old_key) = old_idx_key {
                            postings.remove_posting(&old_key, &pk);
                        }
                        if let Some(new_key) = new_idx_key {
                            let _ = postings.insert_posting(new_key, pk);
                        }
                    }
                } else {
                    for entry in updates.into_entries() {
                        let replaced = segment.rows.replace_existing(&entry.new_key, entry.row);
                        debug_assert!(replaced.is_some());
                        if track_key && matched_count == 1 {
                            changed_key = InPlaceChangedKey::One(entry.new_key);
                        }
                    }
                }
                Ok(Some((
                    vec![RelationalMutationOutcome {
                        table: table.to_string(),
                        affected_rows: matched_count,
                        conflict_rows: 0,
                        rows: Vec::new(),
                    }],
                    changed_key,
                )))
            }
            BoundWritePlan::DeleteWhere { .. } | BoundWritePlan::Insert { .. } => Ok(None),
        }
    }

    #[doc(hidden)]
    pub fn stage_pending_transaction_with_primary_key_changes_and_row_capture_ref(
        &self,
        writes: &[PendingRelationalWrite],
        options: RelationalPendingStageOptions<'_>,
    ) -> Result<RelationalTransactionStageResult, RelationalError> {
        let RelationalPendingStageOptions {
            limits,
            overflow_config,
            index_capture_limits,
            row_capture_limits,
            primary_key_capture_limits,
            constraint_index,
            capture_mutation_rows,
        } = options;
        self.require_materialized_rows("relational transaction")?;
        admit_pending_writes(writes, limits)?;
        let index_mode = if constraint_index.is_some() {
            if index_capture_limits.is_none() {
                return Err(RelationalError::Corruption(
                    "authoritative relational constraints require index change capture".to_string(),
                ));
            }
            if writes.iter().any(|entry| match entry {
                PendingRelationalWrite::Write(write) => !matches!(
                    write,
                    RelationalWrite::Insert { .. }
                        | RelationalWrite::Upsert { .. }
                        | RelationalWrite::DeleteByPrimaryKey { .. }
                        | RelationalWrite::DeleteWhere { .. }
                        | RelationalWrite::UpdateWhere { .. }
                ),
                PendingRelationalWrite::Bound(_) => false,
            }) {
                return Err(RelationalError::Admission(
                    "authoritative relational indexes reject schema-changing transactions until new canonical row and index generations are published"
                        .to_string(),
                ));
            }
            TransactionIndexMode::Authoritative
        } else {
            TransactionIndexMode::Materialized
        };
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            primary_key_changes,
            mutation_outcomes,
            ..
        } = apply_transaction_inner_source(
            self,
            RelationalWriteSource::Pending(writes),
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits,
                row_capture_limits,
                replay_access_limits: row_capture_limits,
                primary_key_capture_limits: Some(primary_key_capture_limits),
                constraint_index,
                index_mode,
                capture_mutation_outcomes: true,
                capture_mutation_rows,
                checkpoint_allocations: None,
                checkpoint_access: None,
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok(RelationalTransactionStageResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            primary_key_changes: primary_key_changes
                .expect("primary key change capture was requested for this transaction"),
            mutation_outcomes,
        })
    }

    #[doc(hidden)]
    pub fn stage_transaction_with_outcomes_row_capture_and_context(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_mutation_rows: bool,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<(Self, Vec<RelationalMutationOutcome>), RelationalError> {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        let result = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                capture_mutation_outcomes: true,
                capture_mutation_rows,
                checkpoint_allocations: None,
                checkpoint_access: None,
                task_context,
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((result.state, result.mutation_outcomes))
    }

    pub fn stage_transaction(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
    ) -> Result<Self, RelationalError> {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        apply_transaction(self, transaction, limits, overflow_config)
    }

    pub(crate) fn stage_materialized_recovery_with_allocations(
        &self,
        stage: RelationalMaterializedRecoveryStage,
        allocations: &crate::background::CheckpointDecodeContext,
    ) -> Result<
        (
            Self,
            Option<RelationalIndexChangeCapture>,
            Option<RelationalRowChangeCapture>,
        ),
        RelationalError,
    > {
        let RelationalMaterializedRecoveryStage {
            transaction,
            mutation_limits,
            overflow_config,
            index_capture_limits,
            row_capture_limits,
        } = stage;
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, mutation_limits)?;
        let result = apply_transaction_inner(
            self,
            transaction,
            mutation_limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits,
                row_capture_limits,
                checkpoint_allocations: Some(allocations),
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((result.state, result.index_capture, result.row_capture))
    }

    pub fn stage_transaction_with_index_changes(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_limits: RelationalIndexChangeCaptureLimits,
    ) -> Result<(Self, RelationalIndexChangeCapture), RelationalError> {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        apply_transaction_with_index_changes(
            self,
            transaction,
            limits,
            overflow_config,
            capture_limits,
            None,
            TransactionIndexMode::Materialized,
        )
    }

    pub fn stage_transaction_with_index_and_row_changes(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
        ),
        RelationalError,
    > {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(index_capture_limits),
                row_capture_limits: Some(row_capture_limits),
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((
            state,
            index_capture.expect("index change capture was requested for this transaction"),
            row_capture.expect("row change capture was requested for this transaction"),
        ))
    }

    pub fn stage_transaction_with_index_row_and_replay_access(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            RelationalReplayAccessSet,
        ),
        RelationalError,
    > {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(index_capture_limits),
                row_capture_limits: Some(row_capture_limits),
                replay_access_limits: Some(row_capture_limits),
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((
            state,
            index_capture.expect("index change capture was requested for this transaction"),
            row_capture.expect("row change capture was requested for this transaction"),
            replay_access.expect("replay access capture was requested for this transaction"),
        ))
    }

    pub fn stage_transaction_with_row_changes(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_limits: RelationalRowChangeCaptureLimits,
    ) -> Result<(Self, RelationalRowChangeCapture), RelationalError> {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        let TransactionApplyResult {
            state,
            row_capture: capture,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                row_capture_limits: Some(capture_limits),
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((
            state,
            capture.expect("row change capture was requested for this transaction"),
        ))
    }

    pub fn stage_transaction_with_row_changes_and_replay_access(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_limits: RelationalRowChangeCaptureLimits,
    ) -> Result<(Self, RelationalRowChangeCapture, RelationalReplayAccessSet), RelationalError>
    {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        let TransactionApplyResult {
            state,
            row_capture: capture,
            replay_access,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                row_capture_limits: Some(capture_limits),
                replay_access_limits: Some(capture_limits),
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((
            state,
            capture.expect("row change capture was requested for this transaction"),
            replay_access.expect("replay access capture was requested for this transaction"),
        ))
    }

    /// Replays an already-durable authoritative transaction while deriving
    /// its recovery-index delta directly from before/after rows.
    ///
    /// Constraint checks happened before the WAL became durable. Recovery
    /// must not recreate the transitional materialized-posting oracle.
    pub fn stage_transaction_for_authoritative_recovery(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_limits: RelationalIndexChangeCaptureLimits,
    ) -> Result<(Self, RelationalIndexChangeCapture), RelationalError> {
        self.stage_legacy_transaction_for_authoritative_recovery_with_allocations(
            transaction,
            limits,
            overflow_config,
            capture_limits,
            None,
        )
    }

    pub(crate) fn stage_legacy_transaction_for_authoritative_recovery_with_allocations(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_limits: RelationalIndexChangeCaptureLimits,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<(Self, RelationalIndexChangeCapture), RelationalError> {
        self.require_materialized_rows("relational recovery")?;
        admit_transaction(&transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational index recovery rejects schema-changing WAL until a new canonical index generation is published"
                    .to_string(),
            ));
        }
        let result = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(capture_limits),
                index_mode: TransactionIndexMode::AuthoritativeRecovery,
                checkpoint_allocations: allocations,
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((
            result.state,
            result.index_capture.expect("legacy index recovery capture"),
        ))
    }

    pub fn stage_transaction_for_authoritative_recovery_with_row_changes(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
        ),
        RelationalError,
    > {
        self.require_materialized_rows("relational recovery")?;
        admit_transaction(&transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational recovery rejects schema-changing WAL until new canonical row and index generations are published"
                    .to_string(),
            ));
        }
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(index_capture_limits),
                row_capture_limits: Some(row_capture_limits),
                replay_access_limits: None,
                primary_key_capture_limits: None,
                constraint_index: None,
                index_mode: TransactionIndexMode::AuthoritativeRecovery,
                capture_mutation_outcomes: false,
                capture_mutation_rows: false,
                checkpoint_allocations: None,
                checkpoint_access: None,
                task_context: None,
            },
        )?;
        Ok((
            state,
            index_capture.expect("index change capture was requested for recovery"),
            row_capture.expect("row change capture was requested for recovery"),
        ))
    }

    /// Stages one transaction against a constraint index pinned to this
    /// state's visibility epoch. This method does not publish the state or
    /// activate persistent indexes; the caller still owns the WAL boundary.
    pub fn stage_transaction_with_authoritative_index(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_limits: RelationalIndexChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
    ) -> Result<(Self, RelationalIndexChangeCapture), RelationalError> {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational indexes reject schema-changing transactions until a new canonical index generation is published"
                    .to_string(),
            ));
        }
        apply_transaction_with_index_changes(
            self,
            transaction,
            limits,
            overflow_config,
            capture_limits,
            Some(constraint_index),
            TransactionIndexMode::Authoritative,
        )
    }

    pub fn stage_transaction_with_authoritative_index_and_outcomes(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_limits: RelationalIndexChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            Vec<RelationalMutationOutcome>,
        ),
        RelationalError,
    > {
        self.stage_transaction_with_authoritative_index_outcomes_and_row_capture(
            transaction,
            limits,
            overflow_config,
            capture_limits,
            constraint_index,
            true,
        )
    }

    #[doc(hidden)]
    pub fn stage_transaction_with_authoritative_index_outcomes_and_row_capture_ref(
        &self,
        transaction: &RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_limits: RelationalIndexChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
        capture_mutation_rows: bool,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            Vec<RelationalMutationOutcome>,
        ),
        RelationalError,
    > {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational indexes reject schema-changing transactions until a new canonical index generation is published"
                    .to_string(),
            ));
        }
        let TransactionApplyResult {
            state,
            index_capture,
            mutation_outcomes,
            ..
        } = apply_transaction_inner_source(
            self,
            RelationalWriteSource::Borrowed(transaction),
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(capture_limits),
                constraint_index: Some(constraint_index),
                index_mode: TransactionIndexMode::Authoritative,
                capture_mutation_outcomes: true,
                capture_mutation_rows,
                checkpoint_allocations: None,
                checkpoint_access: None,
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((
            state,
            index_capture.expect("index change capture was requested for this transaction"),
            mutation_outcomes,
        ))
    }

    #[doc(hidden)]
    pub fn stage_transaction_with_authoritative_index_outcomes_and_row_capture(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        capture_limits: RelationalIndexChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
        capture_mutation_rows: bool,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            Vec<RelationalMutationOutcome>,
        ),
        RelationalError,
    > {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational indexes reject schema-changing transactions until a new canonical index generation is published"
                    .to_string(),
            ));
        }
        let TransactionApplyResult {
            state,
            index_capture,
            mutation_outcomes,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(capture_limits),
                constraint_index: Some(constraint_index),
                index_mode: TransactionIndexMode::Authoritative,
                capture_mutation_outcomes: true,
                capture_mutation_rows,
                checkpoint_allocations: None,
                checkpoint_access: None,
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((
            state,
            index_capture.expect("index change capture was requested for this transaction"),
            mutation_outcomes,
        ))
    }

    /// Stages one transaction against a pinned constraint index while deriving
    /// both immutable index and row live-view batches from the same before/after
    /// state. The caller owns the WAL and publication boundary.
    pub fn stage_transaction_with_authoritative_index_and_row_changes(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
        ),
        RelationalError,
    > {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational indexes reject schema-changing transactions until new canonical row and index generations are published"
                    .to_string(),
            ));
        }
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(index_capture_limits),
                row_capture_limits: Some(row_capture_limits),
                replay_access_limits: None,
                primary_key_capture_limits: None,
                constraint_index: Some(constraint_index),
                index_mode: TransactionIndexMode::Authoritative,
                capture_mutation_outcomes: false,
                capture_mutation_rows: false,
                checkpoint_allocations: None,
                checkpoint_access: None,
                task_context: None,
            },
        )?;
        Ok((
            state,
            index_capture.expect("index change capture was requested for this transaction"),
            row_capture.expect("row change capture was requested for this transaction"),
        ))
    }

    /// Stages authoritative DML and captures the exact bounded primary-key
    /// access set that must accompany the logical WAL transaction.
    pub fn stage_transaction_with_authoritative_replay_access(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            RelationalReplayAccessSet,
        ),
        RelationalError,
    > {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational replay access rejects schema-changing transactions until new canonical row and index generations are published"
                    .to_string(),
            ));
        }
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(index_capture_limits),
                row_capture_limits: Some(row_capture_limits),
                replay_access_limits: Some(row_capture_limits),
                primary_key_capture_limits: None,
                constraint_index: Some(constraint_index),
                index_mode: TransactionIndexMode::Authoritative,
                capture_mutation_outcomes: false,
                capture_mutation_rows: false,
                checkpoint_allocations: None,
                checkpoint_access: None,
                task_context: None,
            },
        )?;
        Ok((
            state,
            index_capture.expect("index change capture was requested for this transaction"),
            row_capture.expect("row change capture was requested for this transaction"),
            replay_access.expect("replay access capture was requested for this transaction"),
        ))
    }

    pub fn stage_transaction_with_authoritative_replay_access_and_outcomes(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            RelationalReplayAccessSet,
            Vec<RelationalMutationOutcome>,
        ),
        RelationalError,
    > {
        self.stage_transaction_with_authoritative_replay_access_outcomes_and_row_capture(
            transaction,
            limits,
            overflow_config,
            index_capture_limits,
            row_capture_limits,
            constraint_index,
            true,
        )
    }

    #[doc(hidden)]
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn stage_transaction_with_authoritative_replay_access_outcomes_and_row_capture_ref(
        &self,
        transaction: &RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
        capture_mutation_rows: bool,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            RelationalReplayAccessSet,
            Vec<RelationalMutationOutcome>,
        ),
        RelationalError,
    > {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational replay access rejects schema-changing transactions until new canonical row and index generations are published"
                    .to_string(),
            ));
        }
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            mutation_outcomes,
            ..
        } = apply_transaction_inner_source(
            self,
            RelationalWriteSource::Borrowed(transaction),
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(index_capture_limits),
                row_capture_limits: Some(row_capture_limits),
                replay_access_limits: Some(row_capture_limits),
                constraint_index: Some(constraint_index),
                index_mode: TransactionIndexMode::Authoritative,
                capture_mutation_outcomes: true,
                capture_mutation_rows,
                checkpoint_allocations: None,
                checkpoint_access: None,
                ..TransactionApplyOptions::materialized()
            },
        )?;
        Ok((
            state,
            index_capture.expect("index change capture was requested for this transaction"),
            row_capture.expect("row change capture was requested for this transaction"),
            replay_access.expect("replay access capture was requested for this transaction"),
            mutation_outcomes,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn stage_transaction_with_authoritative_replay_access_outcomes_and_row_capture(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
        capture_mutation_rows: bool,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            RelationalReplayAccessSet,
            Vec<RelationalMutationOutcome>,
        ),
        RelationalError,
    > {
        self.require_materialized_rows("relational transaction")?;
        admit_transaction(&transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational replay access rejects schema-changing transactions until new canonical row and index generations are published"
                    .to_string(),
            ));
        }
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            mutation_outcomes,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(index_capture_limits),
                row_capture_limits: Some(row_capture_limits),
                replay_access_limits: Some(row_capture_limits),
                primary_key_capture_limits: None,
                constraint_index: Some(constraint_index),
                index_mode: TransactionIndexMode::Authoritative,
                capture_mutation_outcomes: true,
                capture_mutation_rows,
                checkpoint_allocations: None,
                checkpoint_access: None,
                task_context: None,
            },
        )?;
        Ok((
            state,
            index_capture.expect("index change capture was requested for this transaction"),
            row_capture.expect("row change capture was requested for this transaction"),
            replay_access.expect("replay access capture was requested for this transaction"),
            mutation_outcomes,
        ))
    }

    /// Replays authoritative DML and rejects any drift from the access set
    /// authenticated by the WAL record.
    pub fn stage_transaction_for_authoritative_recovery_with_replay_access(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
        expected_replay_access: &RelationalReplayAccessSet,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
        ),
        RelationalError,
    > {
        self.stage_resident_transaction_for_authoritative_recovery_with_allocations(
            RelationalResidentRecoveryStage {
                transaction,
                mutation_limits: limits,
                overflow_config,
                index_capture_limits,
                row_capture_limits,
                expected_replay_access,
            },
            None,
        )
    }

    pub(crate) fn stage_resident_transaction_for_authoritative_recovery_with_allocations(
        &self,
        stage: RelationalResidentRecoveryStage<'_>,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
        ),
        RelationalError,
    > {
        let RelationalResidentRecoveryStage {
            transaction,
            mutation_limits: limits,
            overflow_config,
            index_capture_limits,
            row_capture_limits,
            expected_replay_access,
        } = stage;
        self.require_materialized_rows("relational recovery")?;
        admit_transaction(&transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational recovery rejects schema-changing WAL until new canonical row and index generations are published"
                    .to_string(),
            ));
        }
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(index_capture_limits),
                row_capture_limits: Some(row_capture_limits),
                replay_access_limits: Some(row_capture_limits),
                primary_key_capture_limits: None,
                constraint_index: None,
                index_mode: TransactionIndexMode::AuthoritativeRecovery,
                capture_mutation_outcomes: false,
                capture_mutation_rows: false,
                checkpoint_allocations: allocations,
                checkpoint_access: Some(expected_replay_access),
                task_context: None,
            },
        )?;
        let replay_access =
            replay_access.expect("replay access capture was requested for recovery");
        if &replay_access != expected_replay_access {
            return Err(RelationalError::Corruption(
                "relational WAL replay access set does not match the recovered transaction"
                    .to_string(),
            ));
        }
        Ok((
            state,
            index_capture.expect("index change capture was requested for recovery"),
            row_capture.expect("row change capture was requested for recovery"),
        ))
    }

    /// Replays one schema-stable WAL transaction in a bounded materialized
    /// workspace containing exactly its authenticated access set.
    ///
    /// The receiver remains canonical metadata-only. The returned state
    /// advances only exact logical row counts and retains content-addressed
    /// overflow segments created by this transaction; checkpoint rows are
    /// never attached to it. Stale overflow segments may remain until the next
    /// checkpoint because removing them would require scanning prior recovery
    /// rows and defeat the bounded workspace.
    pub fn stage_sparse_transaction_for_authoritative_recovery_with_replay_access(
        &self,
        stage: RelationalSparseRecoveryStage<'_>,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
        ),
        RelationalError,
    > {
        self.stage_sparse_transaction_for_authoritative_recovery_with_allocations(stage, None)
    }

    pub(crate) fn stage_sparse_transaction_for_authoritative_recovery_with_allocations(
        &self,
        stage: RelationalSparseRecoveryStage<'_>,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
        ),
        RelationalError,
    > {
        let RelationalSparseRecoveryStage {
            transaction,
            hydrated_access,
            mutation_limits,
            overflow_config,
            index_capture_limits,
            row_capture_limits,
            expected_replay_access,
        } = stage;
        let workspace = self.sparse_recovery_workspace(
            hydrated_access,
            expected_replay_access,
            row_capture_limits,
            allocations,
        )?;
        admit_transaction(&transaction, mutation_limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission("authoritative relational recovery rejects schema-changing WAL until new canonical row and index generations are published".into()));
        }
        let TransactionApplyResult {
            state: staged,
            index_capture,
            row_capture,
            replay_access,
            ..
        } = apply_transaction_inner(
            &workspace,
            transaction,
            mutation_limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(index_capture_limits),
                row_capture_limits: Some(row_capture_limits),
                replay_access_limits: Some(row_capture_limits),
                primary_key_capture_limits: None,
                constraint_index: None,
                index_mode: TransactionIndexMode::AuthoritativeRecovery,
                capture_mutation_outcomes: false,
                capture_mutation_rows: false,
                checkpoint_allocations: allocations,
                checkpoint_access: Some(expected_replay_access),
                task_context: None,
            },
        )?;
        if replay_access.as_ref() != Some(expected_replay_access) {
            return Err(RelationalError::Corruption(
                "relational WAL replay access set does not match the recovered transaction".into(),
            ));
        }
        let index_capture = index_capture.expect("index recovery capture");
        let row_capture = row_capture.expect("row recovery capture");
        let metadata = self.merge_sparse_recovery_workspace_with_work_context(
            &workspace,
            &staged,
            allocations.map(|context| &context.work),
        )?;
        Ok((metadata, index_capture, row_capture))
    }

    /// Derives the canonical reads required to begin bounded live staging.
    ///
    /// This plan is intentionally incomplete with respect to constraints whose
    /// keys depend on existing row values. After these reads are hydrated, the
    /// caller must use [`Self::prepare_sparse_transaction_for_authoritative_live`]
    /// and close every returned replay access and constraint probe before WAL.
    pub fn plan_sparse_transaction_hydration(
        &self,
        transaction: &RelationalTransaction,
    ) -> Result<RelationalSparseMutationHydrationPlan, RelationalError> {
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "sparse relational live staging rejects schema-changing transactions until a new canonical row and index generation is published"
                    .to_string(),
            ));
        }
        let mut point_access = BTreeSet::new();
        let mut monotonic_appends = Vec::new();
        let mut scan_tables = BTreeSet::new();
        let mut ranges = Vec::new();
        let mut index_probes = BTreeSet::new();
        let mut append_only_tables = BTreeMap::<&str, bool>::new();
        for write in &transaction.writes {
            let (table, eligible) = match write {
                RelationalWrite::Insert { table, mode, .. } => {
                    (table.as_str(), *mode == RelationalInsertMode::Error)
                }
                RelationalWrite::AdvanceIdentity { table, .. } => (table.as_str(), true),
                RelationalWrite::Upsert { table, .. }
                | RelationalWrite::DeleteByPrimaryKey { table, .. }
                | RelationalWrite::DeleteWhere { table, .. }
                | RelationalWrite::UpdateWhere { table, .. }
                | RelationalWrite::AddColumn { table, .. }
                | RelationalWrite::RenameTable { table, .. }
                | RelationalWrite::RenameColumn { table, .. }
                | RelationalWrite::DropColumn { table, .. }
                | RelationalWrite::DropTable { table }
                | RelationalWrite::DropIndex { table, .. }
                | RelationalWrite::DropMaterializedView { table }
                | RelationalWrite::BackfillSearchIndexChunk { table, .. }
                | RelationalWrite::CreateIndex { table, .. } => (table.as_str(), false),
                RelationalWrite::CreateTable(schema)
                | RelationalWrite::CreateSearchIndexDeferred(schema) => {
                    (schema.name.as_str(), false)
                }
            };
            append_only_tables
                .entry(table)
                .and_modify(|current| *current &= eligible)
                .or_insert(eligible);
        }
        let mut append_candidates = BTreeMap::<(String, RelationalKey), Vec<RelationalKey>>::new();
        let mut hidden_allocators = BTreeMap::<&str, i64>::new();
        for write in &transaction.writes {
            match write {
                RelationalWrite::Insert { table, rows, .. } => {
                    let schema = self.sparse_plan_table_schema(table)?;
                    let primary_key = column_positions(schema, &schema.primary_key)?;
                    for row in rows {
                        validate_row(schema, row)?;
                        let key = if primary_key.is_empty() {
                            let last = hidden_allocators
                                .entry(table.as_str())
                                .or_insert_with(|| self.last_row_id(table));
                            planned_hidden_row_handle(last)
                        } else {
                            row_key(row, &primary_key)
                        };
                        let has_constraint_probes = !schema.unique_constraints.is_empty()
                            || !schema.foreign_keys.is_empty();
                        if append_only_tables.get(table.as_str()) == Some(&true)
                            && !has_constraint_probes
                        {
                            let prefix =
                                RelationalKey(key.0[..key.0.len().saturating_sub(1)].to_vec());
                            append_candidates
                                .entry((table.clone(), prefix))
                                .or_default()
                                .push(key);
                        } else {
                            point_access.insert(RelationalReplayAccess {
                                table: table.clone(),
                                primary_key: key,
                            });
                        }
                    }
                }
                RelationalWrite::Upsert {
                    table,
                    rows,
                    conflict_columns,
                    ..
                } => {
                    let schema = self.sparse_plan_table_schema(table)?;
                    let primary_key = column_positions(schema, &schema.primary_key)?;
                    let conflict_positions = column_positions(schema, conflict_columns)?;
                    let conflict_definition = schema
                        .unique_index_definition(conflict_columns)
                        .ok_or_else(|| {
                            RelationalError::Schema(format!(
                                "UPSERT conflict target on table {table} must name a primary or unique key"
                            ))
                        })?;
                    for row in rows {
                        validate_row(schema, row)?;
                        let key = if primary_key.is_empty() {
                            let last = hidden_allocators
                                .entry(table.as_str())
                                .or_insert_with(|| self.last_row_id(table));
                            planned_hidden_row_handle(last)
                        } else {
                            row_key(row, &primary_key)
                        };
                        point_access.insert(RelationalReplayAccess {
                            table: table.clone(),
                            primary_key: key,
                        });
                        let conflict_key = row_key(row, &conflict_positions);
                        if !key_contains_null(&conflict_key) {
                            index_probes.insert(RelationalSparseIndexProbe {
                                table: table.clone(),
                                index: conflict_definition.name.clone(),
                                index_key: conflict_key,
                            });
                        }
                    }
                }
                RelationalWrite::DeleteByPrimaryKey { table, keys } => {
                    self.sparse_plan_table_schema(table)?;
                    point_access.extend(keys.iter().cloned().map(|primary_key| {
                        RelationalReplayAccess {
                            table: table.clone(),
                            primary_key,
                        }
                    }));
                }
                RelationalWrite::DeleteWhere { table, predicate }
                | RelationalWrite::UpdateWhere {
                    table, predicate, ..
                } => {
                    let schema = self.sparse_plan_table_schema(table)?;
                    validate_predicate(schema, predicate)?;
                    if let Some(primary_key) = mutation_primary_key(schema, predicate, None)? {
                        point_access.insert(RelationalReplayAccess {
                            table: table.clone(),
                            primary_key,
                        });
                    } else if let Some(range) = mutation_primary_key_range(schema, predicate, None)?
                    {
                        let entry = (table.clone(), range);
                        if !entry.1.is_empty() && !ranges.contains(&entry) {
                            ranges.push(entry);
                        }
                    } else if let Some(SecondaryIndexLookup::Prefix { index, prefix }) =
                        select_secondary_index_lookup(schema, None, predicate, None, true)?
                    {
                        index_probes.insert(RelationalSparseIndexProbe {
                            table: table.clone(),
                            index: index.into_owned(),
                            index_key: prefix,
                        });
                    } else {
                        scan_tables.insert(table.clone());
                    }
                }
                RelationalWrite::AdvanceIdentity { .. } => {}
                RelationalWrite::CreateTable(_)
                | RelationalWrite::CreateSearchIndexDeferred(_)
                | RelationalWrite::BackfillSearchIndexChunk { .. }
                | RelationalWrite::DropTable { .. }
                | RelationalWrite::DropIndex { .. }
                | RelationalWrite::DropMaterializedView { .. }
                | RelationalWrite::AddColumn { .. }
                | RelationalWrite::RenameTable { .. }
                | RelationalWrite::RenameColumn { .. }
                | RelationalWrite::DropColumn { .. }
                | RelationalWrite::CreateIndex { .. } => {
                    unreachable!("schema-changing transactions were rejected above")
                }
            }
        }
        for ((table, partition_prefix), primary_keys) in append_candidates {
            let strictly_increasing = primary_keys.windows(2).all(|pair| pair[0] < pair[1]);
            if primary_keys.len() > 1 && strictly_increasing {
                monotonic_appends.push(RelationalMonotonicAppendHydration {
                    table,
                    partition_prefix,
                    primary_keys,
                });
            } else {
                point_access.extend(primary_keys.into_iter().map(|primary_key| {
                    RelationalReplayAccess {
                        table: table.clone(),
                        primary_key,
                    }
                }));
            }
        }
        point_access.retain(|access| !scan_tables.contains(&access.table));
        ranges.retain(|(table, _)| !scan_tables.contains(table));
        Ok(RelationalSparseMutationHydrationPlan {
            point_access: point_access.into_iter().collect(),
            monotonic_appends,
            scan_tables: scan_tables.into_iter().collect(),
            ranges,
            index_probes: index_probes.into_iter().collect(),
        })
    }

    pub(crate) fn has_search_indexes(&self) -> bool {
        self.schemas
            .values()
            .any(|schema| schema.search_index().is_some())
    }

    pub(crate) fn collect_sparse_search_index_hydration_targets(
        &self,
        stage: RelationalSparseLivePreparationStage,
    ) -> Result<Vec<SparseSearchIndexHydrationTarget>, RelationalError> {
        if !self.has_search_indexes() {
            return Ok(Vec::new());
        }
        let RelationalSparseLivePreparationStage {
            transaction,
            hydrated_workspace,
            mutation_limits,
            overflow_config,
            row_capture_limits,
            ..
        } = stage;
        self.require_sparse_workspace_source("sparse search index live hydration")?;
        let (workspace, _) = self.sparse_workspace(
            hydrated_workspace,
            row_capture_limits,
            "sparse search index live hydration",
        )?;
        admit_transaction(&transaction, mutation_limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational live preparation rejects schema-changing transactions"
                    .to_string(),
            ));
        }
        let TransactionApplyResult {
            search_index_hydration_targets,
            ..
        } = apply_transaction_inner(
            &workspace,
            transaction,
            mutation_limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: None,
                row_capture_limits: None,
                replay_access_limits: None,
                primary_key_capture_limits: None,
                constraint_index: None,
                index_mode: TransactionIndexMode::AuthoritativeBaseDryRun,
                capture_mutation_outcomes: false,
                capture_mutation_rows: false,
                checkpoint_allocations: None,
                checkpoint_access: None,
                task_context: None,
            },
        )?;
        Ok(search_index_hydration_targets)
    }

    /// Replays one schema-stable transaction without constraint publication to
    /// discover its exact WAL access set and the persistent postings required
    /// by the final authoritative validation pass.
    ///
    /// The caller must hydrate newly discovered replay keys and every posting
    /// returned by the listed probes, then repeat preparation until the input
    /// set is closed. No detached counts or canonical state change here.
    pub fn prepare_sparse_transaction_for_authoritative_live(
        &self,
        stage: RelationalSparseLivePreparationStage,
    ) -> Result<RelationalSparseLivePreparation, RelationalError> {
        let RelationalSparseLivePreparationStage {
            transaction,
            hydrated_workspace,
            mutation_limits,
            overflow_config,
            index_capture_limits,
            row_capture_limits,
        } = stage;
        self.require_sparse_workspace_source("sparse relational live preparation")?;
        let (workspace, _) = self.sparse_workspace(
            hydrated_workspace,
            row_capture_limits,
            "sparse relational live preparation",
        )?;
        let (staged, index_capture, row_capture, replay_access) = workspace
            .prepare_transaction_for_authoritative_live_with_replay_access(
                transaction,
                mutation_limits,
                overflow_config,
                index_capture_limits,
                row_capture_limits,
            )?;
        let constraint_probes =
            staged.sparse_authoritative_constraint_probes(&index_capture, &row_capture)?;
        Ok(RelationalSparseLivePreparation {
            replay_access,
            constraint_probes,
        })
    }

    /// Stages one live authoritative transaction without attaching checkpoint
    /// rows to the canonical metadata-only state.
    ///
    /// The supplied workspace may be a strict superset of the transaction's
    /// replay-access set because unchanged unique-conflict and foreign-key
    /// target rows are required for constraint validation. The resulting
    /// replay-access set must be fully contained in that explicit workspace.
    /// The caller still owns the WAL and row/index publication boundary.
    pub fn stage_sparse_transaction_with_authoritative_replay_access(
        &self,
        stage: RelationalSparseLiveStage<'_>,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            RelationalReplayAccessSet,
        ),
        RelationalError,
    > {
        let RelationalSparseLiveStage {
            transaction,
            hydrated_workspace,
            mutation_limits,
            overflow_config,
            index_capture_limits,
            row_capture_limits,
            constraint_index,
        } = stage;
        self.require_sparse_workspace_source("sparse relational live staging")?;
        let (workspace, supplied_access) = self.sparse_workspace(
            hydrated_workspace,
            row_capture_limits,
            "sparse relational live staging",
        )?;
        let (staged, index_capture, row_capture, replay_access) = workspace
            .stage_transaction_with_authoritative_replay_access(
                transaction,
                mutation_limits,
                overflow_config,
                index_capture_limits,
                row_capture_limits,
                constraint_index,
            )?;
        if let Some(missing) = replay_access
            .entries
            .iter()
            .find(|entry| supplied_access.binary_search(entry).is_err())
        {
            return Err(RelationalError::Corruption(format!(
                "sparse relational live staging did not hydrate replay access {:?} in table {}",
                missing.primary_key, missing.table
            )));
        }
        let metadata = self.merge_sparse_recovery_workspace(&workspace, &staged)?;
        Ok((metadata, index_capture, row_capture, replay_access))
    }

    pub fn stage_sparse_transaction_with_authoritative_replay_access_and_outcomes(
        &self,
        stage: RelationalSparseLiveStage<'_>,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            RelationalReplayAccessSet,
            Vec<RelationalMutationOutcome>,
        ),
        RelationalError,
    > {
        self.stage_sparse_transaction_with_authoritative_replay_access_outcomes_and_row_capture(
            stage, true,
        )
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn stage_sparse_transaction_with_authoritative_replay_access_outcomes_and_row_capture_ref(
        &self,
        transaction: &RelationalTransaction,
        hydrated_workspace: Vec<RelationalSparseRecoveryRow>,
        mutation_limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
        capture_mutation_rows: bool,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            RelationalReplayAccessSet,
            Vec<RelationalMutationOutcome>,
        ),
        RelationalError,
    > {
        self.require_sparse_workspace_source("sparse relational live staging")?;
        let (workspace, supplied_access) = self.sparse_workspace(
            hydrated_workspace,
            row_capture_limits,
            "sparse relational live staging",
        )?;
        let (staged, index_capture, row_capture, replay_access, mutation_outcomes) = workspace
            .stage_transaction_with_authoritative_replay_access_outcomes_and_row_capture_ref(
                transaction,
                mutation_limits,
                overflow_config,
                index_capture_limits,
                row_capture_limits,
                constraint_index,
                capture_mutation_rows,
            )?;
        if let Some(missing) = replay_access
            .entries
            .iter()
            .find(|entry| supplied_access.binary_search(entry).is_err())
        {
            return Err(RelationalError::Corruption(format!(
                "sparse relational live staging did not hydrate replay access {:?} in table {}",
                missing.primary_key, missing.table
            )));
        }
        let metadata = self.merge_sparse_recovery_workspace(&workspace, &staged)?;
        Ok((
            metadata,
            index_capture,
            row_capture,
            replay_access,
            mutation_outcomes,
        ))
    }

    #[doc(hidden)]
    pub fn stage_sparse_transaction_with_authoritative_replay_access_outcomes_and_row_capture(
        &self,
        stage: RelationalSparseLiveStage<'_>,
        capture_mutation_rows: bool,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            RelationalReplayAccessSet,
            Vec<RelationalMutationOutcome>,
        ),
        RelationalError,
    > {
        let RelationalSparseLiveStage {
            transaction,
            hydrated_workspace,
            mutation_limits,
            overflow_config,
            index_capture_limits,
            row_capture_limits,
            constraint_index,
        } = stage;
        self.require_sparse_workspace_source("sparse relational live staging")?;
        let (workspace, supplied_access) = self.sparse_workspace(
            hydrated_workspace,
            row_capture_limits,
            "sparse relational live staging",
        )?;
        let (staged, index_capture, row_capture, replay_access, mutation_outcomes) = workspace
            .stage_transaction_with_authoritative_replay_access_outcomes_and_row_capture(
                transaction,
                mutation_limits,
                overflow_config,
                index_capture_limits,
                row_capture_limits,
                constraint_index,
                capture_mutation_rows,
            )?;
        if let Some(missing) = replay_access
            .entries
            .iter()
            .find(|entry| supplied_access.binary_search(entry).is_err())
        {
            return Err(RelationalError::Corruption(format!(
                "sparse relational live staging did not hydrate replay access {:?} in table {}",
                missing.primary_key, missing.table
            )));
        }
        let metadata = self.merge_sparse_recovery_workspace(&workspace, &staged)?;
        Ok((
            metadata,
            index_capture,
            row_capture,
            replay_access,
            mutation_outcomes,
        ))
    }

    pub fn stage_sparse_transaction_with_primary_key_changes(
        &self,
        stage: RelationalSparseLiveStage<'_>,
        primary_key_capture_limits: RelationalPrimaryKeyChangeCaptureLimits,
    ) -> Result<RelationalTransactionStageResult, RelationalError> {
        self.stage_sparse_transaction_with_primary_key_changes_and_row_capture(
            stage,
            primary_key_capture_limits,
            true,
        )
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn stage_sparse_transaction_with_primary_key_changes_and_row_capture_ref(
        &self,
        transaction: &RelationalTransaction,
        hydrated_workspace: Vec<RelationalSparseRecoveryRow>,
        mutation_limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
        primary_key_capture_limits: RelationalPrimaryKeyChangeCaptureLimits,
        capture_mutation_rows: bool,
    ) -> Result<RelationalTransactionStageResult, RelationalError> {
        self.require_sparse_workspace_source("sparse relational live staging")?;
        let (workspace, supplied_access) = self.sparse_workspace(
            hydrated_workspace,
            row_capture_limits,
            "sparse relational live staging",
        )?;
        let RelationalTransactionStageResult {
            state: staged,
            index_capture,
            row_capture,
            replay_access,
            primary_key_changes,
            mutation_outcomes,
        } = workspace.stage_transaction_with_primary_key_changes_and_row_capture_ref(
            transaction,
            mutation_limits,
            overflow_config,
            Some(index_capture_limits),
            Some(row_capture_limits),
            primary_key_capture_limits,
            Some(constraint_index),
            capture_mutation_rows,
        )?;
        let replay_access = replay_access
            .expect("replay access capture was requested for sparse relational staging");
        if let Some(missing) = replay_access
            .entries
            .iter()
            .find(|entry| supplied_access.binary_search(entry).is_err())
        {
            return Err(RelationalError::Corruption(format!(
                "sparse relational live staging did not hydrate replay access {:?} in table {}",
                missing.primary_key, missing.table
            )));
        }
        let metadata = self.merge_sparse_recovery_workspace(&workspace, &staged)?;
        Ok(RelationalTransactionStageResult {
            state: metadata,
            index_capture,
            row_capture,
            replay_access: Some(replay_access),
            primary_key_changes,
            mutation_outcomes,
        })
    }

    #[doc(hidden)]
    pub fn stage_sparse_transaction_with_primary_key_changes_and_row_capture(
        &self,
        stage: RelationalSparseLiveStage<'_>,
        primary_key_capture_limits: RelationalPrimaryKeyChangeCaptureLimits,
        capture_mutation_rows: bool,
    ) -> Result<RelationalTransactionStageResult, RelationalError> {
        let RelationalSparseLiveStage {
            transaction,
            hydrated_workspace,
            mutation_limits,
            overflow_config,
            index_capture_limits,
            row_capture_limits,
            constraint_index,
        } = stage;
        self.require_sparse_workspace_source("sparse relational live staging")?;
        let (workspace, supplied_access) = self.sparse_workspace(
            hydrated_workspace,
            row_capture_limits,
            "sparse relational live staging",
        )?;
        let RelationalTransactionStageResult {
            state: staged,
            index_capture,
            row_capture,
            replay_access,
            primary_key_changes,
            mutation_outcomes,
        } = workspace.stage_transaction_with_primary_key_changes_and_row_capture(
            transaction,
            mutation_limits,
            overflow_config,
            Some(index_capture_limits),
            Some(row_capture_limits),
            primary_key_capture_limits,
            Some(constraint_index),
            capture_mutation_rows,
        )?;
        let replay_access = replay_access
            .expect("replay access capture was requested for sparse relational staging");
        if let Some(missing) = replay_access
            .entries
            .iter()
            .find(|entry| supplied_access.binary_search(entry).is_err())
        {
            return Err(RelationalError::Corruption(format!(
                "sparse relational live staging did not hydrate replay access {:?} in table {}",
                missing.primary_key, missing.table
            )));
        }
        let metadata = self.merge_sparse_recovery_workspace(&workspace, &staged)?;
        Ok(RelationalTransactionStageResult {
            state: metadata,
            index_capture,
            row_capture,
            replay_access: Some(replay_access),
            primary_key_changes,
            mutation_outcomes,
        })
    }

    fn sparse_recovery_workspace(
        &self,
        hydrated_access: Vec<RelationalSparseRecoveryRow>,
        expected_replay_access: &RelationalReplayAccessSet,
        limits: RelationalRowChangeCaptureLimits,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<Self, RelationalError> {
        self.require_sparse_workspace_source("sparse relational recovery")?;
        if hydrated_access.len() != expected_replay_access.entries.len()
            || hydrated_access
                .iter()
                .zip(&expected_replay_access.entries)
                .any(|(hydrated, expected)| {
                    hydrated.table != expected.table || hydrated.primary_key != expected.primary_key
                })
        {
            return Err(RelationalError::Corruption(
                "sparse relational recovery hydration does not exactly cover the authenticated WAL access set"
                    .to_string(),
            ));
        }
        self.sparse_workspace_with_allocations(
            hydrated_access,
            limits,
            "sparse relational recovery",
            allocations,
        )
        .map(|(workspace, _)| workspace)
    }

    fn sparse_workspace(
        &self,
        hydrated_access: Vec<RelationalSparseRecoveryRow>,
        limits: RelationalRowChangeCaptureLimits,
        context: &'static str,
    ) -> Result<(Self, Vec<RelationalReplayAccess>), RelationalError> {
        self.sparse_workspace_with_allocations(hydrated_access, limits, context, None)
    }

    fn sparse_workspace_with_allocations(
        &self,
        hydrated_access: Vec<RelationalSparseRecoveryRow>,
        limits: RelationalRowChangeCaptureLimits,
        context: &'static str,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<(Self, Vec<RelationalReplayAccess>), RelationalError> {
        if hydrated_access.len() > limits.max_entries.get() {
            return Err(RelationalError::Admission(format!(
                "{context} workspace contains {} entries, exceeding limit {}",
                hydrated_access.len(),
                limits.max_entries
            )));
        }

        let admission = RelationalError::from_admission;
        let workspace_allocations =
            allocations.map(|context| crate::background::CheckpointDecodeContext {
                work: context.work.clone(),
                memory: Default::default(),
            });
        let directory_capacity = hydrated_access.len();
        let mut workspace_bytes = 0usize;
        let mut supplied_access = match allocations {
            Some(context) => context
                .vector_capacity(hydrated_access.len())
                .map_err(admission)?,
            None => Vec::with_capacity(hydrated_access.len()),
        };
        let mut schemas = BTreeMap::new();
        let mut segments = BTreeMap::new();
        if let Some(context) = &workspace_allocations {
            let nodes = self.schemas.len().checked_add(2).ok_or_else(|| {
                RelationalError::Admission("workspace metadata capacity overflow".into())
            })?;
            let node_bytes =
                crate::cow::checkpoint_tree_node_bytes::<String, Arc<RelationalSchemaData>>()
                    .checked_add(crate::cow::checkpoint_tree_node_bytes::<
                        Arc<str>,
                        Arc<RelationalTableSegment>,
                    >())
                    .and_then(|bytes| bytes.checked_mul(nodes))
                    .ok_or_else(|| {
                        RelationalError::Admission("workspace metadata capacity overflow".into())
                    })?;
            context.reserve(node_bytes).map_err(admission)?;
            context
                .reserve(crate::cow::CowSegment::<
                    BTreeMap<String, Arc<RelationalSchemaData>>,
                >::checkpoint_ownership_bytes())
                .map_err(admission)?;
            context
                .reserve(crate::cow::CowSegment::<
                    BTreeMap<Arc<str>, Arc<RelationalTableSegment>>,
                >::checkpoint_ownership_bytes())
                .map_err(admission)?;
            context
                .reserve(
                    crate::cow::CowSegment::<BTreeMap<String, usize>>::checkpoint_ownership_bytes(),
                )
                .map_err(admission)?;
        }
        for (table, schema) in self.schemas.iter() {
            let (schema_name, segment_name) = match &workspace_allocations {
                Some(context) => {
                    context
                        .reserve(
                            std::mem::size_of::<RelationalTableSegment>()
                                + 2 * std::mem::size_of::<usize>()
                                + RelationalRowDirectory::checkpoint_ownership_bytes(),
                        )
                        .map_err(admission)?;
                    (
                        context.string(table).map_err(admission)?,
                        clone_arc_str_with_allocations(table, Some(context))?,
                    )
                }
                None => (table.clone(), Arc::from(table.as_str())),
            };
            schemas.insert(schema_name, schema.clone());
            segments.insert(
                segment_name,
                Arc::new(RelationalTableSegment {
                    last_row_id: self.segments[table.as_str()].last_row_id,
                    ..Default::default()
                }),
            );
        }
        for hydrated in hydrated_access {
            if supplied_access
                .last()
                .is_some_and(|previous: &RelationalReplayAccess| {
                    (&previous.table, &previous.primary_key)
                        >= (&hydrated.table, &hydrated.primary_key)
                })
            {
                return Err(RelationalError::Corruption(format!(
                    "{context} hydration is not strictly ordered or repeats a key"
                )));
            }
            let entry_bytes =
                relational_sparse_recovery_entry_bytes(&hydrated).ok_or_else(|| {
                    RelationalError::Admission(format!("{context} workspace byte count overflow"))
                })?;
            let access_bytes = relational_replay_access_resident_bytes_parts(
                &hydrated.table,
                &hydrated.primary_key,
            )
            .ok_or_else(|| {
                RelationalError::Admission(format!("{context} workspace byte count overflow"))
            })?;
            workspace_bytes = workspace_bytes
                .checked_add(entry_bytes)
                .and_then(|bytes| bytes.checked_add(access_bytes))
                .ok_or_else(|| {
                    RelationalError::Admission(format!("{context} workspace byte count overflow"))
                })?;
            if workspace_bytes > limits.max_bytes.get() {
                return Err(RelationalError::Admission(format!(
                    "{context} workspace requires {workspace_bytes} bytes, exceeding limit {}",
                    limits.max_bytes
                )));
            }
            supplied_access.push(match allocations {
                Some(context) => RelationalReplayAccess {
                    table: context.string(&hydrated.table).map_err(admission)?,
                    primary_key: hydrated.primary_key.clone_with_allocations(context)?,
                },
                None => RelationalReplayAccess {
                    table: hydrated.table.clone(),
                    primary_key: hydrated.primary_key.clone(),
                },
            });
            let schema = self.schemas.get(&hydrated.table).ok_or_else(|| {
                RelationalError::Corruption(format!(
                    "{context} references unknown table {}",
                    hydrated.table
                ))
            })?;
            let Some(row) = hydrated.row else {
                continue;
            };
            if row
                .values()
                .iter()
                .any(|value| matches!(value, RelationalValue::Overflow(_)))
            {
                return Err(RelationalError::Admission(format!(
                    "{context} row {:?} in table {} was not fully hydrated",
                    hydrated.primary_key, hydrated.table
                )));
            }
            validate_row(schema, &row)?;
            let position_allocations = workspace_allocations.as_ref().map(|context| {
                crate::background::CheckpointDecodeContext {
                    work: context.work.clone(),
                    memory: Default::default(),
                }
            });
            let primary_key_positions = column_positions_with_allocations(
                schema,
                &schema.primary_key,
                position_allocations.as_ref(),
            )?;
            if schema.primary_key.is_empty() {
                validate_hidden_row_handle(
                    &hydrated.primary_key,
                    self.segments[hydrated.table.as_str()].last_row_id,
                )?;
            }
            if !schema.primary_key.is_empty()
                && !primary_key_positions
                    .iter()
                    .map(|position| &row.values()[*position])
                    .eq(hydrated.primary_key.0.iter())
            {
                return Err(RelationalError::Corruption(format!(
                    "{context} row primary key differs from its hydrated key in table {}",
                    hydrated.table
                )));
            }
            let segment = Arc::make_mut(
                segments
                    .get_mut(hydrated.table.as_str())
                    .expect("known sparse recovery table has a workspace segment"),
            );
            let replaced = if let Some(context) = &workspace_allocations {
                // Authenticated hydration is sorted. Append bounded pages by
                // moving keys, avoiding split-key clones and directory growth.
                segment.rows.push_sorted_with_allocations(
                    hydrated.primary_key,
                    row,
                    context,
                    directory_capacity,
                )?
            } else {
                segment.rows.insert(hydrated.primary_key, row)
            };
            if replaced.is_some() {
                return Err(RelationalError::Corruption(format!(
                    "{context} hydration repeats a key"
                )));
            }
        }

        Ok((
            Self {
                schemas: schemas.into(),
                schema_epoch: next_relational_schema_epoch(),
                segments: segments.into(),
                overflow_segments: BTreeMap::new().into(),
                materialized_index_postings_resident: false,
                materialized_rows_resident: true,
                canonical_row_metadata_only: false,
                detached_row_counts: BTreeMap::new().into(),
                detached_total_row_count: 0,
                detached_row_bytes: 0,
                _metadata_memory: workspace_allocations
                    .map_or_else(Default::default, |context| context.memory.into_inner()),
            },
            supplied_access,
        ))
    }

    fn require_sparse_workspace_source(
        &self,
        context: &'static str,
    ) -> Result<(), RelationalError> {
        if self.materialized_rows_resident || !self.canonical_row_metadata_only {
            return Err(RelationalError::Admission(format!(
                "{context} requires canonical metadata-only state"
            )));
        }
        Ok(())
    }

    fn sparse_plan_table_schema(
        &self,
        table: &str,
    ) -> Result<&RelationalTableSchema, RelationalError> {
        self.table_schema(table)
            .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))
    }

    fn prepare_transaction_for_authoritative_live_with_replay_access(
        &self,
        transaction: RelationalTransaction,
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
    ) -> Result<
        (
            Self,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            RelationalReplayAccessSet,
        ),
        RelationalError,
    > {
        self.require_materialized_rows("relational live preparation")?;
        admit_transaction(&transaction, limits)?;
        if transaction.changes_index_schema() {
            return Err(RelationalError::Admission(
                "authoritative relational live preparation rejects schema-changing transactions"
                    .to_string(),
            ));
        }
        let TransactionApplyResult {
            state,
            index_capture,
            row_capture,
            replay_access,
            ..
        } = apply_transaction_inner(
            self,
            transaction,
            limits,
            overflow_config,
            TransactionApplyOptions {
                index_capture_limits: Some(index_capture_limits),
                row_capture_limits: Some(row_capture_limits),
                replay_access_limits: Some(row_capture_limits),
                primary_key_capture_limits: None,
                constraint_index: None,
                index_mode: TransactionIndexMode::AuthoritativeRecovery,
                capture_mutation_outcomes: false,
                capture_mutation_rows: false,
                checkpoint_allocations: None,
                checkpoint_access: None,
                task_context: None,
            },
        )?;
        Ok((
            state,
            index_capture.expect("index capture was requested for live preparation"),
            row_capture.expect("row capture was requested for live preparation"),
            replay_access.expect("replay access was requested for live preparation"),
        ))
    }

    fn sparse_authoritative_constraint_probes(
        &self,
        index_capture: &RelationalIndexChangeCapture,
        row_capture: &RelationalRowChangeCapture,
    ) -> Result<Vec<RelationalSparseIndexProbe>, RelationalError> {
        let mut probes = BTreeSet::new();
        let mut index_lookup = std::collections::HashMap::<(&str, &str), (&[String], bool)>::new();
        let mut fk_referencers =
            std::collections::HashMap::<(&str, &[String]), Vec<(&str, String)>>::new();
        let mut fk_referencers_ready = false;
        for change in index_capture.changes()? {
            let (columns, is_unique) = if let Some(&entry) =
                index_lookup.get(&(change.table.as_str(), change.index.as_str()))
            {
                entry
            } else {
                let schema = self.sparse_plan_table_schema(&change.table)?;
                // Search index relations are engine-derived with no secondary
                // indexes, unique constraints, or foreign keys; their primary
                // keys are already hydrated directly from canonical row pages.
                if schema.search_index().is_some() {
                    continue;
                }
                let (columns, role) = schema
                    .required_index_columns_and_role(&change.index)
                    .ok_or_else(|| {
                        RelationalError::Corruption(format!(
                            "relational live preparation captured unknown index {}.{}",
                            change.table, change.index
                        ))
                    })?;
                let entry = (columns, role.is_unique());
                index_lookup.insert((change.table.as_str(), change.index.as_str()), entry);
                entry
            };
            if !is_unique {
                continue;
            }
            let logical_key = if change.index_key.0.len() == columns.len() {
                change.index_key.clone()
            } else if change.index_key.0.len() > columns.len() {
                RelationalKey(change.index_key.0[..columns.len()].to_vec())
            } else {
                return Err(RelationalError::Corruption(format!(
                    "authoritative index change {}.{} has an invalid physical key width",
                    change.table, change.index
                )));
            };
            probes.insert(RelationalSparseIndexProbe {
                table: change.table.clone(),
                index: change.index.clone(),
                index_key: logical_key.clone(),
            });
            if change.kind != RelationalIndexChangeKind::Delete {
                continue;
            }
            if !fk_referencers_ready {
                for referencing_schema in self.table_schemas() {
                    for (ordinal, foreign_key) in referencing_schema.foreign_keys.iter().enumerate()
                    {
                        fk_referencers
                            .entry((
                                foreign_key.referenced_table.as_str(),
                                foreign_key.referenced_columns.as_slice(),
                            ))
                            .or_default()
                            .push((
                                referencing_schema.name.as_str(),
                                relational_foreign_key_index_name(ordinal),
                            ));
                    }
                }
                fk_referencers_ready = true;
            }
            if let Some(referencers) = fk_referencers.get(&(change.table.as_str(), columns)) {
                for (ref_table, ref_index) in referencers {
                    probes.insert(RelationalSparseIndexProbe {
                        table: (*ref_table).to_string(),
                        index: ref_index.clone(),
                        index_key: logical_key.clone(),
                    });
                }
            }
        }

        let row_changes = match row_capture {
            RelationalRowChangeCapture::Captured { changes, .. } => changes,
            RelationalRowChangeCapture::RequiresCheckpoint { tables, .. } => {
                return Err(RelationalError::Admission(format!(
                    "relational live preparation requires a checkpoint for tables {}",
                    tables.join(",")
                )));
            }
            RelationalRowChangeCapture::Invalidated { reason, .. } => {
                return Err(RelationalError::Admission(format!(
                    "relational live preparation row capture is unavailable: {reason}"
                )));
            }
        };
        let mut fk_positions = std::collections::HashMap::<&str, Vec<Vec<usize>>>::new();
        let mut fk_target_index = std::collections::HashMap::<(&str, &[String]), String>::new();
        for change in row_changes {
            let Some(row) = &change.row else {
                continue;
            };
            let schema = self.sparse_plan_table_schema(&change.table)?;
            if schema.foreign_keys.is_empty() {
                continue;
            }
            let positions_per_fk = if let Some(cached) = fk_positions.get(change.table.as_str()) {
                cached
            } else {
                let resolved = schema
                    .foreign_keys
                    .iter()
                    .map(|fk| column_positions(schema, &fk.columns))
                    .collect::<Result<Vec<_>, _>>()?;
                fk_positions
                    .entry(change.table.as_str())
                    .or_insert(resolved)
            };
            for (foreign_key, positions) in schema.foreign_keys.iter().zip(positions_per_fk) {
                let index_key = row_key(row, positions);
                if key_contains_null(&index_key) {
                    continue;
                }
                let index_name = if let Some(cached) = fk_target_index.get(&(
                    foreign_key.referenced_table.as_str(),
                    foreign_key.referenced_columns.as_slice(),
                )) {
                    cached.clone()
                } else {
                    let referenced_schema = self
                        .table_schema(&foreign_key.referenced_table)
                        .ok_or_else(|| {
                            RelationalError::Schema(format!(
                                "foreign key references unknown table {}",
                                foreign_key.referenced_table
                            ))
                        })?;
                    let name = referenced_schema
                        .unique_index_name(&foreign_key.referenced_columns)
                        .ok_or_else(|| {
                            RelationalError::Schema(format!(
                                "foreign key target {} is not unique",
                                foreign_key.referenced_table
                            ))
                        })?;
                    fk_target_index.insert(
                        (
                            foreign_key.referenced_table.as_str(),
                            foreign_key.referenced_columns.as_slice(),
                        ),
                        name.clone(),
                    );
                    name
                };
                probes.insert(RelationalSparseIndexProbe {
                    table: foreign_key.referenced_table.clone(),
                    index: index_name,
                    index_key,
                });
            }
        }
        Ok(probes.into_iter().collect())
    }

    fn merge_sparse_recovery_workspace(
        &self,
        before: &RelationalState,
        after: &RelationalState,
    ) -> Result<Self, RelationalError> {
        self.merge_sparse_recovery_workspace_with_work_context(before, after, None)
    }

    fn merge_sparse_recovery_workspace_with_work_context(
        &self,
        before: &RelationalState,
        after: &RelationalState,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<Self, RelationalError> {
        if self.materialized_rows_resident
            || !self.canonical_row_metadata_only
            || !before.materialized_rows_resident
            || !after.materialized_rows_resident
            || before.schemas.keys().ne(self.schemas.keys())
            || after.schemas.keys().ne(self.schemas.keys())
        {
            return Err(RelationalError::Corruption(
                "invalid sparse relational recovery workspace merge".to_string(),
            ));
        }
        let mut metadata = match work {
            Some(work) => self.clone_metadata_with_work_context(work)?,
            None => self.clone(),
        };
        let counts = &mut *metadata.detached_row_counts;
        let mut schema_updated = false;
        for table in self.schemas.keys() {
            if after.schema_epoch != before.schema_epoch
                && let (Some(before_schema), Some(after_schema)) =
                    (before.schemas.get(table), after.schemas.get(table))
                && before_schema != after_schema
            {
                metadata
                    .schemas
                    .insert(table.clone(), Arc::clone(after_schema));
                schema_updated = true;
            }
            let segment = metadata
                .segments
                .get_mut(table.as_str())
                .expect("known table");
            let last_row_id = after.segments[table.as_str()].last_row_id;
            if segment.last_row_id != last_row_id {
                if let Some(work) = work {
                    *segment = segment.checkpoint_clone(work)?;
                }
                Arc::make_mut(segment).last_row_id = last_row_id;
            }
            let before_count = before
                .segments
                .get(table.as_str())
                .expect("sparse recovery workspace covers every table")
                .rows
                .len();
            let after_count = after
                .segments
                .get(table.as_str())
                .expect("staged sparse recovery workspace covers every table")
                .rows
                .len();
            let count = counts.get_mut(table).ok_or_else(|| {
                RelationalError::Corruption(format!(
                    "metadata-only relational state has no row count for table {table}"
                ))
            })?;
            if after_count >= before_count {
                *count = count
                    .checked_add(after_count - before_count)
                    .ok_or_else(|| {
                        RelationalError::Admission(format!(
                            "sparse relational recovery row count overflow for table {table}"
                        ))
                    })?;
            } else {
                *count = count
                    .checked_sub(before_count - after_count)
                    .ok_or_else(|| {
                        RelationalError::Corruption(format!(
                            "sparse relational recovery row count underflow for table {table}"
                        ))
                    })?;
            }
        }
        metadata.detached_total_row_count = counts.values().try_fold(0usize, |total, count| {
            total.checked_add(*count).ok_or_else(|| {
                RelationalError::Admission(
                    "sparse relational recovery total row count overflow".to_string(),
                )
            })
        })?;
        for (digest, segment) in after.overflow_segments.iter() {
            metadata
                .overflow_segments
                .entry(*digest)
                .or_insert_with(|| segment.clone());
        }
        if schema_updated {
            metadata.bump_schema_epoch();
        }
        Ok(metadata)
    }

    /// Last allocated hidden handle; zero for tables addressed by an explicit primary key.
    pub fn last_row_id(&self, table: &str) -> i64 {
        self.segments
            .get(table)
            .map_or(0, |segment| segment.last_row_id)
    }

    pub fn schema_epoch(&self) -> u64 {
        self.schema_epoch
    }

    pub(crate) fn bump_schema_epoch(&mut self) {
        self.schema_epoch = next_relational_schema_epoch();
    }

    pub fn table_schema(&self, table: &str) -> Option<&RelationalTableSchema> {
        self.schemas.get(table).map(|schema| &schema.schema)
    }

    pub fn table_schema_digest(
        &self,
        table: &str,
    ) -> Result<Option<hawdb_integrity::Sha256Digest>, RelationalError> {
        self.table_schema(table)
            .map(index_shadow::relational_schema_digest)
            .transpose()
            .map_err(|error| RelationalError::Corruption(error.to_string()))
    }

    pub fn table_schemas(&self) -> impl DoubleEndedIterator<Item = &RelationalTableSchema> {
        self.schemas.values().map(|schema| &schema.schema)
    }

    pub fn row(&self, table: &str, key: &RelationalKey) -> Option<&RelationalRow> {
        self.segments.get(table)?.rows.get(key)
    }

    pub fn row_entry(
        &self,
        table: &str,
        key: &RelationalKey,
    ) -> Option<(&RelationalKey, &RelationalRow)> {
        self.segments.get(table)?.rows.get_key_value(key)
    }

    pub fn rows(
        &self,
        table: &str,
    ) -> impl DoubleEndedIterator<Item = (&RelationalKey, &RelationalRow)> {
        self.segments
            .get(table)
            .into_iter()
            .flat_map(|segment| segment.rows.iter())
    }

    /// Resident rows inside one primary-key interval, in primary-key order.
    /// An out-of-core state must read the interval through its row snapshot.
    pub fn rows_in_range(
        &self,
        table: &str,
        range: &RelationalPrimaryKeyRange,
    ) -> impl Iterator<Item = (&RelationalKey, &RelationalRow)> {
        self.segments
            .get(table)
            .into_iter()
            .flat_map(move |segment| segment.rows.range(Some(range.clone())))
    }

    /// Metadata-only ordered seek for native full-source enumeration. A sparse
    /// row state must use its pinned canonical row reader, never an empty map.
    #[doc(hidden)]
    pub fn first_primary_key_after(
        &self,
        table: &str,
        after: Option<&RelationalKey>,
    ) -> Result<Option<&RelationalKey>, RelationalError> {
        self.require_materialized_rows("full-source primary-key enumeration")?;
        Ok(self
            .segments
            .get(table)
            .and_then(|segment| segment.rows.first_key_after(after)))
    }

    /// Packs the current relational snapshot into bounded immutable row pages
    /// for its first canonical checkpoint binding. Large payload bytes remain
    /// shared through `Arc` or overflow references; only row/page metadata is
    /// retained until generation publication.
    pub fn row_page_snapshot_deltas(
        &self,
        generation: u64,
        source_commit_epoch: u64,
        config: RelationalRowPagePublicationConfig,
    ) -> Result<Vec<RelationalRowPageTableDelta>, RelationalRowPageMutationError> {
        self.require_materialized_rows("relational row-page snapshot")
            .map_err(|error| RelationalRowPageMutationError::Admission(error.to_string()))?;
        if self.schemas.len() > config.max_tables.get() {
            return Err(RelationalRowPageMutationError::Admission(format!(
                "row-page snapshot contains {} tables, exceeding limit {}",
                self.schemas.len(),
                config.max_tables
            )));
        }
        let mut dirty_pages = 0usize;
        let mut dirty_bytes = 0u64;
        self.table_schemas()
            .map(|schema| {
                let schema_digest = self
                    .table_schema_digest(&schema.name)
                    .map_err(|error| {
                        RelationalRowPageMutationError::Corrupt(error.to_string())
                    })?
                    .ok_or_else(|| {
                        RelationalRowPageMutationError::Corrupt(format!(
                            "table {} disappeared while packing its row-page snapshot",
                            schema.name
                        ))
                    })?;
                let mut pages = Vec::new();
                let mut emit = |page: ImmutableRelationalRowPage| {
                    let next_pages = dirty_pages.checked_add(1).ok_or_else(|| {
                        RelationalRowPageMutationError::Admission(
                            "row-page snapshot page count overflow".to_string(),
                        )
                    })?;
                    // Encoded bytes, not the v1 slot (#1593); see
                    // `RelationalRowPagePublicationConfig::max_dirty_bytes`.
                    let page_bytes = page.encoded_len(config.page_limits)?;
                    let next_bytes = dirty_bytes.checked_add(page_bytes).ok_or_else(|| {
                        RelationalRowPageMutationError::Admission(
                            "row-page snapshot byte count overflow".to_string(),
                        )
                    })?;
                    if next_pages > config.max_dirty_pages.get()
                        || next_bytes > config.max_dirty_bytes.get()
                    {
                        return Err(RelationalRowPageMutationError::Admission(format!(
                            "row-page snapshot requires {next_pages} pages/{next_bytes} encoded bytes, exceeding limits {}/{}",
                            config.max_dirty_pages, config.max_dirty_bytes
                        )));
                    }
                    pages.push(page);
                    dirty_pages = next_pages;
                    dirty_bytes = next_bytes;
                    Ok(())
                };
                let mut bootstrap = RelationalRowPageBootstrap::new(
                    generation,
                    source_commit_epoch,
                    schema_digest,
                    schema.columns.len(),
                    NonZeroU64::new(1).expect("initial row-page id is non-zero"),
                    config,
                )?;
                for (primary_key, row) in self.rows(&schema.name) {
                    bootstrap.push(
                        RelationalRowPageEntry {
                            primary_key: primary_key.clone(),
                            row: row.clone(),
                        },
                        &mut emit,
                    )?;
                }
                let report = bootstrap.finish(&mut emit)?;
                Ok(RelationalRowPageTableDelta {
                    replaces_base: false,
                    last_row_id: self.last_row_id(&schema.name),
                    table: schema.name.clone(),
                    schema: Some(schema.clone()),
                    schema_digest,
                    column_count: NonZeroU32::new(
                        u32::try_from(schema.columns.len()).map_err(|_| {
                            RelationalRowPageMutationError::Admission(format!(
                                "table {} column count does not fit u32",
                                schema.name
                            ))
                        })?,
                    )
                    .ok_or_else(|| {
                        RelationalRowPageMutationError::Admission(format!(
                            "table {} has no columns",
                            schema.name
                        ))
                    })?,
                    next_page_id: report.next_page_id,
                    dirty_pages: pages,
                    deleted_page_ids: Vec::new(),
                })
            })
            .collect()
    }

    /// Packs one table's complete current rows as a replacement of its base
    /// row-page table (#1593). Page ids continue from `next_page_id`, the
    /// base table's allocator, so no id of a pinned base root is reused. The
    /// bootstrap admits `config`'s dirty-page and encoded dirty-byte limits.
    pub fn row_page_table_replacement_delta(
        &self,
        table: &str,
        generation: u64,
        source_commit_epoch: u64,
        next_page_id: NonZeroU64,
        config: RelationalRowPagePublicationConfig,
    ) -> Result<RelationalRowPageTableDelta, RelationalRowPageMutationError> {
        self.require_materialized_rows("relational row-page table replacement")
            .map_err(|error| RelationalRowPageMutationError::Admission(error.to_string()))?;
        let schema = self.table_schema(table).ok_or_else(|| {
            RelationalRowPageMutationError::Corrupt(format!(
                "replaced row-page table {table} is missing from the relational state"
            ))
        })?;
        let schema_digest = self
            .table_schema_digest(table)
            .map_err(|error| RelationalRowPageMutationError::Corrupt(error.to_string()))?
            .ok_or_else(|| {
                RelationalRowPageMutationError::Corrupt(format!(
                    "replaced row-page table {table} has no schema digest"
                ))
            })?;
        let mut bootstrap = RelationalRowPageBootstrap::new(
            generation,
            source_commit_epoch,
            schema_digest,
            schema.columns.len(),
            next_page_id,
            config,
        )?;
        let mut pages = Vec::new();
        for (primary_key, row) in self.rows(table) {
            bootstrap.push(
                RelationalRowPageEntry {
                    primary_key: primary_key.clone(),
                    row: row.clone(),
                },
                |page| {
                    pages.push(page);
                    Ok(())
                },
            )?;
        }
        let report = bootstrap.finish(|page| {
            pages.push(page);
            Ok(())
        })?;
        Ok(RelationalRowPageTableDelta {
            last_row_id: self.last_row_id(table),
            table: table.to_string(),
            schema: Some(schema.clone()),
            schema_digest,
            column_count: NonZeroU32::new(u32::try_from(schema.columns.len()).map_err(|_| {
                RelationalRowPageMutationError::Admission(format!(
                    "table {table} column count does not fit u32"
                ))
            })?)
            .ok_or_else(|| {
                RelationalRowPageMutationError::Admission(format!("table {table} has no columns"))
            })?,
            next_page_id: report.next_page_id,
            dirty_pages: pages,
            deleted_page_ids: Vec::new(),
            replaces_base: true,
        })
    }

    pub fn row_count(&self, table: &str) -> usize {
        if !self.materialized_rows_resident {
            return self.detached_row_counts.get(table).copied().unwrap_or(0);
        }
        self.segments
            .get(table)
            .map_or(0, |segment| segment.rows.len())
    }

    pub fn total_row_count(&self) -> usize {
        if !self.materialized_rows_resident {
            return self.detached_total_row_count;
        }
        self.segments
            .values()
            .map(|segment| segment.rows.len())
            .sum()
    }

    pub fn estimated_checkpoint_bytes(&self) -> u64 {
        let row_bytes = if self.materialized_rows_resident {
            self.estimated_materialized_row_bytes()
        } else {
            self.detached_row_bytes
        };
        let overflow_bytes = self
            .overflow_segments
            .values()
            .fold(0u64, |bytes, segment| {
                bytes.saturating_add(match segment {
                    RelationalOverflowSegment::Inline(value) => value.len() as u64,
                    RelationalOverflowSegment::CheckpointInline(value) => value.len() as u64,
                    RelationalOverflowSegment::FileRange { range, .. } => range.length.get(),
                })
            });
        row_bytes.saturating_add(overflow_bytes)
    }

    /// The resident maps maintain exact totals, so cancellation points are
    /// needed only per table and overflow segment, never per resident cell.
    #[doc(hidden)]
    pub fn estimated_checkpoint_admission_bytes_with_visit<E>(
        &self,
        visit: &mut impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<(u64, u64), E> {
        let mut resident_rows = 0u64;
        if self.materialized_rows_resident {
            for segment in self.segments.values() {
                visit()?;
                let bytes = u64::try_from(segment.rows.entry_bytes()).unwrap_or(u64::MAX);
                resident_rows = resident_rows.saturating_add(bytes);
            }
        }
        let mut checkpoint = if self.materialized_rows_resident {
            resident_rows
        } else {
            self.detached_row_bytes
        };
        for segment in self.overflow_segments.values() {
            visit()?;
            checkpoint = checkpoint.saturating_add(match segment {
                RelationalOverflowSegment::Inline(value) => value.len() as u64,
                RelationalOverflowSegment::CheckpointInline(value) => value.len() as u64,
                RelationalOverflowSegment::FileRange { range, .. } => range.length.get(),
            });
        }
        Ok((resident_rows, checkpoint))
    }

    pub fn index_lookup(
        &self,
        table: &str,
        index: &str,
        key: &RelationalKey,
    ) -> Option<RelationalIndexPosting<'_>> {
        let postings = self.segments.get(table)?.read_index(index)?;
        if self.table_schema(table)?.indexes.iter().any(|definition| {
            definition.name == index
                && !definition.included_columns.is_empty()
                && key.0.len() == definition.columns.len()
        }) {
            return postings.logical_posting(key);
        }
        postings
            .get(key)
            .map(|postings| RelationalIndexPosting(RelationalIndexPostingSource::Exact(postings)))
    }

    pub fn index_prefix_cardinality(
        &self,
        table: &str,
        index: &str,
        prefix: &RelationalKey,
    ) -> Option<usize> {
        Some(
            self.segments
                .get(table)?
                .read_index(index)?
                .prefix_cardinality(prefix),
        )
    }

    pub fn index_prefix_cardinality_at_most(
        &self,
        table: &str,
        index: &str,
        prefix: &RelationalKey,
        max_count: usize,
    ) -> Option<usize> {
        Some(
            self.segments
                .get(table)?
                .read_index(index)?
                .prefix_cardinality_at_most(prefix, max_count),
        )
    }

    pub fn index_prefix_lookup<'a>(
        &'a self,
        table: &str,
        index: &str,
        prefix: &RelationalKey,
        max_keys: usize,
    ) -> Option<Vec<&'a RelationalKey>> {
        Some(
            self.segments
                .get(table)?
                .read_index(index)?
                .prefix_primary_keys(prefix, max_keys),
        )
    }

    /// Visits rows selected by a leading index-key prefix without first
    /// materializing the complete posting list.
    ///
    /// Returning `false` from `visit` stops the scan. `None` means that the
    /// table or materialized index does not exist.
    pub fn visit_index_prefix_rows<'a>(
        &'a self,
        table: &str,
        index: &str,
        prefix: &RelationalKey,
        mut visit: impl FnMut(&'a RelationalKey, &'a RelationalRow) -> bool,
    ) -> Option<()> {
        let segment = self.segments.get(table)?;
        let index = segment.read_index(index)?;
        index.visit_prefix(prefix, |postings| {
            for primary_key in postings.iter() {
                let row = segment
                    .rows
                    .get(primary_key)
                    .expect("materialized relational index points to an existing row");
                if !visit(primary_key, row) {
                    return false;
                }
            }
            true
        });
        Some(())
    }

    /// Visits ordered `(index_key, primary_key)` entries selected by a leading
    /// index-key prefix without materializing the posting list.
    ///
    /// The callback observes index order first and primary-key order within
    /// equal index keys. Returning `false` stops the scan.
    pub fn visit_index_prefix_entries<'a>(
        &'a self,
        table: &str,
        index: &str,
        prefix: &RelationalKey,
        mut visit: impl FnMut(&'a RelationalKey, &'a RelationalKey) -> bool,
    ) -> Option<()> {
        let segment = self.segments.get(table)?;
        let index = segment.read_index(index)?;
        index.visit_prefix_entries(prefix, |index_key, primary_key| {
            visit(index_key, primary_key)
        });
        Some(())
    }

    /// Visits an exclusive ordered index range without materializing postings.
    pub fn index_range_cardinality_at_most(
        &self,
        table: &str,
        index: &str,
        scan: &RelationalIndexRangeScan,
        max_count: usize,
    ) -> Option<usize> {
        let index = self.segments.get(table)?.read_index(index)?;
        let mut count = 0usize;
        if max_count != 0 {
            index.visit_range_entries(scan, |_, _| {
                count += 1;
                count < max_count
            });
        }
        Some(count)
    }

    pub fn visit_index_range_entries<'a>(
        &'a self,
        table: &str,
        index: &str,
        scan: &RelationalIndexRangeScan,
        visit: impl FnMut(&'a RelationalKey, &'a RelationalKey) -> bool,
    ) -> Option<()> {
        let segment = self.segments.get(table)?;
        let index = segment.read_index(index)?;
        index.visit_range_entries(scan, visit);
        Some(())
    }

    pub fn hydrate_row(
        &self,
        table: &str,
        key: &RelationalKey,
        budget: &mut RelationalHydrationBudget,
    ) -> Result<Option<RelationalRow>, RelationalError> {
        self.hydrate_row_with_context(table, key, budget, None)
    }

    pub fn hydrate_row_with_context(
        &self,
        table: &str,
        key: &RelationalKey,
        budget: &mut RelationalHydrationBudget,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Option<RelationalRow>, RelationalError> {
        let Some(row) = self.row(table, key) else {
            return Ok(None);
        };
        overflow::hydrate_row(self, row, budget, task_context).map(Some)
    }

    /// Resolves overflow references in a row read from an unpublished recovery
    /// delta. Unlike `hydrate_row_with_context`, the row is intentionally not
    /// required to reside in this metadata-only state.
    pub fn hydrate_sparse_recovery_row_with_context(
        &self,
        row: &RelationalRow,
        budget: &mut RelationalHydrationBudget,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<RelationalRow, RelationalError> {
        if self.materialized_rows_resident || !self.canonical_row_metadata_only {
            return Err(RelationalError::Admission(
                "sparse recovery row hydration requires canonical metadata-only state".to_string(),
            ));
        }
        overflow::hydrate_row(self, row, budget, task_context)
    }

    pub(crate) fn hydrate_owned_sparse_recovery_row_with_context(
        &self,
        row: RelationalRow,
        budget: &mut RelationalHydrationBudget,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<RelationalRow, RelationalError> {
        if self.materialized_rows_resident || !self.canonical_row_metadata_only {
            return Err(RelationalError::Admission(
                "sparse recovery row hydration requires canonical metadata-only state".to_string(),
            ));
        }
        overflow::hydrate_owned_row(self, row, budget, task_context, allocations)
    }

    /// Resolves only overflow references retained by one projected row.
    ///
    /// Every reference must still match the row pinned in this state. Budget
    /// publication is atomic, so admission or corruption leaves the caller's
    /// counters unchanged.
    pub fn hydrate_projected_row_with_context(
        &self,
        table: &str,
        row: &mut RelationalProjectedRow,
        budget: &mut RelationalHydrationBudget,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<(), RelationalError> {
        overflow::hydrate_projected_row(self, table, row, budget, task_context)
    }

    /// Resolves only the listed projected fields while preserving other
    /// overflow values as validated metadata references.
    ///
    /// This supports operators such as `OCTET_LENGTH` that can answer from the
    /// reference metadata without reading or decompressing the payload. Every
    /// retained reference is still checked against the schema, canonical row,
    /// and reachable overflow closure.
    pub fn hydrate_projected_row_fields_with_context(
        &self,
        table: &str,
        row: &mut RelationalProjectedRow,
        required_fields: &[usize],
        budget: &mut RelationalHydrationBudget,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<(), RelationalError> {
        overflow::hydrate_projected_row_fields(
            self,
            table,
            row,
            Some(required_fields),
            budget,
            task_context,
        )
    }

    pub fn overflow_segment_count(&self) -> usize {
        self.overflow_segments.len()
    }

    pub fn file_backed_overflow_segment_count(&self) -> usize {
        self.overflow_segments
            .values()
            .filter(|segment| segment.is_file_backed())
            .count()
    }

    /// Returns the newly encoded envelope for an exact closure reference.
    /// References backed by the pinned checkpoint intentionally return
    /// `None`; the overflow publisher resolves those from the base descriptor
    /// stream and copies at most one encoded envelope at a time without
    /// hydration.
    pub fn inline_overflow_envelope(&self, reference: &RelationalOverflowRef) -> Option<Arc<[u8]>> {
        match self.overflow_segments.get(&reference.digest) {
            Some(RelationalOverflowSegment::Inline(encoded)) => Some(Arc::clone(encoded)),
            // The ordinary API returns a fresh host-owned copy; controlled
            // publishers use CheckpointWrite and preserve admitted ownership.
            Some(RelationalOverflowSegment::CheckpointInline(encoded)) => {
                Some(Arc::from(encoded.as_ref()))
            }
            Some(RelationalOverflowSegment::FileRange { .. }) | None => None,
        }
    }

    /// Returns an inline extent while retaining its encoded allocation ownership.
    #[doc(hidden)]
    pub fn inline_overflow_extent_input(
        &self,
        reference: &RelationalOverflowRef,
    ) -> Option<RelationalOverflowExtentInput> {
        match self.overflow_segments.get(&reference.digest) {
            Some(RelationalOverflowSegment::Inline(encoded)) => {
                Some(RelationalOverflowExtentInput::Write {
                    reference: *reference,
                    encoded: Arc::clone(encoded),
                })
            }
            Some(RelationalOverflowSegment::CheckpointInline(encoded)) => {
                Some(RelationalOverflowExtentInput::CheckpointWrite {
                    reference: *reference,
                    encoded: encoded.clone(),
                })
            }
            Some(RelationalOverflowSegment::FileRange { .. }) | None => None,
        }
    }

    /// Derives the exact overflow closure for one canonical checkpoint.
    /// Inline envelopes retain their existing `Arc`; file-backed envelopes are
    /// reused from the checkpoint-selected base generation. Materializing a
    /// file-backed envelope is allowed only for the first generation and is
    /// bounded independently from the resident state.
    pub fn overflow_generation_inputs(
        &self,
        has_base_generation: bool,
        max_materialized_bytes: usize,
    ) -> Result<Vec<RelationalOverflowExtentInput>, RelationalError> {
        self.require_materialized_rows("relational overflow checkpoint")?;
        let mut references = BTreeMap::new();
        for row in self
            .segments
            .values()
            .flat_map(|segment| segment.rows.values())
        {
            for value in row.values.iter() {
                let RelationalValue::Overflow(reference) = value else {
                    continue;
                };
                if let Some(previous) = references.insert(reference.digest, *reference)
                    && previous != *reference
                {
                    return Err(RelationalError::Corruption(format!(
                        "overflow digest {} has conflicting reference metadata",
                        reference.digest
                    )));
                }
            }
        }
        if references.len() != self.overflow_segments.len()
            || references
                .keys()
                .any(|digest| !self.overflow_segments.contains_key(digest))
        {
            return Err(RelationalError::Corruption(
                "relational overflow segments do not match the reachable row closure".to_string(),
            ));
        }

        let mut materialized_bytes = 0usize;
        references
            .into_iter()
            .map(|(digest, reference)| {
                let segment = self.overflow_segments.get(&digest).ok_or_else(|| {
                    RelationalError::Corruption(format!(
                        "missing overflow segment for reachable digest {digest}"
                    ))
                })?;
                match segment {
                    RelationalOverflowSegment::Inline(encoded) => {
                        Ok(RelationalOverflowExtentInput::Write {
                            reference,
                            encoded: Arc::clone(encoded),
                        })
                    }
                    RelationalOverflowSegment::CheckpointInline(encoded) => Ok(RelationalOverflowExtentInput::CheckpointWrite { reference, encoded: encoded.clone() }),
                    RelationalOverflowSegment::FileRange { .. } if has_base_generation => {
                        Ok(RelationalOverflowExtentInput::Reuse(reference))
                    }
                    RelationalOverflowSegment::FileRange { .. } => {
                        let encoded = segment.read()?;
                        materialized_bytes = materialized_bytes
                            .checked_add(encoded.len())
                            .ok_or_else(|| {
                                RelationalError::Admission(
                                    "checkpoint overflow materialization byte count overflow"
                                        .to_string(),
                                )
                            })?;
                        if materialized_bytes > max_materialized_bytes {
                            return Err(RelationalError::Admission(format!(
                                "checkpoint overflow materialization uses {materialized_bytes} bytes, exceeding limit {max_materialized_bytes}"
                            )));
                        }
                        // Publication owns a detached envelope under the
                        // materialization budget above. Ordinary hydration keeps
                        // the tracked read handle and does not copy cached bytes.
                        let encoded = Arc::from(encoded.as_ref());
                        Ok(RelationalOverflowExtentInput::Write { reference, encoded })
                    }
                }
            })
            .collect()
    }

    /// Returns a copy whose overflow segments read the extents published in
    /// `overflow`, or `None` when every segment already does.
    ///
    /// A checkpoint whose rows are carried by row-page and overflow roots no
    /// longer writes the legacy full-row file whose ranges used to back
    /// checkpointed overflow values (#1737). Inline values and ranges into a
    /// legacy full-row file are rebound to the published root so resident
    /// memory and reclamation behave as they did when the state was decoded
    /// from that file. Root-backed segments keep their physical extents across
    /// later checkpoints, which reuse them.
    pub fn with_overflow_segments_bound_to_root(
        &self,
        directory: &std::path::Path,
        overflow: &RelationalOverflowRootReader,
    ) -> Result<Option<Self>, RelationalError> {
        let pending = self
            .overflow_segments
            .iter()
            .filter(|(_, segment)| !codec::overflow_segment_is_root_backed(segment))
            .map(|(digest, _)| *digest)
            .collect::<BTreeSet<_>>();
        if pending.is_empty() {
            return Ok(None);
        }
        let rebound = codec::overflow_segments_by_digest_from_root(directory, overflow, &pending)?;
        let mut next = self.clone();
        next.overflow_segments.extend(rebound);
        Ok(Some(next))
    }

    #[doc(hidden)]
    pub fn overflow_generation_inputs_with_work_context(
        &self,
        has_base_generation: bool,
        max_materialized_bytes: usize,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<RelationalOverflowInputs, RelationalError> {
        overflow::checkpoint::generation_inputs(
            self,
            has_base_generation,
            max_materialized_bytes,
            work,
        )
    }

    /// Collects only overflow references carried by bounded dirty row pages.
    ///
    /// The caller must publish these inputs with base retention enabled. A
    /// reference absent from this metadata-only state is expected to resolve
    /// from the pinned base generation; newly encoded values remain available
    /// in the sparse state's inline overflow map.
    pub fn overflow_delta_generation_inputs(
        &self,
        deltas: &[RelationalRowPageTableDelta],
    ) -> Result<Vec<RelationalOverflowExtentInput>, RelationalError> {
        self.require_sparse_workspace_source("relational overflow delta checkpoint")?;
        let mut references = BTreeMap::new();
        for row in deltas
            .iter()
            .flat_map(|delta| delta.dirty_pages.iter())
            .flat_map(|page| page.rows.iter())
        {
            for value in row.row.values.iter() {
                let RelationalValue::Overflow(reference) = value else {
                    continue;
                };
                if let Some(previous) = references.insert(reference.digest, *reference)
                    && previous != *reference
                {
                    return Err(RelationalError::Corruption(format!(
                        "overflow digest {} has conflicting reference metadata",
                        reference.digest
                    )));
                }
            }
        }
        references
            .into_iter()
            .map(
                |(digest, reference)| match self.overflow_segments.get(&digest) {
                    Some(RelationalOverflowSegment::Inline(encoded)) => {
                        Ok(RelationalOverflowExtentInput::Write {
                            reference,
                            encoded: Arc::clone(encoded),
                        })
                    }
                    Some(RelationalOverflowSegment::CheckpointInline(encoded)) => {
                        Ok(RelationalOverflowExtentInput::CheckpointWrite {
                            reference,
                            encoded: encoded.clone(),
                        })
                    }
                    Some(RelationalOverflowSegment::FileRange { .. }) | None => {
                        Ok(RelationalOverflowExtentInput::Reuse(reference))
                    }
                },
            )
            .collect()
    }

    #[doc(hidden)]
    pub fn overflow_delta_generation_inputs_with_work_context(
        &self,
        deltas: &[RelationalRowPageTableDelta],
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<RelationalOverflowInputs, RelationalError> {
        overflow::checkpoint::delta_inputs(self, deltas, work)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalInsertMode {
    Error,
    Replace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalComparisonOp {
    Eq,
    NotEq,
    Lt,
    Lte,
    Gt,
    Gte,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowComparisonField {
    pub equality: RelationalPredicate,
    pub ordering: Option<RelationalPredicate>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalPredicate {
    NumericCompare {
        left: RelationalNumericExpression,
        op: RelationalComparisonOp,
        right: RelationalNumericExpression,
    },
    NumericIsNull {
        expression: RelationalNumericExpression,
        negated: bool,
    },
    RowCompare {
        fields: Vec<RelationalRowComparisonField>,
        op: RelationalComparisonOp,
    },
    And(Box<RelationalPredicate>, Box<RelationalPredicate>),
    Or(Box<RelationalPredicate>, Box<RelationalPredicate>),
    Not(Box<RelationalPredicate>),
    Compare {
        column: String,
        op: RelationalComparisonOp,
        value: RelationalValue,
    },
    IsNull {
        column: String,
        negated: bool,
    },
}

/// Every matching row must have this complete key. Residual predicates remain
/// on the write and are evaluated normally against the hydrated row.
fn mutation_primary_key(
    schema: &RelationalTableSchema,
    predicate: &RelationalPredicate,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<Option<RelationalKey>, RelationalError> {
    if schema.primary_key.is_empty()
        || schema
            .primary_key
            .iter()
            .any(|column| mutation_equality(predicate, column).is_none())
    {
        return Ok(None);
    }
    collect_results_with_allocations(
        schema.primary_key.iter().map(|column| {
            let value =
                mutation_equality(predicate, column).expect("complete primary key checked above");
            match allocations {
                Some(context) => value.as_ref().to_owned_value_with_allocations(context),
                None => Ok(value.clone()),
            }
        }),
        schema.primary_key.len(),
        allocations,
    )
    .map(|values| Some(RelationalKey(values)))
}

const SMALL_PK_REF_COLS: usize = 4;

enum SecondaryIndexLookup<'a> {
    Prefix {
        index: std::borrow::Cow<'a, str>,
        prefix: RelationalKey,
    },
    Range {
        index: std::borrow::Cow<'a, str>,
        scan: RelationalIndexRangeScan,
    },
}

fn copy_index_key<'a>(
    values: impl Iterator<Item = &'a RelationalValue>,
    count: usize,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalKey, RelationalError> {
    collect_results_with_allocations(
        values.map(|value| match allocations {
            Some(context) => value.as_ref().to_owned_value_with_allocations(context),
            None => Ok(value.clone()),
        }),
        count,
        allocations,
    )
    .map(RelationalKey)
}

fn bound_equality<'a>(
    predicate: &'a bound_write::BoundPredicate,
    params: &'a bound_write::BoundParams,
    column: &str,
) -> Option<&'a RelationalValue> {
    bound_write::bound_mutation_equality(predicate, params, column)
}

fn bound_visit_comparisons<'a>(
    predicate: &'a bound_write::BoundPredicate,
    params: &'a bound_write::BoundParams,
    column: &str,
    visit: &mut (impl FnMut(RelationalComparisonOp, &'a RelationalValue) + ?Sized),
) {
    match predicate {
        bound_write::BoundPredicate::And(left, right) => {
            bound_visit_comparisons(left, params, column, visit);
            bound_visit_comparisons(right, params, column, visit);
        }
        bound_write::BoundPredicate::CompareConst {
            column: name,
            op,
            value,
        } if name.as_ref() == column && !matches!(value, RelationalValue::Null) => {
            visit(*op, value);
        }
        bound_write::BoundPredicate::CompareParam {
            column: name,
            op,
            slot,
        } if name.as_ref() == column => {
            let value = params.get(*slot);
            if !matches!(value, RelationalValue::Null) {
                visit(*op, value);
            }
        }
        _ => {}
    }
}

fn predicate_visit_comparisons<'a>(
    predicate: &'a RelationalPredicate,
    column: &str,
    visit: &mut (impl FnMut(RelationalComparisonOp, &'a RelationalValue) + ?Sized),
) {
    match predicate {
        RelationalPredicate::And(left, right) => {
            predicate_visit_comparisons(left, column, visit);
            predicate_visit_comparisons(right, column, visit);
        }
        RelationalPredicate::Compare {
            column: name,
            op,
            value,
        } if name == column && !matches!(value, RelationalValue::Null) => visit(*op, value),
        _ => {}
    }
}

/// Selects the strongest sound non-primary, non-partial index matching `eq` /
/// `visit_cmp`. Unique indexes require complete non-null equality because SQL
/// unique indexes omit rows containing `NULL` in any indexed column.
fn select_secondary_index_with<'a, 'p>(
    schema: &'a RelationalTableSchema,
    segment: Option<&RelationalTableSegment>,
    eq: impl Fn(&str) -> Option<&'p RelationalValue>,
    visit_cmp: impl Fn(&str, &mut dyn FnMut(RelationalComparisonOp, &'p RelationalValue)),
    allocations: Option<&crate::background::CheckpointDecodeContext>,
    prefix_only: bool,
) -> Result<Option<SecondaryIndexLookup<'a>>, RelationalError> {
    struct Candidate<'a, 'p> {
        rank: (u8, usize, bool, u8, usize),
        name: std::borrow::Cow<'a, str>,
        columns: &'a [String],
        prefix_len: usize,
        lower: Option<(&'p RelationalValue, bool)>,
        upper: Option<(&'p RelationalValue, bool)>,
    }

    let mut best: Option<Candidate<'a, 'p>> = None;
    let mut consider = |name: std::borrow::Cow<'a, str>,
                        columns: &'a [String],
                        is_unique: bool,
                        has_predicate: bool,
                        included_len: usize| {
        if has_predicate || columns.is_empty() {
            return;
        }
        if let Some(segment) = segment
            && !segment.indexes.contains_key(name.as_ref())
        {
            return;
        }
        let prefix_len = columns
            .iter()
            .take_while(|column| eq(column.as_str()).is_some())
            .count();
        if is_unique && prefix_len < columns.len() {
            return;
        }
        let mut lower: Option<(&'p RelationalValue, bool)> = None;
        let mut upper: Option<(&'p RelationalValue, bool)> = None;
        if !prefix_only
            && !is_unique
            && let Some(column) = columns.get(prefix_len)
        {
            visit_cmp(column.as_str(), &mut |op, value| match op {
                RelationalComparisonOp::Gt | RelationalComparisonOp::Gte => {
                    let inclusive = op == RelationalComparisonOp::Gte;
                    if lower.is_none_or(|(old, old_inc)| {
                        value > old || (value == old && !inclusive && old_inc)
                    }) {
                        lower = Some((value, inclusive));
                    }
                }
                RelationalComparisonOp::Lt | RelationalComparisonOp::Lte => {
                    let inclusive = op == RelationalComparisonOp::Lte;
                    if upper.is_none_or(|(old, old_inc)| {
                        value < old || (value == old && !inclusive && old_inc)
                    }) {
                        upper = Some((value, inclusive));
                    }
                }
                _ => {}
            });
        }
        let has_bounds = lower.is_some() || upper.is_some();
        if prefix_len == 0 && !has_bounds {
            return;
        }
        let tier = if is_unique && prefix_len == columns.len() {
            3
        } else if prefix_len == columns.len() {
            2
        } else if prefix_len >= 1 {
            1
        } else {
            0
        };
        let bound_count = u8::from(lower.is_some()) + u8::from(upper.is_some());
        let rank = (
            tier,
            prefix_len,
            has_bounds,
            bound_count,
            usize::MAX - included_len,
        );
        if best.as_ref().is_none_or(|current| rank > current.rank) {
            best = Some(Candidate {
                rank,
                name,
                columns,
                prefix_len,
                lower,
                upper,
            });
        }
    };

    for index in &schema.indexes {
        consider(
            std::borrow::Cow::Borrowed(index.name.as_str()),
            &index.columns,
            index.unique,
            index.predicate.is_some(),
            index.included_columns.len(),
        );
    }
    for (ordinal, columns) in schema.unique_constraints.iter().enumerate() {
        if !columns.is_empty() && columns.iter().all(|column| eq(column.as_str()).is_some()) {
            let name = relational_unique_index_name(ordinal);
            consider(std::borrow::Cow::Owned(name), columns, true, false, 0);
        }
    }
    for (ordinal, fk) in schema.foreign_keys.iter().enumerate() {
        if !fk.columns.is_empty() {
            let has_eq = eq(fk.columns[0].as_str()).is_some();
            let mut has_cmp = false;
            if !has_eq && !prefix_only {
                visit_cmp(fk.columns[0].as_str(), &mut |op, _| {
                    if matches!(
                        op,
                        RelationalComparisonOp::Gt
                            | RelationalComparisonOp::Gte
                            | RelationalComparisonOp::Lt
                            | RelationalComparisonOp::Lte
                    ) {
                        has_cmp = true;
                    }
                });
            }
            if has_eq || has_cmp {
                let name = relational_foreign_key_index_name(ordinal);
                consider(std::borrow::Cow::Owned(name), &fk.columns, false, false, 0);
            }
        }
    }

    let Some(candidate) = best else {
        return Ok(None);
    };
    let prefix = copy_index_key(
        candidate.columns[..candidate.prefix_len]
            .iter()
            .map(|column| eq(column.as_str()).expect("proven equality prefix")),
        candidate.prefix_len,
        allocations,
    )?;
    if candidate.lower.is_none() && candidate.upper.is_none() {
        return Ok(Some(SecondaryIndexLookup::Prefix {
            index: candidate.name,
            prefix,
        }));
    }
    let empty = match (candidate.lower, candidate.upper) {
        (Some((lo, lo_inc)), Some((hi, hi_inc))) => lo > hi || (lo == hi && !(lo_inc && hi_inc)),
        _ => false,
    };
    let lower = match candidate.lower {
        Some((value, inclusive)) => Some(RelationalIndexBound {
            key: copy_index_key(
                candidate.columns[..candidate.prefix_len]
                    .iter()
                    .map(|column| eq(column.as_str()).expect("proven equality prefix"))
                    .chain(std::iter::once(value)),
                candidate.prefix_len + 1,
                allocations,
            )?,
            inclusive,
        }),
        None => None,
    };
    let upper = match candidate.upper {
        Some((value, inclusive)) => Some(RelationalIndexBound {
            key: copy_index_key(
                candidate.columns[..candidate.prefix_len]
                    .iter()
                    .map(|column| eq(column.as_str()).expect("proven equality prefix"))
                    .chain(std::iter::once(value)),
                candidate.prefix_len + 1,
                allocations,
            )?,
            inclusive,
        }),
        None => None,
    };
    Ok(Some(SecondaryIndexLookup::Range {
        index: candidate.name,
        scan: RelationalIndexRangeScan {
            prefix,
            bounds: Some(Box::new(RelationalIndexBounds {
                lower,
                upper,
                empty,
            })),
            exclusive_bound: None,
            direction: RelationalIndexScanDirection::Forward,
        },
    }))
}

fn select_secondary_index_lookup<'a>(
    schema: &'a RelationalTableSchema,
    segment: Option<&RelationalTableSegment>,
    predicate: &RelationalPredicate,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
    prefix_only: bool,
) -> Result<Option<SecondaryIndexLookup<'a>>, RelationalError> {
    select_secondary_index_with(
        schema,
        segment,
        |column| mutation_equality(predicate, column),
        |column, visit| predicate_visit_comparisons(predicate, column, visit),
        allocations,
        prefix_only,
    )
}

fn select_bound_secondary_index_lookup<'a>(
    schema: &'a RelationalTableSchema,
    segment: Option<&RelationalTableSegment>,
    predicate: &bound_write::BoundPredicate,
    params: &bound_write::BoundParams,
) -> Result<Option<SecondaryIndexLookup<'a>>, RelationalError> {
    select_secondary_index_with(
        schema,
        segment,
        |column| bound_equality(predicate, params, column),
        |column, visit| bound_visit_comparisons(predicate, params, column, visit),
        None,
        false,
    )
}

fn visit_secondary_index_rows<'a>(
    segment: &'a RelationalTableSegment,
    lookup: SecondaryIndexLookup<'_>,
    mut visit: impl FnMut(&'a RelationalKey, &'a RelationalRow) -> Result<bool, RelationalError>,
) -> Result<(), RelationalError> {
    let mut error: Option<RelationalError> = None;
    let mut stopped = false;
    match lookup {
        SecondaryIndexLookup::Prefix { index, prefix } => {
            if let Some(index_pages) = segment.read_index(index.as_ref()) {
                index_pages.visit_prefix_entries(&prefix, |_, primary_key| {
                    if stopped {
                        return false;
                    }
                    let Some((key, row)) = segment.rows.get_key_value(primary_key) else {
                        return true;
                    };
                    match visit(key, row) {
                        Ok(true) => true,
                        Ok(false) => {
                            stopped = true;
                            false
                        }
                        Err(err) => {
                            error = Some(err);
                            stopped = true;
                            false
                        }
                    }
                });
            }
        }
        SecondaryIndexLookup::Range { index, scan } => {
            if let Some(index_pages) = segment.read_index(index.as_ref()) {
                index_pages.visit_range_entries(&scan, |_, primary_key| {
                    if stopped {
                        return false;
                    }
                    let Some((key, row)) = segment.rows.get_key_value(primary_key) else {
                        return true;
                    };
                    match visit(key, row) {
                        Ok(true) => true,
                        Ok(false) => {
                            stopped = true;
                            false
                        }
                        Err(err) => {
                            error = Some(err);
                            stopped = true;
                            false
                        }
                    }
                });
            }
        }
    }
    if let Some(err) = error {
        return Err(err);
    }
    Ok(())
}

fn visit_mutation_candidate_rows<'a>(
    segment: &'a RelationalTableSegment,
    schema: &RelationalTableSchema,
    predicate: &RelationalPredicate,
    primary_key_lookup: bool,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
    mut visit: impl FnMut(&'a RelationalKey, &'a RelationalRow) -> Result<bool, RelationalError>,
) -> Result<(), RelationalError> {
    if primary_key_lookup {
        if allocations.is_none()
            && !schema.primary_key.is_empty()
            && schema.primary_key.len() <= SMALL_PK_REF_COLS
        {
            let mut refs = [&RelationalValue::Null; SMALL_PK_REF_COLS];
            let mut complete = true;
            for (slot, column) in refs[..schema.primary_key.len()]
                .iter_mut()
                .zip(schema.primary_key.iter())
            {
                if let Some(value) = mutation_equality(predicate, column) {
                    *slot = value;
                } else {
                    complete = false;
                    break;
                }
            }
            if complete {
                match segment
                    .rows
                    .get_key_value_by_refs(&refs[..schema.primary_key.len()])
                {
                    resident_rows::RowRefLookup::Found(key, row) => {
                        let _ = visit(key, row)?;
                        return Ok(());
                    }
                    resident_rows::RowRefLookup::Missing => return Ok(()),
                    resident_rows::RowRefLookup::NeedsOwnedKey => {
                        if let Some(key) = mutation_primary_key(schema, predicate, allocations)? {
                            if let Some((k, r)) = segment.rows.get_key_value(&key) {
                                let _ = visit(k, r)?;
                            }
                            return Ok(());
                        }
                    }
                }
            }
        } else if let Some(key) = mutation_primary_key(schema, predicate, allocations)? {
            if let Some((k, r)) = segment.rows.get_key_value(&key) {
                let _ = visit(k, r)?;
            }
            return Ok(());
        }
        if let Some(range) = mutation_primary_key_range(schema, predicate, allocations)? {
            for (key, row) in segment.rows.range(Some(range)) {
                if !visit(key, row)? {
                    break;
                }
            }
            return Ok(());
        }
        if let Some(lookup) =
            select_secondary_index_lookup(schema, Some(segment), predicate, allocations, false)?
        {
            return visit_secondary_index_rows(segment, lookup, visit);
        }
    }
    for (key, row) in segment.rows.range(None) {
        if !visit(key, row)? {
            break;
        }
    }
    Ok(())
}

fn source_uses_primary_key_predicate_lookup(
    state: &RelationalState,
    source: &RelationalWriteSource<'_>,
    index_mode: TransactionIndexMode,
    checkpoint_access: Option<&RelationalReplayAccessSet>,
) -> bool {
    match index_mode {
        TransactionIndexMode::Materialized => true,
        TransactionIndexMode::Authoritative | TransactionIndexMode::AuthoritativeBaseDryRun => {
            false
        }
        TransactionIndexMode::AuthoritativeRecovery => checkpoint_access.is_some_and(|access| {
            state.segments.iter().any(|(table, segment)| {
                source.targets_table_for_where(table.as_ref())
                    && segment.rows.iter().any(|(key, _)| {
                        access
                            .entries()
                            .binary_search_by(|entry| {
                                entry
                                    .table
                                    .as_str()
                                    .cmp(table.as_ref())
                                    .then_with(|| entry.primary_key.cmp(key))
                            })
                            .is_err()
                    })
            })
        }),
    }
}

fn visit_bound_mutation_candidate_rows<'a>(
    segment: &'a RelationalTableSegment,
    schema: &RelationalTableSchema,
    predicate: &'a bound_write::BoundPredicate,
    params: &'a bound_write::BoundParams,
    primary_key_lookup: bool,
    mut visit: impl FnMut(&'a RelationalKey, &'a RelationalRow) -> Result<bool, RelationalError>,
) -> Result<(), RelationalError> {
    if primary_key_lookup {
        if !schema.primary_key.is_empty() && schema.primary_key.len() <= SMALL_PK_REF_COLS {
            let mut refs = [&RelationalValue::Null; SMALL_PK_REF_COLS];
            let mut complete = true;
            for (slot, column) in refs[..schema.primary_key.len()]
                .iter_mut()
                .zip(schema.primary_key.iter())
            {
                if let Some(value) = bound_write::bound_mutation_equality(predicate, params, column)
                {
                    *slot = value;
                } else {
                    complete = false;
                    break;
                }
            }
            if complete {
                match segment
                    .rows
                    .get_key_value_by_refs(&refs[..schema.primary_key.len()])
                {
                    resident_rows::RowRefLookup::Found(key, row) => {
                        let _ = visit(key, row)?;
                        return Ok(());
                    }
                    resident_rows::RowRefLookup::Missing => return Ok(()),
                    resident_rows::RowRefLookup::NeedsOwnedKey => {
                        let owned = schema
                            .primary_key
                            .iter()
                            .map(|column| {
                                bound_write::bound_mutation_equality(predicate, params, column)
                                    .expect("complete primary key checked above")
                                    .clone()
                            })
                            .collect::<Vec<_>>();
                        let key = RelationalKey(owned);
                        if let Some((k, r)) = segment.rows.get_key_value(&key) {
                            let _ = visit(k, r)?;
                        }
                        return Ok(());
                    }
                }
            }
        } else if !schema.primary_key.is_empty()
            && schema.primary_key.iter().all(|column| {
                bound_write::bound_mutation_equality(predicate, params, column).is_some()
            })
        {
            let owned = schema
                .primary_key
                .iter()
                .map(|column| {
                    bound_write::bound_mutation_equality(predicate, params, column)
                        .expect("complete primary key checked above")
                        .clone()
                })
                .collect::<Vec<_>>();
            let key = RelationalKey(owned);
            if let Some((k, r)) = segment.rows.get_key_value(&key) {
                let _ = visit(k, r)?;
            }
            return Ok(());
        }
        if let Some(lookup) =
            select_bound_secondary_index_lookup(schema, Some(segment), predicate, params)?
        {
            return visit_secondary_index_rows(segment, lookup, visit);
        }
        // A prepared UPDATE can name the parent of a contiguous group of
        // child rows without binding the final component of the key. Keep
        // residual predicate evaluation in the caller, as for owned writes.
        if schema.primary_key.len() > 1 {
            let mut prefix = Vec::new();
            for column in &schema.primary_key {
                let Some(value) = bound_equality(predicate, params, column) else {
                    break;
                };
                let Some(position) = schema.column_position(column) else {
                    break;
                };
                if !schema.columns[position]
                    .scalar_type
                    .same_value_domain(value.scalar_type())
                {
                    break;
                }
                prefix.push(value.clone());
            }
            if !prefix.is_empty() {
                let range =
                    RelationalKeyRange::from_prefix_bounds(RelationalKey(prefix), None, None)?;
                for (key, row) in segment.rows.range(Some(range)) {
                    if !visit(key, row)? {
                        break;
                    }
                }
                return Ok(());
            }
        }
    }
    for (key, row) in segment.rows.range(None) {
        if !visit(key, row)? {
            break;
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalUpsertValue {
    ExcludedColumn(String),
    Value(RelationalValue),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalUpsertAssignment {
    pub column: String,
    pub value: RelationalUpsertValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalUpdateValue {
    Numeric(RelationalNumericExpression),
    Column(String),
    Value(RelationalValue),
    BigIntArithmetic {
        left: RelationalBigIntOperand,
        operator: RelationalBigIntArithmeticOperator,
        right: RelationalBigIntOperand,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalBigIntOperand {
    Column(String),
    Value(RelationalValue),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalBigIntArithmeticOperator {
    Add,
    Subtract,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalUpdateAssignment {
    pub column: String,
    pub value: RelationalUpdateValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalConflictAction {
    DoNothing,
    Update(Vec<RelationalUpsertAssignment>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalWrite {
    CreateTable(RelationalTableSchema),
    CreateSearchIndexDeferred(RelationalTableSchema),
    BackfillSearchIndexChunk {
        table: String,
        max_rows: usize,
        max_work_units: usize,
    },
    DropMaterializedView {
        table: String,
    },
    DropTable {
        table: String,
    },
    DropIndex {
        table: String,
        index: String,
    },
    AddColumn {
        table: String,
        column: RelationalColumnSchema,
    },
    RenameTable {
        table: String,
        new_name: String,
    },
    RenameColumn {
        table: String,
        old_name: String,
        new_name: String,
    },
    DropColumn {
        table: String,
        column: String,
    },
    /// Advances the persisted `next_value` (or marks exhausted with `None`) of
    /// a PostgreSQL `IDENTITY`/`SERIAL` column atomically alongside the `INSERT`
    /// writes that allocated values.
    AdvanceIdentity {
        table: String,
        column: String,
        next_value: Option<i64>,
    },
    CreateIndex {
        table: String,
        index: RelationalIndexSchema,
    },
    Insert {
        table: String,
        rows: Vec<RelationalRow>,
        mode: RelationalInsertMode,
    },
    Upsert {
        table: String,
        rows: Vec<RelationalRow>,
        conflict_columns: Vec<String>,
        action: RelationalConflictAction,
    },
    DeleteByPrimaryKey {
        table: String,
        keys: Vec<RelationalKey>,
    },
    DeleteWhere {
        table: String,
        predicate: RelationalPredicate,
    },
    UpdateWhere {
        table: String,
        assignments: Vec<RelationalUpdateAssignment>,
        predicate: RelationalPredicate,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelationalTransaction {
    pub writes: Vec<RelationalWrite>,
}

impl RelationalTransaction {
    pub fn is_conflict_noop_only(&self) -> bool {
        !self.writes.is_empty()
            && self.writes.iter().all(|write| {
                matches!(
                    write,
                    RelationalWrite::Upsert {
                        action: RelationalConflictAction::DoNothing,
                        ..
                    }
                )
            })
    }

    pub fn changes_schema(&self) -> bool {
        self.writes.iter().any(|write| {
            matches!(
                write,
                RelationalWrite::CreateTable(_)
                    | RelationalWrite::CreateSearchIndexDeferred(_)
                    | RelationalWrite::BackfillSearchIndexChunk { .. }
                    | RelationalWrite::DropMaterializedView { .. }
                    | RelationalWrite::DropTable { .. }
                    | RelationalWrite::DropIndex { .. }
                    | RelationalWrite::AddColumn { .. }
                    | RelationalWrite::RenameTable { .. }
                    | RelationalWrite::RenameColumn { .. }
                    | RelationalWrite::DropColumn { .. }
                    | RelationalWrite::CreateIndex { .. }
            )
        })
    }

    fn changes_index_schema(&self) -> bool {
        self.changes_schema()
    }

    pub fn estimated_mutation_rows(&self) -> usize {
        self.writes
            .iter()
            .map(|write| match write {
                RelationalWrite::Insert { rows, .. } => rows.len(),
                RelationalWrite::Upsert { rows, .. } => rows.len(),
                RelationalWrite::DeleteByPrimaryKey { keys, .. } => keys.len(),
                RelationalWrite::CreateTable(_)
                | RelationalWrite::CreateSearchIndexDeferred(_)
                | RelationalWrite::BackfillSearchIndexChunk { .. }
                | RelationalWrite::AddColumn { .. }
                | RelationalWrite::RenameTable { .. }
                | RelationalWrite::RenameColumn { .. }
                | RelationalWrite::DropColumn { .. }
                | RelationalWrite::CreateIndex { .. }
                | RelationalWrite::DeleteWhere { .. }
                | RelationalWrite::DropMaterializedView { .. }
                | RelationalWrite::DropTable { .. }
                | RelationalWrite::DropIndex { .. }
                | RelationalWrite::AdvanceIdentity { .. }
                | RelationalWrite::UpdateWhere { .. } => 0,
            })
            .sum()
    }

    pub fn estimated_payload_bytes(&self) -> usize {
        self.writes
            .iter()
            .map(|write| match write {
                RelationalWrite::Insert { rows, .. } => rows
                    .iter()
                    .map(RelationalRow::estimated_payload_bytes)
                    .sum(),
                RelationalWrite::Upsert { rows, .. } => rows
                    .iter()
                    .map(RelationalRow::estimated_payload_bytes)
                    .sum(),
                RelationalWrite::DeleteByPrimaryKey { keys, .. } => keys
                    .iter()
                    .flat_map(|key| key.0.iter())
                    .map(RelationalValue::estimated_payload_bytes)
                    .sum(),
                RelationalWrite::CreateTable(_)
                | RelationalWrite::CreateSearchIndexDeferred(_)
                | RelationalWrite::BackfillSearchIndexChunk { .. }
                | RelationalWrite::AddColumn { .. }
                | RelationalWrite::RenameTable { .. }
                | RelationalWrite::RenameColumn { .. }
                | RelationalWrite::DropColumn { .. }
                | RelationalWrite::CreateIndex { .. }
                | RelationalWrite::DeleteWhere { .. }
                | RelationalWrite::DropMaterializedView { .. }
                | RelationalWrite::DropTable { .. }
                | RelationalWrite::DropIndex { .. }
                | RelationalWrite::AdvanceIdentity { .. }
                | RelationalWrite::UpdateWhere { .. } => 0,
            })
            .sum()
    }
}

#[derive(Debug)]
pub struct RelationalStore {
    snapshots: SnapshotCoordinator<RelationalState>,
    limits: RelationalMutationLimits,
    overflow_config: RelationalOverflowConfig,
}

impl RelationalStore {
    pub fn new(limits: RelationalMutationLimits) -> Self {
        Self::with_overflow_config(limits, RelationalOverflowConfig::default())
    }

    pub fn with_overflow_config(
        limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
    ) -> Self {
        Self {
            snapshots: SnapshotCoordinator::new(RelationalState::default()),
            limits,
            overflow_config,
        }
    }

    pub fn snapshot(&self) -> Result<SnapshotReadGuard<RelationalState>, SnapshotCommitError<()>> {
        self.snapshots.read()
    }

    pub fn commit(
        &self,
        transaction: RelationalTransaction,
        make_durable: impl FnOnce(u64, &RelationalState) -> Result<(), RelationalError>,
    ) -> Result<SnapshotReadGuard<RelationalState>, SnapshotCommitError<RelationalError>> {
        self.admit(&transaction)
            .map_err(SnapshotCommitError::Stage)?;
        let overflow_config = self.overflow_config;
        let limits = self.limits;
        self.snapshots.commit(
            move |state, _| apply_transaction(state, transaction, limits, overflow_config),
            make_durable,
        )
    }

    pub fn commit_with_wal(
        &self,
        transaction: RelationalTransaction,
        persist: impl FnOnce(u64, &[u8]) -> Result<(), RelationalError>,
    ) -> Result<SnapshotReadGuard<RelationalState>, SnapshotCommitError<RelationalError>> {
        let durable_transaction = transaction.clone();
        self.commit(transaction, move |epoch, _| {
            let record = encode_relational_wal_batch(epoch, &durable_transaction)?;
            let max_record_bytes = RelationalDecodeLimits::wal().max_record_bytes;
            if record.len() > max_record_bytes {
                return Err(RelationalError::Admission(format!(
                    "relational WAL record contains {} bytes, exceeding max_record_bytes {max_record_bytes}",
                    record.len()
                )));
            }
            persist(epoch, &record)
        })
    }

    pub fn replay_wal_record(
        &self,
        record: &[u8],
        decode_limits: RelationalDecodeLimits,
    ) -> Result<SnapshotReadGuard<RelationalState>, SnapshotCommitError<RelationalError>> {
        let batch = decode_relational_wal_batch(record, decode_limits)
            .map_err(SnapshotCommitError::Stage)?;
        let expected_epoch = batch.epoch;
        let transaction = batch.transaction;
        let overflow_config = self.overflow_config;
        let limits = RelationalMutationLimits::for_recovery();
        self.snapshots.commit(
            move |state, next_epoch| {
                if next_epoch != expected_epoch {
                    return Err(RelationalError::Corruption(format!(
                        "relational WAL epoch gap: expected {next_epoch}, found {expected_epoch}"
                    )));
                }
                apply_transaction(state, transaction, limits, overflow_config)
            },
            |_, _| Ok(()),
        )
    }

    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, RelationalError> {
        let snapshot = self.snapshots.read().map_err(|error| {
            RelationalError::Durability(format!("failed to pin relational snapshot: {error:?}"))
        })?;
        encode_relational_checkpoint(snapshot.epoch(), snapshot.value())
    }

    pub fn from_checkpoint(
        checkpoint: &[u8],
        decode_limits: RelationalDecodeLimits,
        mutation_limits: RelationalMutationLimits,
        overflow_config: RelationalOverflowConfig,
    ) -> Result<Self, RelationalError> {
        let checkpoint = decode_relational_checkpoint(checkpoint, decode_limits)?;
        Ok(Self {
            snapshots: SnapshotCoordinator::new_at_epoch(checkpoint.state, checkpoint.epoch),
            limits: mutation_limits,
            overflow_config,
        })
    }

    fn admit(&self, transaction: &RelationalTransaction) -> Result<(), RelationalError> {
        admit_transaction(transaction, self.limits)
    }
}

impl Default for RelationalStore {
    fn default() -> Self {
        Self::new(RelationalMutationLimits::default())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalError {
    Admission(String),
    /// [`Self::Admission`] for a commit the bounded live overlay or its
    /// capture limits cannot hold. Displays exactly like `Admission`; the
    /// limit is the error source, so `HawDBError::from_storage_error`
    /// reports `LiveOverlayLimitExceeded` (#2057).
    LiveOverlayLimit {
        message: String,
        limit: Box<hawdb_core::error::LiveOverlayLimitError>,
    },
    /// The caller's runtime task was cancelled or passed its deadline.
    Stopped(hawdb_core::RuntimeCancellationReason),
    Schema(String),
    Constraint(String),
    Durability(String),
    FileDescriptors(hawdb_core::error::FileDescriptorError),
    UnsupportedFormat(hawdb_core::error::StorageFormatError),
    Corruption(String),
}

impl fmt::Display for RelationalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Admission(message) | Self::LiveOverlayLimit { message, .. } => {
                write!(formatter, "relational admission failed: {message}")
            }
            Self::Stopped(reason) => write!(formatter, "runtime task stopped: {reason}"),
            Self::Schema(message) => write!(formatter, "relational schema error: {message}"),
            Self::Constraint(message) => {
                write!(formatter, "relational constraint violation: {message}")
            }
            Self::FileDescriptors(error) => fmt::Display::fmt(error, formatter),
            Self::UnsupportedFormat(error) => fmt::Display::fmt(error, formatter),
            Self::Durability(message) => {
                write!(formatter, "relational durability error: {message}")
            }
            Self::Corruption(message) => {
                write!(formatter, "relational corruption: {message}")
            }
        }
    }
}

impl std::error::Error for RelationalError {
    /// Constraint and schema refusals report their typed kind as the source,
    /// so `HawDBError::from_storage_error` keeps it through any wrapper.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::FileDescriptors(error) => Some(error),
            Self::UnsupportedFormat(error) => Some(error),
            // Lets `HawDBError::from_storage_error` report the typed stop.
            Self::Stopped(reason) => Some(reason),
            Self::Constraint(_) => Some(&hawdb_core::RelationalErrorKind::Constraint),
            Self::Schema(_) => Some(&hawdb_core::RelationalErrorKind::Schema),
            Self::LiveOverlayLimit { limit, .. } => Some(limit.as_ref()),
            _ => None,
        }
    }
}

impl RelationalError {
    /// Preserves a checkpoint task stop while converting other work refusals
    /// into relational admission diagnostics.
    pub(crate) fn from_work(error: crate::background::CheckpointWorkError) -> Self {
        match error.stop_reason() {
            Some(reason) => Self::Stopped(reason),
            None => Self::Admission(error.to_string()),
        }
    }

    /// Wraps an engine error raised while admitting relational work; a
    /// stopped runtime task stays a typed `Stopped`.
    pub(crate) fn from_admission(error: hawdb_core::HawDBError) -> Self {
        match error {
            hawdb_core::HawDBError::RuntimeTaskStopped(reason) => Self::Stopped(reason),
            error => Self::Admission(error.to_string()),
        }
    }

    /// Preserves a runtime-task stop while converting live-memory refusals
    /// into relational admission diagnostics.
    pub(crate) fn from_memory(error: hawdb_core::RuntimeMemoryError) -> Self {
        match error {
            hawdb_core::RuntimeMemoryError::Stopped(reason) => Self::Stopped(reason),
            error => Self::Admission(error.to_string()),
        }
    }

    /// The typed kind of a constraint or schema refusal.
    pub const fn kind(&self) -> Option<hawdb_core::RelationalErrorKind> {
        match self {
            Self::Constraint(_) => Some(hawdb_core::RelationalErrorKind::Constraint),
            Self::Schema(_) => Some(hawdb_core::RelationalErrorKind::Schema),
            _ => None,
        }
    }

    pub(crate) fn into_wal_recovery_error(self) -> hawdb_core::HawDBError {
        match self {
            Self::Corruption(message) => hawdb_core::HawDBError::StorageIntegrity(format!(
                "relational WAL corruption: {message}"
            )),
            error => hawdb_core::HawDBError::from_storage_error(error),
        }
    }

    pub(crate) fn from_io(context: &str, error: std::io::Error) -> Self {
        match hawdb_core::error::file_descriptor_error(&error) {
            Some(error) => Self::FileDescriptors(error),
            None => Self::Durability(format!("{context}: {error}")),
        }
    }

    pub(crate) fn corrupt_io(context: &str, error: std::io::Error) -> Self {
        match hawdb_core::error::file_descriptor_error(&error) {
            Some(error) => Self::FileDescriptors(error),
            None => Self::Corruption(format!("{context}: {error}")),
        }
    }
}

pub(crate) fn estimated_pending_mutation_rows(writes: &[PendingRelationalWrite]) -> usize {
    writes
        .iter()
        .map(|entry| match entry {
            PendingRelationalWrite::Write(write) => match write {
                RelationalWrite::Insert { rows, .. } | RelationalWrite::Upsert { rows, .. } => {
                    rows.len()
                }
                RelationalWrite::DeleteByPrimaryKey { keys, .. } => keys.len(),
                _ => 0,
            },
            PendingRelationalWrite::Bound(bound) => bound.estimated_mutation_rows(),
        })
        .sum()
}

pub(crate) fn estimated_pending_payload_bytes(writes: &[PendingRelationalWrite]) -> usize {
    writes
        .iter()
        .map(|entry| match entry {
            PendingRelationalWrite::Write(write) => match write {
                RelationalWrite::Insert { rows, .. } | RelationalWrite::Upsert { rows, .. } => rows
                    .iter()
                    .map(RelationalRow::estimated_payload_bytes)
                    .sum(),
                RelationalWrite::DeleteByPrimaryKey { keys, .. } => keys
                    .iter()
                    .flat_map(|key| key.0.iter())
                    .map(RelationalValue::estimated_payload_bytes)
                    .sum(),
                _ => 0,
            },
            PendingRelationalWrite::Bound(bound) => bound.estimated_payload_bytes(),
        })
        .sum()
}

pub(crate) fn admit_pending_writes(
    writes: &[PendingRelationalWrite],
    limits: RelationalMutationLimits,
) -> Result<(), RelationalError> {
    let rows = estimated_pending_mutation_rows(writes);
    if rows > limits.max_rows.get() {
        return Err(RelationalError::Admission(format!(
            "relational mutation contains {rows} rows, exceeding max_rows {}",
            limits.max_rows
        )));
    }
    let bytes = estimated_pending_payload_bytes(writes);
    if bytes > limits.max_payload_bytes.get() {
        return Err(RelationalError::Admission(format!(
            "relational mutation contains {bytes} payload bytes, exceeding max_payload_bytes {}",
            limits.max_payload_bytes
        )));
    }
    Ok(())
}

pub(crate) fn admit_transaction(
    transaction: &RelationalTransaction,
    limits: RelationalMutationLimits,
) -> Result<(), RelationalError> {
    let rows = transaction.estimated_mutation_rows();
    if rows > limits.max_rows.get() {
        return Err(RelationalError::Admission(format!(
            "relational mutation contains {rows} rows, exceeding max_rows {}",
            limits.max_rows
        )));
    }
    let bytes = transaction.estimated_payload_bytes();
    if bytes > limits.max_payload_bytes.get() {
        return Err(RelationalError::Admission(format!(
            "relational mutation contains {bytes} payload bytes, exceeding max_payload_bytes {}",
            limits.max_payload_bytes
        )));
    }
    Ok(())
}

fn apply_transaction(
    state: &RelationalState,
    transaction: RelationalTransaction,
    limits: RelationalMutationLimits,
    overflow_config: RelationalOverflowConfig,
) -> Result<RelationalState, RelationalError> {
    apply_transaction_inner(
        state,
        transaction,
        limits,
        overflow_config,
        TransactionApplyOptions::materialized(),
    )
    .map(|result| result.state)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TransactionIndexMode {
    Materialized,
    Authoritative,
    AuthoritativeRecovery,
    AuthoritativeBaseDryRun,
}

#[derive(Clone, Copy)]
struct TransactionApplyOptions<'a> {
    index_capture_limits: Option<RelationalIndexChangeCaptureLimits>,
    row_capture_limits: Option<RelationalRowChangeCaptureLimits>,
    replay_access_limits: Option<RelationalRowChangeCaptureLimits>,
    primary_key_capture_limits: Option<RelationalPrimaryKeyChangeCaptureLimits>,
    constraint_index: Option<&'a dyn RelationalConstraintIndex>,
    index_mode: TransactionIndexMode,
    capture_mutation_outcomes: bool,
    capture_mutation_rows: bool,
    checkpoint_allocations: Option<&'a crate::background::CheckpointDecodeContext>,
    checkpoint_access: Option<&'a RelationalReplayAccessSet>,
    task_context: Option<&'a hawdb_core::RuntimeTaskContext>,
}

impl TransactionApplyOptions<'_> {
    const fn materialized() -> Self {
        Self {
            index_capture_limits: None,
            row_capture_limits: None,
            replay_access_limits: None,
            primary_key_capture_limits: None,
            constraint_index: None,
            index_mode: TransactionIndexMode::Materialized,
            capture_mutation_outcomes: false,
            capture_mutation_rows: false,
            checkpoint_allocations: None,
            checkpoint_access: None,
            task_context: None,
        }
    }
}

fn apply_transaction_with_index_changes(
    state: &RelationalState,
    transaction: RelationalTransaction,
    limits: RelationalMutationLimits,
    overflow_config: RelationalOverflowConfig,
    capture_limits: RelationalIndexChangeCaptureLimits,
    constraint_index: Option<&dyn RelationalConstraintIndex>,
    index_mode: TransactionIndexMode,
) -> Result<(RelationalState, RelationalIndexChangeCapture), RelationalError> {
    let TransactionApplyResult {
        state,
        index_capture: capture,
        ..
    } = apply_transaction_inner(
        state,
        transaction,
        limits,
        overflow_config,
        TransactionApplyOptions {
            index_capture_limits: Some(capture_limits),
            row_capture_limits: None,
            replay_access_limits: None,
            primary_key_capture_limits: None,
            constraint_index,
            index_mode,
            capture_mutation_outcomes: false,
            capture_mutation_rows: false,
            checkpoint_allocations: None,
            checkpoint_access: None,
            task_context: None,
        },
    )?;
    Ok((
        state,
        capture.expect("index change capture was requested for this transaction"),
    ))
}

struct TransactionApplyResult {
    state: RelationalState,
    index_capture: Option<RelationalIndexChangeCapture>,
    row_capture: Option<RelationalRowChangeCapture>,
    replay_access: Option<RelationalReplayAccessSet>,
    primary_key_changes: Option<RelationalPrimaryKeyChangeCapture>,
    mutation_outcomes: Vec<RelationalMutationOutcome>,
    search_index_hydration_targets: Vec<SparseSearchIndexHydrationTarget>,
}

struct CascadeDelete {
    table: String,
    row: RelationalRow,
}

struct DeleteCascadeContext<'a> {
    limits: RelationalMutationLimits,
    admitted_rows: usize,
    admitted_payload_bytes: usize,
    unbounded_delete_rows: usize,
    unbounded_delete_payload_bytes: usize,
    changed_keys: &'a mut ChangedKeysMap,
    touched: &'a mut TouchedTables,
    replay_access_tracker: Option<&'a mut RelationalReplayAccessTracker>,
    checkpoint_allocations: Option<&'a crate::background::CheckpointDecodeContext>,
    queue_allocations: Option<&'a crate::background::CheckpointDecodeContext>,
}

fn push_cascade_delete_with_allocations(
    queue: &mut VecDeque<CascadeDelete>,
    table: &str,
    row: RelationalRow,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    let Some(context) = allocations else {
        queue.push_back(CascadeDelete {
            table: table.to_owned(),
            row,
        });
        return Ok(());
    };
    let table = context
        .string(table)
        .map_err(RelationalError::from_admission)?;
    if queue.len() == queue.capacity() {
        let capacity =
            queue.capacity().max(2).checked_mul(2).ok_or_else(|| {
                RelationalError::Admission("cascade queue capacity overflow".into())
            })?;
        let mut replacement = context
            .vector_capacity(capacity)
            .map_err(RelationalError::from_admission)?;
        // Conversion reuses the admitted Vec backing. Cancellation while
        // moving requires the caller to discard its private transaction stage.
        while !queue.is_empty() {
            let unit = context.start_unit().map_err(RelationalError::from_work)?;
            replacement.push(queue.pop_front().expect("nonempty cascade queue"));
            unit.finish();
        }
        *queue = VecDeque::from(replacement);
        // Keep conservative credits for replaced capacities until this
        // statement's queue inventory drops, after every queued row.
    }
    let unit = context.start_unit().map_err(RelationalError::from_work)?;
    queue.push_back(CascadeDelete { table, row });
    unit.finish();
    Ok(())
}

fn apply_delete_cascades(
    state: &mut RelationalState,
    deleted_rows: &mut VecDeque<CascadeDelete>,
    context: DeleteCascadeContext<'_>,
) -> Result<(), RelationalError> {
    let DeleteCascadeContext {
        limits,
        admitted_rows,
        admitted_payload_bytes,
        unbounded_delete_rows,
        unbounded_delete_payload_bytes,
        changed_keys,
        touched,
        mut replay_access_tracker,
        checkpoint_allocations,
        queue_allocations,
    } = context;
    let mut cascade_rows = 0usize;
    let mut cascade_payload_bytes = 0usize;
    while let Some(CascadeDelete { table, row }) = deleted_rows.pop_front() {
        let referenced_schema = Arc::clone(state.schemas.get(&table).ok_or_else(|| {
            RelationalError::Schema(format!("unknown table {table} during delete cascade"))
        })?);
        let inbound_context =
            checkpoint_allocations.map(|context| crate::background::CheckpointDecodeContext {
                work: context.work.clone(),
                memory: Default::default(),
            });
        let mut inbound = Vec::new();
        for (child_table, child_schema) in state.schemas.iter() {
            for (ordinal, foreign_key) in child_schema.foreign_keys.iter().enumerate() {
                let unit = inbound_context
                    .as_ref()
                    .map(|context| context.start_unit())
                    .transpose()
                    .map_err(RelationalError::from_work)?;
                if foreign_key.referenced_table == table
                    && foreign_key.on_delete == RelationalReferentialAction::Cascade
                {
                    let name = match &inbound_context {
                        Some(context) => context
                            .string(child_table)
                            .map_err(RelationalError::from_admission)?,
                        None => child_table.clone(),
                    };
                    let entry = (name, Arc::clone(child_schema), ordinal);
                    match &inbound_context {
                        Some(context) => context
                            .push(&mut inbound, entry)
                            .map_err(RelationalError::from_admission)?,
                        None => inbound.push(entry),
                    }
                }
                if let Some(unit) = unit {
                    unit.finish();
                }
            }
        }
        for (child_table, child_schema, ordinal) in inbound {
            let foreign_key = &child_schema.foreign_keys[ordinal];
            let child_context =
                checkpoint_allocations.map(|context| crate::background::CheckpointDecodeContext {
                    work: context.work.clone(),
                    memory: Default::default(),
                });
            let referenced_positions = column_positions_with_allocations(
                &referenced_schema,
                &foreign_key.referenced_columns,
                child_context.as_ref(),
            )?;
            let referenced_key =
                row_key_with_allocations(&row, &referenced_positions, child_context.as_ref())?;
            if key_contains_null(&referenced_key) {
                continue;
            }
            let local_positions = column_positions_with_allocations(
                &child_schema,
                &foreign_key.columns,
                child_context.as_ref(),
            )?;
            let child_segment = state.segments.get(child_table.as_str()).ok_or_else(|| {
                RelationalError::Schema(format!(
                    "missing row segment for child table {child_table} during delete cascade"
                ))
            })?;
            let mut child_keys = Vec::new();
            for (key, candidate) in child_segment.rows.iter() {
                let unit = child_context
                    .as_ref()
                    .map(|context| context.start_unit())
                    .transpose()
                    .map_err(RelationalError::from_work)?;
                if row_matches_key(candidate, &local_positions, &referenced_key) {
                    push_cloned_key_with_allocations(&mut child_keys, key, child_context.as_ref())?;
                }
                if let Some(unit) = unit {
                    unit.finish();
                }
            }
            if child_keys.is_empty() {
                continue;
            }
            for key in child_keys {
                cascade_rows = cascade_rows.checked_add(1).ok_or_else(|| {
                    RelationalError::Admission(
                        "relational delete cascade row count overflow".to_string(),
                    )
                })?;
                let total_rows = admitted_rows
                    .checked_add(unbounded_delete_rows)
                    .and_then(|rows| rows.checked_add(cascade_rows))
                    .ok_or_else(|| {
                        RelationalError::Admission(
                            "relational delete cascade row count overflow".to_string(),
                        )
                    })?;
                if total_rows > limits.max_rows.get() {
                    return Err(RelationalError::Admission(format!(
                        "relational delete cascade affects {total_rows} rows, exceeding max_rows {}",
                        limits.max_rows
                    )));
                }
                cascade_payload_bytes = cascade_payload_bytes
                    .checked_add(relational_key_payload_bytes(&key).ok_or_else(|| {
                        RelationalError::Admission(
                            "relational delete cascade payload byte count overflow".to_string(),
                        )
                    })?)
                    .ok_or_else(|| {
                        RelationalError::Admission(
                            "relational delete cascade payload byte count overflow".to_string(),
                        )
                    })?;
                let total_payload_bytes = admitted_payload_bytes
                    .checked_add(unbounded_delete_payload_bytes)
                    .and_then(|bytes| bytes.checked_add(cascade_payload_bytes))
                    .ok_or_else(|| {
                        RelationalError::Admission(
                            "relational delete cascade payload byte count overflow".to_string(),
                        )
                    })?;
                if total_payload_bytes > limits.max_payload_bytes.get() {
                    return Err(RelationalError::Admission(format!(
                        "relational delete cascade contains {total_payload_bytes} payload bytes, exceeding max_payload_bytes {}",
                        limits.max_payload_bytes
                    )));
                }
                if let Some(tracker) = replay_access_tracker.as_deref_mut() {
                    tracker.record(&child_table, &key)?;
                }
                let mut changed = changed_table_keys_small_with_allocations(
                    changed_keys,
                    &child_table,
                    checkpoint_allocations,
                )?;
                insert_changed_key_small_with_allocations(
                    &mut changed,
                    &key,
                    checkpoint_allocations,
                )?;
                insert_touched_table_with_allocations(
                    touched,
                    &child_table,
                    checkpoint_allocations,
                )?;
                let segment = mutable_segment_with_allocations(state.segments.get_mut(child_table.as_str()).ok_or_else(|| {
                    RelationalError::Schema(format!("missing row segment for child table {child_table} during delete cascade"))
                })?, checkpoint_allocations)?;
                let row = segment
                    .rows
                    .remove_with_allocations(&key, checkpoint_allocations)?
                    .expect("cascade target was selected from the current child segment");
                push_cascade_delete_with_allocations(
                    deleted_rows,
                    &child_table,
                    row,
                    queue_allocations,
                )?;
            }
        }
    }
    Ok(())
}

fn add_column_with_allocations(
    state: &mut RelationalState,
    table: &str,
    column: &RelationalColumnSchema,
    limits: RelationalMutationLimits,
    overflow_config: RelationalOverflowConfig,
    allocations: &crate::background::CheckpointDecodeContext,
) -> Result<usize, RelationalError> {
    let work = &allocations.work;
    let fill_context = crate::background::CheckpointDecodeContext {
        work: work.clone(),
        memory: Default::default(),
    };
    let source_schema = state
        .schemas
        .get(table)
        .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
    if source_schema.column_position(&column.name).is_some() {
        return Err(RelationalError::Schema(format!(
            "table {table} already has column {}",
            column.name
        )));
    }
    let segment = state.segments.get(table).ok_or_else(|| {
        RelationalError::Schema(format!(
            "table {table} is missing its relational row segment"
        ))
    })?;
    let row_count = segment.rows.len();
    if row_count > limits.max_rows.get() {
        return Err(RelationalError::Admission(format!(
            "ALTER TABLE {table} rewrites {row_count} rows, exceeding max_rows {}",
            limits.max_rows
        )));
    }
    let fill = match &column.default {
        None => RelationalValue::Null,
        Some(RelationalColumnDefault::Literal(value)) => value
            .as_ref()
            .to_owned_value_with_allocations(&fill_context)?,
        Some(
            RelationalColumnDefault::UuidV7
            | RelationalColumnDefault::CurrentTimestamp(_)
            | RelationalColumnDefault::Identity(_),
        ) if row_count == 0 => RelationalValue::Null,
        Some(RelationalColumnDefault::Identity(_)) => {
            return Err(RelationalError::Schema(format!(
                "ALTER TABLE {table} cannot add IDENTITY column {} to a non-empty table",
                column.name
            )))
        }
        Some(RelationalColumnDefault::UuidV7) => {
            return Err(RelationalError::Schema(format!(
            "ALTER TABLE {table} cannot add column {} with uuidv7() default to a non-empty table",
            column.name
        )))
        }
        Some(RelationalColumnDefault::CurrentTimestamp(_)) => {
            return Err(RelationalError::Schema(format!(
            "ALTER TABLE {table} cannot add column {} with a clock default to a non-empty table",
            column.name
        )))
        }
    };
    if !column.nullable && matches!(&fill, RelationalValue::Null) && row_count != 0 {
        return Err(RelationalError::Constraint(format!("ALTER TABLE {table} cannot add NOT NULL column {} without a default to a non-empty table", column.name)));
    }
    let mut rewrite_bytes = 0usize;
    for (key, row) in segment.rows.iter() {
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        rewrite_bytes = rewrite_bytes.saturating_add(
            relational_row_entry_bytes(key, row).saturating_add(fill.estimated_payload_bytes()),
        );
        unit.finish();
    }
    if rewrite_bytes > limits.max_payload_bytes.get() {
        return Err(RelationalError::Admission(format!("ALTER TABLE {table} rewrites {rewrite_bytes} resident bytes, exceeding max_payload_bytes {}", limits.max_payload_bytes)));
    }
    let schema = source_schema.checkpoint_edit(work, |schema, context| {
        let column = clone_column_with_allocations(column, context)?;
        context
            .push(&mut schema.columns, column)
            .map_err(RelationalError::from_admission)?;
        validate_table_schema(schema)
    })?;
    let count = schema.columns.len();
    let mut fill_row =
        RelationalRow::reconstruct_values_with_allocations(count, Some(allocations), |ordinal| {
            Ok(if ordinal + 1 == count {
                fill.as_ref()
            } else {
                RelationalValueRef::Null
            })
        })?;
    overflow::externalize_row_with_allocations(
        state,
        &schema,
        &mut fill_row,
        overflow_config,
        Some(allocations),
    )?;
    let fill = fill_row.values().last().expect("added column fill");
    let mut rows = state.segments[table].rows.clone();
    rows.append_value_to_all_with_allocations(fill, allocations)?;
    let segment_context = crate::background::CheckpointDecodeContext {
        work: work.clone(),
        memory: Default::default(),
    };
    segment_context
        .reserve(std::mem::size_of::<RelationalTableSegment>() + 2 * std::mem::size_of::<usize>())
        .map_err(RelationalError::from_admission)?;
    let unit = work.start_unit().map_err(RelationalError::from_work)?;
    let replacement = Arc::new(RelationalTableSegment {
        last_row_id: state.segments[table].last_row_id,
        rows,
        indexes: BTreeMap::new(),
        _memory: segment_context.memory.into_inner(),
    });
    unit.finish();
    work.checkpoint().map_err(RelationalError::from_work)?;
    *state
        .segments
        .get_mut(table)
        .expect("validated alteration table") = replacement;
    *state
        .schemas
        .get_mut(table)
        .expect("validated alteration schema") = schema;
    Ok(row_count)
}

fn numeric_expression_references_column(expr: &RelationalNumericExpression, column: &str) -> bool {
    match expr {
        RelationalNumericExpression::Value(_) => false,
        RelationalNumericExpression::Column(name) => name == column,
        RelationalNumericExpression::Binary { left, right, .. } => {
            numeric_expression_references_column(left, column)
                || numeric_expression_references_column(right, column)
        }
        RelationalNumericExpression::Negate(inner)
        | RelationalNumericExpression::Cast {
            expression: inner, ..
        } => numeric_expression_references_column(inner, column),
    }
}

fn predicate_references_column(predicate: &RelationalPredicate, column: &str) -> bool {
    match predicate {
        RelationalPredicate::NumericCompare { left, right, .. } => {
            numeric_expression_references_column(left, column)
                || numeric_expression_references_column(right, column)
        }
        RelationalPredicate::NumericIsNull { expression, .. } => {
            numeric_expression_references_column(expression, column)
        }
        RelationalPredicate::RowCompare { fields, .. } => fields.iter().any(|field| {
            predicate_references_column(&field.equality, column)
                || field
                    .ordering
                    .as_ref()
                    .is_some_and(|ord| predicate_references_column(ord, column))
        }),
        RelationalPredicate::And(left, right) | RelationalPredicate::Or(left, right) => {
            predicate_references_column(left, column) || predicate_references_column(right, column)
        }
        RelationalPredicate::Not(inner) => predicate_references_column(inner, column),
        RelationalPredicate::Compare { column: name, .. }
        | RelationalPredicate::IsNull { column: name, .. } => name == column,
    }
}

fn rename_numeric_expression_column(
    expr: &mut RelationalNumericExpression,
    old_name: &str,
    new_name: &str,
) {
    match expr {
        RelationalNumericExpression::Value(_) => {}
        RelationalNumericExpression::Column(name) => {
            if name == old_name {
                *name = new_name.to_owned();
            }
        }
        RelationalNumericExpression::Binary { left, right, .. } => {
            rename_numeric_expression_column(left, old_name, new_name);
            rename_numeric_expression_column(right, old_name, new_name);
        }
        RelationalNumericExpression::Negate(inner)
        | RelationalNumericExpression::Cast {
            expression: inner, ..
        } => rename_numeric_expression_column(inner, old_name, new_name),
    }
}

fn rename_predicate_column(predicate: &mut RelationalPredicate, old_name: &str, new_name: &str) {
    match predicate {
        RelationalPredicate::NumericCompare { left, right, .. } => {
            rename_numeric_expression_column(left, old_name, new_name);
            rename_numeric_expression_column(right, old_name, new_name);
        }
        RelationalPredicate::NumericIsNull { expression, .. } => {
            rename_numeric_expression_column(expression, old_name, new_name);
        }
        RelationalPredicate::RowCompare { fields, .. } => {
            for field in fields {
                rename_predicate_column(&mut field.equality, old_name, new_name);
                if let Some(ordering) = &mut field.ordering {
                    rename_predicate_column(ordering, old_name, new_name);
                }
            }
        }
        RelationalPredicate::And(left, right) | RelationalPredicate::Or(left, right) => {
            rename_predicate_column(left, old_name, new_name);
            rename_predicate_column(right, old_name, new_name);
        }
        RelationalPredicate::Not(inner) => rename_predicate_column(inner, old_name, new_name),
        RelationalPredicate::Compare { column, .. }
        | RelationalPredicate::IsNull { column, .. } => {
            if column == old_name {
                *column = new_name.to_owned();
            }
        }
    }
}

fn ensure_no_dependent_views_or_search_indexes(
    state: &RelationalState,
    table: &str,
    action: &str,
) -> Result<(), RelationalError> {
    for (other_name, other_schema) in state.schemas.iter() {
        if other_name == table {
            continue;
        }
        if let Some(view) = &other_schema.materialized_view
            && view.source == table
        {
            let kind = if view.search.is_some() {
                "search index"
            } else {
                "materialized view"
            };
            return Err(RelationalError::Schema(format!(
                "cannot {action} table {table} because {kind} {other_name} depends on it"
            )));
        }
    }
    Ok(())
}

fn rename_column_in_schema(
    schema: &mut RelationalTableSchema,
    table: &str,
    old_name: &str,
    new_name: &str,
) -> Result<(), RelationalError> {
    let pos = schema.column_position(old_name).ok_or_else(|| {
        RelationalError::Schema(format!("unknown column {old_name} on table {table}"))
    })?;
    schema.columns[pos].name = new_name.to_owned();
    for pk in &mut schema.primary_key {
        if pk == old_name {
            *pk = new_name.to_owned();
        }
    }
    for unique in &mut schema.unique_constraints {
        for col in unique {
            if col == old_name {
                *col = new_name.to_owned();
            }
        }
    }
    for index in &mut schema.indexes {
        for col in &mut index.columns {
            if col == old_name {
                *col = new_name.to_owned();
            }
        }
        for col in &mut index.included_columns {
            if col == old_name {
                *col = new_name.to_owned();
            }
        }
        if let Some(predicate) = &mut index.predicate {
            rename_predicate_column(predicate, old_name, new_name);
        }
    }
    for fk in &mut schema.foreign_keys {
        for col in &mut fk.columns {
            if col == old_name {
                *col = new_name.to_owned();
            }
        }
        if fk.referenced_table == table {
            for col in &mut fk.referenced_columns {
                if col == old_name {
                    *col = new_name.to_owned();
                }
            }
        }
    }
    validate_table_schema(schema)
}

fn validate_drop_column(
    state: &RelationalState,
    table: &str,
    column: &str,
) -> Result<usize, RelationalError> {
    let Some(schema) = state.table_schema(table) else {
        return Err(RelationalError::Schema(format!("unknown table {table}")));
    };
    if schema.search_index().is_some() {
        return Err(RelationalError::Schema(format!(
            "{table} is a search index; cannot drop column"
        )));
    }
    if schema.materialized_view.is_some() {
        return Err(RelationalError::Schema(format!(
            "{table} is a materialized view; cannot drop column"
        )));
    }
    let col_pos = schema.column_position(column).ok_or_else(|| {
        RelationalError::Schema(format!("unknown column {column} on table {table}"))
    })?;
    if schema.primary_key.iter().any(|pk| pk == column) {
        return Err(RelationalError::Constraint(format!(
            "cannot drop primary key column {column} on table {table}"
        )));
    }
    if schema
        .unique_constraints
        .iter()
        .any(|cols| cols.iter().any(|c| c == column))
    {
        return Err(RelationalError::Constraint(format!(
            "cannot drop column {column} on table {table} because a unique constraint depends on it"
        )));
    }
    for index in &schema.indexes {
        if index.columns.iter().any(|c| c == column)
            || index.included_columns.iter().any(|c| c == column)
            || index
                .predicate
                .as_ref()
                .is_some_and(|pred| predicate_references_column(pred, column))
        {
            return Err(RelationalError::Constraint(format!(
                "cannot drop column {column} on table {table} because index {} depends on it",
                index.name
            )));
        }
    }
    if schema
        .foreign_keys
        .iter()
        .any(|fk| fk.columns.iter().any(|c| c == column))
    {
        return Err(RelationalError::Constraint(format!(
            "cannot drop column {column} on table {table} because a foreign key depends on it"
        )));
    }
    for (other_name, other_schema) in state.schemas.iter() {
        if other_schema.foreign_keys.iter().any(|fk| {
            fk.referenced_table == table && fk.referenced_columns.iter().any(|c| c == column)
        }) {
            return Err(RelationalError::Constraint(format!(
                "cannot drop column {column} on table {table} because a foreign key on table {other_name} references it"
            )));
        }
    }
    ensure_no_dependent_views_or_search_indexes(state, table, "alter")?;
    Ok(col_pos)
}

fn drop_column_with_allocations(
    state: &mut RelationalState,
    table: &str,
    column: &str,
    limits: RelationalMutationLimits,
    allocations: &crate::background::CheckpointDecodeContext,
) -> Result<usize, RelationalError> {
    let work = &allocations.work;
    let col_pos = validate_drop_column(state, table, column)?;
    let source_schema = state
        .schemas
        .get(table)
        .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
    let segment = state.segments.get(table).ok_or_else(|| {
        RelationalError::Schema(format!(
            "table {table} is missing its relational row segment"
        ))
    })?;
    let row_count = segment.rows.len();
    if row_count > limits.max_rows.get() {
        return Err(RelationalError::Admission(format!(
            "ALTER TABLE {table} rewrites {row_count} rows, exceeding max_rows {}",
            limits.max_rows
        )));
    }
    let mut rewrite_bytes = 0usize;
    for (key, row) in segment.rows.iter() {
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        rewrite_bytes = rewrite_bytes.saturating_add(relational_row_entry_bytes(key, row));
        unit.finish();
    }
    if rewrite_bytes > limits.max_payload_bytes.get() {
        return Err(RelationalError::Admission(format!(
            "ALTER TABLE {table} rewrites {rewrite_bytes} resident bytes, exceeding max_payload_bytes {}",
            limits.max_payload_bytes
        )));
    }
    let schema = source_schema.checkpoint_edit(work, |schema, _context| {
        schema.columns.remove(col_pos);
        validate_table_schema(schema)
    })?;
    let mut rows = state.segments[table].rows.clone();
    rows.remove_column_from_all_with_allocations(col_pos, allocations)?;
    let segment_context = crate::background::CheckpointDecodeContext {
        work: work.clone(),
        memory: Default::default(),
    };
    segment_context
        .reserve(std::mem::size_of::<RelationalTableSegment>() + 2 * std::mem::size_of::<usize>())
        .map_err(RelationalError::from_admission)?;
    let unit = work.start_unit().map_err(RelationalError::from_work)?;
    let replacement = Arc::new(RelationalTableSegment {
        last_row_id: state.segments[table].last_row_id,
        rows,
        indexes: BTreeMap::new(),
        _memory: segment_context.memory.into_inner(),
    });
    unit.finish();
    work.checkpoint().map_err(RelationalError::from_work)?;
    *state
        .segments
        .get_mut(table)
        .expect("validated alteration table") = replacement;
    *state
        .schemas
        .get_mut(table)
        .expect("validated alteration schema") = schema;
    Ok(row_count)
}

enum RelationalWriteSource<'a> {
    Owned(RelationalTransaction),
    Borrowed(&'a RelationalTransaction),
    Pending(&'a [PendingRelationalWrite]),
}

impl<'a> RelationalWriteSource<'a> {
    fn write_count(&self) -> usize {
        match self {
            Self::Owned(transaction) => transaction.writes.len(),
            Self::Borrowed(transaction) => transaction.writes.len(),
            Self::Pending(writes) => writes.len(),
        }
    }

    fn estimated_mutation_rows(&self) -> usize {
        match self {
            Self::Owned(transaction) => transaction.estimated_mutation_rows(),
            Self::Borrowed(transaction) => transaction.estimated_mutation_rows(),
            Self::Pending(writes) => estimated_pending_mutation_rows(writes),
        }
    }

    fn estimated_payload_bytes(&self) -> usize {
        match self {
            Self::Owned(transaction) => transaction.estimated_payload_bytes(),
            Self::Borrowed(transaction) => transaction.estimated_payload_bytes(),
            Self::Pending(writes) => estimated_pending_payload_bytes(writes),
        }
    }

    fn has_non_search_mv_create(&self) -> bool {
        let is_mv = |write: &RelationalWrite| matches!(write, RelationalWrite::CreateTable(schema) if schema.materialized_view.is_some() && schema.search_index().is_none());
        match self {
            Self::Owned(transaction) => transaction.writes.iter().any(is_mv),
            Self::Borrowed(transaction) => transaction.writes.iter().any(is_mv),
            Self::Pending(writes) => writes.iter().any(|entry| match entry {
                PendingRelationalWrite::Write(write) => is_mv(write),
                PendingRelationalWrite::Bound(_) => false,
            }),
        }
    }

    fn targets_table_for_where(&self, target_table: &str) -> bool {
        let matches_write = |write: &RelationalWrite| match write {
            RelationalWrite::UpdateWhere { table, .. }
            | RelationalWrite::DeleteWhere { table, .. } => table.as_str() == target_table,
            _ => false,
        };
        match self {
            Self::Owned(transaction) => transaction.writes.iter().any(matches_write),
            Self::Borrowed(transaction) => transaction.writes.iter().any(matches_write),
            Self::Pending(writes) => writes.iter().any(|entry| match entry {
                PendingRelationalWrite::Write(write) => matches_write(write),
                PendingRelationalWrite::Bound(bound) => match bound.plan.as_ref() {
                    BoundWritePlan::UpdateWhere { table, .. }
                    | BoundWritePlan::DeleteWhere { table, .. } => table.as_ref() == target_table,
                    BoundWritePlan::Insert { .. } => false,
                },
            }),
        }
    }

    fn into_cursor(self) -> RelationalWriteCursor<'a> {
        let iter = match self {
            Self::Owned(transaction) => RelationalWriteIter::Owned(transaction.writes.into_iter()),
            Self::Borrowed(transaction) => RelationalWriteIter::Borrowed(transaction.writes.iter()),
            Self::Pending(writes) => RelationalWriteIter::Pending(writes.iter()),
        };
        RelationalWriteCursor {
            iter,
            current_owned: None,
            current_borrowed: None,
        }
    }
}

enum RelationalWriteRef<'a> {
    Write(&'a RelationalWrite),
    Bound(&'a BoundRelationalWrite),
}

enum RelationalWriteIter<'a> {
    Owned(std::vec::IntoIter<RelationalWrite>),
    Borrowed(std::slice::Iter<'a, RelationalWrite>),
    Pending(std::slice::Iter<'a, PendingRelationalWrite>),
}

struct RelationalWriteCursor<'a> {
    iter: RelationalWriteIter<'a>,
    current_owned: Option<RelationalWrite>,
    current_borrowed: Option<&'a RelationalWrite>,
}

impl<'a> RelationalWriteCursor<'a> {
    fn is_borrowed(&self) -> bool {
        !matches!(self.iter, RelationalWriteIter::Owned(_))
    }

    fn next_entry(&mut self) -> Option<RelationalWriteRef<'_>> {
        self.current_owned = None;
        self.current_borrowed = None;
        match &mut self.iter {
            RelationalWriteIter::Owned(iter) => {
                self.current_owned = iter.next();
                self.current_owned.as_ref().map(RelationalWriteRef::Write)
            }
            RelationalWriteIter::Borrowed(iter) => {
                self.current_borrowed = iter.next();
                self.current_borrowed.map(RelationalWriteRef::Write)
            }
            RelationalWriteIter::Pending(iter) => iter.next().map(|entry| match entry {
                PendingRelationalWrite::Write(write) => {
                    self.current_borrowed = Some(write);
                    RelationalWriteRef::Write(write)
                }
                PendingRelationalWrite::Bound(bound) => RelationalWriteRef::Bound(bound),
            }),
        }
    }

    fn take_current_write(&mut self) -> RelationalWrite {
        if let Some(write) = self.current_owned.take() {
            write
        } else {
            self.current_borrowed
                .take()
                .expect("current borrowed write exists")
                .clone()
        }
    }
}

fn apply_transaction_inner(
    state: &RelationalState,
    transaction: RelationalTransaction,
    limits: RelationalMutationLimits,
    overflow_config: RelationalOverflowConfig,
    options: TransactionApplyOptions<'_>,
) -> Result<TransactionApplyResult, RelationalError> {
    apply_transaction_inner_source(
        state,
        RelationalWriteSource::Owned(transaction),
        limits,
        overflow_config,
        options,
    )
}

fn apply_transaction_inner_source(
    state: &RelationalState,
    transaction_source: RelationalWriteSource<'_>,
    limits: RelationalMutationLimits,
    overflow_config: RelationalOverflowConfig,
    options: TransactionApplyOptions<'_>,
) -> Result<TransactionApplyResult, RelationalError> {
    let TransactionApplyOptions {
        index_capture_limits,
        row_capture_limits,
        replay_access_limits,
        primary_key_capture_limits,
        constraint_index,
        index_mode,
        capture_mutation_outcomes,
        capture_mutation_rows,
        checkpoint_allocations,
        checkpoint_access,
        task_context,
    } = options;
    debug_assert!(!capture_mutation_rows || capture_mutation_outcomes);
    let primary_key_lookup = source_uses_primary_key_predicate_lookup(
        state,
        &transaction_source,
        index_mode,
        checkpoint_access,
    );
    let mut next = match checkpoint_allocations {
        Some(context) => state.clone_metadata_with_work_context(&context.work)?,
        None => state.clone(),
    };
    let has_non_search_mv = |schema: &RelationalTableSchema| {
        schema.materialized_view.is_some() && schema.search_index().is_none()
    };
    if index_mode != TransactionIndexMode::Materialized
        && (state.table_schemas().any(has_non_search_mv)
            || transaction_source.has_non_search_mv_create())
    {
        return Err(RelationalError::Admission(
            "materialized views do not support authoritative relational indexes".into(),
        ));
    }
    match index_mode {
        TransactionIndexMode::Materialized => {
            if !state.materialized_index_postings_resident {
                return Err(RelationalError::Corruption(
                    "materialized relational index maintenance was requested for a state whose postings were omitted"
                        .to_string(),
                ));
            }
        }
        TransactionIndexMode::Authoritative
        | TransactionIndexMode::AuthoritativeRecovery
        | TransactionIndexMode::AuthoritativeBaseDryRun => match checkpoint_allocations {
            Some(context) => {
                next.omit_materialized_index_postings_with_work_context(&context.work)?
            }
            None => next.omit_materialized_index_postings(),
        },
    }
    if let (Some(context), Some(access)) = (checkpoint_allocations, checkpoint_access) {
        for entry in access.entries() {
            let Some(segment) = next.segments.get_mut(entry.table.as_str()) else {
                continue;
            };
            if Arc::strong_count(segment) > 1 {
                if !segment.indexes.is_empty() {
                    return Err(RelationalError::Corruption(
                        "controlled recovery row copy requires omitted postings".into(),
                    ));
                }
                *segment = segment.checkpoint_without_indexes(&context.work)?;
            }
            Arc::make_mut(segment)
                .rows
                .prepare_checkpoint_copy_for_key(&entry.primary_key, &context.work)?;
        }
    }
    let admitted_rows = transaction_source.estimated_mutation_rows();
    let admitted_payload_bytes = transaction_source.estimated_payload_bytes();
    let mut unbounded_delete_rows = 0usize;
    let mut unbounded_delete_payload_bytes = 0usize;
    let deletion_context =
        checkpoint_allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
    let mut deleted_rows = VecDeque::new();
    let mut touched = TouchedTables::new();
    let mut changed_keys = ChangedKeysMap::new();
    let mut replay_access_tracker = replay_access_limits
        .map(|limits| RelationalReplayAccessTracker::new(limits, checkpoint_allocations));
    let mut full_index_rebuild = BTreeSet::new();
    let mut created_views = BTreeSet::new();
    let mut deferred_search_indexes = BTreeSet::new();
    let mut backfill_chunks = Vec::<(String, usize, usize)>::new();
    let mut projection_rebuild_tables = BTreeSet::new();
    let mut mutation_outcomes = if capture_mutation_outcomes {
        Vec::with_capacity(transaction_source.write_count())
    } else {
        Vec::new()
    };
    let mut outcome_hydration = RelationalHydrationBudget {
        max_rows: limits.max_rows.get(),
        max_compressed_bytes: limits.max_payload_bytes.get(),
        max_decompressed_bytes: limits.max_payload_bytes.get(),
        max_memory_bytes: limits.max_payload_bytes.get(),
        ..RelationalHydrationBudget::default()
    };
    let mut write_cursor = transaction_source.into_cursor();
    let write_is_borrowed = write_cursor.is_borrowed();
    while let Some(write_entry) = write_cursor.next_entry() {
        let write = match write_entry {
            RelationalWriteRef::Bound(bound) => {
                materialized_view::reject_table_write(&next, bound.table())?;
                match bound.plan.as_ref() {
                    BoundWritePlan::Insert { table, mode } => {
                        let table = table.as_ref();
                        let schema = Arc::clone(next.schemas.get(table).ok_or_else(|| {
                            RelationalError::Schema(format!("unknown table {table}"))
                        })?);
                        let primary_key = small_column_positions_with_allocations(
                            &schema,
                            &schema.primary_key,
                            None,
                        )?;
                        let row_ref = bound.insert_row.as_ref();
                        let affected_rows = usize::from(row_ref.is_some());
                        let logical_rows = if capture_mutation_rows {
                            row_ref.cloned().into_iter().collect()
                        } else {
                            Vec::new()
                        };
                        if let Some(source_row) = row_ref {
                            let mut row = source_row.clone();
                            validate_row(&schema, &row)?;
                            overflow::externalize_row_with_allocations(
                                &mut next,
                                &schema,
                                &mut row,
                                overflow_config,
                                checkpoint_allocations,
                            )?;
                            let segment = next.segments.get_mut(table).ok_or_else(|| {
                                RelationalError::Schema(format!(
                                    "missing row segment for table {table}"
                                ))
                            })?;
                            let segment =
                                mutable_segment_with_allocations(segment, checkpoint_allocations)?;
                            let key = segment.allocate_row_handle(
                                &row,
                                primary_key.as_slice(),
                                checkpoint_allocations,
                            )?;
                            if *mode == RelationalInsertMode::Error
                                && segment.rows.contains_key(&key)
                            {
                                return Err(RelationalError::Constraint(format!(
                                    "duplicate primary key in table {table}"
                                )));
                            }
                            let mut keys = changed_table_keys_small_with_allocations(
                                &mut changed_keys,
                                table,
                                checkpoint_allocations,
                            )?;
                            insert_changed_key_small_with_allocations(
                                &mut keys,
                                &key,
                                checkpoint_allocations,
                            )?;
                            segment.rows.insert_with_allocations(
                                key,
                                row,
                                checkpoint_allocations,
                            )?;
                        }
                        insert_touched_table_with_allocations(
                            &mut touched,
                            table,
                            checkpoint_allocations,
                        )?;
                        if capture_mutation_outcomes {
                            mutation_outcomes.push(RelationalMutationOutcome {
                                table: table.to_string(),
                                affected_rows,
                                conflict_rows: 0,
                                rows: logical_rows,
                            });
                        }
                    }
                    BoundWritePlan::UpdateWhere {
                        table,
                        assignments,
                        predicate,
                    } => {
                        let table = table.as_ref();
                        let (affected_rows, rows) = apply_update_small_source(
                            &mut next,
                            table,
                            UpdateSource::Bound {
                                assignments: assignments.as_ref(),
                                predicate: predicate.as_ref(),
                                params: &bound.params,
                            },
                            UpdateApplyContextSmall {
                                limits,
                                overflow_config,
                                changed_keys: changed_table_keys_small_with_allocations(
                                    &mut changed_keys,
                                    table,
                                    checkpoint_allocations,
                                )?,
                                replay_access_tracker: replay_access_tracker.as_mut(),
                                primary_key_lookup,
                                capture_mutation_outcome: capture_mutation_rows,
                                outcome_hydration: &mut outcome_hydration,
                                checkpoint_allocations,
                            },
                        )?;
                        if capture_mutation_outcomes {
                            mutation_outcomes.push(RelationalMutationOutcome {
                                table: table.to_string(),
                                affected_rows,
                                conflict_rows: 0,
                                rows,
                            });
                        }
                        insert_touched_table_with_allocations(
                            &mut touched,
                            table,
                            checkpoint_allocations,
                        )?;
                    }
                    BoundWritePlan::DeleteWhere { table, predicate } => {
                        let table = table.as_ref();
                        let schema = next.schemas.get(table).ok_or_else(|| {
                            RelationalError::Schema(format!("unknown table {table}"))
                        })?;
                        bound_write::validate_bound_predicate(schema, predicate, &bound.params)?;
                        let segment = next.segments.get(table).ok_or_else(|| {
                            RelationalError::Schema(format!("unknown table {table}"))
                        })?;
                        let mut keys = Vec::new();
                        let mut returned_rows = Vec::new();
                        visit_bound_mutation_candidate_rows(
                            segment,
                            schema,
                            predicate,
                            &bound.params,
                            primary_key_lookup,
                            |key, row| {
                                if let Some(tracker) = replay_access_tracker.as_mut() {
                                    tracker.record(table, key)?;
                                }
                                if bound_write::bound_predicate_truth(
                                    schema,
                                    row,
                                    predicate,
                                    &bound.params,
                                )? == Some(true)
                                {
                                    push_cloned_key_with_allocations(&mut keys, key, None)?;
                                    if capture_mutation_rows {
                                        let logical = overflow::hydrate_row(
                                            &next,
                                            row,
                                            &mut outcome_hydration,
                                            None,
                                        )?;
                                        returned_rows.push(logical);
                                    }
                                    if keys.len() > limits.max_rows.get() {
                                        return Ok(false);
                                    }
                                }
                                Ok(true)
                            },
                        )?;
                        if keys.len() > limits.max_rows.get() {
                            return Err(RelationalError::Admission(format!(
                                "relational DELETE affects more than max_rows {}",
                                limits.max_rows
                            )));
                        }
                        unbounded_delete_rows = unbounded_delete_rows
                            .checked_add(keys.len())
                            .ok_or_else(|| {
                                RelationalError::Admission(
                                    "relational DELETE row count overflow".to_string(),
                                )
                            })?;
                        if admitted_rows
                            .checked_add(unbounded_delete_rows)
                            .is_none_or(|rows| rows > limits.max_rows.get())
                        {
                            return Err(RelationalError::Admission(format!(
                                "relational mutation affects more than max_rows {}",
                                limits.max_rows
                            )));
                        }
                        let delete_payload_bytes = keys.iter().try_fold(0usize, |bytes, key| {
                            bytes
                                .checked_add(relational_key_payload_bytes(key).ok_or_else(
                                    || {
                                        RelationalError::Admission(
                                            "relational DELETE payload byte count overflow"
                                                .to_string(),
                                        )
                                    },
                                )?)
                                .ok_or_else(|| {
                                    RelationalError::Admission(
                                        "relational DELETE payload byte count overflow".to_string(),
                                    )
                                })
                        })?;
                        unbounded_delete_payload_bytes = unbounded_delete_payload_bytes
                            .checked_add(delete_payload_bytes)
                            .ok_or_else(|| {
                                RelationalError::Admission(
                                    "relational DELETE payload byte count overflow".to_string(),
                                )
                            })?;
                        if admitted_payload_bytes
                            .checked_add(unbounded_delete_payload_bytes)
                            .is_none_or(|bytes| bytes > limits.max_payload_bytes.get())
                        {
                            return Err(RelationalError::Admission(format!(
                                "relational DELETE contains more than max_payload_bytes {}",
                                limits.max_payload_bytes
                            )));
                        }
                        let affected_rows = keys.len();
                        let segment = next.segments.get_mut(table).ok_or_else(|| {
                            RelationalError::Schema(format!("unknown table {table}"))
                        })?;
                        let segment =
                            mutable_segment_with_allocations(segment, checkpoint_allocations)?;
                        for key in keys {
                            let mut changed = changed_table_keys_small_with_allocations(
                                &mut changed_keys,
                                table,
                                checkpoint_allocations,
                            )?;
                            insert_changed_key_small_with_allocations(
                                &mut changed,
                                &key,
                                checkpoint_allocations,
                            )?;
                            if let Some(row) = segment
                                .rows
                                .remove_with_allocations(&key, checkpoint_allocations)?
                            {
                                push_cascade_delete_with_allocations(
                                    &mut deleted_rows,
                                    table,
                                    row,
                                    deletion_context.as_ref(),
                                )?;
                            }
                        }
                        if capture_mutation_outcomes {
                            mutation_outcomes.push(RelationalMutationOutcome {
                                table: table.to_string(),
                                affected_rows,
                                conflict_rows: 0,
                                rows: returned_rows,
                            });
                        }
                        insert_touched_table_with_allocations(
                            &mut touched,
                            table,
                            checkpoint_allocations,
                        )?;
                    }
                }
                continue;
            }
            RelationalWriteRef::Write(write) => write,
        };
        materialized_view::reject_write(&next, write)?;
        match write {
            RelationalWrite::Insert { table, rows, mode }
                if write_is_borrowed && checkpoint_allocations.is_none() =>
            {
                // Avoid cloning `RelationalWrite::Insert` (`table` String +
                // outer `rows` Vec) when staging a borrowed transaction (#2163).
                let schema =
                    Arc::clone(next.schemas.get(table.as_str()).ok_or_else(|| {
                        RelationalError::Schema(format!("unknown table {table}"))
                    })?);
                let primary_key =
                    small_column_positions_with_allocations(&schema, &schema.primary_key, None)?;
                let affected_rows = rows.len();
                let logical_rows = if capture_mutation_rows {
                    rows.clone()
                } else {
                    Vec::new()
                };
                for source_row in rows {
                    let mut row = source_row.clone();
                    validate_row(&schema, &row)?;
                    overflow::externalize_row_with_allocations(
                        &mut next,
                        &schema,
                        &mut row,
                        overflow_config,
                        checkpoint_allocations,
                    )?;
                    let segment = next.segments.get_mut(table.as_str()).ok_or_else(|| {
                        RelationalError::Schema(format!("missing row segment for table {table}"))
                    })?;
                    let segment =
                        mutable_segment_with_allocations(segment, checkpoint_allocations)?;
                    let key = segment.allocate_row_handle(
                        &row,
                        primary_key.as_slice(),
                        checkpoint_allocations,
                    )?;
                    if *mode == RelationalInsertMode::Error && segment.rows.contains_key(&key) {
                        return Err(RelationalError::Constraint(format!(
                            "duplicate primary key in table {table}"
                        )));
                    }
                    let mut keys = changed_table_keys_small_with_allocations(
                        &mut changed_keys,
                        table,
                        checkpoint_allocations,
                    )?;
                    insert_changed_key_small_with_allocations(
                        &mut keys,
                        &key,
                        checkpoint_allocations,
                    )?;
                    segment
                        .rows
                        .insert_with_allocations(key, row, checkpoint_allocations)?;
                }
                insert_touched_table_with_allocations(&mut touched, table, checkpoint_allocations)?;
                if capture_mutation_outcomes {
                    mutation_outcomes.push(RelationalMutationOutcome {
                        table: table.clone(),
                        affected_rows,
                        conflict_rows: 0,
                        rows: logical_rows,
                    });
                }
                continue;
            }
            RelationalWrite::UpdateWhere {
                table,
                assignments,
                predicate,
            } => {
                let (affected_rows, rows) = apply_update_small(
                    &mut next,
                    table,
                    assignments,
                    predicate,
                    UpdateApplyContextSmall {
                        limits,
                        overflow_config,
                        changed_keys: changed_table_keys_small_with_allocations(
                            &mut changed_keys,
                            table,
                            checkpoint_allocations,
                        )?,
                        replay_access_tracker: replay_access_tracker.as_mut(),
                        primary_key_lookup,
                        capture_mutation_outcome: capture_mutation_rows,
                        outcome_hydration: &mut outcome_hydration,
                        checkpoint_allocations,
                    },
                )?;
                if capture_mutation_outcomes {
                    mutation_outcomes.push(RelationalMutationOutcome {
                        table: table.clone(),
                        affected_rows,
                        conflict_rows: 0,
                        rows,
                    });
                }
                insert_touched_table_with_allocations(&mut touched, table, checkpoint_allocations)?;
                continue;
            }
            RelationalWrite::DeleteByPrimaryKey { table, keys } => {
                let segment = next
                    .segments
                    .get_mut(table.as_str())
                    .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                let segment = mutable_segment_with_allocations(segment, checkpoint_allocations)?;
                for key in keys {
                    let mut changed = changed_table_keys_small_with_allocations(
                        &mut changed_keys,
                        table,
                        checkpoint_allocations,
                    )?;
                    insert_changed_key_small_with_allocations(
                        &mut changed,
                        key,
                        checkpoint_allocations,
                    )?;
                    if let Some(row) = segment
                        .rows
                        .remove_with_allocations(key, checkpoint_allocations)?
                    {
                        push_cascade_delete_with_allocations(
                            &mut deleted_rows,
                            table,
                            row,
                            deletion_context.as_ref(),
                        )?;
                    }
                }
                insert_touched_table_with_allocations(&mut touched, table, checkpoint_allocations)?;
                continue;
            }
            RelationalWrite::DeleteWhere { table, predicate } => {
                let schema = next
                    .schemas
                    .get(table)
                    .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                validate_predicate(schema, predicate)?;
                let segment = next
                    .segments
                    .get(table.as_str())
                    .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                let match_context = checkpoint_allocations.map(|context| {
                    crate::background::CheckpointDecodeContext {
                        work: context.work.clone(),
                        memory: Default::default(),
                    }
                });
                let mut keys = Vec::new();
                let mut returned_rows = Vec::new();
                visit_mutation_candidate_rows(
                    segment,
                    schema,
                    predicate,
                    primary_key_lookup,
                    match_context.as_ref(),
                    |key, row| {
                        if let Some(tracker) = replay_access_tracker.as_mut() {
                            tracker.record(table, key)?;
                        }
                        if predicate_truth(schema, row, predicate)? == Some(true) {
                            push_cloned_key_with_allocations(
                                &mut keys,
                                key,
                                match_context.as_ref(),
                            )?;
                            if capture_mutation_rows {
                                let logical = overflow::hydrate_row(
                                    &next,
                                    row,
                                    &mut outcome_hydration,
                                    None,
                                )?;
                                match &match_context {
                                    Some(context) => context
                                        .push(&mut returned_rows, logical)
                                        .map_err(RelationalError::from_admission)?,
                                    None => returned_rows.push(logical),
                                }
                            }
                            if keys.len() > limits.max_rows.get() {
                                return Ok(false);
                            }
                        }
                        Ok(true)
                    },
                )?;
                if keys.len() > limits.max_rows.get() {
                    return Err(RelationalError::Admission(format!(
                        "relational DELETE affects more than max_rows {}",
                        limits.max_rows
                    )));
                }
                unbounded_delete_rows =
                    unbounded_delete_rows
                        .checked_add(keys.len())
                        .ok_or_else(|| {
                            RelationalError::Admission(
                                "relational DELETE row count overflow".to_string(),
                            )
                        })?;
                if admitted_rows
                    .checked_add(unbounded_delete_rows)
                    .is_none_or(|rows| rows > limits.max_rows.get())
                {
                    return Err(RelationalError::Admission(format!(
                        "relational mutation affects more than max_rows {}",
                        limits.max_rows
                    )));
                }
                let delete_payload_bytes = keys.iter().try_fold(0usize, |bytes, key| {
                    bytes
                        .checked_add(relational_key_payload_bytes(key).ok_or_else(|| {
                            RelationalError::Admission(
                                "relational DELETE payload byte count overflow".to_string(),
                            )
                        })?)
                        .ok_or_else(|| {
                            RelationalError::Admission(
                                "relational DELETE payload byte count overflow".to_string(),
                            )
                        })
                })?;
                unbounded_delete_payload_bytes = unbounded_delete_payload_bytes
                    .checked_add(delete_payload_bytes)
                    .ok_or_else(|| {
                        RelationalError::Admission(
                            "relational DELETE payload byte count overflow".to_string(),
                        )
                    })?;
                if admitted_payload_bytes
                    .checked_add(unbounded_delete_payload_bytes)
                    .is_none_or(|bytes| bytes > limits.max_payload_bytes.get())
                {
                    return Err(RelationalError::Admission(format!(
                        "relational DELETE contains more than max_payload_bytes {}",
                        limits.max_payload_bytes
                    )));
                }
                let affected_rows = keys.len();
                let segment = next
                    .segments
                    .get_mut(table.as_str())
                    .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                let segment = mutable_segment_with_allocations(segment, checkpoint_allocations)?;
                for key in keys {
                    let mut changed = changed_table_keys_small_with_allocations(
                        &mut changed_keys,
                        table,
                        checkpoint_allocations,
                    )?;
                    insert_changed_key_small_with_allocations(
                        &mut changed,
                        &key,
                        checkpoint_allocations,
                    )?;
                    if let Some(row) = segment
                        .rows
                        .remove_with_allocations(&key, checkpoint_allocations)?
                    {
                        push_cascade_delete_with_allocations(
                            &mut deleted_rows,
                            table,
                            row,
                            deletion_context.as_ref(),
                        )?;
                    }
                }
                if capture_mutation_outcomes {
                    mutation_outcomes.push(RelationalMutationOutcome {
                        table: table.clone(),
                        affected_rows,
                        conflict_rows: 0,
                        rows: returned_rows,
                    });
                }
                insert_touched_table_with_allocations(&mut touched, table, checkpoint_allocations)?;
                continue;
            }
            _ => {}
        }
        match write_cursor.take_current_write() {
            RelationalWrite::CreateTable(schema) => {
                if schema
                    .search_index()
                    .is_some_and(|spec| spec.backfill_pending)
                {
                    return Err(RelationalError::Schema(format!(
                        "search index {} cannot set backfill_pending outside deferred creation",
                        schema.name
                    )));
                }
                validate_table_schema(&schema)?;
                materialized_view::validate_definition(&next, &schema)?;
                if next.schemas.contains_key(&schema.name) {
                    return Err(RelationalError::Schema(format!(
                        "table {} already exists",
                        schema.name
                    )));
                }
                insert_touched_table_with_allocations(
                    &mut touched,
                    &schema.name,
                    checkpoint_allocations,
                )?;
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &schema.name,
                    checkpoint_allocations,
                )?;
                if schema.materialized_view.is_some() {
                    insert_table_name_with_allocations(
                        &mut created_views,
                        &schema.name,
                        checkpoint_allocations,
                    )?;
                }
                match checkpoint_allocations {
                    Some(context) => {
                        let owned_schema =
                            RelationalSchemaData::checkpoint_copy(&schema, &context.work)?;
                        let segment = RelationalTableSegment::checkpoint_empty(&context.work)?;
                        let map_context = crate::background::CheckpointDecodeContext {
                            work: context.work.clone(),
                            memory: Default::default(),
                        };
                        map_context
                            .reserve(crate::cow::checkpoint_tree_node_bytes::<
                                String,
                                Arc<RelationalSchemaData>,
                            >())
                            .map_err(RelationalError::from_admission)?;
                        map_context
                            .reserve(crate::cow::checkpoint_tree_node_bytes::<
                                Arc<str>,
                                Arc<RelationalTableSegment>,
                            >())
                            .map_err(RelationalError::from_admission)?;
                        let schema_name =
                            clone_string_with_allocations(&schema.name, Some(&map_context))?;
                        let segment_name =
                            clone_arc_str_with_allocations(&schema.name, Some(&map_context))?;
                        let mut memory = map_context.memory.into_inner();
                        next._metadata_memory
                            .append_retained(&mut memory, &context.work)
                            .map_err(RelationalError::from_work)?;
                        let unit = context.start_unit().map_err(RelationalError::from_work)?;
                        next.segments.insert(segment_name, segment);
                        next.schemas.insert(schema_name, owned_schema);
                        next.bump_schema_epoch();
                        unit.finish();
                    }
                    None => {
                        next.segments.insert(
                            Arc::from(schema.name.as_str()),
                            Arc::new(RelationalTableSegment::default()),
                        );
                        next.schemas
                            .insert(schema.name.clone(), Arc::new(schema.into()));
                        next.bump_schema_epoch();
                    }
                }
            }
            RelationalWrite::CreateSearchIndexDeferred(mut schema) => {
                if schema.search_index().is_none() {
                    return Err(RelationalError::Schema(format!(
                        "{} is not a search index",
                        schema.name
                    )));
                }
                if let Some(view) = schema.materialized_view.as_deref_mut()
                    && let Some(spec) = view.search.as_mut()
                {
                    spec.backfill_pending = true;
                }
                validate_table_schema(&schema)?;
                materialized_view::validate_definition(&next, &schema)?;
                if next.schemas.contains_key(&schema.name) {
                    return Err(RelationalError::Schema(format!(
                        "table {} already exists",
                        schema.name
                    )));
                }
                insert_touched_table_with_allocations(
                    &mut touched,
                    &schema.name,
                    checkpoint_allocations,
                )?;
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &schema.name,
                    checkpoint_allocations,
                )?;
                insert_table_name_with_allocations(
                    &mut deferred_search_indexes,
                    &schema.name,
                    checkpoint_allocations,
                )?;
                match checkpoint_allocations {
                    Some(context) => {
                        let owned_schema =
                            RelationalSchemaData::checkpoint_copy(&schema, &context.work)?;
                        let segment = RelationalTableSegment::checkpoint_empty(&context.work)?;
                        let map_context = crate::background::CheckpointDecodeContext {
                            work: context.work.clone(),
                            memory: Default::default(),
                        };
                        map_context
                            .reserve(crate::cow::checkpoint_tree_node_bytes::<
                                String,
                                Arc<RelationalSchemaData>,
                            >())
                            .map_err(RelationalError::from_admission)?;
                        map_context
                            .reserve(crate::cow::checkpoint_tree_node_bytes::<
                                Arc<str>,
                                Arc<RelationalTableSegment>,
                            >())
                            .map_err(RelationalError::from_admission)?;
                        let schema_name =
                            clone_string_with_allocations(&schema.name, Some(&map_context))?;
                        let segment_name =
                            clone_arc_str_with_allocations(&schema.name, Some(&map_context))?;
                        let mut memory = map_context.memory.into_inner();
                        next._metadata_memory
                            .append_retained(&mut memory, &context.work)
                            .map_err(RelationalError::from_work)?;
                        let unit = context.start_unit().map_err(RelationalError::from_work)?;
                        next.segments.insert(segment_name, segment);
                        next.schemas.insert(schema_name, owned_schema);
                        next.bump_schema_epoch();
                        unit.finish();
                    }
                    None => {
                        next.segments.insert(
                            Arc::from(schema.name.as_str()),
                            Arc::new(RelationalTableSegment::default()),
                        );
                        next.schemas
                            .insert(schema.name.clone(), Arc::new(schema.into()));
                        next.bump_schema_epoch();
                    }
                }
            }
            RelationalWrite::BackfillSearchIndexChunk {
                table,
                max_rows,
                max_work_units,
            } => {
                if max_rows == 0 || max_work_units == 0 {
                    return Err(RelationalError::Schema(
                        "search index backfill chunk limits must be positive".into(),
                    ));
                }
                if !next
                    .table_schema(&table)
                    .is_some_and(|schema| schema.search_index().is_some())
                {
                    return Err(RelationalError::Schema(format!(
                        "unknown search index {table}"
                    )));
                }
                backfill_chunks.push((table, max_rows, max_work_units));
            }
            RelationalWrite::DropMaterializedView { table } => {
                if !next
                    .table_schema(&table)
                    .is_some_and(|schema| schema.materialized_view.is_some())
                {
                    return Err(RelationalError::Schema(format!(
                        "unknown materialized view {table}"
                    )));
                }
                next.schemas.remove(&table);
                next.segments.remove(table.as_str());
                changed_keys.remove(table.as_str());
                touched.remove(table.as_str());
                next.bump_schema_epoch();
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &table,
                    checkpoint_allocations,
                )?;
                insert_table_name_with_allocations(
                    &mut projection_rebuild_tables,
                    &table,
                    checkpoint_allocations,
                )?;
            }
            RelationalWrite::DropTable { table } => {
                let Some(schema) = next.table_schema(&table) else {
                    return Err(RelationalError::Schema(format!("unknown table {table}")));
                };
                if schema.search_index().is_some() {
                    return Err(RelationalError::Schema(format!(
                        "{table} is a search index; use DROP SEARCH INDEX"
                    )));
                }
                if schema.materialized_view.is_some() {
                    return Err(RelationalError::Schema(format!(
                        "{table} is a materialized view; use DROP MATERIALIZED VIEW"
                    )));
                }
                for (other_name, other_schema) in next.schemas.iter() {
                    if other_name == &table {
                        continue;
                    }
                    if let Some(view) = &other_schema.materialized_view
                        && view.source == table
                    {
                        let kind = if view.search.is_some() {
                            "search index"
                        } else {
                            "materialized view"
                        };
                        return Err(RelationalError::Schema(format!(
                            "cannot drop table {table} because {kind} {other_name} depends on it"
                        )));
                    }
                    if other_schema
                        .foreign_keys
                        .iter()
                        .any(|fk| fk.referenced_table == table)
                    {
                        return Err(RelationalError::Constraint(format!(
                            "cannot drop table {table} because foreign key on table {other_name} references it"
                        )));
                    }
                }
                next.schemas.remove(&table);
                next.segments.remove(table.as_str());
                changed_keys.remove(table.as_str());
                touched.remove(table.as_str());
                next.bump_schema_epoch();
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &table,
                    checkpoint_allocations,
                )?;
                insert_table_name_with_allocations(
                    &mut projection_rebuild_tables,
                    &table,
                    checkpoint_allocations,
                )?;
            }
            RelationalWrite::AdvanceIdentity {
                table,
                column,
                next_value,
            } => {
                let Some(existing) = next.schemas.get(&table) else {
                    return Err(RelationalError::Schema(format!("unknown table {table}")));
                };
                let mut updated = RelationalTableSchema::clone(existing);
                let Some(position) = updated.column_position(&column) else {
                    return Err(RelationalError::Schema(format!(
                        "table {table} has no column {column}"
                    )));
                };
                let Some(RelationalColumnDefault::Identity(spec)) =
                    updated.columns[position].default.as_mut()
                else {
                    return Err(RelationalError::Schema(format!(
                        "column {table}.{column} is not an IDENTITY column"
                    )));
                };
                spec.next_value = next_value;
                next.schemas.insert(table, Arc::new(updated.into()));
                next.bump_schema_epoch();
            }
            RelationalWrite::DropIndex { table, index } => {
                if index.is_empty() || is_reserved_relational_index_name(&index) {
                    return Err(RelationalError::Schema(format!(
                        "cannot drop reserved or invalid index {index}"
                    )));
                }
                let index_position = {
                    let schema = next
                        .schemas
                        .get(&table)
                        .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                    if schema.search_index().is_some() {
                        return Err(RelationalError::Schema(format!(
                            "{table} is a search index; use DROP SEARCH INDEX"
                        )));
                    }
                    let index_position = schema
                        .indexes
                        .iter()
                        .position(|item| item.name == index)
                        .ok_or_else(|| {
                            RelationalError::Schema(format!(
                                "unknown index {index} on table {table}"
                            ))
                        })?;
                    let dropped = &schema.indexes[index_position];
                    if dropped.unique && dropped.predicate.is_none() {
                        let has_replacement = |columns: &[String]| {
                            (!columns.is_empty() && columns == schema.primary_key)
                                || schema
                                    .unique_constraints
                                    .iter()
                                    .any(|candidate| candidate.as_slice() == columns)
                                || schema.indexes.iter().enumerate().any(|(pos, candidate)| {
                                    pos != index_position
                                        && candidate.unique
                                        && candidate.predicate.is_none()
                                        && candidate.columns == columns
                                })
                        };
                        for (dependent_table, dependent_schema) in next.schemas.iter() {
                            if dependent_schema.foreign_keys.iter().any(|fk| {
                                fk.referenced_table == table
                                    && fk.referenced_columns == dropped.columns
                                    && !has_replacement(&fk.referenced_columns)
                            }) {
                                return Err(RelationalError::Constraint(format!(
                                    "cannot drop index {index} on table {table} because a foreign key on table {dependent_table} depends on it"
                                )));
                            }
                        }
                    }
                    index_position
                };
                let schema = next
                    .schemas
                    .get_mut(&table)
                    .expect("validated table schema");
                match checkpoint_allocations {
                    Some(context) => {
                        *schema =
                            schema.checkpoint_edit(&context.work, |schema, _allocations| {
                                schema.indexes.remove(index_position);
                                Ok(())
                            })?;
                    }
                    None => {
                        Arc::make_mut(schema).indexes.remove(index_position);
                    }
                }
                next.bump_schema_epoch();
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &table,
                    checkpoint_allocations,
                )?;
                insert_touched_table_with_allocations(
                    &mut touched,
                    &table,
                    checkpoint_allocations,
                )?;
            }
            RelationalWrite::AddColumn { table, column } => {
                if let Some(context) = checkpoint_allocations {
                    let row_count = add_column_with_allocations(
                        &mut next,
                        &table,
                        &column,
                        limits,
                        overflow_config,
                        context,
                    )?;
                    next.bump_schema_epoch();
                    insert_table_name_with_allocations(
                        &mut full_index_rebuild,
                        &table,
                        checkpoint_allocations,
                    )?;
                    if row_count != 0 {
                        insert_table_name_with_allocations(
                            &mut projection_rebuild_tables,
                            &table,
                            checkpoint_allocations,
                        )?;
                    }
                    insert_touched_table_with_allocations(
                        &mut touched,
                        &table,
                        checkpoint_allocations,
                    )?;
                    continue;
                }

                let mut schema = next
                    .schemas
                    .get(&table)
                    .map(|schema| schema.schema.clone())
                    .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                if schema.column_position(&column.name).is_some() {
                    return Err(RelationalError::Schema(format!(
                        "table {table} already has column {}",
                        column.name
                    )));
                }
                let segment = next.segments.get(table.as_str()).ok_or_else(|| {
                    RelationalError::Schema(format!(
                        "table {table} is missing its relational row segment"
                    ))
                })?;
                let row_count = segment.rows.len();
                if row_count > limits.max_rows.get() {
                    return Err(RelationalError::Admission(format!(
                        "ALTER TABLE {table} rewrites {row_count} rows, exceeding max_rows {}",
                        limits.max_rows
                    )));
                }
                let fill = match column.default.clone() {
                    None => RelationalValue::Null,
                    Some(RelationalColumnDefault::Literal(value)) => value,
                    Some(
                        RelationalColumnDefault::UuidV7
                        | RelationalColumnDefault::CurrentTimestamp(_)
                        | RelationalColumnDefault::Identity(_),
                    ) if row_count == 0 => RelationalValue::Null,
                    Some(RelationalColumnDefault::Identity(_)) => {
                        return Err(RelationalError::Schema(format!(
                            "ALTER TABLE {table} cannot add IDENTITY column {} to a non-empty table",
                            column.name
                        )));
                    }
                    Some(RelationalColumnDefault::UuidV7) => {
                        return Err(RelationalError::Schema(format!(
                            "ALTER TABLE {table} cannot add column {} with uuidv7() default to a non-empty table",
                            column.name
                        )));
                    }
                    Some(RelationalColumnDefault::CurrentTimestamp(_)) => {
                        return Err(RelationalError::Schema(format!(
                            "ALTER TABLE {table} cannot add column {} with a clock default to a non-empty table",
                            column.name
                        )));
                    }
                };
                if !column.nullable && matches!(&fill, RelationalValue::Null) && row_count != 0 {
                    return Err(RelationalError::Constraint(format!(
                        "ALTER TABLE {table} cannot add NOT NULL column {} without a default to a non-empty table",
                        column.name
                    )));
                }
                let rewrite_bytes = segment
                    .rows
                    .iter()
                    .map(|(key, row)| {
                        relational_row_entry_bytes(key, row)
                            .saturating_add(fill.estimated_payload_bytes())
                    })
                    .fold(0usize, usize::saturating_add);
                if rewrite_bytes > limits.max_payload_bytes.get() {
                    return Err(RelationalError::Admission(format!(
                        "ALTER TABLE {table} rewrites {rewrite_bytes} resident bytes, exceeding max_payload_bytes {}",
                        limits.max_payload_bytes
                    )));
                }
                schema.columns.push(column);
                validate_table_schema(&schema)?;
                let mut fill_values = vec![RelationalValue::Null; schema.columns.len() - 1];
                fill_values.push(fill);
                let mut fill_row = RelationalRow::new(fill_values);
                overflow::externalize_row(&mut next, &schema, &mut fill_row, overflow_config)?;
                let fill = fill_row
                    .values()
                    .last()
                    .cloned()
                    .expect("validated relational schema contains the added column");
                let segment = next
                    .segments
                    .get_mut(table.as_str())
                    .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                Arc::make_mut(segment).rows.append_value_to_all(&fill);
                next.schemas.insert(table.clone(), Arc::new(schema.into()));
                next.bump_schema_epoch();
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &table,
                    checkpoint_allocations,
                )?;
                if row_count != 0 {
                    insert_table_name_with_allocations(
                        &mut projection_rebuild_tables,
                        &table,
                        checkpoint_allocations,
                    )?;
                }
                insert_touched_table_with_allocations(
                    &mut touched,
                    &table,
                    checkpoint_allocations,
                )?;
            }
            RelationalWrite::RenameTable { table, new_name } => {
                let Some(schema) = next.table_schema(&table) else {
                    return Err(RelationalError::Schema(format!("unknown table {table}")));
                };
                if schema.search_index().is_some() {
                    return Err(RelationalError::Schema(format!(
                        "{table} is a search index; cannot rename with ALTER TABLE"
                    )));
                }
                if schema.materialized_view.is_some() {
                    return Err(RelationalError::Schema(format!(
                        "{table} is a materialized view; cannot rename with ALTER TABLE"
                    )));
                }
                if new_name.is_empty() {
                    return Err(RelationalError::Schema(
                        "new table name must not be empty".to_string(),
                    ));
                }
                if next.schemas.contains_key(&new_name) {
                    return Err(RelationalError::Schema(format!(
                        "table {new_name} already exists"
                    )));
                }
                ensure_no_dependent_views_or_search_indexes(&next, &table, "rename")?;
                let referencing_tables = next
                    .schemas
                    .iter()
                    .filter(|(other_name, other_schema)| {
                        *other_name != &table
                            && other_schema
                                .foreign_keys
                                .iter()
                                .any(|fk| fk.referenced_table == table)
                    })
                    .map(|(other_name, _)| other_name.clone())
                    .collect::<Vec<_>>();
                let old_schema = next.schemas.remove(&table).expect("validated table schema");
                let renamed_schema = match checkpoint_allocations {
                    Some(context) => old_schema.checkpoint_edit(&context.work, |schema, _| {
                        schema.name = new_name.clone();
                        for fk in &mut schema.foreign_keys {
                            if fk.referenced_table == table {
                                fk.referenced_table = new_name.clone();
                            }
                        }
                        validate_table_schema(schema)
                    })?,
                    None => {
                        let mut updated = old_schema.schema.clone();
                        updated.name = new_name.clone();
                        for fk in &mut updated.foreign_keys {
                            if fk.referenced_table == table {
                                fk.referenced_table = new_name.clone();
                            }
                        }
                        validate_table_schema(&updated)?;
                        Arc::new(updated.into())
                    }
                };
                let segment = next.segments.remove(table.as_str()).ok_or_else(|| {
                    RelationalError::Schema(format!(
                        "table {table} is missing its relational row segment"
                    ))
                })?;
                next.schemas.insert(new_name.clone(), renamed_schema);
                next.segments.insert(Arc::from(new_name.as_str()), segment);
                for referencing_table in referencing_tables {
                    let ref_schema = next
                        .schemas
                        .get_mut(&referencing_table)
                        .expect("validated referencing table");
                    match checkpoint_allocations {
                        Some(context) => {
                            *ref_schema =
                                ref_schema.checkpoint_edit(&context.work, |schema, _| {
                                    for fk in &mut schema.foreign_keys {
                                        if fk.referenced_table == table {
                                            fk.referenced_table = new_name.clone();
                                        }
                                    }
                                    Ok(())
                                })?;
                        }
                        None => {
                            for fk in &mut Arc::make_mut(ref_schema).foreign_keys {
                                if fk.referenced_table == table {
                                    fk.referenced_table = new_name.clone();
                                }
                            }
                        }
                    }
                }
                changed_keys.remove(table.as_str());
                touched.remove(table.as_str());
                next.bump_schema_epoch();
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &table,
                    checkpoint_allocations,
                )?;
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &new_name,
                    checkpoint_allocations,
                )?;
                insert_table_name_with_allocations(
                    &mut projection_rebuild_tables,
                    &table,
                    checkpoint_allocations,
                )?;
                insert_table_name_with_allocations(
                    &mut projection_rebuild_tables,
                    &new_name,
                    checkpoint_allocations,
                )?;
                insert_touched_table_with_allocations(
                    &mut touched,
                    &new_name,
                    checkpoint_allocations,
                )?;
            }
            RelationalWrite::RenameColumn {
                table,
                old_name,
                new_name,
            } => {
                let Some(schema) = next.table_schema(&table) else {
                    return Err(RelationalError::Schema(format!("unknown table {table}")));
                };
                if schema.search_index().is_some() {
                    return Err(RelationalError::Schema(format!(
                        "{table} is a search index; cannot rename column"
                    )));
                }
                if schema.materialized_view.is_some() {
                    return Err(RelationalError::Schema(format!(
                        "{table} is a materialized view; cannot rename column"
                    )));
                }
                if schema.column_position(&old_name).is_none() {
                    return Err(RelationalError::Schema(format!(
                        "unknown column {old_name} on table {table}"
                    )));
                }
                if new_name.is_empty() {
                    return Err(RelationalError::Schema(
                        "new column name must not be empty".to_string(),
                    ));
                }
                if schema.column_position(&new_name).is_some() {
                    return Err(RelationalError::Schema(format!(
                        "column {new_name} of relation {table} already exists"
                    )));
                }
                ensure_no_dependent_views_or_search_indexes(&next, &table, "alter")?;
                let referencing_tables = next
                    .schemas
                    .iter()
                    .filter(|(other_name, other_schema)| {
                        *other_name != &table
                            && other_schema.foreign_keys.iter().any(|fk| {
                                fk.referenced_table == table
                                    && fk.referenced_columns.iter().any(|c| c == &old_name)
                            })
                    })
                    .map(|(other_name, _)| other_name.clone())
                    .collect::<Vec<_>>();
                let target_schema = next
                    .schemas
                    .get_mut(&table)
                    .expect("validated table schema");
                match checkpoint_allocations {
                    Some(context) => {
                        *target_schema =
                            target_schema.checkpoint_edit(&context.work, |schema, _| {
                                rename_column_in_schema(schema, &table, &old_name, &new_name)
                            })?;
                    }
                    None => {
                        let mut updated = target_schema.schema.clone();
                        rename_column_in_schema(&mut updated, &table, &old_name, &new_name)?;
                        *target_schema = Arc::new(updated.into());
                    }
                }
                for referencing_table in referencing_tables {
                    let ref_schema = next
                        .schemas
                        .get_mut(&referencing_table)
                        .expect("validated referencing table");
                    match checkpoint_allocations {
                        Some(context) => {
                            *ref_schema =
                                ref_schema.checkpoint_edit(&context.work, |schema, _| {
                                    for fk in &mut schema.foreign_keys {
                                        if fk.referenced_table == table {
                                            for col in &mut fk.referenced_columns {
                                                if col == &old_name {
                                                    *col = new_name.clone();
                                                }
                                            }
                                        }
                                    }
                                    Ok(())
                                })?;
                        }
                        None => {
                            for fk in &mut Arc::make_mut(ref_schema).foreign_keys {
                                if fk.referenced_table == table {
                                    for col in &mut fk.referenced_columns {
                                        if col == &old_name {
                                            *col = new_name.clone();
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                next.bump_schema_epoch();
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &table,
                    checkpoint_allocations,
                )?;
                insert_touched_table_with_allocations(
                    &mut touched,
                    &table,
                    checkpoint_allocations,
                )?;
            }
            RelationalWrite::DropColumn { table, column } => {
                if let Some(context) = checkpoint_allocations {
                    let row_count =
                        drop_column_with_allocations(&mut next, &table, &column, limits, context)?;
                    next.bump_schema_epoch();
                    insert_table_name_with_allocations(
                        &mut full_index_rebuild,
                        &table,
                        checkpoint_allocations,
                    )?;
                    if row_count != 0 {
                        insert_table_name_with_allocations(
                            &mut projection_rebuild_tables,
                            &table,
                            checkpoint_allocations,
                        )?;
                    }
                    insert_touched_table_with_allocations(
                        &mut touched,
                        &table,
                        checkpoint_allocations,
                    )?;
                    continue;
                }
                let col_pos = validate_drop_column(&next, &table, &column)?;
                let mut schema = next
                    .schemas
                    .get(&table)
                    .map(|schema| schema.schema.clone())
                    .expect("validated table schema");
                let segment = next.segments.get(table.as_str()).ok_or_else(|| {
                    RelationalError::Schema(format!(
                        "table {table} is missing its relational row segment"
                    ))
                })?;
                let row_count = segment.rows.len();
                if row_count > limits.max_rows.get() {
                    return Err(RelationalError::Admission(format!(
                        "ALTER TABLE {table} rewrites {row_count} rows, exceeding max_rows {}",
                        limits.max_rows
                    )));
                }
                let rewrite_bytes = segment
                    .rows
                    .iter()
                    .map(|(key, row)| relational_row_entry_bytes(key, row))
                    .fold(0usize, usize::saturating_add);
                if rewrite_bytes > limits.max_payload_bytes.get() {
                    return Err(RelationalError::Admission(format!(
                        "ALTER TABLE {table} rewrites {rewrite_bytes} resident bytes, exceeding max_payload_bytes {}",
                        limits.max_payload_bytes
                    )));
                }
                schema.columns.remove(col_pos);
                validate_table_schema(&schema)?;
                let segment = next
                    .segments
                    .get_mut(table.as_str())
                    .expect("validated table segment");
                Arc::make_mut(segment)
                    .rows
                    .remove_column_from_all(col_pos)?;
                next.schemas.insert(table.clone(), Arc::new(schema.into()));
                next.bump_schema_epoch();
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &table,
                    checkpoint_allocations,
                )?;
                if row_count != 0 {
                    insert_table_name_with_allocations(
                        &mut projection_rebuild_tables,
                        &table,
                        checkpoint_allocations,
                    )?;
                }
                insert_touched_table_with_allocations(
                    &mut touched,
                    &table,
                    checkpoint_allocations,
                )?;
            }
            RelationalWrite::CreateIndex { table, index } => {
                let schema = next
                    .schemas
                    .get_mut(&table)
                    .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                validate_column_list(schema, &index.columns, "index")?;
                if let Some(predicate) = &index.predicate {
                    validate_index_predicate(schema, predicate)?;
                }
                validate_included_column_list(schema, &index.columns, &index.included_columns)?;
                if index.name.is_empty()
                    || is_reserved_relational_index_name(&index.name)
                    || schema.indexes.iter().any(|item| item.name == index.name)
                {
                    return Err(RelationalError::Schema(format!(
                        "invalid or duplicate index {}",
                        index.name
                    )));
                }
                match checkpoint_allocations {
                    Some(context) => {
                        *schema =
                            schema.checkpoint_edit(&context.work, |schema, allocations| {
                                let index =
                                    clone_index_schema_with_allocations(&index, allocations)?;
                                allocations
                                    .push(&mut schema.indexes, index)
                                    .map_err(RelationalError::from_admission)
                            })?;
                    }
                    None => Arc::make_mut(schema).indexes.push(index),
                }
                next.bump_schema_epoch();
                insert_table_name_with_allocations(
                    &mut full_index_rebuild,
                    &table,
                    checkpoint_allocations,
                )?;
                insert_touched_table_with_allocations(
                    &mut touched,
                    &table,
                    checkpoint_allocations,
                )?;
            }
            RelationalWrite::Insert { table, rows, mode } => {
                let schema =
                    Arc::clone(next.schemas.get(&table).ok_or_else(|| {
                        RelationalError::Schema(format!("unknown table {table}"))
                    })?);
                let preparation_context = checkpoint_allocations.map(|context| {
                    crate::background::CheckpointDecodeContext {
                        work: context.work.clone(),
                        memory: Default::default(),
                    }
                });
                let primary_key = small_column_positions_with_allocations(
                    &schema,
                    &schema.primary_key,
                    preparation_context.as_ref(),
                )?;
                let affected_rows = rows.len();
                let logical_rows = capture_mutation_rows.then(|| rows.clone());
                let prepared_rows = if let Some(context) = &preparation_context {
                    let mut prepared = context
                        .vector_capacity(rows.len())
                        .map_err(RelationalError::from_admission)?;
                    for mut row in rows {
                        validate_row(&schema, &row)?;
                        overflow::externalize_row_with_allocations(
                            &mut next,
                            &schema,
                            &mut row,
                            overflow_config,
                            checkpoint_allocations,
                        )?;
                        let unit = context.start_unit().map_err(RelationalError::from_work)?;
                        prepared.push(row);
                        unit.finish();
                    }
                    prepared
                } else {
                    let mut prepared = rows;
                    for row in &mut prepared {
                        validate_row(&schema, row)?;
                        overflow::externalize_row_with_allocations(
                            &mut next,
                            &schema,
                            row,
                            overflow_config,
                            checkpoint_allocations,
                        )?;
                    }
                    prepared
                };
                let segment = next.segments.get_mut(table.as_str()).ok_or_else(|| {
                    RelationalError::Schema(format!("missing row segment for table {table}"))
                })?;
                let segment = mutable_segment_with_allocations(segment, checkpoint_allocations)?;
                for row in prepared_rows {
                    let key = segment.allocate_row_handle(
                        &row,
                        primary_key.as_slice(),
                        checkpoint_allocations,
                    )?;
                    if mode == RelationalInsertMode::Error && segment.rows.contains_key(&key) {
                        return Err(RelationalError::Constraint(format!(
                            "duplicate primary key in table {table}"
                        )));
                    }
                    let mut keys = changed_table_keys_small_with_allocations(
                        &mut changed_keys,
                        &table,
                        checkpoint_allocations,
                    )?;
                    insert_changed_key_small_with_allocations(
                        &mut keys,
                        &key,
                        checkpoint_allocations,
                    )?;
                    segment
                        .rows
                        .insert_with_allocations(key, row, checkpoint_allocations)?;
                }
                insert_touched_table_with_allocations(
                    &mut touched,
                    &table,
                    checkpoint_allocations,
                )?;
                if capture_mutation_outcomes {
                    mutation_outcomes.push(RelationalMutationOutcome {
                        table,
                        affected_rows,
                        conflict_rows: 0,
                        rows: logical_rows.unwrap_or_default(),
                    });
                }
            }
            RelationalWrite::Upsert {
                table,
                rows,
                conflict_columns,
                action,
            } => {
                let outcome = apply_upsert(
                    &mut next,
                    &table,
                    rows,
                    &conflict_columns,
                    &action,
                    overflow_config,
                    UpsertIndexContext {
                        changed_keys: changed_table_keys_with_allocations(
                            changed_keys.promote_to_map(),
                            &table,
                            checkpoint_allocations,
                        )?,
                        constraint_index,
                        replay_access_tracker: replay_access_tracker.as_mut(),
                        capture_mutation_outcome: capture_mutation_rows,
                        outcome_hydration: &mut outcome_hydration,
                        checkpoint_allocations,
                    },
                )?;
                insert_touched_table_with_allocations(
                    &mut touched,
                    &table,
                    checkpoint_allocations,
                )?;
                if capture_mutation_outcomes {
                    mutation_outcomes.push(outcome);
                }
            }
            RelationalWrite::DeleteByPrimaryKey { .. }
            | RelationalWrite::DeleteWhere { .. }
            | RelationalWrite::UpdateWhere { .. } => {
                unreachable!("borrowed write arms are handled before owned conversion")
            }
        }
    }
    apply_delete_cascades(
        &mut next,
        &mut deleted_rows,
        DeleteCascadeContext {
            limits,
            admitted_rows,
            admitted_payload_bytes,
            unbounded_delete_rows,
            unbounded_delete_payload_bytes,
            changed_keys: &mut changed_keys,
            touched: &mut touched,
            replay_access_tracker: replay_access_tracker.as_mut(),
            checkpoint_allocations,
            queue_allocations: deletion_context.as_ref(),
        },
    )?;
    let search_index_hydration_targets = if index_mode
        == TransactionIndexMode::AuthoritativeBaseDryRun
    {
        let changed_map = changed_keys.promote_to_map();
        materialized_view::collect_search_index_hydration_targets(
            state,
            &next,
            changed_map,
            limits,
        )?
    } else {
        if !deferred_search_indexes.is_empty()
            || !backfill_chunks.is_empty()
            || next
                .schemas
                .values()
                .any(|schema| schema.materialized_view.is_some())
        {
            let changed_map = changed_keys.promote_to_map();
            let touched_set = touched.promote_to_set();
            for table in &deferred_search_indexes {
                materialized_view::init_deferred_search_index(
                    state,
                    &mut next,
                    table,
                    changed_map,
                    touched_set,
                    materialized_view::MaintenanceOptions {
                        limits,
                        overflow_config,
                        allocations: checkpoint_allocations,
                        replay_access_tracker: replay_access_tracker.as_mut(),
                        task_context,
                    },
                )?;
            }
            if next
                .schemas
                .values()
                .any(|schema| schema.materialized_view.is_some())
            {
                materialized_view::maintain(
                    state,
                    &mut next,
                    changed_map,
                    touched_set,
                    &created_views,
                    materialized_view::MaintenanceOptions {
                        limits,
                        overflow_config,
                        allocations: checkpoint_allocations,
                        replay_access_tracker: replay_access_tracker.as_mut(),
                        task_context,
                    },
                )?;
            }
            for (table, max_rows, max_work_units) in backfill_chunks {
                let (affected_rows, completed) = materialized_view::backfill_search_index_chunk(
                    state,
                    &mut next,
                    materialized_view::BackfillChunkRequest {
                        table: &table,
                        max_rows,
                        max_work_units,
                    },
                    changed_map,
                    touched_set,
                    materialized_view::MaintenanceOptions {
                        limits,
                        overflow_config,
                        allocations: checkpoint_allocations,
                        replay_access_tracker: replay_access_tracker.as_mut(),
                        task_context,
                    },
                )?;
                if completed {
                    // Completing backfill transitions the search index schema from the
                    // pending layout tag (5) back to the ordinary layout tag (3), so
                    // canonical row-page checkpoints must rewrite this table's schema.
                    insert_table_name_with_allocations(
                        &mut full_index_rebuild,
                        &table,
                        checkpoint_allocations,
                    )?;
                }
                if capture_mutation_outcomes {
                    mutation_outcomes.push(RelationalMutationOutcome {
                        table,
                        affected_rows,
                        conflict_rows: 0,
                        rows: Vec::new(),
                    });
                }
            }
        }
        Vec::new()
    };
    if !next.overflow_segments.is_empty()
        || !full_index_rebuild.is_empty()
        || !projection_rebuild_tables.is_empty()
        || !state.materialized_rows_resident
        || !next.materialized_rows_resident
    {
        let changed_map = changed_keys.promote_to_map();
        overflow::prune_unreachable_segments_after_changes(
            state,
            &mut next,
            changed_map,
            !full_index_rebuild.is_empty() || !projection_rebuild_tables.is_empty(),
            checkpoint_allocations,
        )?;
    }
    if index_mode == TransactionIndexMode::Materialized {
        for table in touched.iter() {
            if !next.schemas.contains_key(table) {
                continue;
            }
            if full_index_rebuild.contains(table) {
                match checkpoint_allocations {
                    Some(context) => rebuild_indexes_with_allocations(&mut next, table, context)?,
                    None => rebuild_indexes(&mut next, table)?,
                }
            } else if let Some(keys) = changed_keys.get(table) {
                match checkpoint_allocations {
                    Some(context) => refresh_indexes_for_keys_small_with_allocations(
                        state,
                        &mut next,
                        table,
                        keys,
                        true,
                        Some(context),
                    )?,
                    None => refresh_indexes_for_keys_small(state, &mut next, table, keys, true)?,
                }
            }
        }
    }
    let index_capture = index_capture_limits
        .map(|capture_limits| match checkpoint_allocations {
            Some(context) => capture_relational_index_changes_small_with_allocations(
                state,
                &next,
                ChangedKeysView::Small(&changed_keys),
                &full_index_rebuild,
                capture_limits,
                Some(context),
            ),
            None => Ok(capture_relational_index_changes_small(
                state,
                &next,
                &changed_keys,
                &full_index_rebuild,
                capture_limits,
            )),
        })
        .transpose()?;
    let row_capture = row_capture_limits
        .map(|capture_limits| match checkpoint_allocations {
            Some(context) => capture_relational_row_changes_small_with_allocations(
                state,
                &next,
                ChangedKeysView::Small(&changed_keys),
                &full_index_rebuild,
                capture_limits,
                Some(context),
            ),
            None => Ok(capture_relational_row_changes_small(
                state,
                &next,
                &changed_keys,
                &full_index_rebuild,
                capture_limits,
            )),
        })
        .transpose()?;
    let primary_key_changes = primary_key_capture_limits.map(|capture_limits| {
        capture_relational_primary_key_changes_small(
            state,
            &next,
            ChangedKeysView::Small(&changed_keys),
            &projection_rebuild_tables,
            capture_limits,
        )
    });
    let replay_access = if let Some(mut tracker) = replay_access_tracker {
        tracker.record_changed_keys(&changed_keys)?;
        Some(tracker.finish()?)
    } else {
        None
    };
    match (index_mode, constraint_index) {
        (TransactionIndexMode::Materialized, None) => {
            validate_foreign_keys_incremental_small(
                state,
                &next,
                ChangedKeysView::Small(&changed_keys),
                &full_index_rebuild,
                checkpoint_allocations,
            )?;
        }
        (TransactionIndexMode::Authoritative, Some(constraint_index)) => {
            let changes = index_capture
                .as_ref()
                .expect("authoritative constraints require index change capture")
                .changes()?;
            let changed_map = changed_keys.promote_to_map();
            constraints::validate_authoritative_constraints(
                state,
                &next,
                changed_map,
                changes,
                constraint_index,
            )?;
        }
        (
            TransactionIndexMode::AuthoritativeRecovery
            | TransactionIndexMode::AuthoritativeBaseDryRun,
            None,
        ) => {}
        _ => {
            return Err(RelationalError::Corruption(
                "relational transaction index mode does not match its constraint source"
                    .to_string(),
            ));
        }
    }
    Ok(TransactionApplyResult {
        state: next,
        index_capture,
        row_capture,
        replay_access,
        primary_key_changes,
        mutation_outcomes,
        search_index_hydration_targets,
    })
}

struct UpsertIndexContext<'a> {
    changed_keys: &'a mut BTreeSet<RelationalKey>,
    constraint_index: Option<&'a dyn RelationalConstraintIndex>,
    replay_access_tracker: Option<&'a mut RelationalReplayAccessTracker>,
    capture_mutation_outcome: bool,
    outcome_hydration: &'a mut RelationalHydrationBudget,
    checkpoint_allocations: Option<&'a crate::background::CheckpointDecodeContext>,
}

fn apply_upsert(
    state: &mut RelationalState,
    table: &str,
    rows: Vec<RelationalRow>,
    conflict_columns: &[String],
    action: &RelationalConflictAction,
    overflow_config: RelationalOverflowConfig,
    index_context: UpsertIndexContext<'_>,
) -> Result<RelationalMutationOutcome, RelationalError> {
    let UpsertIndexContext {
        changed_keys,
        constraint_index,
        mut replay_access_tracker,
        capture_mutation_outcome,
        outcome_hydration,
        checkpoint_allocations,
    } = index_context;
    let schema = Arc::clone(
        state
            .schemas
            .get(table)
            .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?,
    );
    let assignment_context =
        checkpoint_allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
    let conflict_positions =
        column_positions_with_allocations(&schema, conflict_columns, assignment_context.as_ref())?;
    if conflict_columns.is_empty()
        || !(conflict_columns == schema.primary_key
            || schema
                .unique_constraints
                .iter()
                .any(|columns| columns == conflict_columns)
            || schema.indexes.iter().any(|index| {
                index.unique && index.predicate.is_none() && index.columns == conflict_columns
            }))
    {
        return Err(RelationalError::Schema(format!(
            "UPSERT conflict target on table {table} must name a primary or unique key"
        )));
    }
    let primary_key_positions = column_positions_with_allocations(
        &schema,
        &schema.primary_key,
        assignment_context.as_ref(),
    )?;
    let assignments = match action {
        RelationalConflictAction::DoNothing => Vec::new(),
        RelationalConflictAction::Update(assignments) => collect_results_with_allocations(
            assignments.iter().map(|assignment| {
                let target = schema.column_position(&assignment.column).ok_or_else(|| {
                    RelationalError::Schema(format!(
                        "UPSERT assignment references unknown column {}",
                        assignment.column
                    ))
                })?;
                let source = match &assignment.value {
                    RelationalUpsertValue::ExcludedColumn(column) => {
                        let position = schema.column_position(column).ok_or_else(|| {
                            RelationalError::Schema(format!(
                                "UPSERT EXCLUDED references unknown column {column}"
                            ))
                        })?;
                        Some(position)
                    }
                    RelationalUpsertValue::Value(value) => {
                        validate_value_type(&schema.columns[target], value)?;
                        None
                    }
                };
                Ok((target, source, &assignment.value))
            }),
            assignments.len(),
            assignment_context.as_ref(),
        )?,
    };
    let conflict_context =
        checkpoint_allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
    let mut staged_conflicts = BTreeMap::<RelationalKey, Option<RelationalKey>>::new();
    let mut affected_rows = 0usize;
    let mut conflict_rows = 0usize;
    let mut returned_rows = Vec::new();
    for primary_key in changed_keys.iter() {
        let Some(row) = state.row(table, primary_key) else {
            continue;
        };
        let conflict_key =
            row_key_with_allocations(row, &conflict_positions, conflict_context.as_ref())?;
        if key_contains_null(&conflict_key) {
            continue;
        }
        let primary_key = clone_key_with_allocations(primary_key, conflict_context.as_ref())?;
        if insert_staged_conflict_with_allocations(
            &mut staged_conflicts,
            conflict_key,
            Some(primary_key),
            conflict_context.as_ref(),
        )?
        .is_some()
        {
            return Err(RelationalError::Constraint(format!(
                "UPSERT conflict target on table {table} is not unique within the transaction"
            )));
        }
    }

    for mut excluded in rows {
        validate_row(&schema, &excluded)?;
        let logical_excluded = capture_mutation_outcome.then(|| excluded.clone());
        overflow::externalize_row_with_allocations(
            state,
            &schema,
            &mut excluded,
            overflow_config,
            checkpoint_allocations,
        )?;
        let conflict_key =
            row_key_with_allocations(&excluded, &conflict_positions, conflict_context.as_ref())?;
        let conflict_has_null = conflict_key
            .0
            .iter()
            .any(|value| matches!(value, RelationalValue::Null));
        let existing_primary_key = if conflict_has_null {
            None
        } else if let Some(staged) = staged_conflicts.get(&conflict_key) {
            staged
                .as_ref()
                .map(|key| clone_key_with_allocations(key, conflict_context.as_ref()))
                .transpose()?
        } else {
            conflict_primary_key(
                state,
                table,
                &schema,
                conflict_columns,
                &conflict_key,
                changed_keys,
                RelationalConflictProbeContext {
                    constraint_index,
                    allocations: conflict_context.as_ref(),
                },
            )?
        };

        if let Some(existing_primary_key) = existing_primary_key {
            conflict_rows = conflict_rows.saturating_add(1);
            if let Some(tracker) = replay_access_tracker.as_deref_mut() {
                tracker.record(table, &existing_primary_key)?;
            }
            if matches!(action, RelationalConflictAction::DoNothing) {
                continue;
            }
            let existing = state
                .row(table, &existing_primary_key)
                .expect("conflict row was found in the same segment");
            let updated = RelationalRow::reconstruct_with_allocations(
                existing,
                checkpoint_allocations,
                |ordinal| {
                    let Some((_, source, assignment)) = assignments
                        .iter()
                        .rev()
                        .find(|(target, _, _)| *target == ordinal)
                    else {
                        return Ok(existing.values()[ordinal].as_ref());
                    };
                    Ok(match (source, *assignment) {
                        (Some(source), _) => excluded.values()[*source].as_ref(),
                        (None, RelationalUpsertValue::Value(value)) => value.as_ref(),
                        (None, RelationalUpsertValue::ExcludedColumn(_)) => {
                            unreachable!("excluded source position was resolved")
                        }
                    })
                },
            )?;
            validate_row(&schema, &updated)?;
            let updated_primary_key = if primary_key_positions.is_empty() {
                clone_key_with_allocations(&existing_primary_key, checkpoint_allocations)?
            } else {
                row_key_with_allocations(&updated, &primary_key_positions, checkpoint_allocations)?
            };
            let updated_conflict_key =
                row_key_with_allocations(&updated, &conflict_positions, checkpoint_allocations)?;
            insert_changed_key_with_allocations(
                changed_keys,
                &existing_primary_key,
                checkpoint_allocations,
            )?;
            insert_changed_key_with_allocations(
                changed_keys,
                &updated_primary_key,
                checkpoint_allocations,
            )?;
            {
                let segment = state
                    .segments
                    .get_mut(table)
                    .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
                let segment = mutable_segment_with_allocations(segment, checkpoint_allocations)?;
                segment
                    .rows
                    .remove_with_allocations(&existing_primary_key, checkpoint_allocations)?;
                segment.rows.insert_with_allocations(
                    clone_key_with_allocations(&updated_primary_key, conflict_context.as_ref())?,
                    updated,
                    checkpoint_allocations,
                )?;
            }
            insert_staged_conflict_with_allocations(
                &mut staged_conflicts,
                conflict_key,
                None,
                conflict_context.as_ref(),
            )?;
            if !key_contains_null(&updated_conflict_key) {
                insert_staged_conflict_with_allocations(
                    &mut staged_conflicts,
                    updated_conflict_key,
                    Some(clone_key_with_allocations(
                        &updated_primary_key,
                        conflict_context.as_ref(),
                    )?),
                    conflict_context.as_ref(),
                )?;
            }
            affected_rows = affected_rows.saturating_add(1);
            if capture_mutation_outcome {
                let stored = state
                    .row(table, &updated_primary_key)
                    .expect("updated conflict row was inserted");
                returned_rows.push(overflow::hydrate_row(
                    state,
                    stored,
                    outcome_hydration,
                    None,
                )?);
            }
        } else {
            let segment = state
                .segments
                .get_mut(table)
                .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
            let segment = mutable_segment_with_allocations(segment, checkpoint_allocations)?;
            let primary_key = segment.allocate_row_handle(
                &excluded,
                &primary_key_positions,
                checkpoint_allocations,
            )?;
            insert_changed_key_with_allocations(
                changed_keys,
                &primary_key,
                checkpoint_allocations,
            )?;
            if segment
                .rows
                .insert_with_allocations(
                    clone_key_with_allocations(&primary_key, conflict_context.as_ref())?,
                    excluded,
                    checkpoint_allocations,
                )?
                .is_some()
            {
                return Err(RelationalError::Constraint(format!(
                    "duplicate primary key in table {table}"
                )));
            }
            if !conflict_has_null {
                insert_staged_conflict_with_allocations(
                    &mut staged_conflicts,
                    conflict_key,
                    Some(primary_key),
                    conflict_context.as_ref(),
                )?;
            }
            affected_rows = affected_rows.saturating_add(1);
            if let Some(logical_excluded) = logical_excluded {
                returned_rows.push(logical_excluded);
            }
        }
    }
    Ok(RelationalMutationOutcome {
        table: table.to_string(),
        affected_rows,
        conflict_rows,
        rows: returned_rows,
    })
}

fn clone_key_with_allocations(
    key: &RelationalKey,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalKey, RelationalError> {
    match allocations {
        Some(context) => key.clone_with_allocations(context),
        None => Ok(key.clone()),
    }
}

fn insert_staged_conflict_with_allocations(
    conflicts: &mut BTreeMap<RelationalKey, Option<RelationalKey>>,
    key: RelationalKey,
    value: Option<RelationalKey>,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<Option<Option<RelationalKey>>, RelationalError> {
    if let Some(context) = allocations
        && !conflicts.contains_key(&key)
    {
        context
            .reserve(crate::cow::checkpoint_tree_node_bytes::<
                RelationalKey,
                Option<RelationalKey>,
            >())
            .map_err(RelationalError::from_admission)?;
    }
    let unit = allocations
        .map(|context| context.start_unit())
        .transpose()
        .map_err(RelationalError::from_work)?;
    let previous = conflicts.insert(key, value);
    if let Some(unit) = unit {
        unit.finish();
    }
    Ok(previous)
}

#[derive(Clone, Copy)]
struct RelationalConflictProbeContext<'a> {
    constraint_index: Option<&'a dyn RelationalConstraintIndex>,
    allocations: Option<&'a crate::background::CheckpointDecodeContext>,
}

fn row_matches_key(row: &RelationalRow, positions: &[usize], key: &RelationalKey) -> bool {
    positions.len() == key.0.len()
        && positions
            .iter()
            .zip(&key.0)
            .all(|(position, value)| &row.values()[*position] == value)
}

fn conflict_primary_key(
    state: &RelationalState,
    table: &str,
    schema: &RelationalTableSchema,
    conflict_columns: &[String],
    conflict_key: &RelationalKey,
    changed_keys: &BTreeSet<RelationalKey>,
    context: RelationalConflictProbeContext<'_>,
) -> Result<Option<RelationalKey>, RelationalError> {
    let definition_context =
        context
            .allocations
            .map(|context| crate::background::CheckpointDecodeContext {
                work: context.work.clone(),
                memory: Default::default(),
            });
    let definition = unique_index_definition_with_allocations(
        schema,
        conflict_columns,
        definition_context.as_ref(),
    )?
    .ok_or_else(|| {
        RelationalError::Schema(format!(
            "UPSERT conflict target on table {table} is not materialized"
        ))
    })?;
    if context.constraint_index.is_some() {
        return constraints::authoritative_conflict_primary_key(
            state,
            table,
            &definition,
            conflict_columns,
            conflict_key,
            changed_keys,
            context,
        );
    }
    if definition.role == RelationalIndexRole::Primary {
        return state
            .row(table, conflict_key)
            .map(|_| clone_key_with_allocations(conflict_key, context.allocations))
            .transpose();
    }
    if !state.materialized_index_postings_resident {
        let positions =
            column_positions_with_allocations(schema, conflict_columns, context.allocations)?;
        let mut matches = state
            .rows(table)
            .filter(|(_, row)| row_matches_key(row, &positions, conflict_key))
            .map(|(primary_key, _)| primary_key);
        let primary_key = matches.next();
        if matches.next().is_some() {
            return Err(RelationalError::Corruption(format!(
                "unique conflict target {} on table {table} has multiple visible rows during authoritative recovery",
                definition.name
            )));
        }
        return primary_key
            .map(|key| clone_key_with_allocations(key, context.allocations))
            .transpose();
    }
    let Some(keys) = state.index_prefix_lookup(table, &definition.name, conflict_key, 2) else {
        return Ok(None);
    };
    let primary_key = keys.first().copied();
    if keys.len() > 1 {
        return Err(RelationalError::Corruption(format!(
            "unique conflict index {} on table {table} has multiple visible rows",
            definition.name
        )));
    }
    primary_key
        .map(|key| clone_key_with_allocations(key, context.allocations))
        .transpose()
}

#[cfg(test)]
struct UpdateApplyContext<'a> {
    limits: RelationalMutationLimits,
    overflow_config: RelationalOverflowConfig,
    changed_keys: &'a mut BTreeSet<RelationalKey>,
    checkpoint_allocations: Option<&'a crate::background::CheckpointDecodeContext>,
    replay_access_tracker: Option<&'a mut RelationalReplayAccessTracker>,
    primary_key_lookup: bool,
    capture_mutation_outcome: bool,
    outcome_hydration: &'a mut RelationalHydrationBudget,
}

struct UpdateApplyContextSmall<'a> {
    limits: RelationalMutationLimits,
    overflow_config: RelationalOverflowConfig,
    changed_keys: ChangedKeySetMut<'a>,
    checkpoint_allocations: Option<&'a crate::background::CheckpointDecodeContext>,
    replay_access_tracker: Option<&'a mut RelationalReplayAccessTracker>,
    primary_key_lookup: bool,
    capture_mutation_outcome: bool,
    outcome_hydration: &'a mut RelationalHydrationBudget,
}

#[cfg(test)]
fn apply_update(
    state: &mut RelationalState,
    table: &str,
    assignments: &[RelationalUpdateAssignment],
    predicate: &RelationalPredicate,
    context: UpdateApplyContext<'_>,
) -> Result<(usize, Vec<RelationalRow>), RelationalError> {
    apply_update_small(
        state,
        table,
        assignments,
        predicate,
        UpdateApplyContextSmall {
            limits: context.limits,
            overflow_config: context.overflow_config,
            changed_keys: ChangedKeySetMut::Set(context.changed_keys),
            checkpoint_allocations: context.checkpoint_allocations,
            replay_access_tracker: context.replay_access_tracker,
            primary_key_lookup: context.primary_key_lookup,
            capture_mutation_outcome: context.capture_mutation_outcome,
            outcome_hydration: context.outcome_hydration,
        },
    )
}

const SMALL_UPDATE_ASSIGNMENTS: usize = 4;

struct UpdateEntry {
    /// Set only when an assignment may change a primary-key column.
    old_key: Option<RelationalKey>,
    new_key: RelationalKey,
    row: RelationalRow,
}

enum SmallUpdateItems<T> {
    Inline {
        items: [Option<T>; SMALL_UPDATE_ASSIGNMENTS],
        len: usize,
    },
    Heap(Vec<T>),
}

impl<T> SmallUpdateItems<T> {
    fn new(expected_len: usize) -> Self {
        if expected_len <= SMALL_UPDATE_ASSIGNMENTS {
            Self::Inline {
                items: [const { None }; SMALL_UPDATE_ASSIGNMENTS],
                len: 0,
            }
        } else {
            Self::Heap(Vec::with_capacity(expected_len))
        }
    }

    fn push(&mut self, value: T) {
        match self {
            Self::Inline { items, len } if *len < SMALL_UPDATE_ASSIGNMENTS => {
                items[*len] = Some(value);
                *len += 1;
            }
            Self::Inline { items, len } => {
                let mut heap = Vec::with_capacity((*len).saturating_add(1));
                for slot in &mut items[..*len] {
                    if let Some(item) = slot.take() {
                        heap.push(item);
                    }
                }
                heap.push(value);
                *self = Self::Heap(heap);
            }
            Self::Heap(heap) => heap.push(value),
        }
    }

    fn as_slice_iter(&self) -> impl Iterator<Item = &T> {
        let (inline, heap) = match self {
            Self::Inline { items, len } => (Some(&items[..*len]), None),
            Self::Heap(heap) => (None, Some(heap.as_slice())),
        };
        inline
            .into_iter()
            .flatten()
            .filter_map(Option::as_ref)
            .chain(heap.into_iter().flatten())
    }
}

enum SmallUpdateEntries<T> {
    Empty,
    One(T),
    Many(Vec<T>),
}

impl<T> SmallUpdateEntries<T> {
    fn push(&mut self, entry: T) {
        match self {
            Self::Empty => *self = Self::One(entry),
            Self::One(_) => {
                let Self::One(first) = std::mem::replace(self, Self::Empty) else {
                    unreachable!();
                };
                *self = Self::Many(vec![first, entry]);
            }
            Self::Many(entries) => entries.push(entry),
        }
    }

    fn iter(&self) -> impl Iterator<Item = &T> {
        let (one, many) = match self {
            Self::Empty => (None, None),
            Self::One(entry) => (Some(entry), None),
            Self::Many(entries) => (None, Some(entries.as_slice())),
        };
        one.into_iter().chain(many.into_iter().flatten())
    }

    fn into_entries(self) -> impl Iterator<Item = T> {
        let (one, many) = match self {
            Self::Empty => (None, None),
            Self::One(entry) => (Some(entry), None),
            Self::Many(entries) => (None, Some(entries.into_iter())),
        };
        one.into_iter().chain(many.into_iter().flatten())
    }
}

fn resolve_update_assignment<'a>(
    schema: &RelationalTableSchema,
    assignment: &'a RelationalUpdateAssignment,
    assignment_context: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(usize, ResolvedUpdateValue<'a>), RelationalError> {
    let target = schema.column_position(&assignment.column).ok_or_else(|| {
        RelationalError::Schema(format!(
            "UPDATE assignment references unknown column {}",
            assignment.column
        ))
    })?;
    let value = match &assignment.value {
        RelationalUpdateValue::Numeric(expression) => {
            let expression = expression.compile(schema, assignment_context)?;
            if !schema.columns[target]
                .scalar_type
                .logical_type()
                .is_numeric()
                || expression
                    .result_type
                    .is_some_and(|kind| !kind.is_numeric())
            {
                return Err(RelationalError::Schema(
                    "numeric assignment requires numeric operands and target".into(),
                ));
            }
            ResolvedUpdateValue::Numeric(expression)
        }
        RelationalUpdateValue::Column(column) => {
            let source = schema.column_position(column).ok_or_else(|| {
                RelationalError::Schema(format!(
                    "UPDATE assignment references unknown source column {column}"
                ))
            })?;
            if schema.columns[target].scalar_type != schema.columns[source].scalar_type {
                return Err(RelationalError::Schema(format!(
                    "UPDATE assignment from {column} has an incompatible type"
                )));
            }
            ResolvedUpdateValue::Column(source)
        }
        RelationalUpdateValue::Value(value) => {
            validate_value_type(&schema.columns[target], value)?;
            ResolvedUpdateValue::Value(value)
        }
        RelationalUpdateValue::BigIntArithmetic {
            left,
            operator,
            right,
        } => {
            if schema.columns[target].scalar_type != RelationalScalarType::BigInt {
                return Err(RelationalError::Schema(format!(
                    "UPDATE arithmetic assignment target {} must be BIGINT",
                    assignment.column
                )));
            }
            ResolvedUpdateValue::BigIntArithmetic {
                left: resolve_bigint_operand(schema, left)?,
                operator: *operator,
                right: resolve_bigint_operand(schema, right)?,
            }
        }
    };
    Ok((target, value))
}

enum UpdateSource<'a> {
    Write {
        assignments: &'a [RelationalUpdateAssignment],
        predicate: &'a RelationalPredicate,
    },
    Bound {
        assignments: &'a [bound_write::BoundUpdateAssignment],
        predicate: &'a bound_write::BoundPredicate,
        params: &'a bound_write::BoundParams,
    },
}

fn resolve_bound_update_assignment<'a>(
    schema: &RelationalTableSchema,
    assignment: &'a bound_write::BoundUpdateAssignment,
    params: &'a bound_write::BoundParams,
) -> Result<(usize, ResolvedUpdateValue<'a>), RelationalError> {
    use bound_write::{BoundBigIntOperand as B, BoundUpdateValue as V};
    let target = schema
        .column_position(assignment.column.as_ref())
        .ok_or_else(|| {
            RelationalError::Schema(format!(
                "UPDATE assignment references unknown column {}",
                assignment.column
            ))
        })?;
    let resolve_bigint = |operand: &'a B| -> Result<ResolvedBigIntOperand, RelationalError> {
        match operand {
            B::Column(name) => {
                let source = schema.column_position(name.as_ref()).ok_or_else(|| {
                    RelationalError::Schema(format!(
                        "UPDATE arithmetic source column {name} does not exist"
                    ))
                })?;
                if schema.columns[source].scalar_type != RelationalScalarType::BigInt {
                    return Err(RelationalError::Schema(format!(
                        "UPDATE arithmetic source column {name} must be BIGINT"
                    )));
                }
                Ok(ResolvedBigIntOperand::Column(source))
            }
            B::Value(value) => match value {
                RelationalValue::BigInt(value) => Ok(ResolvedBigIntOperand::Value(*value)),
                _ => Err(RelationalError::Schema(
                    "UPDATE arithmetic values must be non-null BIGINT scalars".to_string(),
                )),
            },
            B::Param(slot) => match params.get(*slot) {
                RelationalValue::BigInt(value) => Ok(ResolvedBigIntOperand::Value(*value)),
                _ => Err(RelationalError::Schema(
                    "UPDATE arithmetic values must be non-null BIGINT scalars".to_string(),
                )),
            },
        }
    };
    let value = match &assignment.value {
        V::Numeric(expression) => {
            let expression = numeric_expression::compile_bound(expression, params, schema)?;
            if !schema.columns[target]
                .scalar_type
                .logical_type()
                .is_numeric()
                || expression
                    .result_type
                    .is_some_and(|kind| !kind.is_numeric())
            {
                return Err(RelationalError::Schema(
                    "numeric assignment requires numeric operands and target".into(),
                ));
            }
            ResolvedUpdateValue::Numeric(expression)
        }
        V::Column(column) => {
            let source = schema.column_position(column.as_ref()).ok_or_else(|| {
                RelationalError::Schema(format!(
                    "UPDATE assignment references unknown source column {column}"
                ))
            })?;
            if schema.columns[target].scalar_type != schema.columns[source].scalar_type {
                return Err(RelationalError::Schema(format!(
                    "UPDATE assignment from {column} has an incompatible type"
                )));
            }
            ResolvedUpdateValue::Column(source)
        }
        V::Value(value) => {
            validate_value_type(&schema.columns[target], value)?;
            ResolvedUpdateValue::Value(value)
        }
        V::Param(slot) => {
            let value = params.get(*slot);
            validate_value_type(&schema.columns[target], value)?;
            ResolvedUpdateValue::Value(value)
        }
        V::BigIntArithmetic {
            left,
            operator,
            right,
        } => {
            if schema.columns[target].scalar_type != RelationalScalarType::BigInt {
                return Err(RelationalError::Schema(format!(
                    "UPDATE arithmetic assignment target {} must be BIGINT",
                    assignment.column
                )));
            }
            ResolvedUpdateValue::BigIntArithmetic {
                left: resolve_bigint(left)?,
                operator: *operator,
                right: resolve_bigint(right)?,
            }
        }
    };
    Ok((target, value))
}

fn apply_update_small(
    state: &mut RelationalState,
    table: &str,
    assignments: &[RelationalUpdateAssignment],
    predicate: &RelationalPredicate,
    context: UpdateApplyContextSmall<'_>,
) -> Result<(usize, Vec<RelationalRow>), RelationalError> {
    apply_update_small_source(
        state,
        table,
        UpdateSource::Write {
            assignments,
            predicate,
        },
        context,
    )
}

fn apply_update_small_source(
    state: &mut RelationalState,
    table: &str,
    source: UpdateSource<'_>,
    context: UpdateApplyContextSmall<'_>,
) -> Result<(usize, Vec<RelationalRow>), RelationalError> {
    let UpdateApplyContextSmall {
        limits,
        overflow_config,
        mut changed_keys,
        mut replay_access_tracker,
        checkpoint_allocations,
        primary_key_lookup,
        capture_mutation_outcome,
        outcome_hydration,
    } = context;
    let schema = Arc::clone(
        state
            .schemas
            .get(table)
            .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?,
    );
    let assignment_len = match &source {
        UpdateSource::Write { assignments, .. } => assignments.len(),
        UpdateSource::Bound { assignments, .. } => assignments.len(),
    };
    if assignment_len == 0 {
        return Err(RelationalError::Schema(
            "UPDATE requires at least one assignment".to_string(),
        ));
    }
    match &source {
        UpdateSource::Write { predicate, .. } => validate_predicate(&schema, predicate)?,
        UpdateSource::Bound {
            predicate, params, ..
        } => bound_write::validate_bound_predicate(&schema, predicate, params)?,
    }
    let assignment_context =
        checkpoint_allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
    let resolved = match &source {
        UpdateSource::Write { assignments, .. } => {
            if assignment_context.is_some() || assignments.len() > SMALL_UPDATE_ASSIGNMENTS {
                SmallUpdateItems::Heap(collect_results_with_allocations(
                    assignments.iter().map(|assignment| {
                        resolve_update_assignment(&schema, assignment, assignment_context.as_ref())
                    }),
                    assignments.len(),
                    assignment_context.as_ref(),
                )?)
            } else {
                let mut items = SmallUpdateItems::new(assignments.len());
                for assignment in *assignments {
                    items.push(resolve_update_assignment(
                        &schema,
                        assignment,
                        assignment_context.as_ref(),
                    )?);
                }
                items
            }
        }
        UpdateSource::Bound {
            assignments,
            params,
            ..
        } => {
            if assignments.len() > SMALL_UPDATE_ASSIGNMENTS {
                let mut items = Vec::with_capacity(assignments.len());
                for assignment in *assignments {
                    items.push(resolve_bound_update_assignment(
                        &schema, assignment, params,
                    )?);
                }
                SmallUpdateItems::Heap(items)
            } else {
                let mut items = SmallUpdateItems::new(assignments.len());
                for assignment in *assignments {
                    items.push(resolve_bound_update_assignment(
                        &schema, assignment, params,
                    )?);
                }
                items
            }
        }
    };
    let touches_primary_key = !schema.primary_key.is_empty()
        && resolved.as_slice_iter().any(|(target, _)| {
            let target_name = &schema.columns[*target].name;
            schema.primary_key.iter().any(|pk| pk == target_name)
        });
    let primary_key_positions = if touches_primary_key {
        small_column_positions_with_allocations(
            &schema,
            &schema.primary_key,
            assignment_context.as_ref(),
        )?
    } else {
        SmallColumnPositions::Heap(Vec::new())
    };
    let resolved_len = match &resolved {
        SmallUpdateItems::Inline { len, .. } => *len,
        SmallUpdateItems::Heap(heap) => heap.len(),
    };
    let match_context =
        checkpoint_allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
    // Borrow an independent `Arc` snapshot of the source segment so Pass 1 can
    // enforce `max_rows` before assignment evaluation and Pass 2 can externalize
    // each reconstructed row immediately against `&mut state` without cloning
    // matched `RelationalRow`s or staging unbounded raw overflow payloads.
    // Dropped before `mutable_segment_with_allocations` so refcount is restored.
    let source_segment = Arc::clone(
        state
            .segments
            .get(table)
            .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?,
    );
    let mut controlled_matched: Vec<(RelationalKey, &RelationalRow)> = Vec::new();
    let mut inline_matched = SmallUpdateEntries::Empty;
    let mut matched_count = 0usize;
    macro_rules! collect_match {
        ($old_key:expr, $row:expr, $truth:expr) => {{
            if let Some(tracker) = replay_access_tracker.as_deref_mut() {
                tracker.record(table, $old_key)?;
            }
            if ($truth)($row)? != Some(true) {
                Ok(true)
            } else {
                matched_count += 1;
                if matched_count > limits.max_rows.get() {
                    Err(RelationalError::Admission(format!(
                        "relational UPDATE affects more than max_rows {}",
                        limits.max_rows
                    )))
                } else {
                    let matched_key = match &match_context {
                        Some(context) => $old_key.clone_with_allocations(context)?,
                        None => $old_key.clone(),
                    };
                    if let Some(context) = &match_context {
                        context
                            .push(&mut controlled_matched, (matched_key, $row))
                            .map_err(RelationalError::from_admission)?;
                    } else {
                        inline_matched.push((matched_key, $row));
                    }
                    Ok(true)
                }
            }
        }};
    }
    match &source {
        UpdateSource::Write { predicate, .. } => {
            visit_mutation_candidate_rows(
                &source_segment,
                &schema,
                predicate,
                primary_key_lookup,
                match_context.as_ref(),
                |old_key, row| {
                    collect_match!(old_key, row, |r: &RelationalRow| {
                        predicate_truth(&schema, r, predicate)
                    })
                },
            )?;
        }
        UpdateSource::Bound {
            predicate, params, ..
        } => {
            visit_bound_mutation_candidate_rows(
                &source_segment,
                &schema,
                predicate,
                params,
                primary_key_lookup,
                |old_key, row| {
                    collect_match!(old_key, row, |r: &RelationalRow| {
                        bound_write::bound_predicate_truth(&schema, r, predicate, params)
                    })
                },
            )?;
        }
    }
    if matched_count == 0 {
        return Ok((0, Vec::new()));
    }
    let matched = if match_context.is_some() {
        SmallUpdateEntries::Many(controlled_matched)
    } else {
        inline_matched
    };
    let update_context =
        checkpoint_allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
    let mut controlled_updates: Vec<UpdateEntry> = match &update_context {
        Some(context) => context
            .vector_capacity(matched_count)
            .map_err(RelationalError::from_admission)?,
        None => Vec::new(),
    };
    let mut inline_updates = SmallUpdateEntries::Empty;
    for (old_key, row) in matched.into_entries() {
        let replacement_context =
            checkpoint_allocations.map(|context| crate::background::CheckpointDecodeContext {
                work: context.work.clone(),
                memory: Default::default(),
            });
        let mut replacements: SmallUpdateItems<(usize, RelationalValueRef<'_>)> =
            if let Some(context) = &replacement_context {
                SmallUpdateItems::Heap(
                    context
                        .vector_capacity(resolved_len)
                        .map_err(RelationalError::from_admission)?,
                )
            } else {
                SmallUpdateItems::new(resolved_len)
            };
        // Evaluate every assignment in source order, including one overwritten
        // later, so arithmetic errors keep the ordinary transaction contract.
        for (target, value) in resolved.as_slice_iter() {
            let value = match value {
                ResolvedUpdateValue::Numeric(expression) => {
                    expression.assignment(row, schema.columns[*target].scalar_type)?
                }
                ResolvedUpdateValue::Column(source) => row.values()[*source].as_ref(),
                ResolvedUpdateValue::Value(value) => value.as_ref(),
                ResolvedUpdateValue::BigIntArithmetic {
                    left,
                    operator,
                    right,
                } => RelationalValueRef::BigInt(evaluate_bigint_arithmetic(
                    row, left, *operator, right,
                )?),
            };
            let unit = replacement_context
                .as_ref()
                .map(|context| context.start_unit())
                .transpose()
                .map_err(RelationalError::from_work)?;
            replacements.push((*target, value));
            if let Some(unit) = unit {
                unit.finish();
            }
        }
        let mut updated =
            RelationalRow::reconstruct_with_allocations(row, checkpoint_allocations, |ordinal| {
                let mut chosen = None;
                for (target, value) in replacements.as_slice_iter() {
                    if *target == ordinal {
                        chosen = Some(*value);
                    }
                }
                Ok(chosen.unwrap_or_else(|| row.values()[ordinal].as_ref()))
            })?;
        validate_row(&schema, &updated)?;
        // Externalize each reconstructed row immediately before building the
        // next row so multi-row updates deduplicate large overflow payloads
        // incrementally instead of staging raw copies across all matched rows.
        overflow::externalize_row_with_allocations(
            state,
            &schema,
            &mut updated,
            overflow_config,
            checkpoint_allocations,
        )?;
        let (retained_old_key, new_key) = if touches_primary_key {
            let new_key = row_key_with_allocations(
                &updated,
                primary_key_positions.as_slice(),
                checkpoint_allocations,
            )?;
            (Some(old_key), new_key)
        } else {
            (None, old_key)
        };
        let entry = UpdateEntry {
            old_key: retained_old_key,
            new_key,
            row: updated,
        };
        if let Some(context) = &update_context {
            let unit = context.start_unit().map_err(RelationalError::from_work)?;
            controlled_updates.push(entry);
            unit.finish();
        } else {
            inline_updates.push(entry);
        }
    }
    drop(source_segment);
    let updates = if update_context.is_some() {
        SmallUpdateEntries::Many(controlled_updates)
    } else {
        inline_updates
    };
    let returned_rows = if capture_mutation_outcome {
        updates
            .iter()
            .map(|entry| overflow::hydrate_row(state, &entry.row, outcome_hydration, None))
            .collect::<Result<Vec<_>, _>>()?
    } else {
        Vec::new()
    };
    let segment = state
        .segments
        .get_mut(table)
        .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
    let segment = mutable_segment_with_allocations(segment, checkpoint_allocations)?;
    let all_in_place = !touches_primary_key
        || updates
            .iter()
            .all(|entry| entry.old_key.as_ref() == Some(&entry.new_key));
    if all_in_place {
        // The resident row already owns the key. Move the matched key into
        // the commit change set instead of cloning it and inserting it again.
        // Controlled replay retains its separately metered copy and split path.
        for entry in updates.into_entries() {
            if checkpoint_allocations.is_none() {
                segment
                    .rows
                    .replace_existing(&entry.new_key, entry.row)
                    .ok_or_else(|| {
                        RelationalError::Corruption(format!(
                            "missing matched UPDATE row in {table}"
                        ))
                    })?;
                changed_keys.insert_owned(entry.new_key);
                continue;
            }
            insert_changed_key_small_with_allocations(
                &mut changed_keys,
                &entry.new_key,
                checkpoint_allocations,
            )?;
            if let Some(context) = checkpoint_allocations {
                segment
                    .rows
                    .prepare_checkpoint_copy_for_key(&entry.new_key, &context.work)?;
            }
            let replaced = segment.rows.insert_with_allocations(
                entry.new_key,
                entry.row,
                checkpoint_allocations,
            )?;
            debug_assert!(
                replaced.is_some(),
                "in-place UPDATE must replace an existing row in table {table}"
            );
        }
    } else {
        for entry in updates.iter() {
            let old_key = entry
                .old_key
                .as_ref()
                .expect("PK updates retain the previous key");
            insert_changed_key_small_with_allocations(
                &mut changed_keys,
                old_key,
                checkpoint_allocations,
            )?;
            segment
                .rows
                .remove_with_allocations(old_key, checkpoint_allocations)?;
        }
        for entry in updates.into_entries() {
            insert_changed_key_small_with_allocations(
                &mut changed_keys,
                &entry.new_key,
                checkpoint_allocations,
            )?;
            if segment
                .rows
                .insert_with_allocations(entry.new_key, entry.row, checkpoint_allocations)?
                .is_some()
            {
                return Err(RelationalError::Constraint(format!(
                    "UPDATE creates a duplicate primary key in table {table}"
                )));
            }
        }
    }
    Ok((matched_count, returned_rows))
}

fn push_cloned_key_with_allocations(
    keys: &mut Vec<RelationalKey>,
    key: &RelationalKey,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    let key = clone_key_with_allocations(key, allocations)?;
    match allocations {
        Some(context) => context
            .push(keys, key)
            .map_err(RelationalError::from_admission),
        None => {
            keys.push(key);
            Ok(())
        }
    }
}

const SMALL_CHANGED_TABLES: usize = 8;
const SMALL_CHANGED_KEYS: usize = 8;

/// Small-set optimized changed primary keys for a single table. Keeps 0..=8
/// keys inline (single key with zero heap allocation) in strictly ascending
/// order and promotes transparently to `BTreeSet` above the threshold or under
/// controlled checkpoint allocation tracking.
#[derive(Debug, Clone)]
enum ChangedKeySet {
    Empty,
    One(RelationalKey),
    Small(Vec<RelationalKey>),
    Set(BTreeSet<RelationalKey>),
}

#[derive(Clone, Copy)]
enum ChangedKeyView<'a> {
    Single(&'a RelationalKey),
    Slice(&'a [RelationalKey]),
    Set(&'a BTreeSet<RelationalKey>),
}

enum ChangedKeyIter<'a> {
    Single(std::option::IntoIter<&'a RelationalKey>),
    Slice(std::slice::Iter<'a, RelationalKey>),
    Set(std::collections::btree_set::Iter<'a, RelationalKey>),
}

impl<'a> Iterator for ChangedKeyIter<'a> {
    type Item = &'a RelationalKey;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Single(iter) => iter.next(),
            Self::Slice(iter) => iter.next(),
            Self::Set(iter) => iter.next(),
        }
    }
}

impl<'a> ChangedKeyView<'a> {
    fn len(&self) -> usize {
        match self {
            Self::Single(_) => 1,
            Self::Slice(slice) => slice.len(),
            Self::Set(set) => set.len(),
        }
    }

    fn iter(&self) -> ChangedKeyIter<'a> {
        match self {
            Self::Single(key) => ChangedKeyIter::Single(Some(*key).into_iter()),
            Self::Slice(slice) => ChangedKeyIter::Slice(slice.iter()),
            Self::Set(set) => ChangedKeyIter::Set(set.iter()),
        }
    }
}

impl<'a> IntoIterator for ChangedKeyView<'a> {
    type Item = &'a RelationalKey;
    type IntoIter = ChangedKeyIter<'a>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl ChangedKeySet {
    fn new() -> Self {
        Self::Empty
    }

    fn contains(&self, key: &RelationalKey) -> bool {
        match self {
            Self::Empty => false,
            Self::One(existing) => existing == key,
            Self::Small(keys) => keys.binary_search(key).is_ok(),
            Self::Set(set) => set.contains(key),
        }
    }

    fn view(&self) -> ChangedKeyView<'_> {
        match self {
            Self::Empty => ChangedKeyView::Slice(&[]),
            Self::One(key) => ChangedKeyView::Single(key),
            Self::Small(keys) => ChangedKeyView::Slice(keys.as_slice()),
            Self::Set(set) => ChangedKeyView::Set(set),
        }
    }

    fn promote_to_set(&mut self) -> &mut BTreeSet<RelationalKey> {
        if !matches!(self, Self::Set(_)) {
            let mut set = BTreeSet::new();
            match std::mem::replace(self, Self::Empty) {
                Self::Empty => {}
                Self::One(key) => {
                    set.insert(key);
                }
                Self::Small(keys) => {
                    for key in keys {
                        set.insert(key);
                    }
                }
                Self::Set(_) => unreachable!(),
            }
            *self = Self::Set(set);
        }
        match self {
            Self::Set(set) => set,
            _ => unreachable!(),
        }
    }

    fn insert_owned(&mut self, key: RelationalKey) {
        match self {
            Self::Empty => *self = Self::One(key),
            Self::One(existing) => {
                if *existing == key {
                    return;
                }
                let prev = match std::mem::replace(self, Self::Empty) {
                    Self::One(k) => k,
                    _ => unreachable!(),
                };
                let mut vec = Vec::with_capacity(2);
                if prev < key {
                    vec.push(prev);
                    vec.push(key);
                } else {
                    vec.push(key);
                    vec.push(prev);
                }
                *self = Self::Small(vec);
            }
            Self::Small(keys) => {
                let Err(pos) = keys.binary_search(&key) else {
                    return;
                };
                if keys.len() < SMALL_CHANGED_KEYS {
                    keys.insert(pos, key);
                } else {
                    let set = self.promote_to_set();
                    set.insert(key);
                }
            }
            Self::Set(set) => {
                set.insert(key);
            }
        }
    }
}

enum ChangedKeySetMut<'a> {
    Inline(&'a mut ChangedKeySet),
    Set(&'a mut BTreeSet<RelationalKey>),
}

impl ChangedKeySetMut<'_> {
    fn contains(&self, key: &RelationalKey) -> bool {
        match self {
            Self::Inline(keys) => keys.contains(key),
            Self::Set(set) => set.contains(key),
        }
    }

    fn promote_to_set(&mut self) -> &mut BTreeSet<RelationalKey> {
        match self {
            Self::Inline(keys) => keys.promote_to_set(),
            Self::Set(set) => set,
        }
    }

    fn insert_owned(&mut self, key: RelationalKey) {
        match self {
            Self::Inline(keys) => keys.insert_owned(key),
            Self::Set(set) => {
                set.insert(key);
            }
        }
    }
}

/// Small-map optimized table -> changed keys index. Keeps 1 table inline with
/// zero heap container allocation and up to 8 tables in a sorted `Vec` before
/// promoting to `BTreeMap`.
#[derive(Debug)]
enum ChangedKeysMap {
    Empty,
    One(String, ChangedKeySet),
    Small(Vec<(String, ChangedKeySet)>),
    Map(BTreeMap<String, BTreeSet<RelationalKey>>),
}

#[derive(Clone, Copy)]
enum ChangedKeysView<'a> {
    Small(&'a ChangedKeysMap),
    #[cfg(test)]
    Map(&'a BTreeMap<String, BTreeSet<RelationalKey>>),
}

impl<'a> ChangedKeysView<'a> {
    fn len(self) -> usize {
        match self {
            Self::Small(map) => match map {
                ChangedKeysMap::Empty => 0,
                ChangedKeysMap::One(_, _) => 1,
                ChangedKeysMap::Small(entries) => entries.len(),
                ChangedKeysMap::Map(map) => map.len(),
            },
            #[cfg(test)]
            Self::Map(map) => map.len(),
        }
    }

    fn get(&self, table: &str) -> Option<ChangedKeyView<'a>> {
        match self {
            Self::Small(map) => map.get(table),
            #[cfg(test)]
            Self::Map(map) => map.get(table).map(ChangedKeyView::Set),
        }
    }

    fn iter(&self) -> ChangedKeysIter<'a> {
        match self {
            Self::Small(map) => map.iter(),
            #[cfg(test)]
            Self::Map(map) => ChangedKeysIter::Map(map.iter()),
        }
    }
}

enum ChangedKeysIter<'a> {
    Single(std::option::IntoIter<(&'a str, ChangedKeyView<'a>)>),
    Slice(std::slice::Iter<'a, (String, ChangedKeySet)>),
    Map(std::collections::btree_map::Iter<'a, String, BTreeSet<RelationalKey>>),
}

impl<'a> Iterator for ChangedKeysIter<'a> {
    type Item = (&'a str, ChangedKeyView<'a>);
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Single(iter) => iter.next(),
            Self::Slice(iter) => iter.next().map(|(t, k)| (t.as_str(), k.view())),
            Self::Map(iter) => iter
                .next()
                .map(|(t, k)| (t.as_str(), ChangedKeyView::Set(k))),
        }
    }
}

impl ChangedKeysMap {
    fn new() -> Self {
        Self::Empty
    }

    fn get(&self, table: &str) -> Option<ChangedKeyView<'_>> {
        match self {
            Self::Empty => None,
            Self::One(name, keys) => (name == table).then(|| keys.view()),
            Self::Small(entries) => entries
                .binary_search_by(|(name, _)| name.as_str().cmp(table))
                .ok()
                .map(|i| entries[i].1.view()),
            Self::Map(map) => map.get(table).map(ChangedKeyView::Set),
        }
    }

    fn iter(&self) -> ChangedKeysIter<'_> {
        match self {
            Self::Empty => ChangedKeysIter::Single(None.into_iter()),
            Self::One(name, keys) => {
                ChangedKeysIter::Single(Some((name.as_str(), keys.view())).into_iter())
            }
            Self::Small(entries) => ChangedKeysIter::Slice(entries.iter()),
            Self::Map(map) => ChangedKeysIter::Map(map.iter()),
        }
    }

    fn remove(&mut self, table: &str) {
        match self {
            Self::Empty => {}
            Self::One(name, _) => {
                if name == table {
                    *self = Self::Empty;
                }
            }
            Self::Small(entries) => {
                if let Ok(pos) = entries.binary_search_by(|(name, _)| name.as_str().cmp(table)) {
                    entries.remove(pos);
                }
                if entries.is_empty() {
                    *self = Self::Empty;
                }
            }
            Self::Map(map) => {
                map.remove(table);
            }
        }
    }

    fn promote_to_map(&mut self) -> &mut BTreeMap<String, BTreeSet<RelationalKey>> {
        if !matches!(self, Self::Map(_)) {
            let mut map = BTreeMap::new();
            match std::mem::replace(self, Self::Empty) {
                Self::Empty => {}
                Self::One(name, mut keys) => {
                    map.insert(name, std::mem::take(keys.promote_to_set()));
                }
                Self::Small(entries) => {
                    for (name, mut keys) in entries {
                        map.insert(name, std::mem::take(keys.promote_to_set()));
                    }
                }
                Self::Map(_) => unreachable!(),
            }
            *self = Self::Map(map);
        }
        match self {
            Self::Map(map) => map,
            _ => unreachable!(),
        }
    }
}

/// Small-set optimized touched table names kept strictly ascending.
#[derive(Debug)]
enum TouchedTables {
    Empty,
    One(String),
    Small(Vec<String>),
    Set(BTreeSet<String>),
}

enum TouchedTablesIter<'a> {
    Single(std::option::IntoIter<&'a str>),
    Slice(std::slice::Iter<'a, String>),
    Set(std::collections::btree_set::Iter<'a, String>),
}

impl<'a> Iterator for TouchedTablesIter<'a> {
    type Item = &'a str;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Single(iter) => iter.next(),
            Self::Slice(iter) => iter.next().map(String::as_str),
            Self::Set(iter) => iter.next().map(String::as_str),
        }
    }
}

impl TouchedTables {
    fn new() -> Self {
        Self::Empty
    }

    fn contains(&self, table: &str) -> bool {
        match self {
            Self::Empty => false,
            Self::One(existing) => existing == table,
            Self::Small(entries) => entries
                .binary_search_by(|name| name.as_str().cmp(table))
                .is_ok(),
            Self::Set(set) => set.contains(table),
        }
    }

    fn iter(&self) -> TouchedTablesIter<'_> {
        match self {
            Self::Empty => TouchedTablesIter::Single(None.into_iter()),
            Self::One(name) => TouchedTablesIter::Single(Some(name.as_str()).into_iter()),
            Self::Small(entries) => TouchedTablesIter::Slice(entries.iter()),
            Self::Set(set) => TouchedTablesIter::Set(set.iter()),
        }
    }

    fn remove(&mut self, table: &str) {
        match self {
            Self::Empty => {}
            Self::One(existing) => {
                if existing == table {
                    *self = Self::Empty;
                }
            }
            Self::Small(entries) => {
                if let Ok(pos) = entries.binary_search_by(|name| name.as_str().cmp(table)) {
                    entries.remove(pos);
                }
                if entries.is_empty() {
                    *self = Self::Empty;
                }
            }
            Self::Set(set) => {
                set.remove(table);
            }
        }
    }

    fn promote_to_set(&mut self) -> &mut BTreeSet<String> {
        if !matches!(self, Self::Set(_)) {
            let mut set = BTreeSet::new();
            match std::mem::replace(self, Self::Empty) {
                Self::Empty => {}
                Self::One(name) => {
                    set.insert(name);
                }
                Self::Small(entries) => {
                    for name in entries {
                        set.insert(name);
                    }
                }
                Self::Set(_) => unreachable!(),
            }
            *self = Self::Set(set);
        }
        match self {
            Self::Set(set) => set,
            _ => unreachable!(),
        }
    }

    fn insert_owned(&mut self, table: String) {
        match self {
            Self::Empty => *self = Self::One(table),
            Self::One(existing) => {
                if existing == &table {
                    return;
                }
                let prev = match std::mem::replace(self, Self::Empty) {
                    Self::One(name) => name,
                    _ => unreachable!(),
                };
                let mut vec = Vec::with_capacity(2);
                if prev < table {
                    vec.push(prev);
                    vec.push(table);
                } else {
                    vec.push(table);
                    vec.push(prev);
                }
                *self = Self::Small(vec);
            }
            Self::Small(entries) => {
                let Err(pos) = entries.binary_search(&table) else {
                    return;
                };
                if entries.len() < SMALL_CHANGED_TABLES {
                    entries.insert(pos, table);
                } else {
                    self.promote_to_set().insert(table);
                }
            }
            Self::Set(set) => {
                set.insert(table);
            }
        }
    }
}

fn changed_table_keys_small_with_allocations<'a>(
    tables: &'a mut ChangedKeysMap,
    table: &str,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<ChangedKeySetMut<'a>, RelationalError> {
    if let Some(context) = allocations {
        // Keep controlled checkpoint admission accounting identical to BTreeMap.
        let map = tables.promote_to_map();
        if !map.contains_key(table) {
            context
                .reserve(crate::cow::checkpoint_tree_node_bytes::<
                    String,
                    BTreeSet<RelationalKey>,
                >())
                .map_err(RelationalError::from_admission)?;
            let name = context
                .string(table)
                .map_err(RelationalError::from_admission)?;
            let unit = context.start_unit().map_err(RelationalError::from_work)?;
            map.insert(name, BTreeSet::new());
            unit.finish();
        }
        return Ok(ChangedKeySetMut::Set(
            map.get_mut(table).expect("admitted changed table"),
        ));
    }
    let spill_small = match tables {
        ChangedKeysMap::Small(entries) => {
            entries.len() >= SMALL_CHANGED_TABLES
                && entries
                    .binary_search_by(|(name, _)| name.as_str().cmp(table))
                    .is_err()
        }
        _ => false,
    };
    if spill_small {
        let map = tables.promote_to_map();
        let set = map.entry(table.to_owned()).or_default();
        return Ok(ChangedKeySetMut::Set(set));
    }
    match tables {
        ChangedKeysMap::Empty => {
            *tables = ChangedKeysMap::One(table.to_owned(), ChangedKeySet::new());
            match tables {
                ChangedKeysMap::One(_, keys) => Ok(ChangedKeySetMut::Inline(keys)),
                _ => unreachable!(),
            }
        }
        ChangedKeysMap::One(name, _) if name == table => match tables {
            ChangedKeysMap::One(_, keys) => Ok(ChangedKeySetMut::Inline(keys)),
            _ => unreachable!(),
        },
        ChangedKeysMap::One(_, _) => {
            let (prev_name, prev_keys) = match std::mem::replace(tables, ChangedKeysMap::Empty) {
                ChangedKeysMap::One(name, keys) => (name, keys),
                _ => unreachable!(),
            };
            let new_name = table.to_owned();
            let mut entries = Vec::with_capacity(2);
            let target_idx = if prev_name.as_str() < table {
                entries.push((prev_name, prev_keys));
                entries.push((new_name, ChangedKeySet::new()));
                1
            } else {
                entries.push((new_name, ChangedKeySet::new()));
                entries.push((prev_name, prev_keys));
                0
            };
            *tables = ChangedKeysMap::Small(entries);
            match tables {
                ChangedKeysMap::Small(entries) => {
                    Ok(ChangedKeySetMut::Inline(&mut entries[target_idx].1))
                }
                _ => unreachable!(),
            }
        }
        ChangedKeysMap::Small(entries) => {
            let idx = match entries.binary_search_by(|(name, _)| name.as_str().cmp(table)) {
                Ok(idx) => idx,
                Err(idx) => {
                    entries.insert(idx, (table.to_owned(), ChangedKeySet::new()));
                    idx
                }
            };
            Ok(ChangedKeySetMut::Inline(&mut entries[idx].1))
        }
        ChangedKeysMap::Map(map) => {
            let set = if map.contains_key(table) {
                map.get_mut(table).expect("existing changed table")
            } else {
                map.entry(table.to_owned()).or_default()
            };
            Ok(ChangedKeySetMut::Set(set))
        }
    }
}

fn insert_touched_table_with_allocations(
    tables: &mut TouchedTables,
    table: &str,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    if tables.contains(table) {
        return Ok(());
    }
    if let Some(context) = allocations {
        let set = tables.promote_to_set();
        return insert_table_name_with_allocations(set, table, Some(context));
    }
    tables.insert_owned(table.to_owned());
    Ok(())
}

fn insert_table_name_with_allocations(
    tables: &mut BTreeSet<String>,
    table: &str,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    if tables.contains(table) {
        return Ok(());
    }
    let name = match allocations {
        Some(context) => {
            context
                .reserve(crate::cow::checkpoint_tree_node_bytes::<String, ()>())
                .map_err(RelationalError::from_admission)?;
            context
                .string(table)
                .map_err(RelationalError::from_admission)?
        }
        None => table.to_owned(),
    };
    let unit = allocations
        .map(|context| context.start_unit())
        .transpose()
        .map_err(RelationalError::from_work)?;
    tables.insert(name);
    if let Some(unit) = unit {
        unit.finish();
    }
    Ok(())
}

fn insert_changed_key_small_with_allocations(
    keys: &mut ChangedKeySetMut<'_>,
    key: &RelationalKey,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    if keys.contains(key) {
        return Ok(());
    }
    if let Some(context) = allocations {
        let set = keys.promote_to_set();
        context
            .reserve(crate::cow::checkpoint_tree_node_bytes::<RelationalKey, ()>())
            .map_err(RelationalError::from_admission)?;
        let owned = key.clone_with_allocations(context)?;
        let unit = context.start_unit().map_err(RelationalError::from_work)?;
        set.insert(owned);
        unit.finish();
        return Ok(());
    }
    keys.insert_owned(key.clone());
    Ok(())
}

fn changed_table_keys_with_allocations<'a>(
    tables: &'a mut BTreeMap<String, BTreeSet<RelationalKey>>,
    table: &str,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<&'a mut BTreeSet<RelationalKey>, RelationalError> {
    if !tables.contains_key(table) {
        let name = match allocations {
            Some(context) => {
                context
                    .reserve(crate::cow::checkpoint_tree_node_bytes::<
                        String,
                        BTreeSet<RelationalKey>,
                    >())
                    .map_err(RelationalError::from_admission)?;
                context
                    .string(table)
                    .map_err(RelationalError::from_admission)?
            }
            None => table.to_owned(),
        };
        let unit = allocations
            .map(|context| context.start_unit())
            .transpose()
            .map_err(RelationalError::from_work)?;
        tables.insert(name, BTreeSet::new());
        if let Some(unit) = unit {
            unit.finish();
        }
    }
    Ok(tables.get_mut(table).expect("admitted changed table"))
}

fn insert_changed_key_with_allocations(
    keys: &mut BTreeSet<RelationalKey>,
    key: &RelationalKey,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    let mut wrapped = ChangedKeySetMut::Set(keys);
    insert_changed_key_small_with_allocations(&mut wrapped, key, allocations)
}

#[cfg(test)]
mod changed_keys_tests {
    use super::*;

    #[test]
    fn small_changed_keys_and_touched_preserve_order_dedup_and_spill() {
        let k = |i: i64| RelationalKey(vec![RelationalValue::BigInt(i)]);
        let mut map = ChangedKeysMap::new();
        let mut touched = TouchedTables::new();
        // Insert out of order, crossing single -> small -> BTreeMap/BTreeSet thresholds.
        let tables = ["t5", "t2", "t9", "t0", "t3", "t1", "t7", "t4", "t8", "t6"];
        for (ti, &table) in tables.iter().enumerate() {
            insert_touched_table_with_allocations(&mut touched, table, None).unwrap();
            insert_touched_table_with_allocations(&mut touched, table, None).unwrap();
            let mut keys =
                changed_table_keys_small_with_allocations(&mut map, table, None).unwrap();
            if ti == 0 {
                // Verify single-key inline path + dedup + sorted promotion past 8 keys.
                for key_id in [5, 2, 5, 0, 9, 1, 7, 3, 8, 4, 6] {
                    insert_changed_key_small_with_allocations(&mut keys, &k(key_id), None).unwrap();
                }
            } else {
                insert_changed_key_small_with_allocations(&mut keys, &k(ti as i64), None).unwrap();
            }
        }
        assert!(matches!(map, ChangedKeysMap::Map(_)));
        assert!(matches!(touched, TouchedTables::Set(_)));
        let expected_tables: Vec<&str> = {
            let mut v = tables.to_vec();
            v.sort_unstable();
            v
        };
        assert_eq!(touched.iter().collect::<Vec<_>>(), expected_tables);
        assert_eq!(
            map.iter().map(|(t, _)| t).collect::<Vec<_>>(),
            expected_tables
        );
        let t5_keys: Vec<_> = map.get("t5").unwrap().iter().cloned().collect();
        assert_eq!(t5_keys, (0..=9).map(k).collect::<Vec<_>>());

        // Single-table, single-key fast path never allocates a BTreeMap/BTreeSet.
        let mut single_map = ChangedKeysMap::new();
        let mut single_keys =
            changed_table_keys_small_with_allocations(&mut single_map, "district", None).unwrap();
        insert_changed_key_small_with_allocations(&mut single_keys, &k(42), None).unwrap();
        insert_changed_key_small_with_allocations(&mut single_keys, &k(42), None).unwrap();
        assert!(matches!(
            single_map,
            ChangedKeysMap::One(_, ChangedKeySet::One(_))
        ));
    }

    #[test]
    fn overflow_table_with_more_than_eight_wide_keys_borrows_promoted_map_without_unaccounted_copies(
    ) {
        use crate::background::{CheckpointDecodeContext, CheckpointWorkContext};
        use crate::test_allocator::AllocationObservation;
        use hawdb_qos::{
            IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeTaskContext,
            RuntimeWorkRequest,
        };

        let limits = RelationalMutationLimits::default();
        // Threshold 100 KiB: 80 KiB wide keys stay inline during Replace while
        // exceeding AllocationObservation::start()'s 64 KiB floor, and a single
        // 128 KiB anchor payload creates a real overflow segment.
        let overflow_cfg = RelationalOverflowConfig {
            threshold_bytes: 100 * 1024,
            ..RelationalOverflowConfig::default()
        };
        let create = RelationalTransaction {
            writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                name: "wide_docs".into(),
                columns: vec![
                    RelationalColumnSchema {
                        name: "id".into(),
                        scalar_type: RelationalScalarType::Text,
                        nullable: false,
                        default: None,
                    },
                    RelationalColumnSchema {
                        name: "payload".into(),
                        scalar_type: RelationalScalarType::Text,
                        nullable: false,
                        default: None,
                    },
                ],
                primary_key: vec!["id".into()],
                foreign_keys: Vec::new(),
                unique_constraints: Vec::new(),
                indexes: Vec::new(),
                materialized_view: None,
            })],
        };

        // 10 wide keys (> SMALL_CHANGED_KEYS = 8), each > 64 KiB so
        // AllocationObservation::start() catches any unaccounted key clone.
        let wide_ids: Vec<String> = (0..10)
            .map(|i| format!("wide-{i:02}-{}", "k".repeat(80 * 1024)))
            .collect();
        let seed_rows: Vec<RelationalRow> = wide_ids
            .iter()
            .map(|id| {
                RelationalRow::new(vec![
                    RelationalValue::Text(id.clone()),
                    RelationalValue::Text("v0".into()),
                ])
            })
            .collect();
        let overflow_anchor_row = RelationalRow::new(vec![
            RelationalValue::Text("overflow-anchor".into()),
            RelationalValue::Text("p".repeat(128 * 1024)),
        ]);
        let inline_anchor_row = RelationalRow::new(vec![
            RelationalValue::Text("overflow-anchor".into()),
            RelationalValue::Text("small".into()),
        ]);

        let base_with_overflow = RelationalState::default()
            .stage_transaction(create.clone(), limits, overflow_cfg)
            .unwrap()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "wide_docs".into(),
                        rows: std::iter::once(overflow_anchor_row)
                            .chain(seed_rows.clone())
                            .collect(),
                        mode: RelationalInsertMode::Error,
                    }],
                },
                limits,
                overflow_cfg,
            )
            .unwrap();
        assert!(
            !base_with_overflow.overflow_segments.is_empty(),
            "overflow anchor row must create an overflow segment"
        );

        let base_without_overflow = RelationalState::default()
            .stage_transaction(create, limits, overflow_cfg)
            .unwrap()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "wide_docs".into(),
                        rows: std::iter::once(inline_anchor_row)
                            .chain(seed_rows)
                            .collect(),
                        mode: RelationalInsertMode::Error,
                    }],
                },
                limits,
                overflow_cfg,
            )
            .unwrap();
        assert!(base_without_overflow.overflow_segments.is_empty());

        let update_tx = RelationalTransaction {
            writes: vec![RelationalWrite::Insert {
                table: "wide_docs".into(),
                rows: wide_ids
                    .iter()
                    .map(|id| {
                        RelationalRow::new(vec![
                            RelationalValue::Text(id.clone()),
                            RelationalValue::Text("v1".into()),
                        ])
                    })
                    .collect(),
                mode: RelationalInsertMode::Replace,
            }],
        };

        let run_controlled = |state: &RelationalState,
                              overflow_cfg: RelationalOverflowConfig,
                              ceiling: u64| {
            let governor = RuntimeGovernor::detect(
                RuntimeGovernorConfig {
                    memory_budget_bytes: Some(ceiling),
                    ..RuntimeGovernorConfig::shared_host()
                },
                IoConcurrencyBudget::new(2, 1),
            );
            governor.pin_resources();
            let permit = governor
                .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
                .unwrap();
            let work =
                CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
            let context = CheckpointDecodeContext {
                work,
                memory: Default::default(),
            };
            let obs = AllocationObservation::start();
            let result = state.stage_materialized_recovery_with_allocations(
                RelationalMaterializedRecoveryStage {
                    transaction: update_tx.clone(),
                    mutation_limits: limits,
                    overflow_config: overflow_cfg,
                    index_capture_limits: None,
                    row_capture_limits: None,
                },
                &context,
            );
            let large_allocs = obs.finish();
            let row_count = result.map(|(next, _, _)| next.row_count("wide_docs"));
            drop(context);
            drop(permit);
            assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
            (row_count, large_allocs)
        };

        // Direct promotion check: once promoted under checkpoint_allocations,
        // promote_to_map() borrows in place with zero allocations.
        let direct_governor = RuntimeGovernor::detect(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(32 * 1024 * 1024),
                ..RuntimeGovernorConfig::shared_host()
            },
            IoConcurrencyBudget::new(2, 1),
        );
        direct_governor.pin_resources();
        let direct_permit = direct_governor
            .try_admit(RuntimeWorkRequest::background_maintenance(32 * 1024 * 1024))
            .unwrap();
        let direct_ctx = CheckpointDecodeContext {
            work: CheckpointWorkContext::new(
                direct_permit.bind_task_context(RuntimeTaskContext::default()),
            ),
            memory: Default::default(),
        };
        let mut promoted = ChangedKeysMap::new();
        {
            let mut keys = changed_table_keys_small_with_allocations(
                &mut promoted,
                "wide_docs",
                Some(&direct_ctx),
            )
            .unwrap();
            for id in &wide_ids {
                let key = RelationalKey(vec![RelationalValue::Text(id.clone())]);
                insert_changed_key_small_with_allocations(&mut keys, &key, Some(&direct_ctx))
                    .unwrap();
            }
        }
        let ptr_before = match &promoted {
            ChangedKeysMap::Map(map) => map as *const BTreeMap<String, BTreeSet<RelationalKey>>,
            _ => panic!("checkpoint_allocations must promote ChangedKeysMap immediately"),
        };
        let borrow_obs = AllocationObservation::start_all();
        let ptr_after =
            promoted.promote_to_map() as *const BTreeMap<String, BTreeSet<RelationalKey>>;
        assert_eq!(borrow_obs.finish(), 0);
        assert_eq!(ptr_before, ptr_after);
        drop(promoted);
        drop(direct_ctx);
        drop(direct_permit);
        assert_eq!(direct_governor.snapshot().admitted_memory_bytes, 0);

        // Tight budget still fails closed cleanly without leaking admission.
        let (denied, _) = run_controlled(&base_with_overflow, overflow_cfg, 4096);
        assert!(denied.is_err());

        // Allocation parity: overflow-bearing table exercising overflow pruning
        // after >8 changed wide keys performs zero extra >64 KiB clones vs the
        // identical non-overflow table.
        let (rows_with_overflow, allocs_with_overflow) =
            run_controlled(&base_with_overflow, overflow_cfg, 32 * 1024 * 1024);
        let (rows_without_overflow, allocs_without_overflow) =
            run_controlled(&base_without_overflow, overflow_cfg, 32 * 1024 * 1024);
        assert_eq!(rows_with_overflow.unwrap(), 11);
        assert_eq!(rows_without_overflow.unwrap(), 11);
        assert_eq!(
            allocs_with_overflow, allocs_without_overflow,
            "overflow pruning must borrow promoted changed_keys without cloning wide keys"
        );
    }
}

enum ResolvedUpdateValue<'a> {
    Numeric(numeric_expression::CompiledNumericExpression<'a>),
    Column(usize),
    Value(&'a RelationalValue),
    BigIntArithmetic {
        left: ResolvedBigIntOperand,
        operator: RelationalBigIntArithmeticOperator,
        right: ResolvedBigIntOperand,
    },
}

enum ResolvedBigIntOperand {
    Column(usize),
    Value(i64),
}

fn resolve_bigint_operand(
    schema: &RelationalTableSchema,
    operand: &RelationalBigIntOperand,
) -> Result<ResolvedBigIntOperand, RelationalError> {
    match operand {
        RelationalBigIntOperand::Column(column) => {
            let position = schema.column_position(column).ok_or_else(|| {
                RelationalError::Schema(format!(
                    "UPDATE arithmetic references unknown source column {column}"
                ))
            })?;
            if schema.columns[position].scalar_type != RelationalScalarType::BigInt {
                return Err(RelationalError::Schema(format!(
                    "UPDATE arithmetic source column {column} must be BIGINT"
                )));
            }
            Ok(ResolvedBigIntOperand::Column(position))
        }
        RelationalBigIntOperand::Value(RelationalValue::BigInt(value)) => {
            Ok(ResolvedBigIntOperand::Value(*value))
        }
        RelationalBigIntOperand::Value(value) => Err(RelationalError::Schema(format!(
            "UPDATE arithmetic value must be a non-null BIGINT, got {:?}",
            value.scalar_type()
        ))),
    }
}

fn evaluate_bigint_arithmetic(
    row: &RelationalRow,
    left: &ResolvedBigIntOperand,
    operator: RelationalBigIntArithmeticOperator,
    right: &ResolvedBigIntOperand,
) -> Result<i64, RelationalError> {
    let operand = |operand: &ResolvedBigIntOperand| match operand {
        ResolvedBigIntOperand::Value(value) => Ok(*value),
        ResolvedBigIntOperand::Column(position) => match row.values()[*position] {
            RelationalValue::BigInt(value) => Ok(value),
            RelationalValue::Null => Err(RelationalError::Constraint(
                "UPDATE BIGINT arithmetic does not accept NULL operands".to_string(),
            )),
            ref value => Err(RelationalError::Corruption(format!(
                "UPDATE BIGINT arithmetic source has unexpected type {:?}",
                value.scalar_type()
            ))),
        },
    };
    let left = operand(left)?;
    let right = operand(right)?;
    match operator {
        RelationalBigIntArithmeticOperator::Add => left.checked_add(right),
        RelationalBigIntArithmeticOperator::Subtract => left.checked_sub(right),
    }
    .ok_or_else(|| RelationalError::Constraint("UPDATE BIGINT arithmetic overflow".to_string()))
}

fn validate_predicate(
    schema: &RelationalTableSchema,
    predicate: &RelationalPredicate,
) -> Result<(), RelationalError> {
    match predicate {
        RelationalPredicate::NumericCompare { left, right, .. } => {
            let left = left.compile(schema, None)?;
            let right = right.compile(schema, None)?;
            numeric_expression::validate_numeric_comparison(left.result_type, right.result_type)
        }
        RelationalPredicate::NumericIsNull { expression, .. } => {
            expression.compile(schema, None).map(|_| ())
        }
        RelationalPredicate::RowCompare { fields, op } => {
            if fields.is_empty() {
                return Err(RelationalError::Schema(
                    "row comparison requires at least one field".into(),
                ));
            }
            let ordered = !matches!(
                op,
                RelationalComparisonOp::Eq | RelationalComparisonOp::NotEq
            );
            for field in fields {
                validate_predicate(schema, &field.equality)?;
                if comparison_predicate_op(&field.equality) != Some(RelationalComparisonOp::Eq) {
                    return Err(RelationalError::Schema(
                        "row comparison equality field has an invalid operator".into(),
                    ));
                }
                match (&field.ordering, ordered) {
                    (None, false) => {}
                    (Some(ordering), true) => {
                        validate_predicate(schema, ordering)?;
                        // Scalar binding may swap operands and reverse the strict
                        // operator. That field still answers the original comparison.
                        if !matches!(
                            comparison_predicate_op(ordering),
                            Some(RelationalComparisonOp::Lt | RelationalComparisonOp::Gt)
                        ) {
                            return Err(RelationalError::Schema(
                                "row comparison ordering field has an invalid operator".into(),
                            ));
                        }
                    }
                    _ => {
                        return Err(RelationalError::Schema(
                            "row comparison fields do not match its operator".into(),
                        ));
                    }
                }
            }
            Ok(())
        }
        RelationalPredicate::And(left, right) | RelationalPredicate::Or(left, right) => {
            validate_predicate(schema, left)?;
            validate_predicate(schema, right)
        }
        RelationalPredicate::Not(predicate) => validate_predicate(schema, predicate),
        RelationalPredicate::Compare { column, value, .. } => {
            let position = schema.column_position(column).ok_or_else(|| {
                RelationalError::Schema(format!("predicate references unknown column {column}"))
            })?;
            if !matches!(value, RelationalValue::Null)
                && !schema.columns[position]
                    .scalar_type
                    .same_value_domain(value.scalar_type())
            {
                return Err(RelationalError::Schema(format!(
                    "predicate on column {column} has an incompatible value type"
                )));
            }
            Ok(())
        }
        RelationalPredicate::IsNull { column, .. } => {
            if schema.column_position(column).is_none() {
                return Err(RelationalError::Schema(format!(
                    "predicate references unknown column {column}"
                )));
            }
            Ok(())
        }
    }
}

fn validate_index_predicate(
    schema: &RelationalTableSchema,
    predicate: &RelationalPredicate,
) -> Result<(), RelationalError> {
    validate_predicate(schema, predicate)?;
    match predicate {
        RelationalPredicate::And(left, right) | RelationalPredicate::Or(left, right) => {
            validate_index_predicate(schema, left)?;
            validate_index_predicate(schema, right)
        }
        RelationalPredicate::Not(predicate) => validate_index_predicate(schema, predicate),
        RelationalPredicate::Compare { column, value, .. } => {
            let position = schema
                .column_position(column)
                .expect("partial-index predicate schema was validated");
            if matches!(
                schema.columns[position].scalar_type,
                RelationalScalarType::Bytea | RelationalScalarType::Vector(_)
            ) || matches!(value, RelationalValue::DoublePrecision(value) if !value.is_finite())
            {
                return Err(RelationalError::Schema(format!(
                    "partial-index comparison on column {column} uses an unsupported literal type"
                )));
            }
            Ok(())
        }
        RelationalPredicate::IsNull { .. } => Ok(()),
        RelationalPredicate::RowCompare { .. } | RelationalPredicate::NumericCompare { .. }
        | RelationalPredicate::NumericIsNull { .. } => Err(RelationalError::Schema(
            "partial-index predicates support column-to-literal comparisons, IS NULL, AND, OR, and NOT only"
                .into(),
        )),
    }
}

fn comparison_predicate_op(predicate: &RelationalPredicate) -> Option<RelationalComparisonOp> {
    match predicate {
        RelationalPredicate::NumericCompare { op, .. }
        | RelationalPredicate::Compare { op, .. } => Some(*op),
        _ => None,
    }
}

pub(crate) fn predicate_truth(
    schema: &RelationalTableSchema,
    row: &RelationalRow,
    predicate: &RelationalPredicate,
) -> Result<Option<bool>, RelationalError> {
    match predicate {
        RelationalPredicate::NumericCompare { left, op, right } => {
            let left = left.evaluate_row(schema, row)?;
            let right = right.evaluate_row(schema, row)?;
            if left.is_null() || right.is_null() {
                return Ok(None);
            }
            let ordering = hawdb_core::numeric::compare_numeric(left, right)
                .map_err(|error| RelationalError::Constraint(error.to_string()))?;
            Ok(Some(match op {
                RelationalComparisonOp::Eq => ordering.is_eq(),
                RelationalComparisonOp::NotEq => !ordering.is_eq(),
                RelationalComparisonOp::Lt => ordering.is_lt(),
                RelationalComparisonOp::Lte => !ordering.is_gt(),
                RelationalComparisonOp::Gt => ordering.is_gt(),
                RelationalComparisonOp::Gte => !ordering.is_lt(),
            }))
        }
        RelationalPredicate::NumericIsNull {
            expression,
            negated,
        } => Ok(Some(
            expression.evaluate_row(schema, row)?.is_null() != *negated,
        )),
        RelationalPredicate::RowCompare { fields, op } => {
            if matches!(
                op,
                RelationalComparisonOp::Eq | RelationalComparisonOp::NotEq
            ) {
                let mut unknown = false;
                for field in fields {
                    match predicate_truth(schema, row, &field.equality)? {
                        Some(false) => {
                            return Ok(Some(*op == RelationalComparisonOp::NotEq));
                        }
                        Some(true) => {}
                        None => unknown = true,
                    }
                }
                return Ok(if unknown {
                    None
                } else {
                    Some(*op == RelationalComparisonOp::Eq)
                });
            }
            for field in fields {
                match predicate_truth(schema, row, &field.equality)? {
                    Some(true) => continue,
                    None => return Ok(None),
                    Some(false) => {
                        return predicate_truth(
                            schema,
                            row,
                            field
                                .ordering
                                .as_ref()
                                .expect("validated ordered row comparison field"),
                        );
                    }
                }
            }
            Ok(Some(matches!(
                op,
                RelationalComparisonOp::Lte | RelationalComparisonOp::Gte
            )))
        }
        RelationalPredicate::And(left, right) => match predicate_truth(schema, row, left)? {
            Some(false) => Ok(Some(false)),
            Some(true) => predicate_truth(schema, row, right),
            None => match predicate_truth(schema, row, right)? {
                Some(false) => Ok(Some(false)),
                Some(true) | None => Ok(None),
            },
        },
        RelationalPredicate::Or(left, right) => match predicate_truth(schema, row, left)? {
            Some(true) => Ok(Some(true)),
            Some(false) => predicate_truth(schema, row, right),
            None => match predicate_truth(schema, row, right)? {
                Some(true) => Ok(Some(true)),
                Some(false) | None => Ok(None),
            },
        },
        RelationalPredicate::Not(predicate) => {
            Ok(predicate_truth(schema, row, predicate)?.map(|value| !value))
        }
        RelationalPredicate::Compare { column, op, value } => {
            compare_predicate_truth(schema, row, column, *op, value)
        }
        RelationalPredicate::IsNull { column, negated } => {
            let position = schema
                .column_position(column)
                .expect("predicate schema was validated");
            Ok(Some(
                matches!(row.values()[position], RelationalValue::Null) != *negated,
            ))
        }
    }
}

pub(super) fn compare_predicate_truth(
    schema: &RelationalTableSchema,
    row: &RelationalRow,
    column: &str,
    op: RelationalComparisonOp,
    value: &RelationalValue,
) -> Result<Option<bool>, RelationalError> {
    let position = schema
        .column_position(column)
        .expect("predicate schema was validated");
    let current = &row.values()[position];
    if matches!(current, RelationalValue::Overflow(_))
        || matches!(value, RelationalValue::Overflow(_))
    {
        return Err(RelationalError::Admission(format!(
            "predicate on column {column} requires overflow hydration"
        )));
    }
    if matches!(current, RelationalValue::Null) || matches!(value, RelationalValue::Null) {
        return Ok(None);
    }
    Ok(Some(match op {
        RelationalComparisonOp::Eq => current == value,
        RelationalComparisonOp::NotEq => current != value,
        RelationalComparisonOp::Lt => current < value,
        RelationalComparisonOp::Lte => current <= value,
        RelationalComparisonOp::Gt => current > value,
        RelationalComparisonOp::Gte => current >= value,
    }))
}

pub(crate) fn index_includes_row(
    schema: &RelationalTableSchema,
    index: &RelationalIndexDefinition,
    row: &RelationalRow,
) -> Result<bool, RelationalError> {
    index_includes_row_parts(schema, index.predicate.as_ref(), row)
}

fn index_includes_row_parts(
    schema: &RelationalTableSchema,
    predicate: Option<&RelationalPredicate>,
    row: &RelationalRow,
) -> Result<bool, RelationalError> {
    match predicate {
        Some(predicate) => Ok(predicate_truth(schema, row, predicate)? == Some(true)),
        None => Ok(true),
    }
}

fn validate_table_schema(schema: &RelationalTableSchema) -> Result<(), RelationalError> {
    if schema
        .materialized_view
        .as_ref()
        .is_some_and(|view| view.columns.len() >= schema.columns.len())
    {
        return Err(RelationalError::Schema(
            "materialized view is missing its internal columns".into(),
        ));
    }
    if schema.name.is_empty() || schema.columns.is_empty() {
        return Err(RelationalError::Schema(
            "table name and columns must be non-empty".to_string(),
        ));
    }
    let mut names = BTreeSet::new();
    for column in &schema.columns {
        if column.name.is_empty() || !names.insert(column.name.clone()) {
            return Err(RelationalError::Schema(format!(
                "duplicate or empty column {}",
                column.name
            )));
        }
        if let Some(default) = &column.default {
            match default {
                RelationalColumnDefault::Literal(value) => validate_value_type(column, value)?,
                RelationalColumnDefault::UuidV7
                    if column.scalar_type == RelationalScalarType::Uuid => {}
                RelationalColumnDefault::UuidV7 => {
                    return Err(RelationalError::Schema(format!(
                        "column {} uses uuidv7() default but is not UUID",
                        column.name
                    )));
                }
                RelationalColumnDefault::CurrentTimestamp(_) => {
                    validate_clock_default(column)?;
                }
                RelationalColumnDefault::Identity(spec) => {
                    validate_identity_default(column, *spec)?;
                }
            }
        }
    }
    if !schema.primary_key.is_empty() {
        validate_column_list(schema, &schema.primary_key, "primary key")?;
    }
    for column in &schema.primary_key {
        let position = schema.column_position(column).expect("validated column");
        if schema.columns[position].nullable {
            return Err(RelationalError::Schema(format!(
                "primary-key column {column} must be NOT NULL"
            )));
        }
    }
    for unique in &schema.unique_constraints {
        validate_column_list(schema, unique, "unique constraint")?;
    }
    for foreign_key in &schema.foreign_keys {
        validate_column_list(schema, &foreign_key.columns, "foreign key")?;
        if foreign_key.columns.len() != foreign_key.referenced_columns.len()
            || foreign_key.columns.is_empty()
        {
            return Err(RelationalError::Schema(
                "foreign-key column counts must match and be non-empty".to_string(),
            ));
        }
    }
    let mut index_names = BTreeSet::new();
    for index in &schema.indexes {
        if index.name.is_empty()
            || is_reserved_relational_index_name(&index.name)
            || !index_names.insert(index.name.as_str())
        {
            return Err(RelationalError::Schema(format!(
                "invalid, duplicate, or reserved index name {}",
                index.name
            )));
        }
        validate_column_list(schema, &index.columns, "index")?;
        if let Some(predicate) = &index.predicate {
            validate_index_predicate(schema, predicate)?;
        }
        if !index.included_columns.is_empty() {
            validate_included_column_list(schema, &index.columns, &index.included_columns)?;
        }
    }
    Ok(())
}

fn validate_included_column_list(
    schema: &RelationalTableSchema,
    key_columns: &[String],
    included_columns: &[String],
) -> Result<(), RelationalError> {
    let mut unique = key_columns
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    for column in included_columns {
        if schema.column_position(column).is_none() || !unique.insert(column) {
            return Err(RelationalError::Schema(format!(
                "index INCLUDE references unknown or duplicate column {column}"
            )));
        }
    }
    Ok(())
}

pub fn is_reserved_relational_index_name(name: &str) -> bool {
    name == RELATIONAL_PRIMARY_INDEX_NAME
        || name.starts_with(RELATIONAL_UNIQUE_INDEX_PREFIX)
        || name.starts_with(RELATIONAL_FOREIGN_KEY_INDEX_PREFIX)
}

fn validate_column_list(
    schema: &RelationalTableSchema,
    columns: &[String],
    kind: &str,
) -> Result<(), RelationalError> {
    if columns.is_empty() {
        return Err(RelationalError::Schema(format!(
            "{kind} must contain at least one column"
        )));
    }
    let mut unique = BTreeSet::new();
    for column in columns {
        if schema.column_position(column).is_none() || !unique.insert(column) {
            return Err(RelationalError::Schema(format!(
                "{kind} references unknown or duplicate column {column}"
            )));
        }
        validate_key_column(
            &schema.columns[schema.column_position(column).expect("validated column")],
            kind,
        )?;
    }
    Ok(())
}

fn validate_key_column(column: &RelationalColumnSchema, kind: &str) -> Result<(), RelationalError> {
    if matches!(column.scalar_type, RelationalScalarType::Vector(_)) {
        return Err(RelationalError::Schema(format!(
            "{kind} does not support VECTOR column {}",
            column.name
        )));
    }
    Ok(())
}

pub(crate) fn validate_row(
    schema: &RelationalTableSchema,
    row: &RelationalRow,
) -> Result<(), RelationalError> {
    validate_row_values(schema, &row.values)
}

pub(crate) fn validate_row_values(
    schema: &RelationalTableSchema,
    values: &[RelationalValue],
) -> Result<(), RelationalError> {
    if values.len() != schema.columns.len() {
        return Err(RelationalError::Schema(format!(
            "table {} expects {} columns but row has {}",
            schema.name,
            schema.columns.len(),
            values.len()
        )));
    }
    for (column, value) in schema.columns.iter().zip(values.iter()) {
        validate_value_type(column, value)?;
    }
    Ok(())
}

fn validate_value_type(
    column: &RelationalColumnSchema,
    value: &RelationalValue,
) -> Result<(), RelationalError> {
    if matches!(value, RelationalValue::Null) {
        if column.nullable {
            return Ok(());
        }
        return Err(RelationalError::Constraint(format!(
            "column {} is NOT NULL",
            column.name
        )));
    }
    if let RelationalValue::Overflow(reference) = value
        && !matches!(
            reference.scalar_type,
            RelationalScalarType::Text | RelationalScalarType::Bytea
        )
    {
        return Err(RelationalError::Schema(
            "overflow values require TEXT or BYTEA".into(),
        ));
    }
    if !column.scalar_type.accepts(value.as_ref()) {
        return Err(RelationalError::Schema(format!(
            "column {} expects {:?} but received {:?}",
            column.name,
            column.scalar_type,
            value.scalar_type()
        )));
    }
    Ok(())
}

fn rebuild_indexes_with_allocations(
    state: &mut RelationalState,
    table: &str,
    allocations: &crate::background::CheckpointDecodeContext,
) -> Result<(), RelationalError> {
    let schema = state
        .schemas
        .get(table)
        .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
    let source = state
        .segments
        .get(table)
        .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
    let work = &allocations.work;
    let definition_context = crate::background::CheckpointDecodeContext {
        work: work.clone(),
        memory: Default::default(),
    };
    let owned_context = crate::background::CheckpointDecodeContext {
        work: work.clone(),
        memory: Default::default(),
    };
    owned_context
        .reserve(std::mem::size_of::<RelationalTableSegment>() + 2 * std::mem::size_of::<usize>())
        .map_err(RelationalError::from_admission)?;
    let definitions =
        required_index_definitions_with_allocations(schema, Some(&definition_context))?;
    let mut indexes = BTreeMap::new();
    for index in definitions
        .iter()
        .filter(|index| index.role != RelationalIndexRole::Primary)
    {
        let position_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let positions =
            column_positions_with_allocations(schema, &index.columns, Some(&position_context))?;
        let included_positions = column_positions_with_allocations(
            schema,
            &index.included_columns,
            Some(&position_context),
        )?;
        let mut postings = RelationalIndexPages::checkpoint_empty(work)?;
        for (primary_key, row) in source.rows.iter() {
            let key_context = crate::background::CheckpointDecodeContext {
                work: work.clone(),
                memory: Default::default(),
            };
            if !index_entry_includes_row(schema, index, row, &positions)? {
                continue;
            }
            let logical_key = row_key_with_allocations(row, &positions, Some(&key_context))?;
            if index.role.is_unique() && postings.prefix_cardinality_at_most(&logical_key, 1) != 0 {
                return Err(RelationalError::Constraint(format!(
                    "unique index {} on table {table} has a duplicate key",
                    index.name
                )));
            }
            let key = index_storage_key_with_allocations(
                row,
                &positions,
                &included_positions,
                Some(&key_context),
            )?;
            let primary_key = clone_key_with_allocations(primary_key, Some(&key_context))?;
            postings.insert_posting_with_allocations(key, primary_key, Some(allocations))?;
        }
        owned_context
            .reserve(crate::cow::checkpoint_tree_node_bytes::<
                String,
                RelationalIndexPages,
            >())
            .map_err(RelationalError::from_admission)?;
        let name = clone_string_with_allocations(&index.name, Some(&owned_context))?;
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        indexes.insert(name, postings);
        unit.finish();
    }
    let unit = work.start_unit().map_err(RelationalError::from_work)?;
    let replacement = Arc::new(RelationalTableSegment {
        last_row_id: source.last_row_id,
        rows: source.rows.clone(),
        indexes,
        _memory: owned_context.memory.into_inner(),
    });
    unit.finish();
    work.checkpoint().map_err(RelationalError::from_work)?;
    *state
        .segments
        .get_mut(table)
        .expect("validated rebuild table") = replacement;
    Ok(())
}

fn clone_arc_str_with_allocations(
    value: &str,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<Arc<str>, RelationalError> {
    if let Some(context) = allocations {
        // Reserve the Arc inner allocation (strong + weak counters + UTF-8 bytes).
        let bytes = value
            .len()
            .checked_add(2 * std::mem::size_of::<usize>())
            .ok_or_else(|| {
                RelationalError::Admission("relational table name size overflow".into())
            })?;
        context
            .reserve(bytes)
            .map_err(RelationalError::from_admission)?;
    }
    Ok(Arc::from(value))
}

fn rebuild_indexes(state: &mut RelationalState, table: &str) -> Result<(), RelationalError> {
    prepare_indexes(state, table, false)
}

fn prepare_indexes(
    state: &mut RelationalState,
    table: &str,
    defer_plain_secondary: bool,
) -> Result<(), RelationalError> {
    let schema = state
        .schemas
        .get(table)
        .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
    let index_definitions = schema.required_index_definitions();
    let segment = state
        .segments
        .get_mut(table)
        .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
    let segment = Arc::make_mut(segment);
    segment.indexes.clear();
    for index in index_definitions
        .into_iter()
        .filter(|index| index.role != RelationalIndexRole::Primary)
    {
        let positions = column_positions(schema, &index.columns)?;
        let included_positions = column_positions(schema, &index.included_columns)?;
        // Only a plain non-unique index is an infallible projection of
        // validated rows. Keep all constraint, predicate and INCLUDE checks eager.
        if defer_plain_secondary
            && index.role == RelationalIndexRole::Secondary
            && index.predicate.is_none()
            && included_positions.is_empty()
        {
            segment.indexes.insert(
                index.name,
                RelationalIndexPages {
                    deferred: Some(DeferredSecondaryIndex {
                        positions: positions.into(),
                        built: Default::default(),
                    }),
                    ..Default::default()
                },
            );
            continue;
        }
        let mut postings = RelationalIndexPages::default();
        for (primary_key, row) in segment.rows.iter_shared_keys() {
            if !index_entry_includes_row(schema, &index, row, &positions)? {
                continue;
            }
            if index.role.is_unique()
                && postings.prefix_cardinality_at_most(&row_key(row, &positions), 1) != 0
            {
                return Err(RelationalError::Constraint(format!(
                    "unique index {} on table {table} has a duplicate key",
                    index.name
                )));
            }
            let key = index_storage_key(row, &positions, &included_positions)?;
            postings.insert_posting_ordinary(key, Arc::clone(primary_key));
        }
        segment.indexes.insert(index.name, postings);
    }
    Ok(())
}

#[cfg(test)]
fn refresh_indexes_for_keys(
    previous: &RelationalState,
    next: &mut RelationalState,
    table: &str,
    keys: &BTreeSet<RelationalKey>,
    enforce_unique: bool,
) -> Result<(), RelationalError> {
    refresh_indexes_for_keys_small_with_allocations(
        previous,
        next,
        table,
        ChangedKeyView::Set(keys),
        enforce_unique,
        None,
    )
}

fn refresh_indexes_for_keys_small(
    previous: &RelationalState,
    next: &mut RelationalState,
    table: &str,
    keys: ChangedKeyView<'_>,
    enforce_unique: bool,
) -> Result<(), RelationalError> {
    refresh_indexes_for_keys_small_with_allocations(
        previous,
        next,
        table,
        keys,
        enforce_unique,
        None,
    )
}

fn refresh_indexes_for_keys_small_with_allocations(
    previous: &RelationalState,
    next: &mut RelationalState,
    table: &str,
    keys: ChangedKeyView<'_>,
    enforce_unique: bool,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    let schema = Arc::clone(
        next.schemas
            .get(table)
            .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?,
    );
    if schema.unique_constraints.is_empty()
        && schema.indexes.is_empty()
        && schema.foreign_keys.is_empty()
    {
        if !next.segments.contains_key(table) {
            return Err(RelationalError::Schema(format!("unknown table {table}")));
        }
        return Ok(());
    }
    let previous_segment = previous.segments.get(table);
    let next_segment = next
        .segments
        .get_mut(table)
        .ok_or_else(|| RelationalError::Schema(format!("unknown table {table}")))?;
    let next_segment = mutable_segment_with_allocations(next_segment, allocations)?;

    if allocations.is_none() {
        for (ordinal, columns) in schema.unique_constraints.iter().enumerate() {
            let name = relational_unique_index_name(ordinal);
            refresh_secondary_index_with_allocations(
                &schema,
                table,
                &name,
                columns,
                &[],
                RelationalIndexRole::UniqueConstraint,
                None,
                keys,
                enforce_unique,
                previous_segment,
                next_segment,
                None,
            )?;
        }
        for index in &schema.indexes {
            let role = if index.unique {
                RelationalIndexRole::DeclaredUnique
            } else {
                RelationalIndexRole::Secondary
            };
            refresh_secondary_index_with_allocations(
                &schema,
                table,
                &index.name,
                &index.columns,
                &index.included_columns,
                role,
                index.predicate.as_ref(),
                keys,
                enforce_unique,
                previous_segment,
                next_segment,
                None,
            )?;
        }
        for (ordinal, foreign_key) in schema.foreign_keys.iter().enumerate() {
            let name = relational_foreign_key_index_name(ordinal);
            refresh_secondary_index_with_allocations(
                &schema,
                table,
                &name,
                &foreign_key.columns,
                &[],
                RelationalIndexRole::ForeignKeySupport,
                None,
                keys,
                enforce_unique,
                previous_segment,
                next_segment,
                None,
            )?;
        }
        return Ok(());
    }

    let definition_context =
        allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
    let index_definitions =
        required_index_definitions_with_allocations(&schema, definition_context.as_ref())?;
    for index in index_definitions
        .into_iter()
        .filter(|index| index.role != RelationalIndexRole::Primary)
    {
        refresh_secondary_index_with_allocations(
            &schema,
            table,
            &index.name,
            &index.columns,
            &index.included_columns,
            index.role,
            index.predicate.as_ref(),
            keys,
            enforce_unique,
            previous_segment,
            next_segment,
            allocations,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn refresh_secondary_index_with_allocations(
    schema: &RelationalTableSchema,
    table: &str,
    index_name: &str,
    columns: &[String],
    included_columns: &[String],
    role: RelationalIndexRole,
    predicate: Option<&RelationalPredicate>,
    keys: ChangedKeyView<'_>,
    enforce_unique: bool,
    previous_segment: Option<&Arc<RelationalTableSegment>>,
    next_segment: &mut RelationalTableSegment,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    let position_context = allocations.map(|context| crate::background::CheckpointDecodeContext {
        work: context.work.clone(),
        memory: Default::default(),
    });
    let positions = column_positions_with_allocations(schema, columns, position_context.as_ref())?;
    let included_positions =
        column_positions_with_allocations(schema, included_columns, position_context.as_ref())?;
    let previous_rows = previous_segment.map(|segment| &segment.rows);
    let next_rows = &next_segment.rows;
    let postings = next_segment.indexes.get_mut(index_name).ok_or_else(|| {
        RelationalError::Corruption(format!(
            "table {table} is missing materialized index {index_name}"
        ))
    })?;
    if !postings.needs_posting_changes() {
        return Ok(());
    }
    let target = SecondaryIndexTarget {
        table,
        index_name,
        role,
        predicate,
        positions: &positions,
        included_positions: &included_positions,
        enforce_unique,
        allocations,
    };
    let mut pending_context =
        allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
    let mut pending_inserts: Option<Vec<(&RelationalKey, &RelationalRow)>> = None;
    let single_key = keys.len() == 1;
    for primary_key in keys {
        let change = classify_secondary_index_change(
            schema,
            &target,
            previous_rows,
            next_rows,
            primary_key,
        )?;
        if let Some(previous_row) = change.remove {
            let key_context =
                allocations.map(|context| crate::background::CheckpointDecodeContext {
                    work: context.work.clone(),
                    memory: Default::default(),
                });
            let index_key = index_storage_key_with_allocations(
                previous_row,
                &positions,
                &included_positions,
                key_context.as_ref(),
            )?;
            match allocations {
                Some(context) => postings.remove_posting_with_allocations(
                    &index_key,
                    primary_key,
                    Some(context),
                )?,
                None => postings.remove_posting(&index_key, primary_key),
            }
        }
        if let Some(next_row) = change.insert {
            if single_key {
                insert_secondary_index_posting(&target, postings, primary_key, next_row)?;
            } else {
                let inserts = match pending_inserts.as_mut() {
                    Some(inserts) => inserts,
                    None => {
                        let vec = match pending_context.as_mut() {
                            Some(context) => context
                                .vector_capacity(keys.len())
                                .map_err(RelationalError::from_admission)?,
                            None => Vec::with_capacity(keys.len()),
                        };
                        pending_inserts.insert(vec)
                    }
                };
                inserts.push((primary_key, next_row));
            }
        }
    }
    if let Some(inserts) = pending_inserts {
        for (primary_key, row) in inserts {
            insert_secondary_index_posting(&target, postings, primary_key, row)?;
        }
    }
    Ok(())
}

struct SecondaryIndexTarget<'a> {
    table: &'a str,
    index_name: &'a str,
    role: RelationalIndexRole,
    predicate: Option<&'a RelationalPredicate>,
    positions: &'a [usize],
    included_positions: &'a [usize],
    enforce_unique: bool,
    allocations: Option<&'a crate::background::CheckpointDecodeContext>,
}

struct SecondaryIndexKeyChange<'a> {
    remove: Option<&'a RelationalRow>,
    insert: Option<&'a RelationalRow>,
}

/// Classifies one key's secondary-index transition (inclusion plus bit-exact
/// indexed and included column values) in a single row-lookup and predicate
/// pass, skipping both remove and insert when unchanged (#2163).
fn classify_secondary_index_change<'a>(
    schema: &RelationalTableSchema,
    target: &SecondaryIndexTarget<'_>,
    previous_rows: Option<&'a RelationalRowPages>,
    next_rows: &'a RelationalRowPages,
    primary_key: &RelationalKey,
) -> Result<SecondaryIndexKeyChange<'a>, RelationalError> {
    let previous_row = match previous_rows.and_then(|rows| rows.get(primary_key)) {
        Some(row)
            if index_entry_includes_row_parts(
                schema,
                target.role,
                target.predicate,
                row,
                target.positions,
            )? =>
        {
            Some(row)
        }
        _ => None,
    };
    let next_row = match next_rows.get(primary_key) {
        Some(row)
            if index_entry_includes_row_parts(
                schema,
                target.role,
                target.predicate,
                row,
                target.positions,
            )? =>
        {
            Some(row)
        }
        _ => None,
    };
    if let (Some(previous), Some(next)) = (previous_row, next_row)
        && target
            .positions
            .iter()
            .chain(target.included_positions.iter())
            .all(|&pos| {
                matches!(
                    (previous.values().get(pos), next.values().get(pos)),
                    (Some(prev_val), Some(next_val))
                        if resident_rows::values_bit_identical(prev_val, next_val)
                )
            })
    {
        return Ok(SecondaryIndexKeyChange {
            remove: None,
            insert: None,
        });
    }
    Ok(SecondaryIndexKeyChange {
        remove: previous_row,
        insert: next_row,
    })
}

fn insert_secondary_index_posting(
    target: &SecondaryIndexTarget<'_>,
    postings: &mut RelationalIndexPages,
    primary_key: &RelationalKey,
    row: &RelationalRow,
) -> Result<(), RelationalError> {
    let key_context =
        target
            .allocations
            .map(|context| crate::background::CheckpointDecodeContext {
                work: context.work.clone(),
                memory: Default::default(),
            });
    let unique_check = target.enforce_unique && target.role.is_unique();
    let logical_key = if unique_check {
        let key = row_key_with_allocations(row, target.positions, key_context.as_ref())?;
        if postings
            .prefix_primary_keys(&key, 2)
            .into_iter()
            .any(|existing| existing != primary_key)
        {
            return Err(RelationalError::Constraint(format!(
                "unique index {} on table {} has a duplicate key",
                target.index_name, target.table
            )));
        }
        Some(key)
    } else {
        None
    };
    let index_key = match logical_key {
        Some(key) if target.included_positions.is_empty() => key,
        _ => index_storage_key_with_allocations(
            row,
            target.positions,
            target.included_positions,
            key_context.as_ref(),
        )?,
    };
    let primary_key = clone_key_with_allocations(primary_key, key_context.as_ref())?;
    postings.insert_posting_with_allocations(index_key, primary_key, target.allocations)?;
    Ok(())
}

fn clone_string_with_allocations(
    text: &str,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<String, RelationalError> {
    match allocations {
        Some(context) => context
            .string(text)
            .map_err(RelationalError::from_admission),
        None => Ok(text.to_owned()),
    }
}

fn unique_index_definition_with_allocations(
    schema: &RelationalTableSchema,
    columns: &[String],
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<Option<RelationalIndexDefinition>, RelationalError> {
    let Some(context) = allocations else {
        return Ok(schema.unique_index_definition(columns));
    };
    let (name, included_columns, role) = if !columns.is_empty() && columns == schema.primary_key {
        (
            clone_string_with_allocations(RELATIONAL_PRIMARY_INDEX_NAME, Some(context))?,
            Vec::new(),
            RelationalIndexRole::Primary,
        )
    } else if let Some(ordinal) = schema
        .unique_constraints
        .iter()
        .position(|candidate| candidate.as_slice() == columns)
    {
        (
            admitted_ordinal_index_name(RELATIONAL_UNIQUE_INDEX_PREFIX, ordinal, context)?,
            Vec::new(),
            RelationalIndexRole::UniqueConstraint,
        )
    } else if let Some(index) = schema
        .indexes
        .iter()
        .find(|index| index.unique && index.predicate.is_none() && index.columns == columns)
    {
        (
            clone_string_with_allocations(&index.name, Some(context))?,
            clone_schema_strings(&index.included_columns, context)?,
            RelationalIndexRole::DeclaredUnique,
        )
    } else {
        return Ok(None);
    };
    let columns = clone_schema_strings(columns, context)?;
    Ok(Some(RelationalIndexDefinition {
        name,
        columns,
        included_columns,
        role,
        predicate: None,
    }))
}

fn required_index_definitions_with_allocations(
    schema: &RelationalTableSchema,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<Vec<RelationalIndexDefinition>, RelationalError> {
    let Some(context) = allocations else {
        return Ok(schema.required_index_definitions());
    };
    let count = 1usize
        .checked_add(schema.unique_constraints.len())
        .and_then(|count| count.checked_add(schema.indexes.len()))
        .and_then(|count| count.checked_add(schema.foreign_keys.len()))
        .ok_or_else(|| RelationalError::Admission("index definition capacity overflow".into()))?;
    let mut definitions = context
        .vector_capacity(count)
        .map_err(RelationalError::from_admission)?;
    let mut push = |name,
                    columns: &[String],
                    included_columns: &[String],
                    role,
                    predicate: Option<&RelationalPredicate>|
     -> Result<(), RelationalError> {
        let columns = collect_results_with_allocations(
            columns
                .iter()
                .map(|column| clone_string_with_allocations(column, Some(context))),
            columns.len(),
            Some(context),
        )?;
        let included_columns = collect_results_with_allocations(
            included_columns
                .iter()
                .map(|column| clone_string_with_allocations(column, Some(context))),
            included_columns.len(),
            Some(context),
        )?;
        let unit = context.start_unit().map_err(RelationalError::from_work)?;
        definitions.push(RelationalIndexDefinition {
            name,
            columns,
            included_columns,
            role,
            predicate: predicate
                .map(|predicate| materialized_view::clone_predicate(predicate, context))
                .transpose()?,
        });
        unit.finish();
        Ok(())
    };
    if !schema.primary_key.is_empty() {
        push(
            clone_string_with_allocations(RELATIONAL_PRIMARY_INDEX_NAME, Some(context))?,
            &schema.primary_key,
            &[],
            RelationalIndexRole::Primary,
            None,
        )?;
    }
    for (ordinal, columns) in schema.unique_constraints.iter().enumerate() {
        push(
            admitted_ordinal_index_name(RELATIONAL_UNIQUE_INDEX_PREFIX, ordinal, context)?,
            columns,
            &[],
            RelationalIndexRole::UniqueConstraint,
            None,
        )?;
    }
    for index in &schema.indexes {
        push(
            clone_string_with_allocations(&index.name, Some(context))?,
            &index.columns,
            &index.included_columns,
            if index.unique {
                RelationalIndexRole::DeclaredUnique
            } else {
                RelationalIndexRole::Secondary
            },
            index.predicate.as_ref(),
        )?;
    }
    for (ordinal, key) in schema.foreign_keys.iter().enumerate() {
        push(
            admitted_ordinal_index_name(RELATIONAL_FOREIGN_KEY_INDEX_PREFIX, ordinal, context)?,
            &key.columns,
            &[],
            RelationalIndexRole::ForeignKeySupport,
            None,
        )?;
    }
    context.checkpoint().map_err(RelationalError::from_work)?;
    Ok(definitions)
}

fn admitted_ordinal_index_name(
    prefix: &str,
    ordinal: usize,
    context: &crate::background::CheckpointDecodeContext,
) -> Result<String, RelationalError> {
    use std::fmt::Write;
    let digits = if ordinal == 0 {
        1
    } else {
        ordinal.ilog10() as usize + 1
    };
    let capacity = prefix
        .len()
        .checked_add(digits)
        .ok_or_else(|| RelationalError::Admission("index name capacity overflow".into()))?;
    let mut name = context
        .string_capacity(capacity)
        .map_err(RelationalError::from_work)?;
    let unit = context.start_unit().map_err(RelationalError::from_work)?;
    write!(&mut name, "{prefix}{ordinal}")
        .map_err(|error| RelationalError::Admission(error.to_string()))?;
    unit.finish();
    Ok(name)
}

#[cfg(test)]
fn capture_relational_index_changes(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: &BTreeMap<String, BTreeSet<RelationalKey>>,
    full_index_rebuild: &BTreeSet<String>,
    limits: RelationalIndexChangeCaptureLimits,
) -> RelationalIndexChangeCapture {
    capture_relational_index_changes_with_allocations(
        previous,
        next,
        changed_keys,
        full_index_rebuild,
        limits,
        None,
    )
    .expect("ordinary index capture has no allocation refusal")
}

fn capture_relational_index_changes_small(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: &ChangedKeysMap,
    full_index_rebuild: &BTreeSet<String>,
    limits: RelationalIndexChangeCaptureLimits,
) -> RelationalIndexChangeCapture {
    capture_relational_index_changes_small_with_allocations(
        previous,
        next,
        ChangedKeysView::Small(changed_keys),
        full_index_rebuild,
        limits,
        None,
    )
    .expect("ordinary index capture has no allocation refusal")
}

#[cfg(test)]
fn capture_relational_index_changes_with_allocations(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: &BTreeMap<String, BTreeSet<RelationalKey>>,
    full_index_rebuild: &BTreeSet<String>,
    limits: RelationalIndexChangeCaptureLimits,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalIndexChangeCapture, RelationalError> {
    capture_relational_index_changes_small_with_allocations(
        previous,
        next,
        ChangedKeysView::Map(changed_keys),
        full_index_rebuild,
        limits,
        allocations,
    )
}

fn capture_relational_index_changes_small_with_allocations(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: ChangedKeysView<'_>,
    full_index_rebuild: &BTreeSet<String>,
    limits: RelationalIndexChangeCaptureLimits,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalIndexChangeCapture, RelationalError> {
    if !full_index_rebuild.is_empty() {
        return Ok(RelationalIndexChangeCapture::Invalidated {
            limit: None,
            reason: format!(
                "schema-changing WAL requires new index roots for tables {}",
                full_index_rebuild
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        });
    }

    let mut changes = Vec::new();
    let mut encoded_bytes = 0usize;
    for (table, keys) in changed_keys.iter() {
        let Some(schema) = next
            .schemas
            .get(table)
            .or_else(|| previous.schemas.get(table))
        else {
            return Ok(RelationalIndexChangeCapture::Invalidated {
                limit: None,
                reason: format!("changed table {table} has no relational schema"),
            });
        };
        let previous_segment = previous.segments.get(table);
        let next_segment = next.segments.get(table);
        let definition_context =
            allocations.map(|context| crate::background::CheckpointDecodeContext {
                work: context.work.clone(),
                memory: Default::default(),
            });
        let indexes =
            required_index_definitions_with_allocations(schema, definition_context.as_ref())?;

        for primary_key in keys {
            let previous_row = previous_segment.and_then(|segment| segment.rows.get(primary_key));
            let next_row = next_segment.and_then(|segment| segment.rows.get(primary_key));
            if previous_row.is_some() != next_row.is_some()
                && !push_captured_index_change_with_allocations(
                    &mut changes,
                    &mut encoded_bytes,
                    limits,
                    estimated_index_change_encoding_bytes_parts(
                        table,
                        RELATIONAL_PRIMARY_INDEX_NAME,
                        primary_key,
                        primary_key,
                    ),
                    allocations,
                    || {
                        Ok(RelationalIndexChange {
                            table: clone_string_with_allocations(table, allocations)?,
                            index: clone_string_with_allocations(
                                RELATIONAL_PRIMARY_INDEX_NAME,
                                allocations,
                            )?,
                            index_key: clone_key_with_allocations(primary_key, allocations)?,
                            primary_key: clone_key_with_allocations(primary_key, allocations)?,
                            kind: if next_row.is_some() {
                                RelationalIndexChangeKind::Insert
                            } else {
                                RelationalIndexChangeKind::Delete
                            },
                        })
                    },
                )?
            {
                return Ok(capture_limit_invalidated(limits));
            }

            for index in indexes
                .iter()
                .filter(|index| index.role != RelationalIndexRole::Primary)
            {
                let position_context =
                    allocations.map(|context| crate::background::CheckpointDecodeContext {
                        work: context.work.clone(),
                        memory: Default::default(),
                    });
                let positions = match column_positions_with_allocations(
                    schema,
                    &index.columns,
                    position_context.as_ref(),
                ) {
                    Ok(positions) => positions,
                    Err(error @ RelationalError::Admission(_)) if allocations.is_some() => {
                        return Err(error)
                    }
                    Err(error) => {
                        return Ok(RelationalIndexChangeCapture::Invalidated {
                            limit: None,
                            reason: error.to_string(),
                        })
                    }
                };
                let included_positions = match column_positions_with_allocations(
                    schema,
                    &index.included_columns,
                    position_context.as_ref(),
                ) {
                    Ok(positions) => positions,
                    Err(error @ RelationalError::Admission(_)) if allocations.is_some() => {
                        return Err(error)
                    }
                    Err(error) => {
                        return Ok(RelationalIndexChangeCapture::Invalidated {
                            limit: None,
                            reason: error.to_string(),
                        })
                    }
                };
                let previous_index_row = match previous_row {
                    Some(row) if index_entry_includes_row(schema, index, row, &positions)? => {
                        Some(row)
                    }
                    _ => None,
                };
                let next_index_row = match next_row {
                    Some(row) if index_entry_includes_row(schema, index, row, &positions)? => {
                        Some(row)
                    }
                    _ => None,
                };
                let equal = match (previous_index_row, next_index_row) {
                    (None, None) => true,
                    (Some(previous), Some(next)) => positions
                        .iter()
                        .chain(included_positions.iter())
                        .all(|&position| {
                            matches!(
                                (previous.values().get(position), next.values().get(position)),
                                (Some(prev_val), Some(next_val))
                                    if resident_rows::values_bit_identical(prev_val, next_val)
                            )
                        }),
                    _ => false,
                };
                if equal {
                    continue;
                }
                for (row, kind) in [
                    (previous_index_row, RelationalIndexChangeKind::Delete),
                    (next_index_row, RelationalIndexChangeKind::Insert),
                ] {
                    let Some(row) = row else { continue };
                    if included_positions.is_empty() {
                        let change_bytes = estimated_index_change_encoding_bytes_with_key_size(
                            table,
                            &index.name,
                            estimated_relational_values_encoding_bytes(
                                positions.iter().map(|position| &row.values()[*position]),
                            ),
                            primary_key,
                        );
                        if !push_captured_index_change_with_allocations(
                            &mut changes,
                            &mut encoded_bytes,
                            limits,
                            change_bytes,
                            allocations,
                            || {
                                Ok(RelationalIndexChange {
                                    table: clone_string_with_allocations(table, allocations)?,
                                    index: clone_string_with_allocations(&index.name, allocations)?,
                                    index_key: row_key_with_allocations(
                                        row,
                                        &positions,
                                        allocations,
                                    )?,
                                    primary_key: clone_key_with_allocations(
                                        primary_key,
                                        allocations,
                                    )?,
                                    kind,
                                })
                            },
                        )? {
                            return Ok(capture_limit_invalidated(limits));
                        }
                        continue;
                    }
                    let index_key = match index_storage_key_with_allocations(
                        row,
                        &positions,
                        &included_positions,
                        allocations,
                    ) {
                        Ok(key) => key,
                        Err(error @ RelationalError::Admission(_)) if allocations.is_some() => {
                            return Err(error)
                        }
                        Err(error) => {
                            return Ok(RelationalIndexChangeCapture::Invalidated {
                                limit: None,
                                reason: error.to_string(),
                            })
                        }
                    };
                    let change_bytes = estimated_index_change_encoding_bytes_parts(
                        table,
                        &index.name,
                        &index_key,
                        primary_key,
                    );
                    if !push_captured_index_change_with_allocations(
                        &mut changes,
                        &mut encoded_bytes,
                        limits,
                        change_bytes,
                        allocations,
                        || {
                            Ok(RelationalIndexChange {
                                table: clone_string_with_allocations(table, allocations)?,
                                index: clone_string_with_allocations(&index.name, allocations)?,
                                index_key,
                                primary_key: clone_key_with_allocations(primary_key, allocations)?,
                                kind,
                            })
                        },
                    )? {
                        return Ok(capture_limit_invalidated(limits));
                    }
                }
            }
        }
    }
    if let Some(context) = allocations {
        context.checkpoint().map_err(RelationalError::from_work)?;
    }
    Ok(RelationalIndexChangeCapture::Captured {
        changes,
        encoded_bytes,
    })
}

#[cfg(test)]
fn capture_relational_row_changes(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: &BTreeMap<String, BTreeSet<RelationalKey>>,
    rewritten_tables: &BTreeSet<String>,
    limits: RelationalRowChangeCaptureLimits,
) -> RelationalRowChangeCapture {
    capture_relational_row_changes_with_allocations(
        previous,
        next,
        changed_keys,
        rewritten_tables,
        limits,
        None,
    )
    .expect("ordinary row capture has no allocation refusal")
}

fn capture_relational_row_changes_small(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: &ChangedKeysMap,
    rewritten_tables: &BTreeSet<String>,
    limits: RelationalRowChangeCaptureLimits,
) -> RelationalRowChangeCapture {
    capture_relational_row_changes_small_with_allocations(
        previous,
        next,
        ChangedKeysView::Small(changed_keys),
        rewritten_tables,
        limits,
        None,
    )
    .expect("ordinary row capture has no allocation refusal")
}

#[cfg(test)]
fn capture_relational_row_changes_with_allocations(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: &BTreeMap<String, BTreeSet<RelationalKey>>,
    rewritten_tables: &BTreeSet<String>,
    limits: RelationalRowChangeCaptureLimits,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalRowChangeCapture, RelationalError> {
    capture_relational_row_changes_small_with_allocations(
        previous,
        next,
        ChangedKeysView::Map(changed_keys),
        rewritten_tables,
        limits,
        allocations,
    )
}

fn capture_relational_row_changes_small_with_allocations(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: ChangedKeysView<'_>,
    rewritten_tables: &BTreeSet<String>,
    limits: RelationalRowChangeCaptureLimits,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalRowChangeCapture, RelationalError> {
    let captured = capture_relational_row_change_entries(
        previous,
        next,
        changed_keys,
        rewritten_tables,
        limits,
        allocations,
    )?;
    if !rewritten_tables.is_empty() {
        let tables = collect_results_with_allocations(
            rewritten_tables.iter().map(|name| match allocations {
                Some(context) => context
                    .string(name)
                    .map_err(RelationalError::from_admission),
                None => Ok(name.clone()),
            }),
            rewritten_tables.len(),
            allocations,
        )?;
        // Changes to the other tables of the same commit let the schema
        // checkpoint keep their pages incremental (#1593).
        let unaffected = match captured {
            RelationalRowChangeCapture::Captured {
                changes,
                encoded_bytes,
            } => Some(RelationalRowUnaffectedChanges {
                changes,
                encoded_bytes,
            }),
            _ => None,
        };
        return Ok(RelationalRowChangeCapture::RequiresCheckpoint { tables, unaffected });
    }
    Ok(captured)
}

/// Captures the row changes of `changed_keys` outside `skipped_tables`.
fn capture_relational_row_change_entries(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: ChangedKeysView<'_>,
    skipped_tables: &BTreeSet<String>,
    limits: RelationalRowChangeCaptureLimits,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalRowChangeCapture, RelationalError> {
    let mut changes = Vec::new();
    let mut encoded_bytes = 0usize;
    for (table, keys) in changed_keys.iter() {
        if skipped_tables.contains(table) {
            continue;
        }
        for primary_key in keys {
            let previous_row = previous.row(table, primary_key);
            let next_row = next.row(table, primary_key);
            if previous_row == next_row {
                continue;
            }
            let Some(change_bytes) =
                estimated_row_change_encoding_bytes_parts(table, primary_key, next_row)
            else {
                return Ok(row_capture_limit_invalidated(
                    limits,
                    changes.len() + 1,
                    encoded_bytes,
                ));
            };
            let Some(next_bytes) = encoded_bytes.checked_add(change_bytes) else {
                return Ok(row_capture_limit_invalidated(
                    limits,
                    changes.len() + 1,
                    encoded_bytes,
                ));
            };
            if changes.len() >= limits.max_entries.get() || next_bytes > limits.max_bytes.get() {
                return Ok(row_capture_limit_invalidated(
                    limits,
                    changes.len() + 1,
                    next_bytes,
                ));
            }
            let table = match allocations {
                Some(context) => context
                    .string(table)
                    .map_err(RelationalError::from_admission)?,
                None => table.to_owned(),
            };
            let primary_key = clone_key_with_allocations(primary_key, allocations)?;
            let change = RelationalRowChange {
                table,
                primary_key,
                row: next_row.cloned(),
            };
            match allocations {
                Some(context) => context
                    .push(&mut changes, change)
                    .map_err(RelationalError::from_admission)?,
                None => changes.push(change),
            }
            encoded_bytes = next_bytes;
        }
    }
    if let Some(context) = allocations {
        context.checkpoint().map_err(RelationalError::from_work)?;
    }
    Ok(RelationalRowChangeCapture::Captured {
        changes,
        encoded_bytes,
    })
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InPlaceChangedKey {
    None,
    One(RelationalKey),
    Multiple,
}

#[doc(hidden)]
pub fn capture_primary_key_changes_from_owned_keys(
    previous: &RelationalState,
    next: &RelationalState,
    mut entries: Vec<(Arc<str>, RelationalKey)>,
    limits: RelationalPrimaryKeyChangeCaptureLimits,
) -> RelationalPrimaryKeyChangeCapture {
    if entries.is_empty() {
        return RelationalPrimaryKeyChangeCapture::Captured {
            tables: Vec::new(),
            encoded_bytes: 0,
        };
    }
    entries.sort_unstable_by(|left, right| {
        left.0
            .as_ref()
            .cmp(right.0.as_ref())
            .then_with(|| left.1.cmp(&right.1))
    });
    const TABLE_FIXED_BYTES: usize = 4;
    const KEY_FIXED_BYTES: usize = 4;
    let mut tables = Vec::new();
    let mut encoded_bytes = 0usize;
    let mut entry_count = 0usize;
    let mut cursor = 0usize;
    while cursor < entries.len() {
        let start = cursor;
        let table = Arc::clone(&entries[start].0);
        let table_name = table.as_ref();
        let Some(table_bytes) = TABLE_FIXED_BYTES.checked_add(table_name.len()) else {
            return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
            };
        };
        let mut end = start + 1;
        while end < entries.len() && entries[end].0.as_ref() == table_name {
            end += 1;
        }
        cursor = end;
        let mut primary_keys: Vec<RelationalKey> = Vec::new();
        let mut prev_key: Option<(usize, bool)> = None;
        for idx in start..end {
            let is_duplicate = match prev_key {
                Some((_, true)) => primary_keys.last() == Some(&entries[idx].1),
                Some((prev_idx, false)) => entries[prev_idx].1 == entries[idx].1,
                None => false,
            };
            if is_duplicate {
                continue;
            }
            if previous.row(table_name, &entries[idx].1) == next.row(table_name, &entries[idx].1) {
                prev_key = Some((idx, false));
                continue;
            }
            let Ok(key_bytes) = ordered_key::encoded_ordered_relational_key_len(&entries[idx].1)
            else {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::UnsupportedKeyEncoding,
                };
            };
            let Some(next_entry_count) = entry_count.checked_add(1) else {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
                };
            };
            let add_table_bytes = if primary_keys.is_empty() {
                table_bytes
            } else {
                0
            };
            let Some(next_encoded_bytes) = encoded_bytes
                .checked_add(add_table_bytes)
                .and_then(|bytes| bytes.checked_add(KEY_FIXED_BYTES))
                .and_then(|bytes| bytes.checked_add(key_bytes))
            else {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
                };
            };
            if next_entry_count > limits.max_entries.get()
                || next_encoded_bytes > limits.max_bytes.get()
            {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
                };
            }
            if primary_keys.is_empty() {
                // Count remaining distinct positions in this run, clamped by limits so
                // large or tight-budget commits never over-allocate past the capture cap.
                let max_cap = 1usize.saturating_add(
                    limits
                        .max_entries
                        .get()
                        .saturating_sub(next_entry_count)
                        .min(
                            limits.max_bytes.get().saturating_sub(next_encoded_bytes)
                                / KEY_FIXED_BYTES,
                        ),
                );
                let mut cap = 1usize;
                let mut scan_prev = idx;
                for probe in (idx + 1)..end {
                    if cap >= max_cap {
                        break;
                    }
                    if entries[probe].1 != entries[scan_prev].1 {
                        cap += 1;
                        scan_prev = probe;
                    }
                }
                primary_keys.reserve_exact(cap);
            }
            primary_keys.push(RelationalKey(std::mem::take(&mut entries[idx].1 .0)));
            prev_key = Some((idx, true));
            entry_count = next_entry_count;
            encoded_bytes = next_encoded_bytes;
        }
        if !primary_keys.is_empty() {
            if tables.is_empty() {
                let max_cap = 1usize.saturating_add(
                    limits.max_entries.get().saturating_sub(entry_count).min(
                        limits.max_bytes.get().saturating_sub(encoded_bytes)
                            / (TABLE_FIXED_BYTES + KEY_FIXED_BYTES),
                    ),
                );
                let mut cap = 1usize;
                let mut scan_prev = start;
                for probe in end..entries.len() {
                    if cap >= max_cap {
                        break;
                    }
                    if entries[probe].0.as_ref() != entries[scan_prev].0.as_ref() {
                        cap += 1;
                        scan_prev = probe;
                    }
                }
                tables.reserve_exact(cap);
            }
            tables.push(RelationalTablePrimaryKeyChanges {
                table: table_name.to_owned(),
                primary_keys,
            });
        }
    }
    RelationalPrimaryKeyChangeCapture::Captured {
        tables,
        encoded_bytes,
    }
}

#[doc(hidden)]
pub fn capture_primary_key_changes_from_keys(
    previous: &RelationalState,
    next: &RelationalState,
    entries: &mut [(Arc<str>, RelationalKey)],
    limits: RelationalPrimaryKeyChangeCaptureLimits,
) -> RelationalPrimaryKeyChangeCapture {
    entries.sort_unstable_by(|left, right| {
        left.0
            .as_ref()
            .cmp(right.0.as_ref())
            .then_with(|| left.1.cmp(&right.1))
    });
    const TABLE_FIXED_BYTES: usize = 4;
    const KEY_FIXED_BYTES: usize = 4;
    let mut tables = Vec::new();
    let mut encoded_bytes = 0usize;
    let mut entry_count = 0usize;
    let mut cursor = 0usize;
    while cursor < entries.len() {
        let table = entries[cursor].0.as_ref();
        let Some(table_bytes) = TABLE_FIXED_BYTES.checked_add(table.len()) else {
            return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
            };
        };
        let mut primary_keys = Vec::new();
        let mut prev_key: Option<&RelationalKey> = None;
        while cursor < entries.len() && entries[cursor].0.as_ref() == table {
            let primary_key = &entries[cursor].1;
            cursor += 1;
            if prev_key == Some(primary_key) {
                continue;
            }
            prev_key = Some(primary_key);
            if previous.row(table, primary_key) == next.row(table, primary_key) {
                continue;
            }
            let Ok(key_bytes) = ordered_key::encoded_ordered_relational_key_len(primary_key) else {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::UnsupportedKeyEncoding,
                };
            };
            let Some(next_entry_count) = entry_count.checked_add(1) else {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
                };
            };
            let add_table_bytes = if primary_keys.is_empty() {
                table_bytes
            } else {
                0
            };
            let Some(next_encoded_bytes) = encoded_bytes
                .checked_add(add_table_bytes)
                .and_then(|bytes| bytes.checked_add(KEY_FIXED_BYTES))
                .and_then(|bytes| bytes.checked_add(key_bytes))
            else {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
                };
            };
            if next_entry_count > limits.max_entries.get()
                || next_encoded_bytes > limits.max_bytes.get()
            {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
                };
            }
            primary_keys.push(primary_key.clone());
            entry_count = next_entry_count;
            encoded_bytes = next_encoded_bytes;
        }
        if !primary_keys.is_empty() {
            tables.push(RelationalTablePrimaryKeyChanges {
                table: table.to_owned(),
                primary_keys,
            });
        }
    }
    RelationalPrimaryKeyChangeCapture::Captured {
        tables,
        encoded_bytes,
    }
}

fn capture_relational_primary_key_changes_small(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: ChangedKeysView<'_>,
    rewritten_tables: &BTreeSet<String>,
    limits: RelationalPrimaryKeyChangeCaptureLimits,
) -> RelationalPrimaryKeyChangeCapture {
    if !rewritten_tables.is_empty() {
        return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
            reason: RelationalPrimaryKeyChangeRebuildReason::SchemaRewrite,
        };
    }

    const TABLE_FIXED_BYTES: usize = 4;
    const KEY_FIXED_BYTES: usize = 4;
    let mut tables = Vec::new();
    let mut encoded_bytes = 0usize;
    let mut entry_count = 0usize;
    for (table, keys) in changed_keys.iter() {
        let mut primary_keys = Vec::new();
        let Some(table_bytes) = TABLE_FIXED_BYTES.checked_add(table.len()) else {
            return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
            };
        };
        for primary_key in keys {
            if previous.row(table, primary_key) == next.row(table, primary_key) {
                continue;
            }
            let Ok(key_bytes) = ordered_key::encoded_ordered_relational_key_len(primary_key) else {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::UnsupportedKeyEncoding,
                };
            };
            let Some(next_entry_count) = entry_count.checked_add(1) else {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
                };
            };
            let table_bytes = if primary_keys.is_empty() {
                table_bytes
            } else {
                0
            };
            let Some(next_encoded_bytes) = encoded_bytes
                .checked_add(table_bytes)
                .and_then(|bytes| bytes.checked_add(KEY_FIXED_BYTES))
                .and_then(|bytes| bytes.checked_add(key_bytes))
            else {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
                };
            };
            if next_entry_count > limits.max_entries.get()
                || next_encoded_bytes > limits.max_bytes.get()
            {
                return RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded,
                };
            }
            if primary_keys.is_empty() {
                let remaining = limits.max_entries.get().saturating_sub(entry_count);
                primary_keys.reserve_exact(keys.len().min(remaining));
            }
            primary_keys.push(primary_key.clone());
            entry_count = next_entry_count;
            encoded_bytes = next_encoded_bytes;
        }
        if !primary_keys.is_empty() {
            if tables.is_empty() {
                tables.reserve_exact(changed_keys.len().min(limits.max_entries.get()));
            }
            tables.push(RelationalTablePrimaryKeyChanges {
                table: table.to_owned(),
                primary_keys,
            });
        }
    }
    RelationalPrimaryKeyChangeCapture::Captured {
        tables,
        encoded_bytes,
    }
}

fn estimated_row_change_encoding_bytes(change: &RelationalRowChange) -> Option<usize> {
    estimated_row_change_encoding_bytes_parts(
        &change.table,
        &change.primary_key,
        change.row.as_ref(),
    )
}

fn estimated_row_change_encoding_bytes_parts(
    table: &str,
    primary_key: &RelationalKey,
    row: Option<&RelationalRow>,
) -> Option<usize> {
    const FIXED_BYTES: usize = 1 + 3 * 4;
    let key_bytes = ordered_key::encoded_ordered_relational_key_len(primary_key).ok()?;
    let row_bytes = match row {
        Some(row) => row.estimated_payload_bytes().checked_add(
            row.values()
                .len()
                .checked_mul(std::mem::size_of::<RelationalValue>())?,
        )?,
        None => 0,
    };
    FIXED_BYTES
        .checked_add(table.len())?
        .checked_add(key_bytes)?
        .checked_add(row_bytes)
}

fn estimated_replay_access_encoding_bytes(
    table: &str,
    primary_key: &RelationalKey,
) -> Option<usize> {
    const FIXED_BYTES: usize = 2 * 8;
    let key_bytes = ordered_key::encoded_ordered_relational_key_len(primary_key).ok()?;
    FIXED_BYTES.checked_add(table.len())?.checked_add(key_bytes)
}

/// A single commit whose row changes reach `entries`/`bytes` (at least) cannot
/// be captured, so no drain can make room for it.
fn row_capture_limit_invalidated(
    limits: RelationalRowChangeCaptureLimits,
    entries: usize,
    bytes: usize,
) -> RelationalRowChangeCapture {
    RelationalRowChangeCapture::Invalidated {
        reason: format!(
            "relational row WAL delta cannot be encoded within capture limits: max_entries={}, max_bytes={}; \
             a single commit changes at least {entries} rows/{bytes} encoded bytes, so split it into smaller commits",
            limits.max_entries, limits.max_bytes
        ),
        limit: Some(Box::new(
            hawdb_core::error::LiveOverlayLimitError::single_commit(
                hawdb_core::error::LiveOverlayKind::Row,
                Some(entries),
                Some(bytes),
                limits.max_entries.get(),
                limits.max_bytes.get(),
            )
            .with_commit_lower_bound(),
        )),
    }
}

fn index_entry_includes_row(
    schema: &RelationalTableSchema,
    index: &RelationalIndexDefinition,
    row: &RelationalRow,
    positions: &[usize],
) -> Result<bool, RelationalError> {
    index_entry_includes_row_parts(schema, index.role, index.predicate.as_ref(), row, positions)
}

fn index_entry_includes_row_parts(
    schema: &RelationalTableSchema,
    role: RelationalIndexRole,
    predicate: Option<&RelationalPredicate>,
    row: &RelationalRow,
    positions: &[usize],
) -> Result<bool, RelationalError> {
    Ok(index_includes_row_parts(schema, predicate, row)?
        && (!role.is_unique()
            || !positions
                .iter()
                .any(|&position| matches!(row.values()[position], RelationalValue::Null))))
}

fn push_captured_index_change_with_allocations(
    changes: &mut Vec<RelationalIndexChange>,
    encoded_bytes: &mut usize,
    limits: RelationalIndexChangeCaptureLimits,
    change_bytes: Option<usize>,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
    make_change: impl FnOnce() -> Result<RelationalIndexChange, RelationalError>,
) -> Result<bool, RelationalError> {
    let Some(change_bytes) = change_bytes else {
        return Ok(false);
    };
    let Some(next_bytes) = encoded_bytes.checked_add(change_bytes) else {
        return Ok(false);
    };
    if changes.len() >= limits.max_entries.get() || next_bytes > limits.max_bytes.get() {
        return Ok(false);
    }
    let change = make_change()?;
    match allocations {
        Some(context) => context
            .push(changes, change)
            .map_err(RelationalError::from_admission)?,
        None => changes.push(change),
    }
    *encoded_bytes = next_bytes;
    Ok(true)
}

fn capture_limit_invalidated(
    limits: RelationalIndexChangeCaptureLimits,
) -> RelationalIndexChangeCapture {
    RelationalIndexChangeCapture::Invalidated {
        reason: format!(
            "relational index WAL delta cannot be encoded within capture limits: max_entries={}, max_bytes={}",
            limits.max_entries, limits.max_bytes
        ),
        limit: Some(Box::new(
            hawdb_core::error::LiveOverlayLimitError::single_commit(
                hawdb_core::error::LiveOverlayKind::Index,
                None,
                None,
                limits.max_entries.get(),
                limits.max_bytes.get(),
            ),
        )),
    }
}

fn estimated_index_change_encoding_bytes(change: &RelationalIndexChange) -> Option<usize> {
    estimated_index_change_encoding_bytes_parts(
        &change.table,
        &change.index,
        &change.index_key,
        &change.primary_key,
    )
}

fn estimated_index_change_encoding_bytes_parts(
    table: &str,
    index: &str,
    index_key: &RelationalKey,
    primary_key: &RelationalKey,
) -> Option<usize> {
    estimated_index_change_encoding_bytes_with_key_size(
        table,
        index,
        estimated_relational_key_encoding_bytes(index_key),
        primary_key,
    )
}

fn estimated_index_change_encoding_bytes_with_key_size(
    table: &str,
    index: &str,
    index_key_bytes: Option<usize>,
    primary_key: &RelationalKey,
) -> Option<usize> {
    const FIXED_BYTES: usize = 1 + 4 * 4;
    FIXED_BYTES
        .checked_add(table.len())?
        .checked_add(index.len())?
        .checked_add(index_key_bytes?)?
        .checked_add(estimated_relational_key_encoding_bytes(primary_key)?)
}

fn estimated_relational_key_encoding_bytes(key: &RelationalKey) -> Option<usize> {
    estimated_relational_values_encoding_bytes(key.0.iter())
}

fn estimated_relational_values_encoding_bytes<'a>(
    mut values: impl Iterator<Item = &'a RelationalValue>,
) -> Option<usize> {
    values.try_fold(0usize, |bytes, value| {
        let value_bytes = match value {
            RelationalValue::Null => 1,
            RelationalValue::Boolean(_) => 2,
            RelationalValue::BigInt(_)
            | RelationalValue::DoublePrecision(_)
            | RelationalValue::Timestamp(_)
            | RelationalValue::TimestampTz(_) => 9,
            RelationalValue::Decimal(_) => 1 + hawdb_core::Decimal::ORDERED_LEN,
            RelationalValue::Text(value) => 3usize
                .checked_add(value.as_bytes().iter().filter(|byte| **byte == 0).count())?
                .checked_add(value.len())?,
            RelationalValue::Bytea(value) => 3usize
                .checked_add(value.iter().filter(|byte| **byte == 0).count())?
                .checked_add(value.len())?,
            RelationalValue::Uuid(_) => 17,
            RelationalValue::Overflow(_) | RelationalValue::Vector(_) => return None,
        };
        bytes.checked_add(value_bytes)
    })
}

fn validate_foreign_keys(state: &RelationalState) -> Result<(), RelationalError> {
    for (table, schema) in state.schemas.iter() {
        let Some(segment) = state.segments.get(table.as_str()) else {
            continue;
        };
        for foreign_key in &schema.foreign_keys {
            let local_positions = column_positions(schema, &foreign_key.columns)?;
            let referenced_schema = state
                .schemas
                .get(&foreign_key.referenced_table)
                .ok_or_else(|| {
                    RelationalError::Schema(format!(
                        "foreign key references unknown table {}",
                        foreign_key.referenced_table
                    ))
                })?;
            let referenced_positions =
                column_positions(referenced_schema, &foreign_key.referenced_columns)?;
            let references_unique_key = referenced_schema
                .unique_index_definition(&foreign_key.referenced_columns)
                .is_some();
            if !references_unique_key {
                return Err(RelationalError::Schema(format!(
                    "foreign key from {table} must reference a primary or unique key on {}",
                    foreign_key.referenced_table
                )));
            }
            for (local, referenced) in local_positions.iter().zip(&referenced_positions) {
                if schema.columns[*local].scalar_type
                    != referenced_schema.columns[*referenced].scalar_type
                {
                    return Err(RelationalError::Schema(format!(
                        "foreign key from {table} to {} has incompatible column types",
                        foreign_key.referenced_table
                    )));
                }
            }
            let referenced_rows = state
                .segments
                .get(foreign_key.referenced_table.as_str())
                .ok_or_else(|| {
                    RelationalError::Schema(format!(
                        "missing row segment for table {}",
                        foreign_key.referenced_table
                    ))
                })?;
            let referenced_keys = referenced_rows
                .rows
                .values()
                .map(|row| row_key(row, &referenced_positions))
                .collect::<BTreeSet<_>>();
            for row in segment.rows.values() {
                let key = row_key(row, &local_positions);
                if key
                    .0
                    .iter()
                    .any(|value| matches!(value, RelationalValue::Null))
                {
                    continue;
                }
                if !referenced_keys.contains(&key) {
                    return Err(RelationalError::Constraint(format!(
                        "foreign key from {table} to {} has no visible target",
                        foreign_key.referenced_table
                    )));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
fn validate_foreign_keys_incremental(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: &BTreeMap<String, BTreeSet<RelationalKey>>,
    full_validation_tables: &BTreeSet<String>,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    validate_foreign_keys_incremental_small(
        previous,
        next,
        ChangedKeysView::Map(changed_keys),
        full_validation_tables,
        allocations,
    )
}

fn validate_foreign_keys_incremental_small(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: ChangedKeysView<'_>,
    full_validation_tables: &BTreeSet<String>,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    for (table, schema) in next.schemas.iter() {
        let Some(segment) = next.segments.get(table.as_str()) else {
            continue;
        };
        for foreign_key in &schema.foreign_keys {
            let position_context =
                allocations.map(|context| crate::background::CheckpointDecodeContext {
                    work: context.work.clone(),
                    memory: Default::default(),
                });
            let local_positions = column_positions_with_allocations(
                schema,
                &foreign_key.columns,
                position_context.as_ref(),
            )?;
            let referenced_schema =
                next.schemas
                    .get(&foreign_key.referenced_table)
                    .ok_or_else(|| {
                        RelationalError::Schema(format!(
                            "foreign key references unknown table {}",
                            foreign_key.referenced_table
                        ))
                    })?;
            let referenced_positions = column_positions_with_allocations(
                referenced_schema,
                &foreign_key.referenced_columns,
                position_context.as_ref(),
            )?;
            validate_foreign_key_shape(
                table,
                schema,
                foreign_key,
                referenced_schema,
                &local_positions,
                &referenced_positions,
            )?;

            if full_validation_tables.contains(table) {
                for row in segment.rows.values() {
                    validate_foreign_key_row(
                        next,
                        table,
                        row,
                        foreign_key,
                        &local_positions,
                        allocations,
                    )?;
                }
            } else if let Some(keys) = changed_keys.get(table) {
                for key in keys {
                    if let Some(row) = segment.rows.get(key) {
                        validate_foreign_key_row(
                            next,
                            table,
                            row,
                            foreign_key,
                            &local_positions,
                            allocations,
                        )?;
                    }
                }
            }

            let Some(referenced_changes) = changed_keys.get(&foreign_key.referenced_table) else {
                continue;
            };
            let previous_referenced = previous.segments.get(foreign_key.referenced_table.as_str());
            for changed_key in referenced_changes {
                let Some(previous_row) =
                    previous_referenced.and_then(|segment| segment.rows.get(changed_key))
                else {
                    continue;
                };
                let key_context =
                    allocations.map(|context| crate::background::CheckpointDecodeContext {
                        work: context.work.clone(),
                        memory: Default::default(),
                    });
                let previous_target = row_key_with_allocations(
                    previous_row,
                    &referenced_positions,
                    key_context.as_ref(),
                )?;
                if foreign_key_target_exists(next, foreign_key, &previous_target, allocations)? {
                    continue;
                }
                let mut referenced = false;
                for row in segment.rows.values() {
                    let unit = allocations
                        .map(|context| context.start_unit())
                        .transpose()
                        .map_err(RelationalError::from_work)?;
                    referenced = !key_contains_null(&previous_target)
                        && row_matches_key(row, &local_positions, &previous_target);
                    if let Some(unit) = unit {
                        unit.finish();
                    }
                    if referenced {
                        break;
                    }
                }
                if referenced {
                    return Err(RelationalError::Constraint(format!(
                        "foreign key from {table} to {} prevents removing a visible target",
                        foreign_key.referenced_table
                    )));
                }
            }
        }
    }
    Ok(())
}

fn validate_foreign_key_shape(
    table: &str,
    schema: &RelationalTableSchema,
    foreign_key: &RelationalForeignKeySchema,
    referenced_schema: &RelationalTableSchema,
    local_positions: &[usize],
    referenced_positions: &[usize],
) -> Result<(), RelationalError> {
    let columns = &foreign_key.referenced_columns;
    let references_unique_key = *columns == referenced_schema.primary_key
        || referenced_schema
            .unique_constraints
            .iter()
            .any(|candidate| candidate == columns)
        || referenced_schema
            .indexes
            .iter()
            .any(|index| index.unique && index.predicate.is_none() && index.columns == *columns);
    if !references_unique_key {
        return Err(RelationalError::Schema(format!(
            "foreign key from {table} must reference a primary or unique key on {}",
            foreign_key.referenced_table
        )));
    }
    for (local, referenced) in local_positions.iter().zip(referenced_positions) {
        if schema.columns[*local].scalar_type != referenced_schema.columns[*referenced].scalar_type
        {
            return Err(RelationalError::Schema(format!(
                "foreign key from {table} to {} has incompatible column types",
                foreign_key.referenced_table
            )));
        }
    }
    Ok(())
}

fn validate_foreign_key_row(
    state: &RelationalState,
    table: &str,
    row: &RelationalRow,
    foreign_key: &RelationalForeignKeySchema,
    local_positions: &[usize],
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<(), RelationalError> {
    let key_context = allocations.map(|context| crate::background::CheckpointDecodeContext {
        work: context.work.clone(),
        memory: Default::default(),
    });
    let key = row_key_with_allocations(row, local_positions, key_context.as_ref())?;
    if key_contains_null(&key) || foreign_key_target_exists(state, foreign_key, &key, allocations)?
    {
        return Ok(());
    }
    Err(RelationalError::Constraint(format!(
        "foreign key from {table} to {} has no visible target",
        foreign_key.referenced_table
    )))
}

fn foreign_key_target_exists(
    state: &RelationalState,
    foreign_key: &RelationalForeignKeySchema,
    key: &RelationalKey,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<bool, RelationalError> {
    let schema = state
        .schemas
        .get(&foreign_key.referenced_table)
        .ok_or_else(|| {
            RelationalError::Schema(format!(
                "foreign key references unknown table {}",
                foreign_key.referenced_table
            ))
        })?;
    let definition_context =
        allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
    let definition = unique_index_definition_with_allocations(
        schema,
        &foreign_key.referenced_columns,
        definition_context.as_ref(),
    )?
    .ok_or_else(|| {
        RelationalError::Schema(format!(
            "foreign key references non-unique columns on {}",
            foreign_key.referenced_table
        ))
    })?;
    if definition.role == RelationalIndexRole::Primary {
        return Ok(state.row(&foreign_key.referenced_table, key).is_some());
    }
    Ok(state
        .index_prefix_cardinality_at_most(&foreign_key.referenced_table, &definition.name, key, 1)
        .is_some_and(|count| count != 0))
}

fn key_contains_null(key: &RelationalKey) -> bool {
    key.0
        .iter()
        .any(|value| matches!(value, RelationalValue::Null))
}

fn column_positions(
    schema: &RelationalTableSchema,
    columns: &[String],
) -> Result<Vec<usize>, RelationalError> {
    column_positions_with_allocations(schema, columns, None)
}

fn collect_results_with_allocations<T>(
    items: impl IntoIterator<Item = Result<T, RelationalError>>,
    capacity: usize,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<Vec<T>, RelationalError> {
    let Some(context) = allocations else {
        return items.into_iter().collect();
    };
    let mut values = context
        .vector_capacity(capacity)
        .map_err(RelationalError::from_admission)?;
    for item in items {
        let item = item?;
        if values.len() == capacity {
            return Err(RelationalError::Admission(
                "resolved input exceeds its admitted capacity".into(),
            ));
        }
        let unit = context.start_unit().map_err(RelationalError::from_work)?;
        values.push(item);
        unit.finish();
    }
    context.checkpoint().map_err(RelationalError::from_work)?;
    Ok(values)
}

const SMALL_COLUMN_POSITIONS_INLINE: usize = 4;

enum SmallColumnPositions {
    Inline {
        items: [usize; SMALL_COLUMN_POSITIONS_INLINE],
        len: usize,
    },
    Heap(Vec<usize>),
}

impl SmallColumnPositions {
    fn as_slice(&self) -> &[usize] {
        match self {
            Self::Inline { items, len } => &items[..*len],
            Self::Heap(items) => items.as_slice(),
        }
    }
}

fn small_column_positions_with_allocations(
    schema: &RelationalTableSchema,
    columns: &[String],
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<SmallColumnPositions, RelationalError> {
    if allocations.is_some() || columns.len() > SMALL_COLUMN_POSITIONS_INLINE {
        return column_positions_with_allocations(schema, columns, allocations)
            .map(SmallColumnPositions::Heap);
    }
    let mut items = [0usize; SMALL_COLUMN_POSITIONS_INLINE];
    for (slot, column) in items.iter_mut().zip(columns.iter()) {
        *slot = schema.column_position(column).ok_or_else(|| {
            RelationalError::Schema(format!("table {} has no column {column}", schema.name))
        })?;
    }
    Ok(SmallColumnPositions::Inline {
        items,
        len: columns.len(),
    })
}

fn column_positions_with_allocations(
    schema: &RelationalTableSchema,
    columns: &[String],
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<Vec<usize>, RelationalError> {
    let mut positions = match allocations {
        Some(context) => context
            .vector_capacity(columns.len())
            .map_err(RelationalError::from_admission)?,
        None => Vec::with_capacity(columns.len()),
    };
    for column in columns {
        let position = schema.column_position(column).ok_or_else(|| {
            RelationalError::Schema(format!("table {} has no column {column}", schema.name))
        })?;
        let unit = allocations
            .map(|context| context.start_unit())
            .transpose()
            .map_err(RelationalError::from_work)?;
        positions.push(position);
        if let Some(unit) = unit {
            unit.finish();
        }
    }
    if let Some(context) = allocations {
        context.checkpoint().map_err(RelationalError::from_work)?;
    }
    Ok(positions)
}

fn row_key_with_allocations(
    row: &RelationalRow,
    positions: &[usize],
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalKey, RelationalError> {
    let Some(context) = allocations else {
        return Ok(row_key(row, positions));
    };
    let mut values = context
        .vector_capacity(positions.len())
        .map_err(RelationalError::from_admission)?;
    for position in positions {
        let value = row.values()[*position]
            .as_ref()
            .to_owned_value_with_allocations(context)?;
        let unit = context.start_unit().map_err(RelationalError::from_work)?;
        values.push(value);
        unit.finish();
    }
    context.checkpoint().map_err(RelationalError::from_work)?;
    Ok(RelationalKey(values))
}

fn index_storage_key_with_allocations(
    row: &RelationalRow,
    key_positions: &[usize],
    included_positions: &[usize],
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalKey, RelationalError> {
    let Some(context) = allocations else {
        return index_storage_key(row, key_positions, included_positions);
    };
    validate_covering_index_value_size_preflight(row, key_positions, included_positions)?;
    let capacity = key_positions
        .len()
        .checked_add(included_positions.len())
        .ok_or_else(|| RelationalError::Admission("covering index key capacity overflow".into()))?;
    let mut values = context
        .vector_capacity(capacity)
        .map_err(RelationalError::from_admission)?;
    for position in key_positions {
        let value = row.values()[*position]
            .as_ref()
            .to_owned_value_with_allocations(context)?;
        let unit = context.start_unit().map_err(RelationalError::from_work)?;
        values.push(value);
        unit.finish();
    }
    for position in included_positions {
        let encoded = encode_index_included_value(&row.values()[*position])?;
        let mut bytes = context
            .vector_capacity(encoded.len())
            .map_err(RelationalError::from_admission)?;
        for chunk in encoded.chunks(64 * 1024) {
            let unit = context.start_unit().map_err(RelationalError::from_work)?;
            bytes.extend_from_slice(chunk);
            unit.finish();
        }
        let unit = context.start_unit().map_err(RelationalError::from_work)?;
        values.push(RelationalValue::Bytea(bytes));
        unit.finish();
    }
    let key = RelationalKey(values);
    if !included_positions.is_empty() {
        validate_covering_index_key_size(&key)?;
    }
    context.checkpoint().map_err(RelationalError::from_work)?;
    Ok(key)
}

fn index_storage_key(
    row: &RelationalRow,
    key_positions: &[usize],
    included_positions: &[usize],
) -> Result<RelationalKey, RelationalError> {
    validate_covering_index_value_size_preflight(row, key_positions, included_positions)?;
    let mut values = Vec::with_capacity(
        key_positions
            .len()
            .checked_add(included_positions.len())
            .ok_or_else(|| {
                RelationalError::Admission("covering index key capacity overflow".into())
            })?,
    );
    values.extend(
        key_positions
            .iter()
            .map(|position| row.values()[*position].clone()),
    );
    for position in included_positions {
        values.push(RelationalValue::Bytea(encode_index_included_value(
            &row.values()[*position],
        )?));
    }
    let key = RelationalKey(values);
    if !included_positions.is_empty() {
        validate_covering_index_key_size(&key)?;
    }
    Ok(key)
}

fn validate_covering_index_value_size_preflight(
    row: &RelationalRow,
    key_positions: &[usize],
    included_positions: &[usize],
) -> Result<(), RelationalError> {
    if included_positions.is_empty() {
        return Ok(());
    }
    let limit = crate::index_page::DEFAULT_IMMUTABLE_INDEX_KEY_BYTES;
    let payload_bytes = key_positions
        .iter()
        .chain(included_positions)
        .try_fold(0usize, |bytes, position| {
            bytes.checked_add(row.values()[*position].estimated_payload_bytes())
        })
        .ok_or_else(|| RelationalError::Admission("covering index entry size overflow".into()))?;
    if payload_bytes > limit {
        return Err(RelationalError::Admission(format!(
            "covering index entry contains at least {payload_bytes} key and payload bytes, exceeding limit {limit}"
        )));
    }
    Ok(())
}

fn encode_index_included_value(value: &RelationalValue) -> Result<Vec<u8>, RelationalError> {
    if matches!(value, RelationalValue::Overflow(_)) {
        return Err(RelationalError::Admission(
            "covering index INCLUDE payload cannot reference an externalized value; rewrite the column inline before creating the index"
                .into(),
        ));
    }
    codec::encode_relational_row_payload(&RelationalRow::new(vec![value.clone()]))
}

fn validate_covering_index_key_size(key: &RelationalKey) -> Result<(), RelationalError> {
    let encoded = encode_relational_primary_key(key)?;
    if encoded.len() > crate::index_page::DEFAULT_IMMUTABLE_INDEX_KEY_BYTES {
        return Err(RelationalError::Admission(format!(
            "covering index entry contains {} key and payload bytes, exceeding limit {}",
            encoded.len(),
            crate::index_page::DEFAULT_IMMUTABLE_INDEX_KEY_BYTES
        )));
    }
    Ok(())
}

/// Decodes one value stored in a covering-index leaf-key payload suffix.
pub fn decode_relational_index_included_value(
    encoded: &[u8],
    max_value_bytes: usize,
) -> Result<RelationalValue, RelationalError> {
    let row = codec::decode_relational_row_payload(encoded, 1, max_value_bytes)?;
    let [value] = row.values() else {
        return Err(RelationalError::Corruption(
            "covering index payload must contain exactly one value".into(),
        ));
    };
    if matches!(value, RelationalValue::Overflow(_)) {
        return Err(RelationalError::Corruption(
            "covering index payload contains an externalized value reference".into(),
        ));
    }
    Ok(value.clone())
}

// Probe every possible allocation up to the maximum. Conflicting UPSERT rows
// consume no ID, so later actual allocations remain inside this upper bound.
// Saturation avoids rejecting a conflict-only UPSERT at allocator exhaustion;
// the actual insert path still fails before publishing an exhausted allocation.
fn planned_hidden_row_handle(last_row_id: &mut i64) -> RelationalKey {
    *last_row_id = last_row_id.saturating_add(1);
    RelationalKey(vec![RelationalValue::BigInt(*last_row_id)])
}

fn validate_hidden_row_handle(
    key: &RelationalKey,
    last_row_id: i64,
) -> Result<(), RelationalError> {
    if !matches!(key.0.as_slice(), [RelationalValue::BigInt(id)] if *id > 0 && *id <= last_row_id) {
        return Err(RelationalError::Corruption(
            "invalid hidden row handle or allocation high-water mark".into(),
        ));
    }
    Ok(())
}

fn row_key(row: &RelationalRow, positions: &[usize]) -> RelationalKey {
    RelationalKey(
        positions
            .iter()
            .map(|position| row.values[*position].clone())
            .collect(),
    )
}

#[test]
fn bound_mutation_visits_only_the_composite_parent_and_keeps_residuals() {
    use bound_write::{BoundParams, BoundPredicate};
    let names = ["parent", "line", "amount"];
    let schema = RelationalTableSchema {
        name: "lines".into(),
        columns: names
            .iter()
            .map(|name| RelationalColumnSchema {
                name: (*name).into(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            })
            .collect(),
        primary_key: vec!["parent".into(), "line".into()],
        unique_constraints: vec![],
        foreign_keys: vec![],
        indexes: vec![],
        materialized_view: None,
    };
    let mut segment = RelationalTableSegment::default();
    for parent in 0..100 {
        for line in 0..10 {
            let values = vec![
                RelationalValue::BigInt(parent),
                RelationalValue::BigInt(line),
                RelationalValue::BigInt(line % 2),
            ];
            segment.rows.insert(
                RelationalKey(values[..2].to_vec()),
                RelationalRow::new(values),
            );
        }
    }
    let eq = |name: &str, slot| {
        Box::new(BoundPredicate::CompareParam {
            column: Arc::from(name),
            op: RelationalComparisonOp::Eq,
            slot,
        })
    };
    let params = BoundParams::from_vec(vec![
        RelationalValue::BigInt(55),
        RelationalValue::BigInt(1),
    ]);
    let predicate = BoundPredicate::And(eq("parent", 0), eq("amount", 1));
    let mut visited = 0;
    let mut matches = 0;
    visit_bound_mutation_candidate_rows(
        &segment,
        &schema,
        &predicate,
        &params,
        true,
        |key, row| {
            assert_eq!(key.0[0], RelationalValue::BigInt(55));
            visited += 1;
            if bound_write::bound_predicate_truth(&schema, row, &predicate, &params)? == Some(true)
            {
                matches += 1;
            }
            Ok(true)
        },
    )
    .unwrap();
    assert_eq!((visited, matches), (10, 5));
    let predicate = BoundPredicate::Or(eq("parent", 0), eq("amount", 1));
    let mut seen = 0;
    visit_bound_mutation_candidate_rows(&segment, &schema, &predicate, &params, true, |_, _| {
        seen += 1;
        Ok(seen < 23)
    })
    .unwrap();
    assert_eq!(seen, 23);
}

#[cfg(test)]
mod segments_arc_key_tests {
    use super::*;

    #[test]
    fn segments_cow_clone_and_metadata_clone_share_arc_str_keys() {
        let mut state = RelationalState::default();
        for name in ["orders", "stock"] {
            let key: Arc<str> = Arc::from(name);
            state.schemas.insert(
                name.to_string(),
                Arc::new(
                    RelationalTableSchema {
                        name: name.to_string(),
                        columns: vec![],
                        primary_key: vec![],
                        unique_constraints: vec![],
                        foreign_keys: vec![],
                        indexes: vec![],
                        materialized_view: None,
                    }
                    .into(),
                ),
            );
            state
                .segments
                .insert(key, Arc::new(RelationalTableSegment::default()));
        }
        let orders_key = state.segments.get_key_value("orders").unwrap().0.clone();
        let stock_key = state.segments.get_key_value("stock").unwrap().0.clone();

        // CoW detach via get_mut clones the map node but reuses every Arc<str> key.
        let mut detached = state.clone();
        let _ = detached.segments.get_mut("orders").unwrap();
        assert!(Arc::ptr_eq(
            detached.segments.get_key_value("orders").unwrap().0,
            &orders_key
        ));
        assert!(Arc::ptr_eq(
            detached.segments.get_key_value("stock").unwrap().0,
            &stock_key
        ));

        // Controlled metadata clone shares the immutable Arc<str> keys as well.
        let work = crate::background::CheckpointWorkContext::new(
            hawdb_core::RuntimeTaskContext::default(),
        );
        let cloned = state.clone_metadata_with_work_context(&work).unwrap();
        assert!(Arc::ptr_eq(
            cloned.segments.get_key_value("orders").unwrap().0,
            &orders_key
        ));
        assert!(Arc::ptr_eq(
            cloned.segments.get_key_value("stock").unwrap().0,
            &stock_key
        ));

        // clone_arc_str_with_allocations reserves exact Arc<str> inner bytes.
        let ctx = crate::background::CheckpointDecodeContext {
            work,
            memory: Default::default(),
        };
        let allocated = clone_arc_str_with_allocations("orders", Some(&ctx)).unwrap();
        assert_eq!(allocated.as_ref(), "orders");
    }

    #[test]
    fn in_place_stage_single_and_multi_index_updates_preserve_keys_and_postings() {
        check_in_place_updates(false);
    }

    #[test]
    fn row_root_secondary_index_in_place_updates() {
        check_in_place_updates(true);
    }

    fn check_in_place_updates(deferred: bool) {
        let mut state = RelationalState::default();
        let schema = RelationalTableSchema {
            name: "items".into(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "cat".into(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "qty".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "c3".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "c4".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "c5".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: true,
                    default: None,
                },
            ],
            primary_key: vec!["id".into()],
            unique_constraints: vec![],
            foreign_keys: vec![],
            indexes: vec![
                RelationalIndexSchema {
                    name: "idx_cat".into(),
                    columns: vec!["cat".into()],
                    included_columns: vec![],
                    unique: false,
                    predicate: None,
                },
                RelationalIndexSchema {
                    name: "idx_qty".into(),
                    columns: vec!["qty".into()],
                    included_columns: vec![],
                    unique: false,
                    predicate: None,
                },
                RelationalIndexSchema {
                    name: "idx_wide".into(),
                    columns: vec![
                        "cat".into(),
                        "qty".into(),
                        "c3".into(),
                        "c4".into(),
                        "c5".into(),
                    ],
                    included_columns: vec![],
                    unique: false,
                    predicate: None,
                },
            ],
            materialized_view: None,
        };
        state = state
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(schema)],
                },
                Default::default(),
                Default::default(),
            )
            .unwrap();
        let limits = RelationalMutationLimits::default();
        let overflow = RelationalOverflowConfig::default();
        if deferred {
            prepare_indexes(&mut state, "items", true).unwrap();
        }
        let ins_plan = Arc::new(BoundWritePlan::Insert {
            table: Arc::from("items"),
            mode: RelationalInsertMode::Error,
        });
        for (id, cat, qty, track) in [(1, "a", 10, false), (2, "a", 20, true)] {
            let pending = PendingRelationalWrite::Bound(BoundRelationalWrite {
                plan: Arc::clone(&ins_plan),
                params: BoundParams::empty(),
                insert_row: Some(RelationalRow::new(vec![
                    RelationalValue::BigInt(id),
                    RelationalValue::Text(cat.into()),
                    RelationalValue::BigInt(qty),
                    RelationalValue::BigInt(id),
                    RelationalValue::BigInt(id),
                    RelationalValue::BigInt(id),
                ])),
            });
            let (_, changed) = state
                .try_stage_pending_write_in_place_with_changed_key(
                    &pending, limits, overflow, None, None, track,
                )
                .unwrap()
                .expect("in-place insert should apply");
            if track {
                assert_eq!(
                    changed,
                    InPlaceChangedKey::One(RelationalKey(vec![RelationalValue::BigInt(id)]))
                );
            } else {
                assert_eq!(changed, InPlaceChangedKey::None);
            }
        }

        if deferred {
            // Warm one index and leave the rest untouched through the update.
            assert_eq!(
                state.index_prefix_cardinality("items", "idx_cat", &RelationalKey(vec![])),
                Some(2)
            );
        }
        // Single-row UPDATE modifying 2 indexes + wide index (5 > SMALL_COLUMN_POSITIONS_INLINE).
        let upd_plan = Arc::new(BoundWritePlan::UpdateWhere {
            table: Arc::from("items"),
            assignments: Arc::from([
                BoundUpdateAssignment {
                    column: Arc::from("cat"),
                    value: BoundUpdateValue::Param(0),
                },
                BoundUpdateAssignment {
                    column: Arc::from("qty"),
                    value: BoundUpdateValue::Param(1),
                },
            ]),
            predicate: Arc::new(BoundPredicate::CompareParam {
                column: Arc::from("id"),
                op: RelationalComparisonOp::Eq,
                slot: 2,
            }),
        });
        let upd = PendingRelationalWrite::Bound(BoundRelationalWrite {
            plan: upd_plan,
            params: BoundParams::from_vec(vec![
                RelationalValue::Text("b".into()),
                RelationalValue::BigInt(99),
                RelationalValue::BigInt(1),
            ]),
            insert_row: None,
        });
        let (_, changed) = state
            .try_stage_pending_write_in_place_with_changed_key(
                &upd, limits, overflow, None, None, true,
            )
            .unwrap()
            .expect("in-place update should apply");
        assert_eq!(
            changed,
            InPlaceChangedKey::One(RelationalKey(vec![RelationalValue::BigInt(1)]))
        );
        let seg = state.segments.get("items").unwrap();
        let cat_b = RelationalKey(vec![RelationalValue::Text("b".into())]);
        let cat_a = RelationalKey(vec![RelationalValue::Text("a".into())]);
        let qty_99 = RelationalKey(vec![RelationalValue::BigInt(99)]);
        let qty_10 = RelationalKey(vec![RelationalValue::BigInt(10)]);
        assert_eq!(
            seg.indexes["idx_cat"].prefix_primary_keys(&cat_b, 4),
            vec![&RelationalKey(vec![RelationalValue::BigInt(1)])]
        );
        assert_eq!(
            seg.indexes["idx_cat"].prefix_primary_keys(&cat_a, 4),
            vec![&RelationalKey(vec![RelationalValue::BigInt(2)])]
        );
        assert_eq!(
            seg.read_index("idx_qty")
                .unwrap()
                .prefix_primary_keys(&qty_99, 4),
            vec![&RelationalKey(vec![RelationalValue::BigInt(1)])]
        );
        assert!(seg
            .read_index("idx_qty")
            .unwrap()
            .prefix_primary_keys(&qty_10, 4)
            .is_empty());

        // Single-row UPDATE touching 1 index only (stack-inlined index_ops_inline, track_key=false).
        let upd_one = PendingRelationalWrite::Bound(BoundRelationalWrite {
            plan: Arc::new(BoundWritePlan::UpdateWhere {
                table: Arc::from("items"),
                assignments: Arc::from([BoundUpdateAssignment {
                    column: Arc::from("qty"),
                    value: BoundUpdateValue::Value(RelationalValue::BigInt(42)),
                }]),
                predicate: Arc::new(BoundPredicate::CompareConst {
                    column: Arc::from("id"),
                    op: RelationalComparisonOp::Eq,
                    value: RelationalValue::BigInt(2),
                }),
            }),
            params: BoundParams::empty(),
            insert_row: None,
        });
        let (_, changed) = state
            .try_stage_pending_write_in_place_with_changed_key(
                &upd_one, limits, overflow, None, None, false,
            )
            .unwrap()
            .expect("single-index update should apply");
        assert_eq!(changed, InPlaceChangedKey::None);
        assert_eq!(
            state.segments["items"].indexes["idx_qty"]
                .prefix_primary_keys(&RelationalKey(vec![RelationalValue::BigInt(42)]), 4),
            vec![&RelationalKey(vec![RelationalValue::BigInt(2)])]
        );

        // Multi-row UPDATE reports InPlaceChangedKey::Multiple.
        let upd_all = PendingRelationalWrite::Bound(BoundRelationalWrite {
            plan: Arc::new(BoundWritePlan::UpdateWhere {
                table: Arc::from("items"),
                assignments: Arc::from([BoundUpdateAssignment {
                    column: Arc::from("cat"),
                    value: BoundUpdateValue::Value(RelationalValue::Text("z".into())),
                }]),
                predicate: Arc::new(BoundPredicate::CompareConst {
                    column: Arc::from("id"),
                    op: RelationalComparisonOp::Gte,
                    value: RelationalValue::BigInt(1),
                }),
            }),
            params: BoundParams::empty(),
            insert_row: None,
        });
        let (outcomes, changed) = state
            .try_stage_pending_write_in_place_with_changed_key(
                &upd_all, limits, overflow, None, None, true,
            )
            .unwrap()
            .expect("multi-row update should apply");
        assert_eq!(outcomes[0].affected_rows, 2);
        assert_eq!(changed, InPlaceChangedKey::Multiple);

        // Missing materialized index fails atomically without mutating segment.rows.
        Arc::make_mut(state.segments.get_mut("items").unwrap())
            .indexes
            .remove("idx_cat");
        let err = state
            .try_stage_pending_write_in_place_with_changed_key(
                &upd, limits, overflow, None, None, true,
            )
            .unwrap_err();
        assert!(matches!(err, RelationalError::Corruption(_)));
        let row1 = state.segments["items"]
            .rows
            .get(&RelationalKey(vec![RelationalValue::BigInt(1)]))
            .unwrap();
        assert_eq!(row1.values()[1], RelationalValue::Text("z".into()));
    }
}

#[cfg(test)]
#[path = "relational/tests.rs"]
mod tests;
