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

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

pub mod access;
pub mod access_control;
pub mod cancellation;
pub mod capability;
pub mod conversion_function;
pub mod decimal;
pub mod error;
pub mod graph;
pub mod graph_rag;
pub mod histogram;
pub mod ids;
pub mod list_function;
pub mod logical_type;
pub mod numeric;
pub mod numeric_function;
pub mod projection;
pub mod query_counters;
pub mod regex;
mod retained_heap;
pub mod schema;
mod shared_allocation;
pub mod sql_timestamp;
pub mod string_function;
pub mod temporal;
pub mod text_analysis;
pub mod time;
pub mod uuidv7;
pub mod value;
pub mod vector;
pub mod vector_index;

pub use access_control::QueryAccessControlContext;
pub use cancellation::{
    RuntimeAdmissionTrace, RuntimeAdmissionWait, RuntimeCancellationFuture,
    RuntimeCancellationReason, RuntimeCancellationToken, RuntimeIoWaveController,
    RuntimeIoWaveError, RuntimeIoWavePermit, RuntimeIoWaveTryAcquire, RuntimeMemoryBenefit,
    RuntimeMemoryBenefitGuard, RuntimeMemoryController, RuntimeMemoryError, RuntimeMemoryPermit,
    RuntimeMemoryPhase, RuntimeMemoryReservation, RuntimeMemoryTarget, RuntimeTaskContext,
    RuntimeWorkPriority, RuntimeYieldController, DEFAULT_MAINTENANCE_ADMISSION_WAIT,
};
pub use capability::{RuntimeCapabilities, RuntimeCapability};
pub use conversion_function::ConversionFunction;
pub use decimal::{Decimal, DecimalError, DecimalType};
pub use error::{
    parse_versioned_magic, parse_versioned_magic_with_suffix, CheckpointCaptureLimit,
    CheckpointCaptureLimitError, DeadlockWaitEdge, HawDBError, LiveOverlayKind,
    LiveOverlayLimitError, MemoryClass, OutOfCoreDeltaLimitCause, OutOfCoreDeltaLimitError,
    ReadBudgetError, ReadBudgetResource, RelationalErrorKind, RelationalErrorSurface,
    ResourceBudgetError, ResourceBudgetKind, ResourceBudgetOption, ResourceBudgetScope, Result,
    RuntimeAdmissionCode, RuntimeAdmissionError, RuntimeAdmissionRefusal, SearchProjectionArtifact,
    SearchProjectionBatchBudget, SearchProjectionEpochAdvanceRefusal,
    SearchProjectionRebuildReason, SearchProjectionRebuildRefusal, StorageFormatError,
    StoragePermissionReason, StorageUpgradeError, StorageWritesFencedReason, TransactionRetryError,
    TransactionRetryReason, VersionedMagic, WalLimitCause, WalLimitError, WalRecordLimit,
    WalRecordLimitError, WalRecoveryOperation, APPEND_TABLE_MANIFEST_FORMAT,
    APPEND_TABLE_SEGMENT_FORMAT, APPEND_WAL_FORMAT, BRANCH_ABANDONMENT_FORMAT,
    BRANCH_CATALOG_FORMAT, BRANCH_HEAD_FORMAT, BRANCH_ROOT_PINS_FORMAT, CANONICAL_ADJACENCY_FORMAT,
    CANONICAL_SEGMENT_FORMAT, CHECKPOINT_BLOCK_DESCRIPTOR_FORMAT, CHECKPOINT_BLOCK_FORMAT,
    CHECKPOINT_BLOCK_MANIFEST_FORMAT, CHECKPOINT_BLOCK_TABLE_FORMAT, COLUMN_GROUP_FORMAT,
    DISKANN_ARTIFACT_FORMAT, GRAPH_DESCRIPTOR_PAGE_FORMAT, GRAPH_DESCRIPTOR_REF_RUN_FORMAT,
    IMMUTABLE_INDEX_PAGE_FORMAT, LOGICAL_DUMP_FORMAT, PROJECTION_GENERATION_FORMAT,
    PROPERTY_PROJECTION_FORMAT, PROPERTY_SPILL_FORMAT, RELATIONAL_CHECKPOINT_LAYOUT_FORMAT,
    RELATIONAL_DELTA_FORMAT, RELATIONAL_DURABLE_CODEC_FORMAT, RELATIONAL_INDEX_SHADOW_FORMAT,
    RELATIONAL_OVERFLOW_FORMAT, RELATIONAL_ROW_PAGE_FORMAT, RELATIONAL_SCHEMA_FORMAT,
    SEALED_ROOT_FORMAT, SEARCH_GENERATION_METADATA_FORMAT, SEARCH_POSTINGS_FORMAT,
    SEARCH_PROJECTION_MANIFEST_FORMAT, SEARCH_VECTOR_SEGMENT_FORMAT, STABLE_IDENTITY_FORMAT,
    STORAGE_MANIFEST_FORMAT, VECTOR_QUANTIZATION_FORMAT, WAL_FENCE_FORMAT, WAL_FILE_FORMAT,
};
pub use graph::{LabelFunction, RelationshipDirection, RelationshipEndpoint};
pub use histogram::{
    CompressedHistogram, HistogramBucket, MostCommonValue, PropertyCardinalityEstimate,
    PropertyEstimateSource,
};
pub use list_function::{
    ListFunction, ListQuantifier, MAX_LIST_EXPRESSION_WORK, MAX_RANGE_LENGTH,
    MAX_UNACCOUNTED_LIST_BYTES,
};
pub use logical_type::{LogicalType, VectorDimension};
pub use numeric_function::NumericFunction;
pub use query_counters::QueryCounters;
pub use regex::ValidatedRegex;
#[doc(hidden)]
pub use retained_heap::{checked_retained_heap_sum, RetainedHeapBytes};
pub use schema::{
    AdvancedStatisticsFreshness, BasicGraphStatistics, Catalog, CompositeIndexDescriptor,
    ConstraintDescriptor, ConstraintId, ConstraintKind, ConstraintSubject, DeclaredPropertyDefault,
    GraphStatistics, IndexDescriptor, IndexId, IndexKind, IndexStatisticsSample, Label, LabelId,
    PropertyDefault, PropertyDescriptor, PropertyId, PropertySchema, PropertyType, RelType,
    RelTypeId, SchemaObjectState, TableDescriptor, TableId, TableKind,
};
pub use sql_timestamp::TimestampPrecision;
pub use string_function::StringFunction;
pub use temporal::{Duration as TemporalDuration, TemporalFunction, TemporalKind};
pub use uuid::Uuid;
pub use uuidv7::generate_uuidv7;
pub use value::{Value, ValueRef};
pub use vector::{Vector, VectorDistance, VectorRef};
pub use vector_index::{
    VectorIndexBackend, VectorIndexDescriptor, VectorIndexLsg, VectorIndexQueryMode,
    VectorIndexReadIdentity, VectorIndexTarget,
};

#[doc(hidden)]
pub use shared_allocation::SharedAllocation;
