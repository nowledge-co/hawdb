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

//! Snapshot-correct relational reads over checkpoint, recovery, and live rows.

use super::demand::{
    lending_rows, OwnedRows, RangeVisitor, RelationalRowPageOverlayCursor,
    RelationalRowPageOverlayPoint, RelationalRowPageOverlayPointRef, RelationalRowPageOverlayRange,
    RelationalRowPageOverlayRead, RelationalRowPageProjectedOverlayValue,
};
use super::live::{RelationalRowPageOverlayRangeSources, RelationalRowPageOverlayRangeValue};
use super::{
    RelationalProjectedField, RelationalProjectedRow, RelationalProjectedRowView,
    RelationalRowDeltaError, RelationalRowDeltaReadReport,
    RelationalRowPageCumulativeReadRemaining, RelationalRowPageCumulativeReadReport,
    RelationalRowPageDemandReadError, RelationalRowPageDemandReadLimits,
    RelationalRowPageDemandReadReport, RelationalRowPageDemandReader,
    RelationalRowPageProjectedFields, RelationalRowPageProjectedRange,
    RelationalRowPageProjectedRangeFields, RelationalRowPageReadView,
    RelationalRowPageReadViewIdentity, RelationalRowPageRecoveredValue,
};
use crate::cache::{SegmentCache, StoreId};
use crate::relational::RelationalValueRefCheckpointExt;
use crate::relational::{
    ordered_key::encode_ordered_relational_key, RelationalHydrationBudget, RelationalKey,
    RelationalOverflowRootReader, RelationalRowPageError, RelationalRowPagePublicationError,
    RelationalValue,
};
use hawdb_core::{RuntimeCancellationReason, RuntimeTaskContext};
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::fmt;
use std::mem::size_of;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub const DEFAULT_RELATIONAL_ROW_SNAPSHOT_OVERLAY_ENTRIES: usize = 16 * 1024;
pub const DEFAULT_RELATIONAL_ROW_SNAPSHOT_OVERLAY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalRowPageSnapshotReadLimits {
    pub demand: RelationalRowPageDemandReadLimits,
    pub max_overlay_entries: NonZeroUsize,
    pub max_overlay_bytes: NonZeroUsize,
}

impl Default for RelationalRowPageSnapshotReadLimits {
    fn default() -> Self {
        Self {
            demand: RelationalRowPageDemandReadLimits::default(),
            max_overlay_entries: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_SNAPSHOT_OVERLAY_ENTRIES)
                .expect("default snapshot overlay entry limit is non-zero"),
            max_overlay_bytes: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_SNAPSHOT_OVERLAY_BYTES)
                .expect("default snapshot overlay byte limit is non-zero"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalRowPageSnapshotRowSource {
    Checkpoint,
    Recovery,
    Live,
    Deleted,
    Missing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowPageSnapshotPointReport {
    pub identity: RelationalRowPageReadViewIdentity,
    pub source: RelationalRowPageSnapshotRowSource,
    pub demand: RelationalRowPageDemandReadReport,
    pub recovery: RelationalRowDeltaReadReport,
    pub live_batches_examined: usize,
    pub overlay_resident_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowPageSnapshotRangeReport {
    pub identity: RelationalRowPageReadViewIdentity,
    pub demand: RelationalRowPageDemandReadReport,
    pub recovery: RelationalRowDeltaReadReport,
    pub live_entries_visited: usize,
    pub overlay_entries: usize,
    pub overlay_resident_bytes: usize,
    pub overlay_replacements: usize,
    pub overlay_merge_sources: usize,
    pub overlay_peak_buffered_entries: usize,
}

/// Result of [`RelationalRowPageSnapshotReader::prove_partition_absent_at_or_after`].
///
/// `demand` reports the one base page the proof reads when a page straddles
/// the partition's end, including a cache hit; it is zero when descriptor
/// bounds alone decide. Callers charge it to their enclosing budget whether or
/// not absence is proven.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalRowPagePartitionAbsenceProof {
    pub absent: bool,
    pub identity: RelationalRowPageReadViewIdentity,
    pub demand: RelationalRowPageDemandReadReport,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowPageSnapshotPointsReport {
    pub identity: RelationalRowPageReadViewIdentity,
    pub demand: RelationalRowPageDemandReadReport,
    pub live_batches_examined: usize,
    pub overlay_entries: usize,
    pub overlay_resident_bytes: usize,
    /// Overlay rows whose overflow references still need the caller's
    /// transaction-local resolver before they may be exposed.
    pub unbound_overlay_keys: BTreeSet<RelationalKey>,
}

struct ProjectedRangeVisitContext<'a> {
    range: RelationalRowPageProjectedRange<'a>,
    limits: RelationalRowPageSnapshotReadLimits,
    hydration: &'a mut RelationalHydrationBudget,
    task: &'a RuntimeTaskContext,
    hydration_fields: Option<&'a [usize]>,
}

pub(crate) struct ProjectedPointReadRequest<'a> {
    pub(crate) table: &'a str,
    pub(crate) primary_key: &'a RelationalKey,
    pub(crate) requested_fields: &'a [usize],
    pub(crate) limits: RelationalRowPageSnapshotReadLimits,
    pub(crate) hydration: &'a mut RelationalHydrationBudget,
    pub(crate) task: &'a RuntimeTaskContext,
    pub(crate) hydration_fields: Option<&'a [usize]>,
    pub(crate) allocations: Option<&'a crate::background::CheckpointDecodeContext>,
    pub(crate) cache_use: super::demand::ReadCacheUse,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalRowPageSnapshotReadError {
    UnsupportedFormat(hawdb_core::error::StorageFormatError),
    Admission(String),
    Corrupt(String),
    Durability(String),
    FileDescriptors(hawdb_core::error::FileDescriptorError),
    MissingTable(String),
    Stopped(RuntimeCancellationReason),
}

impl RelationalRowPageSnapshotReadError {
    fn from_admission(error: hawdb_core::HawDBError) -> Self {
        match error {
            hawdb_core::HawDBError::RuntimeTaskStopped(reason) => Self::Stopped(reason),
            error => Self::Admission(error.to_string()),
        }
    }

    fn from_relational(error: crate::relational::RelationalError) -> Self {
        match error {
            crate::relational::RelationalError::Stopped(reason) => Self::Stopped(reason),
            error => Self::Admission(error.to_string()),
        }
    }
}

impl fmt::Display for RelationalRowPageSnapshotReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedFormat(error) => fmt::Display::fmt(error, formatter),
            Self::Admission(message) => {
                write!(
                    formatter,
                    "relational snapshot-read admission failed: {message}"
                )
            }
            Self::Corrupt(message) => write!(formatter, "corrupt relational snapshot: {message}"),
            Self::FileDescriptors(error) => fmt::Display::fmt(error, formatter),
            Self::Durability(message) => {
                write!(
                    formatter,
                    "relational snapshot-read durability failed: {message}"
                )
            }
            Self::MissingTable(table) => {
                write!(formatter, "relational snapshot has no table {table}")
            }
            Self::Stopped(reason) => {
                write!(formatter, "relational snapshot read stopped: {reason}")
            }
        }
    }
}

impl std::error::Error for RelationalRowPageSnapshotReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnsupportedFormat(error) => Some(error),
            Self::FileDescriptors(error) => Some(error),
            Self::Stopped(reason) => Some(reason),
            _ => None,
        }
    }
}

pub struct RelationalRowPageSnapshotReader {
    view: Arc<RelationalRowPageReadView>,
    demand: RelationalRowPageDemandReader,
    overlay_overflow: Option<Arc<RelationalOverflowRootReader>>,
    poisoned: AtomicBool,
}

impl fmt::Debug for RelationalRowPageSnapshotReader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RelationalRowPageSnapshotReader")
            .field("identity", &self.view.identity())
            .field("has_recovery", &self.view.recovery_delta().is_some())
            .field("live_batches", &self.view.live_batch_count())
            .field("poisoned", &self.is_poisoned())
            .finish()
    }
}

impl RelationalRowPageSnapshotReader {
    /// Attach this reader to one cumulative statement budget. Repeated calls
    /// only tighten limits and never reset usage. Standalone readers retain
    /// their existing per-invocation limits until explicitly attached.
    #[doc(hidden)]
    pub fn restrict_cumulative_read_limits(
        &self,
        limits: RelationalRowPageSnapshotReadLimits,
    ) -> Result<(), RelationalRowPageSnapshotReadError> {
        self.demand
            .cumulative
            .restrict(limits)
            .map_err(map_demand_error)
    }

    #[doc(hidden)]
    pub fn cumulative_read_report(&self) -> Option<RelationalRowPageCumulativeReadReport> {
        self.demand.cumulative.report().map(|mut report| {
            report.demand.generation = self.demand.generation();
            report.demand.source_commit_epoch = self.demand.source_commit_epoch();
            report
        })
    }

    /// Preflight allowance comes from admission, independently of row emission.
    #[doc(hidden)]
    pub fn cumulative_read_remaining(&self) -> Option<RelationalRowPageCumulativeReadRemaining> {
        self.demand.cumulative.remaining()
    }

    /// Charge mixed-source statement work, whose evidence remains owned by
    /// that source's runtime. No reader lock spans I/O or a callback.
    #[doc(hidden)]
    pub fn admit_cumulative_external_work(
        &self,
        pages: usize,
        bytes: usize,
        rows: usize,
    ) -> Result<(), RelationalRowPageSnapshotReadError> {
        self.demand
            .cumulative
            .admit_external(pages, bytes, rows)
            .map_err(map_demand_error)
    }

    pub fn new(
        view: Arc<RelationalRowPageReadView>,
        base_overflow: Arc<RelationalOverflowRootReader>,
        overlay_overflow: Option<Arc<RelationalOverflowRootReader>>,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
    ) -> Result<Self, RelationalRowPageSnapshotReadError> {
        view.validate_serving_fence().map_err(map_delta_error)?;
        match view.recovery_delta() {
            Some(delta) => delta
                .validate_overflow_root(overlay_overflow.as_deref())
                .map_err(map_delta_error)?,
            None if overlay_overflow.is_some() => {
                return Err(RelationalRowPageSnapshotReadError::Admission(
                    "an overlay overflow root requires a recovery delta".to_string(),
                ));
            }
            None => {}
        }
        let demand =
            RelationalRowPageDemandReader::new(view.pinned_base(), base_overflow, cache, store_id)
                .map_err(map_demand_error)?;
        Ok(Self {
            view,
            demand,
            overlay_overflow,
            poisoned: AtomicBool::new(false),
        })
    }

    pub fn identity(&self) -> RelationalRowPageReadViewIdentity {
        self.view.identity()
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
            || self.demand.is_poisoned()
            || self
                .view
                .recovery_delta()
                .is_some_and(|delta| delta.is_poisoned())
    }

    /// Returns bounded layout metadata when this reader serves only its
    /// checkpoint base. Overlaid views cannot use base counts as visible counts.
    /// The returned root stays borrowed from this exact pinned reader; no row
    /// pages or descriptor artifacts are read to obtain it.
    pub fn checkpoint_table_root(
        &self,
        table: &str,
        task: &RuntimeTaskContext,
    ) -> Result<
        Option<&crate::relational::RelationalRowPageTableRoot>,
        RelationalRowPageSnapshotReadError,
    > {
        self.checkpoint(task)?;
        if self.view.recovery_delta().is_some() || self.view.live_batch_count() != 0 {
            return Ok(None);
        }
        let root = self
            .view
            .base()
            .table_root(table)
            .map_err(|error| self.map_row_publication_error(error))?;
        self.checkpoint(task)?;
        Ok(Some(root))
    }

    /// Proves that the pinned snapshot has no primary key in `partition_prefix`
    /// at or after `lower`.
    ///
    /// Descriptor bounds decide most cases without reading a row page. When
    /// the selected page straddles the partition's end, the proof reads that
    /// one page under `limits` and `hydration`, the caller's remaining
    /// budget, and reports the read in the returned proof. Recovery deltas and
    /// undecidable boundaries return `absent: false`, a conservative "not
    /// proven" result rather than a presence claim.
    pub fn prove_partition_absent_at_or_after(
        &self,
        table: &str,
        partition_prefix: &RelationalKey,
        lower: &RelationalKey,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
    ) -> Result<RelationalRowPagePartitionAbsenceProof, RelationalRowPageSnapshotReadError> {
        let decided = |absent| RelationalRowPagePartitionAbsenceProof {
            absent,
            identity: self.identity(),
            demand: RelationalRowPageDemandReadReport::default(),
        };
        self.checkpoint(task)?;
        if lower.0.len() != partition_prefix.0.len().saturating_add(1)
            || !lower.0.starts_with(partition_prefix.0.as_slice())
        {
            return Err(RelationalRowPageSnapshotReadError::Admission(
                "partition absence proof requires a primary-key prefix and one ordered suffix"
                    .to_string(),
            ));
        }
        if self.view.recovery_delta().is_some()
            || self
                .view
                .live_may_contain_prefix_at_or_after(table, partition_prefix, lower)
        {
            return Ok(decided(false));
        }
        let encoded_lower = encode_ordered_relational_key(lower).map_err(|error| {
            RelationalRowPageSnapshotReadError::Admission(format!(
                "partition absence lower key cannot be encoded: {error}"
            ))
        })?;
        // A foreground append commit runs this proof, so it shares the directory
        // blocks that reads keep in the serving cache.
        let (found, _) = self
            .view
            .base()
            .find_table_page_descriptor_accounted_encoded_with_work_context(
                table,
                &encoded_lower,
                None,
                Some(self.demand.serving_cache()),
            )
            .map_err(|error| self.map_row_publication_error(error))?;
        let Some(descriptor) = found.map(|(_, read)| read.descriptor) else {
            return Ok(decided(true));
        };
        if descriptor.upper_bound.as_slice() < encoded_lower.as_slice() {
            return Ok(decided(true));
        }
        if partition_prefix.0.is_empty() {
            return Ok(decided(false));
        }
        let encoded_prefix = encode_ordered_relational_key(partition_prefix).map_err(|error| {
            RelationalRowPageSnapshotReadError::Admission(format!(
                "partition prefix cannot be encoded: {error}"
            ))
        })?;
        let Some(prefix_upper) = lexicographic_prefix_upper_bound(&encoded_prefix) else {
            return Ok(decided(false));
        };
        if descriptor.lower_bound.as_slice() >= prefix_upper.as_slice() {
            return Ok(decided(true));
        }
        // The selected page straddles the partition's end, which descriptor
        // bounds alone cannot decide. Format v2 packs pages by bytes, so
        // partition gaps fall inside pages far more often than at the old
        // 256-row boundaries (#1521). Read the first base row at or after
        // `lower` from that one page: the partition is absent at or after
        // `lower` exactly when that row lies outside the partition. The page
        // holds a row at or after `lower` because its upper bound does.
        // The read is charged to the caller's remaining budget, at most one
        // page and one row of it.
        let mut first = None;
        let demand = self
            .demand
            .visit_projected_range(
                RelationalRowPageProjectedRange {
                    table,
                    lower: std::ops::Bound::Included(lower),
                    upper: std::ops::Bound::Unbounded,
                    requested_fields: &[],
                },
                RelationalRowPageDemandReadLimits {
                    max_pages: NonZeroUsize::MIN,
                    max_rows: NonZeroUsize::MIN,
                    ..limits
                },
                hydration,
                task,
                |row| {
                    first = Some(row.primary_key);
                    false
                },
            )
            .map_err(|error| self.map_demand_error(error))?;
        Ok(RelationalRowPagePartitionAbsenceProof {
            absent: first.is_none_or(|key| !key.0.starts_with(partition_prefix.0.as_slice())),
            identity: self.identity(),
            demand,
        })
    }

    pub fn has_overlay_overflow_root(&self) -> bool {
        self.overlay_overflow.is_some()
    }

    pub fn point_projected(
        &self,
        table: &str,
        primary_key: &RelationalKey,
        requested_fields: &[usize],
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageSnapshotPointReport,
        ),
        RelationalRowPageSnapshotReadError,
    > {
        self.point_projected_with_hydration_mode(ProjectedPointReadRequest {
            table,
            primary_key,
            requested_fields,
            limits,
            hydration,
            task,
            hydration_fields: Some(requested_fields),
            allocations: None,
            cache_use: super::demand::ReadCacheUse::Serving,
        })
    }

    /// Reads one projected snapshot row while hydrating only the listed field
    /// ordinals. Retained overflow references are validated against the root
    /// bound to their snapshot source.
    pub fn point_projected_fields(
        &self,
        table: &str,
        primary_key: &RelationalKey,
        fields: RelationalRowPageProjectedFields<'_>,
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageSnapshotPointReport,
        ),
        RelationalRowPageSnapshotReadError,
    > {
        let RelationalRowPageProjectedFields {
            requested_fields,
            hydration_fields,
        } = fields;
        self.point_projected_with_hydration_mode(ProjectedPointReadRequest {
            table,
            primary_key,
            requested_fields,
            limits,
            hydration,
            task,
            hydration_fields: Some(hydration_fields),
            allocations: None,
            cache_use: super::demand::ReadCacheUse::Serving,
        })
    }

    /// Reads a deduplicated set of primary keys from one snapshot-correct
    /// checkpoint/recovery/live view. Checkpoint keys share page reads, while
    /// live and recovery values retain their point precedence over the base.
    pub fn points_projected_fields(
        &self,
        table: &str,
        primary_keys: &[RelationalKey],
        fields: RelationalRowPageProjectedFields<'_>,
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
    ) -> Result<
        (
            BTreeMap<RelationalKey, RelationalProjectedRow>,
            RelationalRowPageSnapshotPointsReport,
        ),
        RelationalRowPageSnapshotReadError,
    > {
        self.checkpoint(task)?;
        let RelationalRowPageProjectedFields {
            requested_fields,
            hydration_fields,
        } = fields;
        let table_root = self
            .view
            .base()
            .table_root(table)
            .map_err(|error| self.map_row_publication_error(error))?;
        super::validate_requested_fields(
            requested_fields,
            table_root.column_count.get() as usize,
            self.view.base().publication_config().page_limits,
        )
        .map_err(|error| self.map_row_error(error))?;

        let mut primary_keys: Vec<&RelationalKey> = primary_keys.iter().collect();
        primary_keys.sort_unstable();
        primary_keys.dedup();
        if primary_keys.len() > limits.demand.max_rows.get() {
            return Err(RelationalRowPageSnapshotReadError::Admission(format!(
                "relational snapshot multi-point read needs {} keys, exceeding row limit {}",
                primary_keys.len(),
                limits.demand.max_rows
            )));
        }

        let mut rows = BTreeMap::new();
        let mut base_keys: Vec<&RelationalKey> = Vec::new();
        let mut demand = RelationalRowPageDemandReadReport::default();
        let mut live_batches_examined = 0usize;
        let mut overlay_entries = 0usize;
        let mut overlay_resident_bytes = 0usize;
        let mut unbound_overlay_keys = BTreeSet::new();
        let mut batch = super::delta::PointBatch::default();
        for primary_key in primary_keys {
            self.checkpoint(task)?;
            let (overlay, _recovery, batches_examined, selected_live) = self
                .view
                .overlay_value_accounted_with_allocations(
                    Some(&mut batch),
                    table,
                    primary_key,
                    None,
                )
                .map_err(|error| self.map_delta_error(error))?;
            live_batches_examined = live_batches_examined
                .checked_add(batches_examined)
                .ok_or_else(|| {
                    RelationalRowPageSnapshotReadError::Admission(
                        "snapshot multi-point live batch counter overflow".to_string(),
                    )
                })?;
            let Some(value) = overlay else {
                base_keys.push(primary_key);
                continue;
            };

            validate_overlay_row(
                recovered_row(&value),
                table_root.column_count.get() as usize,
            )?;
            let value_resident_bytes =
                projected_overlay_resident_bytes(recovered_row(&value), requested_fields)?;
            let resident_bytes = overlay_point_resident_bytes(primary_key, value_resident_bytes)?;
            if resident_bytes > limits.max_overlay_bytes.get() {
                return Err(RelationalRowPageSnapshotReadError::Admission(format!(
                    "overlay point requires {resident_bytes} bytes, exceeding limit {}",
                    limits.max_overlay_bytes
                )));
            }
            overlay_entries = overlay_entries.checked_add(1).ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(
                    "snapshot multi-point overlay-entry counter overflow".to_string(),
                )
            })?;
            if overlay_entries > limits.max_overlay_entries.get() {
                return Err(RelationalRowPageSnapshotReadError::Admission(format!(
                    "snapshot multi-point overlay needs {overlay_entries} entries, exceeding limit {}",
                    limits.max_overlay_entries
                )));
            }
            overlay_resident_bytes = overlay_resident_bytes
                .checked_add(resident_bytes)
                .ok_or_else(|| {
                    RelationalRowPageSnapshotReadError::Admission(
                        "snapshot multi-point overlay byte counter overflow".to_string(),
                    )
                })?;
            if overlay_resident_bytes > limits.max_overlay_bytes.get() {
                return Err(RelationalRowPageSnapshotReadError::Admission(format!(
                    "snapshot multi-point overlay needs {overlay_resident_bytes} bytes, exceeding limit {}",
                    limits.max_overlay_bytes
                )));
            }
            self.demand
                .cumulative
                .admit_overlay(1, resident_bytes)
                .map_err(map_demand_error)?;
            let deleted = matches!(value, RelationalRowPageRecoveredValue::Deleted);
            let unbound_overlay =
                selected_live || (!selected_live && self.overlay_overflow.is_none());
            let value = project_owned_overlay_value(
                value,
                requested_fields,
                !selected_live && self.overlay_overflow.is_some(),
                None,
            )?;
            let remaining_demand = remaining_demand_limits(limits.demand, &demand)?;
            let (row, point_demand) = self
                .demand
                .point_projected_overlay_borrowed(
                    RelationalRowPageOverlayPointRef {
                        table,
                        primary_key,
                        value,
                        overflow_root: self.overlay_overflow.as_deref(),
                    },
                    remaining_demand,
                    hydration,
                    task,
                    Some(hydration_fields),
                )
                .map_err(|error| self.map_demand_error(error))?;
            accumulate_demand_report(&mut demand, point_demand)?;
            if !deleted && let Some(row) = row {
                if unbound_overlay {
                    unbound_overlay_keys.insert(primary_key.clone());
                }
                rows.insert(primary_key.clone(), row);
            }
        }

        drop(batch);
        if !base_keys.is_empty() {
            let remaining_demand = remaining_demand_limits(limits.demand, &demand)?;
            let (base_rows, base_demand) = self
                .demand
                .points_projected_fields_borrowed(
                    table,
                    &base_keys,
                    RelationalRowPageProjectedFields {
                        requested_fields,
                        hydration_fields,
                    },
                    remaining_demand,
                    hydration,
                    task,
                )
                .map_err(|error| self.map_demand_error(error))?;
            accumulate_demand_report(&mut demand, base_demand)?;
            rows.extend(base_rows);
        }
        Ok((
            rows,
            RelationalRowPageSnapshotPointsReport {
                identity: self.identity(),
                demand,
                live_batches_examined,
                overlay_entries,
                overlay_resident_bytes,
                unbound_overlay_keys,
            },
        ))
    }

    /// Reads one projected snapshot row without loading overflow payloads.
    pub fn point_projected_unhydrated(
        &self,
        table: &str,
        primary_key: &RelationalKey,
        requested_fields: &[usize],
        limits: RelationalRowPageSnapshotReadLimits,
        task: &RuntimeTaskContext,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageSnapshotPointReport,
        ),
        RelationalRowPageSnapshotReadError,
    > {
        let mut hydration = RelationalHydrationBudget::default();
        self.point_projected_with_hydration_mode(ProjectedPointReadRequest {
            table,
            primary_key,
            requested_fields,
            limits,
            hydration: &mut hydration,
            task,
            hydration_fields: None,
            allocations: None,
            cache_use: super::demand::ReadCacheUse::Serving,
        })
    }

    pub(crate) fn point_projected_with_hydration_mode(
        &self,
        request: ProjectedPointReadRequest<'_>,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageSnapshotPointReport,
        ),
        RelationalRowPageSnapshotReadError,
    > {
        let ProjectedPointReadRequest {
            table,
            primary_key,
            requested_fields,
            limits,
            hydration,
            task,
            hydration_fields,
            allocations,
            cache_use,
        } = request;
        let scratch = allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
        self.checkpoint(task)?;
        let (overlay, recovery, live_batches_examined, selected_live) = self
            .view
            .overlay_value_accounted_with_allocations(None, table, primary_key, scratch.as_ref())
            .map_err(|error| self.map_delta_error(error))?;
        self.checkpoint(task)?;
        let (row, demand, source, overlay_resident_bytes) = match overlay {
            Some(value) => {
                let deleted = matches!(value, RelationalRowPageRecoveredValue::Deleted);
                let table_root = self
                    .view
                    .base()
                    .table_root(table)
                    .map_err(|error| self.map_row_publication_error(error))?;
                let column_count = table_root.column_count.get() as usize;
                super::validate_requested_fields(
                    requested_fields,
                    column_count,
                    self.view.base().publication_config().page_limits,
                )
                .map_err(|error| self.map_row_error(error))?;
                validate_overlay_row(recovered_row(&value), column_count)?;
                let value_resident_bytes =
                    projected_overlay_resident_bytes(recovered_row(&value), requested_fields)?;
                let overlay_resident_bytes =
                    overlay_point_resident_bytes(primary_key, value_resident_bytes)?;
                if overlay_resident_bytes > limits.max_overlay_bytes.get() {
                    return Err(RelationalRowPageSnapshotReadError::Admission(format!(
                        "overlay point requires {overlay_resident_bytes} bytes, exceeding limit {}",
                        limits.max_overlay_bytes
                    )));
                }
                self.demand
                    .cumulative
                    .admit_overlay(1, overlay_resident_bytes)
                    .map_err(map_demand_error)?;
                let value = project_owned_overlay_value(
                    value,
                    requested_fields,
                    !selected_live && self.overlay_overflow.is_some(),
                    scratch.as_ref(),
                )?;
                let (row, demand) = self
                    .demand
                    .point_projected_overlay_with_allocations(
                        RelationalRowPageOverlayPoint {
                            table,
                            primary_key: clone_projection_key(primary_key, scratch.as_ref())?,
                            value,
                            overflow_root: self.overlay_overflow.as_deref(),
                        },
                        limits.demand,
                        hydration,
                        task,
                        hydration_fields,
                        allocations,
                    )
                    .map_err(|error| self.map_demand_error(error))?;
                let source = if deleted {
                    RelationalRowPageSnapshotRowSource::Deleted
                } else if selected_live {
                    RelationalRowPageSnapshotRowSource::Live
                } else {
                    RelationalRowPageSnapshotRowSource::Recovery
                };
                (row, demand, source, overlay_resident_bytes)
            }
            None => {
                let (row, demand) = if allocations.is_some() {
                    self.demand.point_projected_with_hydration_mode(
                        super::demand::ProjectedPointReadRequest {
                            table,
                            primary_key,
                            requested_fields,
                            limits: limits.demand,
                            hydration,
                            task,
                            hydration_fields,
                            allocations,
                            cache_use,
                        },
                    )
                } else if let Some(hydration_fields) = hydration_fields {
                    self.demand.point_projected_fields(
                        table,
                        primary_key,
                        RelationalRowPageProjectedFields {
                            requested_fields,
                            hydration_fields,
                        },
                        limits.demand,
                        hydration,
                        task,
                    )
                } else {
                    self.demand.point_projected_unhydrated(
                        table,
                        primary_key,
                        requested_fields,
                        limits.demand,
                        task,
                    )
                }
                .map_err(|error| self.map_demand_error(error))?;
                let source = if row.is_some() {
                    RelationalRowPageSnapshotRowSource::Checkpoint
                } else {
                    RelationalRowPageSnapshotRowSource::Missing
                };
                (row, demand, source, 0)
            }
        };
        Ok((
            row,
            RelationalRowPageSnapshotPointReport {
                identity: self.identity(),
                source,
                demand,
                recovery,
                live_batches_examined,
                overlay_resident_bytes,
            },
        ))
    }

    pub fn visit_projected_range(
        &self,
        range: RelationalRowPageProjectedRange<'_>,
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        mut visit: impl FnMut(RelationalProjectedRow) -> bool,
    ) -> Result<RelationalRowPageSnapshotRangeReport, RelationalRowPageSnapshotReadError> {
        self.visit_projected_range_resolving(
            range,
            limits,
            hydration,
            task,
            |_, _, _| Ok(()),
            |row, _| visit(row),
        )
    }

    /// Visits a projected range and resolves any unbound overlay values before
    /// they become visible to the row callback.
    pub fn visit_projected_range_resolving(
        &self,
        range: RelationalRowPageProjectedRange<'_>,
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        resolve: impl FnMut(
            &mut RelationalProjectedRow,
            &mut RelationalHydrationBudget,
            &RuntimeTaskContext,
        ) -> Result<(), RelationalRowPageDemandReadError>,
        visit: impl FnMut(RelationalProjectedRow, &mut RelationalHydrationBudget) -> bool,
    ) -> Result<RelationalRowPageSnapshotRangeReport, RelationalRowPageSnapshotReadError> {
        self.visit_projected_range_fields_resolving(
            RelationalRowPageProjectedRangeFields {
                range,
                hydration_fields: range.requested_fields,
            },
            limits,
            hydration,
            task,
            resolve,
            visit,
        )
    }

    /// Visits a projected range while hydrating only the listed field
    /// ordinals. The resolver is invoked only for live values that are not
    /// bound to an immutable overflow root.
    pub fn visit_projected_range_fields_resolving(
        &self,
        projected: RelationalRowPageProjectedRangeFields<'_>,
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        mut resolve: impl FnMut(
            &mut RelationalProjectedRow,
            &mut RelationalHydrationBudget,
            &RuntimeTaskContext,
        ) -> Result<(), RelationalRowPageDemandReadError>,
        visit: impl FnMut(RelationalProjectedRow, &mut RelationalHydrationBudget) -> bool,
    ) -> Result<RelationalRowPageSnapshotRangeReport, RelationalRowPageSnapshotReadError> {
        let RelationalRowPageProjectedRangeFields {
            range,
            hydration_fields,
        } = projected;
        self.visit_projected_range_with_hydration_mode(
            ProjectedRangeVisitContext {
                range,
                limits,
                hydration,
                task,
                hydration_fields: Some(hydration_fields),
            },
            &mut resolve,
            OwnedRows(visit),
        )
    }

    pub fn visit_projected_range_fields_resolving_ref(
        &self,
        projected: RelationalRowPageProjectedRangeFields<'_>,
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        mut resolve: impl FnMut(
            &mut RelationalProjectedRow,
            &mut RelationalHydrationBudget,
            &RuntimeTaskContext,
        ) -> Result<(), RelationalRowPageDemandReadError>,
        visit: impl for<'row> FnMut(
            RelationalProjectedRowView<'row>,
            &mut RelationalHydrationBudget,
        ) -> bool,
    ) -> Result<RelationalRowPageSnapshotRangeReport, RelationalRowPageSnapshotReadError> {
        let RelationalRowPageProjectedRangeFields {
            range,
            hydration_fields,
        } = projected;
        self.visit_projected_range_with_hydration_mode(
            ProjectedRangeVisitContext {
                range,
                limits,
                hydration,
                task,
                hydration_fields: Some(hydration_fields),
            },
            &mut resolve,
            lending_rows(visit),
        )
    }

    /// Visits the exact snapshot row shape without reading overflow payloads.
    /// Overflow fields remain typed content-addressed references in both base
    /// and overlay rows. This is reserved for storage maintenance that needs
    /// physical reachability rather than user-visible values.
    pub fn visit_projected_range_unhydrated(
        &self,
        range: RelationalRowPageProjectedRange<'_>,
        limits: RelationalRowPageSnapshotReadLimits,
        task: &RuntimeTaskContext,
        mut visit: impl FnMut(RelationalProjectedRow) -> bool,
    ) -> Result<RelationalRowPageSnapshotRangeReport, RelationalRowPageSnapshotReadError> {
        let mut hydration = RelationalHydrationBudget::default();
        let mut resolve = |_: &mut RelationalProjectedRow,
                           _: &mut RelationalHydrationBudget,
                           _: &RuntimeTaskContext| { Ok(()) };
        self.visit_projected_range_with_hydration_mode(
            ProjectedRangeVisitContext {
                range,
                limits,
                hydration: &mut hydration,
                task,
                hydration_fields: None,
            },
            &mut resolve,
            OwnedRows(|row, _: &mut RelationalHydrationBudget| visit(row)),
        )
    }

    fn visit_projected_range_with_hydration_mode(
        &self,
        context: ProjectedRangeVisitContext<'_>,
        resolve: &mut impl FnMut(
            &mut RelationalProjectedRow,
            &mut RelationalHydrationBudget,
            &RuntimeTaskContext,
        ) -> Result<(), RelationalRowPageDemandReadError>,
        visit: impl RangeVisitor,
    ) -> Result<RelationalRowPageSnapshotRangeReport, RelationalRowPageSnapshotReadError> {
        let ProjectedRangeVisitContext {
            range,
            limits,
            hydration,
            task,
            hydration_fields,
        } = context;
        self.checkpoint(task)?;
        let mut overlay = StreamingOverlayCursor::new(self, range, limits, task)?;
        self.checkpoint(task)?;
        let demand = self
            .demand
            .visit_projected_range_with_overlay(
                RelationalRowPageOverlayRead {
                    range,
                    limits: limits.demand,
                    overlay: RelationalRowPageOverlayRange {
                        cursor: &mut overlay,
                        overflow_root: self.overlay_overflow.as_deref(),
                    },
                },
                hydration,
                task,
                hydration_fields,
                resolve,
                visit,
            )
            .map_err(|error| self.map_demand_error(error))?;
        let overlay_report = overlay
            .report()
            .map_err(|error| self.map_delta_error(error))?;
        Ok(RelationalRowPageSnapshotRangeReport {
            identity: self.identity(),
            demand,
            recovery: overlay_report.recovery,
            live_entries_visited: overlay_report.live_entries_visited,
            overlay_entries: overlay_report.overlay_entries,
            overlay_resident_bytes: overlay_report.overlay_resident_bytes,
            overlay_replacements: overlay_report.overlay_replacements,
            overlay_merge_sources: overlay_report.overlay_merge_sources,
            overlay_peak_buffered_entries: overlay_report.overlay_peak_buffered_entries,
        })
    }

    fn checkpoint(
        &self,
        task: &RuntimeTaskContext,
    ) -> Result<(), RelationalRowPageSnapshotReadError> {
        if self.is_poisoned() {
            return Err(RelationalRowPageSnapshotReadError::Corrupt(
                "relational row snapshot reader is poisoned".to_string(),
            ));
        }
        task.checkpoint()
            .map_err(RelationalRowPageSnapshotReadError::Stopped)
    }

    fn map_delta_error(
        &self,
        error: RelationalRowDeltaError,
    ) -> RelationalRowPageSnapshotReadError {
        let mapped = map_delta_error(error);
        self.poison_if_needed(&mapped);
        mapped
    }

    fn map_demand_error(
        &self,
        error: RelationalRowPageDemandReadError,
    ) -> RelationalRowPageSnapshotReadError {
        let mapped = map_demand_error(error);
        self.poison_if_needed(&mapped);
        mapped
    }

    fn map_row_error(&self, error: RelationalRowPageError) -> RelationalRowPageSnapshotReadError {
        let mapped = map_row_error(error);
        self.poison_if_needed(&mapped);
        mapped
    }

    fn map_row_publication_error(
        &self,
        error: RelationalRowPagePublicationError,
    ) -> RelationalRowPageSnapshotReadError {
        let mapped = map_row_publication_error(error);
        self.poison_if_needed(&mapped);
        mapped
    }

    fn poison_if_needed(&self, error: &RelationalRowPageSnapshotReadError) {
        if matches!(
            error,
            RelationalRowPageSnapshotReadError::Corrupt(_)
                | RelationalRowPageSnapshotReadError::Durability(_)
        ) {
            self.poisoned.store(true, Ordering::Release);
        }
    }
}

fn accumulate_demand_report(
    total: &mut RelationalRowPageDemandReadReport,
    next: RelationalRowPageDemandReadReport,
) -> Result<(), RelationalRowPageSnapshotReadError> {
    if total.generation == 0 {
        total.generation = next.generation;
        total.source_commit_epoch = next.source_commit_epoch;
    } else if total.generation != next.generation
        || total.source_commit_epoch != next.source_commit_epoch
    {
        return Err(RelationalRowPageSnapshotReadError::Corrupt(
            "snapshot multi-point demand reads changed generation identity".to_string(),
        ));
    }
    macro_rules! accumulate {
        ($field:ident) => {
            total.$field = total.$field.checked_add(next.$field).ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(format!(
                    "snapshot multi-point demand {} counter overflow",
                    stringify!($field)
                ))
            })?;
        };
    }
    accumulate!(descriptor_reads);
    accumulate!(pages_read);
    accumulate!(bytes_read);
    accumulate!(file_pages_read);
    accumulate!(file_bytes_read);
    accumulate!(cache_hits);
    accumulate!(cache_misses);
    accumulate!(cache_admission_rejections);
    accumulate!(rows_decoded);
    accumulate!(rows_emitted);
    accumulate!(borrowed_rows_emitted);
    accumulate!(owned_rows_emitted);
    accumulate!(hydrated_values);
    accumulate!(compressed_hydration_bytes);
    accumulate!(decompressed_hydration_bytes);
    total.peak_pins = total.peak_pins.max(next.peak_pins);
    total.stopped_early |= next.stopped_early;
    Ok(())
}

fn remaining_demand_limits(
    limits: RelationalRowPageDemandReadLimits,
    used: &RelationalRowPageDemandReadReport,
) -> Result<RelationalRowPageDemandReadLimits, RelationalRowPageSnapshotReadError> {
    let remaining = |limit: NonZeroUsize, observed: usize, resource: &str| {
        limit
            .get()
            .checked_sub(observed)
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(format!(
                    "snapshot multi-point demand {resource} budget is exhausted at {}",
                    limit
                ))
            })
    };
    Ok(RelationalRowPageDemandReadLimits {
        max_pages: remaining(limits.max_pages, used.pages_read, "page")?,
        max_rows: remaining(limits.max_rows, used.rows_emitted, "row")?,
        max_bytes: remaining(limits.max_bytes, used.bytes_read, "byte")?,
        max_pins: limits.max_pins,
        max_tree_height: limits.max_tree_height,
    })
}

fn lexicographic_prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    let position = upper.iter().rposition(|byte| *byte != u8::MAX)?;
    upper[position] = upper[position].saturating_add(1);
    upper.truncate(position + 1);
    Some(upper)
}

struct StreamingOverlayHead<'a> {
    key: std::borrow::Cow<'a, RelationalKey>,
    epoch: u64,
    value: RelationalRowPageOverlayRangeValue<'a>,
    source: usize,
    resident_bytes: usize,
}

impl PartialEq for StreamingOverlayHead<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.epoch == other.epoch && self.source == other.source
    }
}

impl Eq for StreamingOverlayHead<'_> {}

impl PartialOrd for StreamingOverlayHead<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for StreamingOverlayHead<'_> {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.epoch.cmp(&self.epoch))
            .then_with(|| other.source.cmp(&self.source))
    }
}

#[derive(Debug)]
struct OverlayCollectionReport {
    recovery: RelationalRowDeltaReadReport,
    live_entries_visited: usize,
    overlay_entries: usize,
    overlay_resident_bytes: usize,
    overlay_replacements: usize,
    overlay_merge_sources: usize,
    overlay_peak_buffered_entries: usize,
}

// A single ordered source already has the required merge order. Keep its
// one lookahead inline so early stop, validation and budget boundaries stay
// identical to a multi-source read, without allocating a merge heap.
enum OverlayFrontier<'a> {
    Direct(Option<StreamingOverlayHead<'a>>),
    Merge(BinaryHeap<StreamingOverlayHead<'a>>),
}

impl<'a> OverlayFrontier<'a> {
    fn new(sources: usize) -> Self {
        if sources <= 1 {
            Self::Direct(None)
        } else {
            Self::Merge(BinaryHeap::with_capacity(sources))
        }
    }

    fn push(&mut self, head: StreamingOverlayHead<'a>) {
        match self {
            Self::Direct(slot) => {
                debug_assert!(slot.is_none());
                *slot = Some(head);
            }
            Self::Merge(heap) => heap.push(head),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Direct(slot) => usize::from(slot.is_some()),
            Self::Merge(heap) => heap.len(),
        }
    }

    fn pop(&mut self) -> Option<StreamingOverlayHead<'a>> {
        match self {
            Self::Direct(slot) => slot.take(),
            Self::Merge(heap) => heap.pop(),
        }
    }

    fn peek(&self) -> Option<&StreamingOverlayHead<'a>> {
        match self {
            Self::Direct(slot) => slot.as_ref(),
            Self::Merge(heap) => heap.peek(),
        }
    }
}

struct StreamingOverlayCursor<'a> {
    owner: &'a RelationalRowPageSnapshotReader,
    sources: RelationalRowPageOverlayRangeSources<'a>,
    frontier: OverlayFrontier<'a>,
    identity: RelationalRowPageReadViewIdentity,
    column_count: usize,
    requested_fields: &'a [usize],
    limits: RelationalRowPageSnapshotReadLimits,
    task: &'a RuntimeTaskContext,
    initialized: bool,
    buffered_bytes: usize,
    emitted_bytes: usize,
    peak_resident_bytes: usize,
    peak_buffered_entries: usize,
    entries: usize,
    replacements: usize,
}

impl<'a> StreamingOverlayCursor<'a> {
    fn new(
        owner: &'a RelationalRowPageSnapshotReader,
        range: RelationalRowPageProjectedRange<'a>,
        limits: RelationalRowPageSnapshotReadLimits,
        task: &'a RuntimeTaskContext,
    ) -> Result<Self, RelationalRowPageSnapshotReadError> {
        let table_root = owner
            .view
            .base()
            .table_root(range.table)
            .map_err(|error| owner.map_row_publication_error(error))?;
        let column_count = table_root.column_count.get() as usize;
        super::validate_requested_fields(
            range.requested_fields,
            column_count,
            owner.view.base().publication_config().page_limits,
        )
        .map_err(|error| owner.map_row_error(error))?;
        let sources = owner
            .view
            .overlay_range_sources(
                range.table,
                range.lower,
                range.upper,
                range.requested_fields,
                owner.overlay_overflow.is_some(),
                limits.max_overlay_entries.get(),
            )
            .map_err(|error| owner.map_delta_error(error))?;
        Ok(Self {
            owner,
            identity: owner.identity(),
            column_count,
            requested_fields: range.requested_fields,
            limits,
            task,
            frontier: OverlayFrontier::new(sources.len()),
            sources,
            initialized: false,
            buffered_bytes: 0,
            emitted_bytes: 0,
            peak_resident_bytes: 0,
            peak_buffered_entries: 0,
            entries: 0,
            replacements: 0,
        })
    }

    fn initialize(&mut self) -> Result<(), RelationalRowPageSnapshotReadError> {
        if self.initialized {
            return Ok(());
        }
        self.initialized = true;
        for source in 0..self.sources.len() {
            self.advance_source(source, 0)?;
        }
        Ok(())
    }

    fn advance_source(
        &mut self,
        source: usize,
        working_bytes: usize,
    ) -> Result<(), RelationalRowPageSnapshotReadError> {
        self.task
            .checkpoint()
            .map_err(RelationalRowPageSnapshotReadError::Stopped)?;
        let Some(entry) = self
            .sources
            .next(source)
            .map_err(|error| self.owner.map_delta_error(error))?
        else {
            return Ok(());
        };
        let super::live::RelationalRowPageOverlayRangeEntry { key, value, epoch } = entry;
        if epoch <= self.identity.base_commit_epoch || epoch > self.identity.visible_commit_epoch {
            return Err(RelationalRowPageSnapshotReadError::Corrupt(format!(
                "overlay row epoch {epoch} is outside ({}, {}]",
                self.identity.base_commit_epoch, self.identity.visible_commit_epoch
            )));
        }
        let value_resident_bytes = match &value {
            RelationalRowPageOverlayRangeValue::Projected(value) => {
                projected_value_resident_bytes(value)?
            }
            RelationalRowPageOverlayRangeValue::Live(row) => {
                validate_overlay_row(*row, self.column_count)?;
                projected_overlay_resident_bytes(*row, self.requested_fields)?
            }
        };
        let entry_bytes = overlay_key_resident_bytes(&key)?
            .checked_add(value_resident_bytes)
            .and_then(|bytes| bytes.checked_add(size_of::<StreamingOverlayHead>()))
            .and_then(|bytes| bytes.checked_add(4 * size_of::<usize>()))
            .ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(
                    "overlay entry byte accounting overflow".to_string(),
                )
            })?;
        let next_bytes = self
            .buffered_bytes
            .checked_add(self.emitted_bytes)
            .and_then(|bytes| bytes.checked_add(working_bytes))
            .and_then(|bytes| bytes.checked_add(entry_bytes))
            .ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(
                    "overlay resident-byte accounting overflow".to_string(),
                )
            })?;
        if next_bytes > self.limits.max_overlay_bytes.get() {
            return Err(RelationalRowPageSnapshotReadError::Admission(format!(
                "overlay requires {next_bytes} bytes, exceeding limit {}",
                self.limits.max_overlay_bytes
            )));
        }
        self.admit_peak(next_bytes)?;
        // Reserve projected bytes before buffering, even for a borrowed live
        // row. Materialize only the winner when the consumer asks for it.
        self.frontier.push(StreamingOverlayHead {
            key,
            epoch,
            value,
            source,
            resident_bytes: entry_bytes,
        });
        self.buffered_bytes = self
            .buffered_bytes
            .checked_add(entry_bytes)
            .ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(
                    "overlay resident-byte accounting overflow".to_string(),
                )
            })?;
        self.observe_peak(next_bytes, working_bytes)?;
        Ok(())
    }

    fn observe_peak(
        &mut self,
        resident_bytes: usize,
        working_bytes: usize,
    ) -> Result<(), RelationalRowPageSnapshotReadError> {
        self.admit_peak(resident_bytes)?;
        let entries = self
            .frontier
            .len()
            .checked_add(usize::from(self.emitted_bytes != 0))
            .and_then(|entries| entries.checked_add(usize::from(working_bytes != 0)))
            .ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(
                    "overlay buffered-entry accounting overflow".to_string(),
                )
            })?;
        self.peak_buffered_entries = self.peak_buffered_entries.max(entries);
        Ok(())
    }

    fn admit_peak(
        &mut self,
        resident_bytes: usize,
    ) -> Result<(), RelationalRowPageSnapshotReadError> {
        let next_peak = self.peak_resident_bytes.max(resident_bytes);
        self.owner
            .demand
            .cumulative
            .admit_overlay(0, next_peak - self.peak_resident_bytes)
            .map_err(map_demand_error)?;
        self.peak_resident_bytes = next_peak;
        Ok(())
    }

    fn pop_head(&mut self) -> Result<StreamingOverlayHead<'a>, RelationalRowPageSnapshotReadError> {
        let head = self.frontier.pop().ok_or_else(|| {
            RelationalRowPageSnapshotReadError::Corrupt(
                "overlay frontier lost a buffered row".to_string(),
            )
        })?;
        self.buffered_bytes = self
            .buffered_bytes
            .checked_sub(head.resident_bytes)
            .ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Corrupt(
                    "overlay merge resident-byte accounting underflow".to_string(),
                )
            })?;
        Ok(head)
    }

    fn next_projected(
        &mut self,
    ) -> Result<
        Option<(RelationalKey, RelationalRowPageProjectedOverlayValue)>,
        RelationalRowPageSnapshotReadError,
    > {
        self.emitted_bytes = 0;
        self.initialize()?;
        if self.frontier.peek().is_none() {
            return Ok(None);
        }
        let mut selected = self.pop_head()?;
        let deferred_source = selected.source;
        while self
            .frontier
            .peek()
            .is_some_and(|candidate| candidate.key == selected.key)
        {
            let candidate = self.pop_head()?;
            let candidate_source = candidate.source;
            if candidate.epoch == selected.epoch {
                return Err(RelationalRowPageSnapshotReadError::Corrupt(format!(
                    "overlay contains duplicate row version at epoch {}",
                    candidate.epoch
                )));
            }
            if candidate.epoch > selected.epoch {
                selected = candidate;
            }
            self.advance_source(candidate_source, selected.resident_bytes)?;
            self.replacements = self.replacements.checked_add(1).ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(
                    "overlay replacement counter overflow".to_string(),
                )
            })?;
        }
        self.advance_source(deferred_source, selected.resident_bytes)?;
        self.entries = self.entries.checked_add(1).ok_or_else(|| {
            RelationalRowPageSnapshotReadError::Admission(
                "overlay entry counter overflow".to_string(),
            )
        })?;
        if self.entries > self.limits.max_overlay_entries.get() {
            return Err(RelationalRowPageSnapshotReadError::Admission(format!(
                "overlay contains {} entries, exceeding limit {}",
                self.entries, self.limits.max_overlay_entries
            )));
        }
        self.owner
            .demand
            .cumulative
            .admit_overlay(1, 0)
            .map_err(map_demand_error)?;
        self.emitted_bytes = selected.resident_bytes;
        let resident_bytes = self
            .buffered_bytes
            .checked_add(self.emitted_bytes)
            .ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(
                    "overlay resident-byte accounting overflow".to_string(),
                )
            })?;
        if resident_bytes > self.limits.max_overlay_bytes.get() {
            return Err(RelationalRowPageSnapshotReadError::Admission(format!(
                "overlay requires {resident_bytes} bytes, exceeding limit {}",
                self.limits.max_overlay_bytes
            )));
        }
        self.observe_peak(resident_bytes, 0)?;
        let value = match selected.value {
            RelationalRowPageOverlayRangeValue::Projected(value) => value,
            RelationalRowPageOverlayRangeValue::Live(row) => {
                project_overlay_row(row, self.requested_fields, false, None)?
            }
        };
        Ok(Some((selected.key.into_owned(), value)))
    }

    fn report(&self) -> Result<OverlayCollectionReport, RelationalRowDeltaError> {
        Ok(OverlayCollectionReport {
            recovery: self.sources.recovery_report()?,
            live_entries_visited: self.sources.live_entries_visited(),
            overlay_entries: self.entries,
            overlay_resident_bytes: self.peak_resident_bytes,
            overlay_replacements: self.replacements,
            overlay_merge_sources: self.sources.len(),
            overlay_peak_buffered_entries: self.peak_buffered_entries,
        })
    }

    fn map_error(
        &self,
        error: RelationalRowPageSnapshotReadError,
    ) -> RelationalRowPageDemandReadError {
        self.owner.poison_if_needed(&error);
        match error {
            RelationalRowPageSnapshotReadError::UnsupportedFormat(error) => {
                RelationalRowPageDemandReadError::UnsupportedFormat(error)
            }
            RelationalRowPageSnapshotReadError::FileDescriptors(error) => {
                RelationalRowPageDemandReadError::FileDescriptors(error)
            }
            RelationalRowPageSnapshotReadError::Admission(message) => {
                RelationalRowPageDemandReadError::Admission(message)
            }
            RelationalRowPageSnapshotReadError::Corrupt(message) => {
                RelationalRowPageDemandReadError::Corrupt(message)
            }
            RelationalRowPageSnapshotReadError::Durability(message) => {
                RelationalRowPageDemandReadError::Durability(message)
            }
            RelationalRowPageSnapshotReadError::MissingTable(table) => {
                RelationalRowPageDemandReadError::MissingTable(table)
            }
            RelationalRowPageSnapshotReadError::Stopped(reason) => {
                RelationalRowPageDemandReadError::Stopped(reason)
            }
        }
    }
}

impl RelationalRowPageOverlayCursor for StreamingOverlayCursor<'_> {
    fn peek_key(&mut self) -> Result<Option<&RelationalKey>, RelationalRowPageDemandReadError> {
        self.emitted_bytes = 0;
        self.initialize().map_err(|error| self.map_error(error))?;
        Ok(self.frontier.peek().map(|head| head.key.as_ref()))
    }

    fn next_row(
        &mut self,
    ) -> Result<
        Option<(RelationalKey, RelationalRowPageProjectedOverlayValue)>,
        RelationalRowPageDemandReadError,
    > {
        self.next_projected().map_err(|error| self.map_error(error))
    }
}

fn recovered_row(
    value: &RelationalRowPageRecoveredValue,
) -> Option<&crate::relational::RelationalRow> {
    match value {
        RelationalRowPageRecoveredValue::Present(row) => Some(row),
        RelationalRowPageRecoveredValue::Deleted => None,
    }
}

fn validate_overlay_row(
    row: Option<&crate::relational::RelationalRow>,
    column_count: usize,
) -> Result<(), RelationalRowPageSnapshotReadError> {
    let Some(row) = row else {
        return Ok(());
    };
    if row.values().len() != column_count {
        return Err(RelationalRowPageSnapshotReadError::Corrupt(format!(
            "overlay row contains {} columns, expected {column_count}",
            row.values().len()
        )));
    }
    Ok(())
}

fn projected_overlay_resident_bytes(
    row: Option<&crate::relational::RelationalRow>,
    requested_fields: &[usize],
) -> Result<usize, RelationalRowPageSnapshotReadError> {
    let Some(row) = row else {
        return Ok(0);
    };
    requested_fields.iter().try_fold(
        size_of::<RelationalRowPageProjectedOverlayValue>()
            .checked_add(
                requested_fields
                    .len()
                    .checked_mul(size_of::<RelationalProjectedField>())
                    .ok_or_else(|| {
                        RelationalRowPageSnapshotReadError::Admission(
                            "overlay projection allocation accounting overflow".to_string(),
                        )
                    })?,
            )
            .and_then(|bytes| bytes.checked_add(4 * size_of::<usize>()))
            .ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(
                    "overlay projection byte accounting overflow".to_string(),
                )
            })?,
        |bytes, ordinal| {
            bytes
                .checked_add(row.values()[*ordinal].estimated_payload_bytes())
                .ok_or_else(|| {
                    RelationalRowPageSnapshotReadError::Admission(
                        "overlay projection payload accounting overflow".to_string(),
                    )
                })
        },
    )
}

fn projected_value_resident_bytes(
    value: &RelationalRowPageProjectedOverlayValue,
) -> Result<usize, RelationalRowPageSnapshotReadError> {
    let RelationalRowPageProjectedOverlayValue::Present { fields, .. } = value else {
        return Ok(0);
    };
    fields.iter().try_fold(
        size_of::<RelationalRowPageProjectedOverlayValue>()
            .checked_add(
                fields
                    .len()
                    .checked_mul(size_of::<RelationalProjectedField>())
                    .ok_or_else(|| {
                        RelationalRowPageSnapshotReadError::Admission(
                            "overlay projection allocation accounting overflow".to_string(),
                        )
                    })?,
            )
            .and_then(|bytes| bytes.checked_add(4 * size_of::<usize>()))
            .ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(
                    "overlay projection byte accounting overflow".to_string(),
                )
            })?,
        |bytes, field| {
            bytes
                .checked_add(field.value.estimated_payload_bytes())
                .ok_or_else(|| {
                    RelationalRowPageSnapshotReadError::Admission(
                        "overlay projection payload accounting overflow".to_string(),
                    )
                })
        },
    )
}

fn clone_projection_key(
    key: &RelationalKey,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalKey, RelationalRowPageSnapshotReadError> {
    let Some(context) = allocations else {
        return Ok(key.clone());
    };
    let mut values = context
        .vector_capacity(key.0.len())
        .map_err(RelationalRowPageSnapshotReadError::from_admission)?;
    for value in &key.0 {
        values.push(
            value
                .as_ref()
                .to_owned_value_with_allocations(context)
                .map_err(RelationalRowPageSnapshotReadError::from_relational)?,
        );
    }
    Ok(RelationalKey(values))
}

fn project_overlay_value(
    value: &RelationalRowPageRecoveredValue,
    requested_fields: &[usize],
    binds_overlay_overflow: bool,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalRowPageProjectedOverlayValue, RelationalRowPageSnapshotReadError> {
    project_overlay_row(
        recovered_row(value),
        requested_fields,
        binds_overlay_overflow,
        allocations,
    )
}

fn project_overlay_row(
    row: Option<&crate::relational::RelationalRow>,
    requested_fields: &[usize],
    binds_overlay_overflow: bool,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalRowPageProjectedOverlayValue, RelationalRowPageSnapshotReadError> {
    let Some(row) = row else {
        return Ok(RelationalRowPageProjectedOverlayValue::Deleted);
    };
    let mut fields = match allocations {
        Some(context) => context
            .vector_capacity(requested_fields.len())
            .map_err(RelationalRowPageSnapshotReadError::from_admission)?,
        None => Vec::with_capacity(requested_fields.len()),
    };
    for ordinal in requested_fields {
        let value = match allocations {
            Some(context) => row.values()[*ordinal]
                .as_ref()
                .to_owned_value_with_allocations(context)
                .map_err(RelationalRowPageSnapshotReadError::from_relational)?,
            None => row.values()[*ordinal].clone(),
        };
        fields.push(RelationalProjectedField {
            ordinal: *ordinal,
            value,
        });
    }
    Ok(RelationalRowPageProjectedOverlayValue::Present {
        fields: fields.into_boxed_slice(),
        binds_overlay_overflow,
    })
}

fn overlay_point_resident_bytes(
    key: &RelationalKey,
    value_resident_bytes: usize,
) -> Result<usize, RelationalRowPageSnapshotReadError> {
    overlay_key_resident_bytes(key)?
        .checked_add(value_resident_bytes)
        .and_then(|bytes| bytes.checked_add(size_of::<RelationalProjectedRow>()))
        .and_then(|bytes| bytes.checked_add(4 * size_of::<usize>()))
        .ok_or_else(|| {
            RelationalRowPageSnapshotReadError::Admission(
                "overlay point resident-byte accounting overflow".to_string(),
            )
        })
}

fn project_owned_overlay_value(
    mut value: RelationalRowPageRecoveredValue,
    requested_fields: &[usize],
    binds_overlay_overflow: bool,
    allocations: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<RelationalRowPageProjectedOverlayValue, RelationalRowPageSnapshotReadError> {
    // The snapshot has already checked the table, strictly increasing
    // projection, row width and overlay budget. A freshly recovered row
    // can transfer its payloads. Never mutate a shared live version or
    // transfer a checkpoint allocation outside its accounting owner.
    if allocations.is_none()
        && let RelationalRowPageRecoveredValue::Present(row) = &mut value
        && let Some(values) = Arc::get_mut(&mut row.values)
    {
        let mut fields = Vec::with_capacity(requested_fields.len());
        for &ordinal in requested_fields {
            fields.push(RelationalProjectedField {
                ordinal,
                value: std::mem::replace(&mut values[ordinal], RelationalValue::Null),
            });
        }
        return Ok(RelationalRowPageProjectedOverlayValue::Present {
            fields: fields.into_boxed_slice(),
            binds_overlay_overflow,
        });
    }
    project_overlay_value(
        &value,
        requested_fields,
        binds_overlay_overflow,
        allocations,
    )
}

fn overlay_key_resident_bytes(
    key: &RelationalKey,
) -> Result<usize, RelationalRowPageSnapshotReadError> {
    key.0.iter().try_fold(
        size_of::<RelationalKey>()
            .checked_add(
                key.0
                    .len()
                    .checked_mul(size_of::<RelationalValue>())
                    .ok_or_else(|| {
                        RelationalRowPageSnapshotReadError::Admission(
                            "overlay key allocation accounting overflow".to_string(),
                        )
                    })?,
            )
            .ok_or_else(|| {
                RelationalRowPageSnapshotReadError::Admission(
                    "overlay key byte accounting overflow".to_string(),
                )
            })?,
        |bytes, value| {
            bytes
                .checked_add(value.estimated_payload_bytes())
                .ok_or_else(|| {
                    RelationalRowPageSnapshotReadError::Admission(
                        "overlay key payload accounting overflow".to_string(),
                    )
                })
        },
    )
}

fn map_delta_error(error: RelationalRowDeltaError) -> RelationalRowPageSnapshotReadError {
    match error {
        RelationalRowDeltaError::UnsupportedFormat(error) => {
            RelationalRowPageSnapshotReadError::UnsupportedFormat(error)
        }
        RelationalRowDeltaError::FileDescriptors(error) => {
            RelationalRowPageSnapshotReadError::FileDescriptors(error)
        }
        RelationalRowDeltaError::Admission(message) => {
            RelationalRowPageSnapshotReadError::Admission(message)
        }
        RelationalRowDeltaError::Stopped(reason) => {
            RelationalRowPageSnapshotReadError::Stopped(reason)
        }
        RelationalRowDeltaError::Durability(message) => {
            RelationalRowPageSnapshotReadError::Durability(message)
        }
        RelationalRowDeltaError::Row(error) => map_row_error(error),
        RelationalRowDeltaError::Publication(error) => map_row_publication_error(error),
        error @ (RelationalRowDeltaError::Corrupt(_)
        | RelationalRowDeltaError::RequiresCheckpoint { .. }
        | RelationalRowDeltaError::Invalidated(_)
        | RelationalRowDeltaError::StaleGeneration { .. }
        | RelationalRowDeltaError::StaleBase { .. }) => {
            RelationalRowPageSnapshotReadError::Corrupt(error.to_string())
        }
    }
}

fn map_demand_error(error: RelationalRowPageDemandReadError) -> RelationalRowPageSnapshotReadError {
    match error {
        RelationalRowPageDemandReadError::UnsupportedFormat(error) => {
            RelationalRowPageSnapshotReadError::UnsupportedFormat(error)
        }
        RelationalRowPageDemandReadError::FileDescriptors(error) => {
            RelationalRowPageSnapshotReadError::FileDescriptors(error)
        }
        RelationalRowPageDemandReadError::Admission(message) => {
            RelationalRowPageSnapshotReadError::Admission(message)
        }
        RelationalRowPageDemandReadError::Corrupt(message) => {
            RelationalRowPageSnapshotReadError::Corrupt(message)
        }
        RelationalRowPageDemandReadError::Durability(message) => {
            RelationalRowPageSnapshotReadError::Durability(message)
        }
        RelationalRowPageDemandReadError::MissingTable(table) => {
            RelationalRowPageSnapshotReadError::MissingTable(table)
        }
        RelationalRowPageDemandReadError::Stopped(reason) => {
            RelationalRowPageSnapshotReadError::Stopped(reason)
        }
    }
}

fn map_row_error(error: RelationalRowPageError) -> RelationalRowPageSnapshotReadError {
    match error {
        RelationalRowPageError::Admission(message) => {
            RelationalRowPageSnapshotReadError::Admission(message)
        }
        RelationalRowPageError::Stopped(reason) => {
            RelationalRowPageSnapshotReadError::Stopped(reason)
        }
        RelationalRowPageError::UnsupportedFormat(error) => {
            RelationalRowPageSnapshotReadError::UnsupportedFormat(error)
        }
        RelationalRowPageError::Corrupt(message) => {
            RelationalRowPageSnapshotReadError::Corrupt(message)
        }
    }
}

fn map_row_publication_error(
    error: RelationalRowPagePublicationError,
) -> RelationalRowPageSnapshotReadError {
    match error {
        RelationalRowPagePublicationError::UnsupportedFormat(error) => {
            RelationalRowPageSnapshotReadError::UnsupportedFormat(error)
        }
        RelationalRowPagePublicationError::FileDescriptors(error) => {
            RelationalRowPageSnapshotReadError::FileDescriptors(error)
        }
        RelationalRowPagePublicationError::Admission(message) => {
            RelationalRowPageSnapshotReadError::Admission(message)
        }
        RelationalRowPagePublicationError::Stopped(reason) => {
            RelationalRowPageSnapshotReadError::Stopped(reason)
        }
        // Snapshot reads do not publish; retain an unexpected publication
        // diagnostic as a strict durability failure.
        RelationalRowPagePublicationError::PublishOutcomeUnknown(error) => {
            RelationalRowPageSnapshotReadError::Durability(error.to_string())
        }
        RelationalRowPagePublicationError::Corrupt(message) => {
            RelationalRowPageSnapshotReadError::Corrupt(message)
        }
        RelationalRowPagePublicationError::Durability(message) => {
            RelationalRowPageSnapshotReadError::Durability(message)
        }
        RelationalRowPagePublicationError::MissingTable(table) => {
            RelationalRowPageSnapshotReadError::MissingTable(table)
        }
        error @ RelationalRowPagePublicationError::StaleGeneration { .. } => {
            RelationalRowPageSnapshotReadError::Corrupt(error.to_string())
        }
    }
}

#[cfg(test)]
mod tests;
