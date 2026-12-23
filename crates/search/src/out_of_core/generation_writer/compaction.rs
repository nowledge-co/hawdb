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

//! Bounded leveled compaction for immutable append-only search segments.

use super::{
    context_memory::Options,
    publication::{ActiveManifestUpdate, CompactionMutationRewrite},
    SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationBuildReport,
    SearchOutOfCoreGenerationWriter,
};
use crate::build_control::checkpoint;
use crate::build_memory::{checked_add, reserve_capacity, BuildMemory};
use crate::error::{HawDBError, Result};
use crate::{SearchOutOfCoreMetrics, SearchOutOfCoreReader};
use hawdb_core::{RuntimeCapability, RuntimeTaskContext};
use hawdb_qos::{
    BackgroundWorkHint, BackgroundWorkPlan, LocalQosScheduler, QosAdmission, QosAdmissionCode,
    WorkClass,
};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

mod segment_counts;
mod slices;
#[cfg(test)]
pub(in crate::out_of_core::generation_writer) mod slices_for_tests {
    pub(in crate::out_of_core::generation_writer) use super::slices::backoff;
}
mod streaming;

pub(in crate::out_of_core) use segment_counts::segment_counts;
pub use segment_counts::SearchProjectionSegmentCounts;

use slices::{backoff, unfinished_rounds, SliceGate};

/// Selection limits for one immutable out-of-core segment compaction.
///
/// Normal compaction selects adjacent segments with the same level, rewrites
/// their complete ordered document range, and publishes one segment at the next
/// level. A merge folds the longest window it can (#2116): starting from the
/// first segment of a run of adjacent same-level segments, it keeps adding the
/// next one while the complete input stays within the level's byte limit, the
/// vectors fit the vector build bound (below) and it holds at most
/// `max_merge_segments` (64 by default). A window needs at least
/// `level_fan_in` segments. Among eligible windows the one removing the most
/// segments wins, then the lower level, then the earlier one.
///
/// Folding whole runs is what bounds the segment count when segments arrive
/// faster than merges run: a merge of exactly `level_fan_in` segments removes
/// only `level_fan_in - 1`, so a host that admits fewer merges than single
/// document deltas grows without bound however it orders levels. Folding a run
/// removes every segment that arrived since the previous merge at that level,
/// and each merge adds one segment to the next level, so a level's run grows
/// only by one per merge below it. Once a host's merges keep up (a few per
/// tick suffice; every merge reduces the count), at most `level_fan_in - 1`
/// segments remain per level, and the crisis pass below folds the rest to
/// fewer than `crisis_segment_count`. The exceptions are segments that cannot
/// merge with a neighbour within `max_input_bytes` or the vector bound: any
/// two adjacent such segments together exceed one of those limits, so there
/// are at most `2 * total / limit + 1` of them, a count that grows with the
/// data, not with the update rate.
///
/// `max_input_bytes` accounts for every selected immutable artifact,
/// including descriptor, payload, lexical, layout, metadata, and vector files.
/// `level_zero_target_bytes` scales by `level_size_ratio` until the hard input
/// limit; `level_count` caps promotion; and `crisis_segment_count` permits a
/// bounded pair merge when normal tier selection cannot reduce fan-out. Crisis
/// selection may cross levels and chooses the pair with the smallest complete
/// input. Promotion starts from the highest selected level.
///
/// Selection also respects the vector index build (#2098). When the output
/// would be built with DiskANN (the default backend, or the one inherited from
/// the active generation), a run is eligible only if its stored vectors fit
/// `DiskAnnIndex::build_memory_bound` for the backend's degree, beam and LSG
/// settings, the projection's embedding dimension and a construction budget
/// of `rabitq_build_memory_bytes` (128 MiB by default; 30,775 vectors at
/// d = 1024), capped by what the task's memory reservation leaves beside
/// `lexical_build_memory_bytes`. A run within the byte limits whose vectors
/// exceed the bound stops at its longest fitting prefix, which merges when it
/// holds at least two segments; crisis pairs follow the same rule. If no run fits,
/// there is nothing to do: the compaction returns `None`, and the scheduled
/// form reports
/// [`SearchOutOfCoreSegmentCompactionStopReason::NoEligibleSegments`] with
/// [`ScheduledSearchOutOfCoreSegmentCompactionReport::skipped_for_vector_budget`]
/// counting the runs the bound blocked, instead of selecting a merge that the
/// build would refuse. The count is the stored vectors of the selected
/// segments, an upper bound on the visible vectors the build receives. RaBitQ
/// builds stream fixed-size row segments and have no count-dependent bound.
///
/// A shrunk run promotes to the next level like any merge. Levels record merge
/// generations and scale the per-level byte limit; keeping a shrunk output at
/// its source level would let the next attempt reselect it with the same
/// neighbours and rewrite it again. A segment holding more than half the
/// vector bound cannot pair with any neighbour and stays terminal at whatever
/// level it reaches; its peers at the next level are outputs of the same size
/// class, which may still merge with each other while they fit.
///
/// Selection does not depend on the QoS operation limits (#2155). A merge's
/// work plan estimates one operation per source document, so a merge of large
/// segments may exceed the scheduler's per-work limit
/// (`LocalQosPolicy::max_background_operations`). The scheduled form admits
/// such a merge in slices instead of deferring it: each admitted slice holds
/// at most the smallest of the per-work, projection class and total
/// background limits (the last slice only the documents that remain), and
/// after that many copied documents the merge releases its permit and waits
/// (with a short backoff, stopping with the task's cancellation or deadline)
/// for the next one. A slice deferred for 5 seconds fails the merge with the
/// scheduler's retryable `RuntimeAdmissionRefused` instead of waiting on.
/// Like a deadline stop, such a mid-merge refusal halves the input of the
/// next round's selection: the failed merge's progress is not carried over,
/// but each failure halves the next input, so all redone work totals at most
/// twice the first attempt's input, down to the smallest adjacent pair, which
/// selection always admits. A hint's tenant budget is checked against the
/// whole merge, not a slice. The per-work limit therefore
/// bounds how much background budget one compaction holds at a time, not how
/// large a merge may be; capping selection by it would cap segment sizes and
/// let the segment count grow with the data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchOutOfCoreSegmentCompactionPolicy {
    level_fan_in: NonZeroUsize,
    max_input_bytes: NonZeroU64,
    level_count: NonZeroU32,
    level_zero_target_bytes: NonZeroU64,
    level_size_ratio: NonZeroU64,
    crisis_segment_count: NonZeroUsize,
    max_merge_segments: NonZeroUsize,
}

/// Default for [`SearchOutOfCoreSegmentCompactionPolicy::max_merge_segments`].
const DEFAULT_MAX_MERGE_SEGMENTS: usize = 64;

impl SearchOutOfCoreSegmentCompactionPolicy {
    pub fn new(level_fan_in: NonZeroUsize, max_input_bytes: NonZeroU64) -> Result<Self> {
        if level_fan_in.get() < 2 {
            return Err(HawDBError::Storage(
                "search segment compaction requires a level fan-in of at least two".into(),
            ));
        }
        if max_input_bytes.get() > isize::MAX as u64 {
            return Err(HawDBError::Storage(
                "search segment compaction input byte budget exceeds isize::MAX".into(),
            ));
        }
        Ok(Self {
            level_fan_in,
            max_input_bytes,
            level_count: NonZeroU32::new(8).unwrap(),
            // Preserve the original policy unless the host opts into smaller
            // tier targets.
            level_zero_target_bytes: max_input_bytes,
            level_size_ratio: NonZeroU64::new(2).unwrap(),
            crisis_segment_count: NonZeroUsize::new(16).unwrap(),
            max_merge_segments: NonZeroUsize::new(DEFAULT_MAX_MERGE_SEGMENTS).unwrap(),
        })
    }

    pub const fn level_fan_in(self) -> NonZeroUsize {
        self.level_fan_in
    }

    pub const fn max_input_bytes(self) -> NonZeroU64 {
        self.max_input_bytes
    }

    pub const fn level_count(self) -> NonZeroU32 {
        self.level_count
    }

    pub const fn level_zero_target_bytes(self) -> NonZeroU64 {
        self.level_zero_target_bytes
    }

    pub const fn level_size_ratio(self) -> NonZeroU64 {
        self.level_size_ratio
    }

    pub const fn crisis_segment_count(self) -> NonZeroUsize {
        self.crisis_segment_count
    }

    /// The most segments one normal merge folds together (64 by default;
    /// never fewer than `level_fan_in`).
    pub const fn max_merge_segments(self) -> NonZeroUsize {
        self.max_merge_segments
    }

    pub const fn with_level_count(mut self, level_count: NonZeroU32) -> Self {
        self.level_count = level_count;
        self
    }

    pub fn with_level_zero_target_bytes(mut self, target: NonZeroU64) -> Result<Self> {
        if target.get() > self.max_input_bytes.get() {
            return Err(HawDBError::Storage(
                "search segment compaction level-zero target exceeds its input byte budget".into(),
            ));
        }
        self.level_zero_target_bytes = target;
        Ok(self)
    }

    pub fn with_level_size_ratio(mut self, ratio: NonZeroU64) -> Result<Self> {
        if ratio.get() < 2 {
            return Err(HawDBError::Storage(
                "search segment compaction level size ratio must be at least two".into(),
            ));
        }
        self.level_size_ratio = ratio;
        Ok(self)
    }

    pub const fn with_crisis_segment_count(mut self, threshold: NonZeroUsize) -> Self {
        self.crisis_segment_count = threshold;
        self
    }

    /// Caps how many adjacent same-level segments one normal merge folds
    /// together. Selection never uses a cap below `level_fan_in`. With
    /// `level_fan_in` here, every normal merge holds exactly `level_fan_in`
    /// segments, which cannot keep pace when segments arrive faster than
    /// `level_fan_in - 1` per merge the host runs (#2116).
    pub fn with_max_merge_segments(mut self, max: NonZeroUsize) -> Result<Self> {
        if max.get() < 2 {
            return Err(HawDBError::Storage(
                "search segment compaction must merge at least two segments".into(),
            ));
        }
        self.max_merge_segments = max;
        Ok(self)
    }

    fn level_input_limit(self, level: u32) -> u64 {
        let mut limit = self.level_zero_target_bytes.get();
        for _ in 0..level {
            limit = limit.saturating_mul(self.level_size_ratio.get());
            if limit >= self.max_input_bytes.get() {
                return self.max_input_bytes.get();
            }
        }
        limit
    }
}

impl Default for SearchOutOfCoreSegmentCompactionPolicy {
    fn default() -> Self {
        Self {
            level_fan_in: NonZeroUsize::new(2).unwrap(),
            max_input_bytes: NonZeroU64::new(256 * 1024 * 1024).unwrap(),
            level_count: NonZeroU32::new(8).unwrap(),
            level_zero_target_bytes: NonZeroU64::new(256 * 1024 * 1024).unwrap(),
            level_size_ratio: NonZeroU64::new(2).unwrap(),
            crisis_segment_count: NonZeroUsize::new(16).unwrap(),
            max_merge_segments: NonZeroUsize::new(DEFAULT_MAX_MERGE_SEGMENTS).unwrap(),
        }
    }
}

/// Evidence from one committed segment compaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchOutOfCoreSegmentCompactionReport {
    build: SearchOutOfCoreGenerationBuildReport,
    source_segment_count: usize,
    source_bytes: u64,
    source_read_metrics: SearchOutOfCoreMetrics,
}

/// The terminal outcome of one host-scheduled segment compaction attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchOutOfCoreSegmentCompactionStopReason {
    /// The current manifest has no bounded range eligible for compaction:
    /// none within the policy's level and byte limits whose vectors also fit
    /// the vector index build bound. Stable until the manifest, the policy or
    /// the build options change. With
    /// [`ScheduledSearchOutOfCoreSegmentCompactionReport::skipped_for_vector_budget`]
    /// zero there is nothing to do and the round resets
    /// [`ScheduledSearchOutOfCoreSegmentCompactionReport::consecutive_unfinished_rounds`];
    /// with it positive merges are wanted but blocked by the vector build
    /// budget, and the round counts as unfinished.
    NoEligibleSegments,
    /// The QoS scheduler deferred the work before it began.
    ///
    /// Admission asks for the merge's first slice (see
    /// [`SearchOutOfCoreSegmentCompactionPolicy`]), never for more operations
    /// than the smallest configured per-work, class or total limit, so a
    /// merge is not deferred merely because its whole document count exceeds
    /// the per-work limit. A deferral clears when running background work
    /// releases budget, unless a limit is zero.
    /// [`ScheduledSearchOutOfCoreSegmentCompactionReport::consecutive_unfinished_rounds`]
    /// tells a host how long the root has gone without a completed merge.
    ///
    /// The tenant budget in the hint
    /// (`BackgroundWorkHint::tenant_budget_remaining_operations`) is checked
    /// against the whole merge's estimated operations, not a slice: a merge
    /// with more source documents than the tenant has left is deferred with
    /// `TenantBudgetExceeded`.
    Deferred(QosAdmissionCode),
    /// The QoS scheduler rejected the work before it began.
    Rejected(QosAdmissionCode),
    /// A previous scheduled merge on this root failed after at least five
    /// seconds of build work (cancelled late, errored; a busy publication
    /// lease or an early refusal does not count) and the retry backoff has not elapsed: the
    /// round did no work. `failures` consecutive failures delay the next
    /// attempt by `60 s * 2^(failures - 1)`, capped at four hours; a completed
    /// merge or an empty selection clears it. Kept per process.
    BackedOff {
        failures: u64,
        retry_after: hawdb_core::time::Duration,
    },
    /// The scheduler admitted the work and the attempt completed.
    Completed,
}

/// Result of one host-scheduled segment compaction attempt.
///
/// The host owns task execution and can use the supplied task context to cancel
/// an admitted compaction. This type records scheduler decisions separately
/// from execution errors returned by the scheduling API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledSearchOutOfCoreSegmentCompactionReport {
    compaction: Option<SearchOutOfCoreSegmentCompactionReport>,
    stop_reason: SearchOutOfCoreSegmentCompactionStopReason,
    skipped_for_vector_budget: usize,
    consecutive_unfinished_rounds: u64,
    yield_count: u64,
}

/// A staged, bounded immutable segment compaction.
///
/// Dropping this value discards its unpublished stage. `finish` rechecks the
/// active generation before replacing the selected manifest entries. Hosts
/// should obtain QoS admission from
/// [`SearchOutOfCoreGenerationWriter::segment_compaction_work_plan`] before
/// staging a compaction.
#[derive(Debug)]
pub struct SearchOutOfCoreSegmentCompaction {
    writer: SearchOutOfCoreGenerationWriter,
    root: std::path::PathBuf,
    source_segment_count: usize,
    source_bytes: u64,
    source_read_metrics: SearchOutOfCoreMetrics,
}

impl SearchOutOfCoreSegmentCompaction {
    #[cfg(test)]
    pub(super) fn into_prepared(self) -> Result<super::SearchOutOfCorePreparedGeneration> {
        self.writer.prepare_publication()
    }

    pub fn finish(self) -> Result<SearchOutOfCoreSegmentCompactionReport> {
        let build = window_throttle::observe(
            &self.root,
            self.source_bytes,
            true,
            false,
            self.writer.finish(),
        )?;
        Ok(SearchOutOfCoreSegmentCompactionReport {
            build,
            source_segment_count: self.source_segment_count,
            source_bytes: self.source_bytes,
            source_read_metrics: self.source_read_metrics,
        })
    }
}

impl SearchOutOfCoreSegmentCompactionReport {
    pub fn build(&self) -> &SearchOutOfCoreGenerationBuildReport {
        &self.build
    }

    pub const fn source_segment_count(&self) -> usize {
        self.source_segment_count
    }

    pub const fn source_bytes(&self) -> u64 {
        self.source_bytes
    }

    pub fn source_read_metrics(&self) -> &SearchOutOfCoreMetrics {
        &self.source_read_metrics
    }
}

impl ScheduledSearchOutOfCoreSegmentCompactionReport {
    pub const fn compaction(&self) -> Option<&SearchOutOfCoreSegmentCompactionReport> {
        self.compaction.as_ref()
    }

    pub const fn stop_reason(&self) -> SearchOutOfCoreSegmentCompactionStopReason {
        self.stop_reason
    }

    /// Candidate runs within the level and byte limits that selection shrank
    /// or skipped because their vectors exceed the vector index build bound
    /// (#2098). With `NoEligibleSegments`, zero means there is nothing to
    /// merge and a positive count means merges are blocked by the build
    /// budget (`rabitq_build_memory_bytes`, capped by the task's memory
    /// reservation). Read it as zero versus non-zero: a run blocked at both
    /// the ordinary and the crisis level is counted twice.
    pub const fn skipped_for_vector_budget(&self) -> usize {
        self.skipped_for_vector_budget
    }

    /// How many consecutive scheduled rounds over this root, including this
    /// one, did not complete a merge (#2155).
    ///
    /// A round is unfinished when it is `Deferred` or `Rejected`, when it is
    /// `NoEligibleSegments` with a positive
    /// [`Self::skipped_for_vector_budget`] (merges blocked by the vector
    /// build budget), or when it fails: a later slice refused
    /// (`RuntimeAdmissionRefused`), a task stop (`RuntimeTaskStopped`) or any
    /// other error. Only `Completed` and `NoEligibleSegments` with nothing
    /// skipped for the vector budget reset it, so this is zero for them. It is kept
    /// per root, not per selection, because a refused or stopped merge
    /// shrinks the next selection. A failed round returns no report; read
    /// the count with
    /// [`SearchOutOfCoreGenerationWriter::consecutive_unfinished_compaction_rounds`].
    /// A count that keeps growing while other background work comes and goes
    /// means compaction cannot make progress (for example a QoS limit of
    /// zero), not that it is temporarily postponed. The count is kept per
    /// process: a restart forgets it.
    pub const fn consecutive_unfinished_rounds(&self) -> u64 {
        self.consecutive_unfinished_rounds
    }

    /// Number of times this scheduled compaction cooperatively yielded its
    /// runtime admission to waiting governor tasks (#2494).
    pub const fn yield_count(&self) -> u64 {
        self.yield_count
    }
}

/// The current count reported by
/// [`ScheduledSearchOutOfCoreSegmentCompactionReport::consecutive_unfinished_rounds`]
/// for `root`, or zero.
pub(super) fn consecutive_unfinished_rounds(root: &std::path::Path) -> u64 {
    unfinished_rounds::count(root)
}

#[derive(Debug)]
struct Selection {
    start: usize,
    end: usize,
    first_segment_id: u64,
    last_segment_id: u64,
    target_level: u32,
    document_count: usize,
    logical_document_count: usize,
    logical_documents_digest: u64,
    rewrite_mutations: bool,
    source_bytes: u64,
    #[cfg(feature = "vector-search")]
    incremental_base_offset: Option<usize>,
}

/// Streams every visible document across `reader`'s active content segments in
/// strictly increasing ID order into `writer` under `writer.memory`, avoiding
/// full-corpus ID inventories or uncharged document batches during migration.
pub(in crate::out_of_core) fn stream_all_visible_documents(
    reader: &SearchOutOfCoreReader,
    writer: &mut SearchOutOfCoreGenerationWriter,
) -> Result<SearchOutOfCoreMetrics> {
    if reader.segments.is_empty() {
        return Ok(SearchOutOfCoreMetrics::default());
    }
    let selection = Selection {
        start: 0,
        end: reader.segments.len(),
        first_segment_id: reader.segments[0].content_segment_id,
        last_segment_id: reader.segments[reader.segments.len() - 1].content_segment_id,
        target_level: 0,
        document_count: reader.manifest.document_count,
        logical_document_count: reader.manifest.document_count,
        logical_documents_digest: reader.manifest.documents_digest,
        rewrite_mutations: false,
        source_bytes: 0,
        #[cfg(feature = "vector-search")]
        incremental_base_offset: None,
    };
    let memory = writer.memory.clone();
    let task = writer.task_context.clone();
    streaming::copy(reader, &selection, writer, &memory, &task, None, None)
}

pub(super) fn segment_background_work_plan(
    reader: &SearchOutOfCoreReader,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    inputs: VectorBuildInputs,
    hint: BackgroundWorkHint,
) -> Result<Option<BackgroundWorkPlan>> {
    Ok(plan_with_skips(reader, policy, inputs, hint)?.0)
}

/// The work plan for the whole merge and the number of runs the vector bound
/// shrank or skipped.
fn plan_with_skips(
    reader: &SearchOutOfCoreReader,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    inputs: VectorBuildInputs,
    hint: BackgroundWorkHint,
) -> Result<(Option<BackgroundWorkPlan>, usize)> {
    let task = RuntimeTaskContext::default();
    let limit = VectorBuildLimit::resolve(reader, inputs)?;
    let mut skipped = 0;
    let window = inputs.window_cap(reader);
    let plan =
        select(reader, policy, limit.as_ref(), window, &mut skipped, &task)?.map(|selection| {
            BackgroundWorkPlan::background(WorkClass::Projection, selection.document_count, hint)
        });
    Ok((plan, skipped))
}

pub(super) fn compact(
    reader: &SearchOutOfCoreReader,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    options: SearchOutOfCoreGenerationBuildOptions,
    task: RuntimeTaskContext,
    host_admission: Option<HostAdmission>,
    gate: Option<&mut SliceGate<'_>>,
) -> Result<Option<SearchOutOfCoreSegmentCompactionReport>> {
    prepare(reader, policy, options, task, host_admission, gate)?
        .map_or(Ok(None), |compaction| compaction.finish().map(Some))
}

/// The host permit that admitted a governed compaction (#2098). Build memory
/// carries it so generation cleanup and verification reads run under it.
#[derive(Debug, Clone)]
pub(super) enum HostAdmission {
    Fixed(std::sync::Arc<hawdb_qos::RuntimePermit>),
    Managed(crate::build_memory::HostAdmissionSlot),
}

impl HostAdmission {
    fn apply_to(self, memory: &mut BuildMemory) {
        memory.host_admission = Some(match self {
            Self::Fixed(permit) => crate::build_memory::HostAdmission::fixed(permit),
            Self::Managed(slot) => crate::build_memory::HostAdmission::managed(slot),
        });
    }
}

pub(super) fn scheduled(
    reader: &SearchOutOfCoreReader,
    scheduler: &LocalQosScheduler,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    hint: BackgroundWorkHint,
    options: SearchOutOfCoreGenerationBuildOptions,
    task: RuntimeTaskContext,
    host_admission: Option<HostAdmission>,
) -> Result<ScheduledSearchOutOfCoreSegmentCompactionReport> {
    if let Some((failures, retry_after)) = backoff::remaining(&reader.root) {
        return Ok(ScheduledSearchOutOfCoreSegmentCompactionReport {
            compaction: None,
            skipped_for_vector_budget: 0,
            stop_reason: SearchOutOfCoreSegmentCompactionStopReason::BackedOff {
                failures,
                retry_after,
            },
            consecutive_unfinished_rounds: unfinished_rounds::count(&reader.root),
            yield_count: 0,
        });
    }
    let started = hawdb_core::time::Instant::now();
    let result = schedule_round(
        reader,
        scheduler,
        policy,
        hint,
        options,
        task,
        host_admission,
    );
    match result {
        Ok(mut report) => {
            match report.stop_reason {
                SearchOutOfCoreSegmentCompactionStopReason::Completed => {
                    unfinished_rounds::clear(&reader.root);
                    backoff::clear(&reader.root);
                }
                // Nothing to merge resets the count; merges blocked by the
                // vector build budget leave it unfinished.
                SearchOutOfCoreSegmentCompactionStopReason::NoEligibleSegments
                    if report.skipped_for_vector_budget == 0 =>
                {
                    unfinished_rounds::clear(&reader.root);
                    backoff::clear(&reader.root);
                }
                SearchOutOfCoreSegmentCompactionStopReason::NoEligibleSegments
                | SearchOutOfCoreSegmentCompactionStopReason::Deferred(_)
                | SearchOutOfCoreSegmentCompactionStopReason::Rejected(_)
                | SearchOutOfCoreSegmentCompactionStopReason::BackedOff { .. } => {
                    report.consecutive_unfinished_rounds = unfinished_rounds::record(&reader.root);
                }
            }
            Ok(report)
        }
        Err(error) => {
            unfinished_rounds::record(&reader.root);
            // Only a round that burned real build time backs off; a busy
            // lease or early refusal is retried at the next tick.
            if started.elapsed() >= backoff::min_work() {
                backoff::record_failure(&reader.root);
            }
            Err(error)
        }
    }
}

/// One scheduled round; `scheduled` counts the rounds that do not complete.
fn schedule_round(
    reader: &SearchOutOfCoreReader,
    scheduler: &LocalQosScheduler,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    hint: BackgroundWorkHint,
    options: SearchOutOfCoreGenerationBuildOptions,
    task: RuntimeTaskContext,
    host_admission: Option<HostAdmission>,
) -> Result<ScheduledSearchOutOfCoreSegmentCompactionReport> {
    reader
        .runtime_capabilities
        .require(RuntimeCapability::BackgroundMaintenance)?;
    checkpoint(&task)?;

    let inputs = VectorBuildInputs::of(&options).within(&task);
    let (plan, skipped_for_vector_budget) = plan_with_skips(reader, policy, inputs, hint)?;
    let stopped = |stop_reason| {
        Ok(ScheduledSearchOutOfCoreSegmentCompactionReport {
            compaction: None,
            skipped_for_vector_budget,
            stop_reason,
            consecutive_unfinished_rounds: 0,
            yield_count: 0,
        })
    };
    let Some(mut plan) = plan else {
        return stopped(SearchOutOfCoreSegmentCompactionStopReason::NoEligibleSegments);
    };
    let total = plan.request.estimated_operations;
    // The per-work limit bounds one admitted slice, not the merge (#2155).
    plan.request.estimated_operations = slices::slice_operations(scheduler.policy(), total);
    match scheduler.evaluate_background_work(&plan).admission {
        QosAdmission::Admit => {}
        QosAdmission::Defer { code, .. } => {
            return stopped(SearchOutOfCoreSegmentCompactionStopReason::Deferred(code));
        }
        QosAdmission::Reject { code, .. } => {
            return stopped(SearchOutOfCoreSegmentCompactionStopReason::Rejected(code));
        }
    }
    // The tenant budget is what the tenant has left for the whole merge, so
    // it is checked against the whole merge, not a slice.
    if plan
        .hint
        .tenant_budget_remaining_operations
        .is_some_and(|remaining| remaining < total)
    {
        return stopped(SearchOutOfCoreSegmentCompactionStopReason::Deferred(
            QosAdmissionCode::TenantBudgetExceeded,
        ));
    }

    let permit = match scheduler.try_start(plan.request.clone()) {
        Ok(permit) => permit,
        Err(QosAdmission::Defer { code, .. }) => {
            return stopped(SearchOutOfCoreSegmentCompactionStopReason::Deferred(code));
        }
        Err(QosAdmission::Reject { code, .. }) => {
            return stopped(SearchOutOfCoreSegmentCompactionStopReason::Rejected(code));
        }
        Err(QosAdmission::Admit) => unreachable!("admitted work returns a permit"),
    };
    let mut gate = SliceGate::new(scheduler, plan.request, permit, total);
    let yield_controller = task.yield_controller().cloned();
    let result = compact(
        reader,
        policy,
        options,
        task,
        host_admission,
        Some(&mut gate),
    );
    gate.finish(result.is_ok());
    Ok(ScheduledSearchOutOfCoreSegmentCompactionReport {
        compaction: result?,
        skipped_for_vector_budget,
        stop_reason: SearchOutOfCoreSegmentCompactionStopReason::Completed,
        consecutive_unfinished_rounds: 0,
        yield_count: yield_controller.map_or(0, |controller| controller.yield_count()),
    })
}

pub(super) fn prepare(
    reader: &SearchOutOfCoreReader,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    options: SearchOutOfCoreGenerationBuildOptions,
    task: RuntimeTaskContext,
    host_admission: Option<HostAdmission>,
    gate: Option<&mut SliceGate<'_>>,
) -> Result<Option<SearchOutOfCoreSegmentCompaction>> {
    checkpoint(&task)?;
    let mut memory = BuildMemory::new(&task)?;
    // Without the originating permit, a governor-bound task cannot verify or
    // clean up the generation it publishes (#2098, as #1755 for deltas).
    if let Some(host_admission) = host_admission {
        host_admission.apply_to(&mut memory);
    }
    let inputs = VectorBuildInputs::of(&options).within(&task);
    let limit = VectorBuildLimit::resolve(reader, inputs)?;
    let window = inputs.window_cap(reader);
    let Some(selection) = select(reader, policy, limit.as_ref(), window, &mut 0, &task)? else {
        return Ok(None);
    };
    let source_bytes = selection.source_bytes;
    let mut gate = gate;
    let staged = stage(
        reader,
        selection,
        limit,
        options,
        memory,
        task,
        gate.as_deref_mut(),
    );
    // A later slice refused stops the merge part way, as a deadline does.
    let slice_refused = gate.is_some_and(|gate| gate.refused());
    window_throttle::observe(&reader.root, source_bytes, false, slice_refused, staged).map(Some)
}

/// Stages the selected merge: copies every visible source document into a
/// private stage. Nothing is published until `finish`; an error or a stop
/// (cancellation or the task deadline, checked per document) drops the stage
/// and its files.
fn stage(
    reader: &SearchOutOfCoreReader,
    selection: Selection,
    limit: Option<VectorBuildLimit>,
    options: SearchOutOfCoreGenerationBuildOptions,
    memory: BuildMemory,
    task: RuntimeTaskContext,
    gate: Option<&mut SliceGate<'_>>,
) -> Result<SearchOutOfCoreSegmentCompaction> {
    #[cfg(not(all(debug_assertions, feature = "vector-search")))]
    let _ = limit;

    let mutation_rewrite = prepare_mutation_rewrite(reader, &selection, &memory, &task)?;
    let mut options = Options::new(options, &memory, &task)?;
    options.bind_delta_identity(reader, reader.source_graph_commit_epoch())?;
    #[cfg(all(debug_assertions, feature = "vector-search"))]
    if let Some(limit) = limit {
        // Selection and the output builder must agree on the bound.
        debug_assert_eq!(
            VectorBuildLimit::bound_backend(&options)
                .and_then(|backend| crate::vector_index::diskann_build_config(
                    backend,
                    options.rabitq_build_memory_bytes.get()
                ))
                .map(|config| (config.max_degree, config.build_beam)),
            Some((limit.config.max_degree, limit.config.build_beam))
        );
    }
    let mut writer = SearchOutOfCoreGenerationWriter::create_with_memory(
        &reader.root,
        options,
        task,
        memory.clone(),
    )?;
    writer.set_lexical_term_policy(reader.lexical_term_policy());
    writer.set_lexical_source_policy(reader.lexical_source_policy());
    if reader.manifest.segments[selection.start..selection.end]
        .iter()
        .any(|segment| {
            segment.descriptor_version
                == Some(crate::out_of_core::TYPED_SYNOPSIS_DESCRIPTOR_VERSION)
        })
    {
        writer.set_typed_metadata_synopsis(true);
    }
    writer
        .stage
        .reserve_additional_disk(reader.config.max_uncompressed_segment_bytes.get())?;
    writer.set_max_lexical_manifest_bytes(reader.config().max_lexical_manifest_bytes)?;
    // Keep dimension-only identity even when this batch has no vectors.
    writer.embedding_dimension = reader.manifest.embedding_dimension;
    writer.expected_active_generation = Some(reader.generation());
    let selected_segment_ids = reader.manifest.segments[selection.start..selection.end]
        .iter()
        .map(|segment| segment.segment_id)
        .collect();
    let expected_mutation_run_generations = reader
        .manifest
        .mutation_runs
        .iter()
        .map(|run| run.generation)
        .collect();

    writer.active_manifest_update = Some(ActiveManifestUpdate::Compact {
        expected_generation: reader.generation(),
        first_segment_id: selection.first_segment_id,
        last_segment_id: selection.last_segment_id,
        segment_count: selection.end - selection.start,
        selected_segment_ids,
        expected_mutation_run_generations,
        target_level: selection.target_level,
        expected_document_count: selection.logical_document_count,
        expected_documents_digest: selection.logical_documents_digest,
        mutation_rewrite,
    });
    let task_context = writer.task_context.clone();
    #[cfg(feature = "vector-search")]
    let incremental_base_index = if let Some(offset) = selection.incremental_base_offset {
        let base_index = selection.start + offset;
        let base_source = reader.segments[base_index]
            .rabitq_projection
            .as_ref()
            .and_then(|projection| projection.diskann_base_source())
            .ok_or_else(|| HawDBError::SearchProjectionIntegrity {
                detail: "selected incremental DiskANN base layer has no graph mapping".into(),
                artifact: None,
            })?;
        let plan =
            super::diskann::IncrementalDiskAnnPlan::new(base_source, &memory, &task_context)?;
        writer.enable_incremental_diskann(plan);
        Some(base_index)
    } else {
        None
    };
    #[cfg(not(feature = "vector-search"))]
    let incremental_base_index = None;
    let source_read_metrics = streaming::copy(
        reader,
        &selection,
        &mut writer,
        &memory,
        &task_context,
        gate,
        incremental_base_index,
    )?;
    Ok(SearchOutOfCoreSegmentCompaction {
        writer,
        root: reader.root.clone(),
        source_segment_count: selection.end - selection.start,
        source_bytes: selection.source_bytes,
        source_read_metrics,
    })
}

/// The vector-count bound one compaction output must fit (#2098).
///
/// A DiskANN output builds its complete graph in memory under
/// `rabitq_build_memory_bytes` and refuses a larger source without a retry, so
/// selection admits only merges whose stored vectors fit that bound with the
/// active backend, its build options and the projection's dimension. RaBitQ
/// streams fixed-size row segments: its working memory does not grow with the
/// vector count, so it imposes no such limit.
#[cfg(feature = "vector-search")]
#[derive(Debug, Clone, Copy)]
pub(super) struct VectorBuildLimit {
    dimension: usize,
    metric: hawdb_core::VectorDistance,
    config: hawdb_vector_projection::diskann::DiskAnnBuildConfig,
}

/// Uninhabited: without vector search no compaction builds a vector index.
#[cfg(not(feature = "vector-search"))]
#[derive(Debug, Clone, Copy)]
pub(super) enum VectorBuildLimit {}

/// The build options that decide the vector build bound, copied so a work
/// plan need not construct or clone complete build options.
#[cfg(feature = "vector-search")]
#[derive(Debug, Clone, Copy)]
pub(super) struct VectorBuildInputs {
    has_vector_index_descriptor: bool,
    vector_backend: Option<hawdb_core::VectorIndexBackend>,
    rabitq_build_memory_bytes: usize,
    lexical_build_memory_bytes: usize,
    /// The build ledger's cap: the task's memory reservation, if any.
    reservation_bytes: Option<usize>,
}

/// Without vector search no compaction builds a vector index; the inputs
/// still bound how many sources one merge may open.
#[cfg(not(feature = "vector-search"))]
#[derive(Debug, Clone, Copy)]
pub(super) struct VectorBuildInputs {
    lexical_build_memory_bytes: usize,
    reservation_bytes: Option<usize>,
}

/// Build memory one merge source may hold at once beside its admitted
/// document header: spool cursor and record state, its open source file, the
/// previous document ID and decode scratch.
const MERGE_SOURCE_OVERHEAD_BYTES: usize = 16 * 1024;

impl VectorBuildInputs {
    /// As `SearchOutOfCoreGenerationBuildOptions::default()`.
    #[cfg(feature = "vector-search")]
    pub(super) fn default_options() -> Self {
        Self {
            has_vector_index_descriptor: false,
            vector_backend: Some(hawdb_core::VectorIndexBackend::default()),
            rabitq_build_memory_bytes: super::DEFAULT_RABITQ_BUILD_MEMORY_BYTES,
            lexical_build_memory_bytes: super::DEFAULT_LEXICAL_BUILD_MEMORY_BYTES,
            reservation_bytes: None,
        }
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn of(options: &SearchOutOfCoreGenerationBuildOptions) -> Self {
        Self {
            has_vector_index_descriptor: options.vector_index_descriptor.is_some(),
            vector_backend: options.vector_backend,
            rabitq_build_memory_bytes: options.rabitq_build_memory_bytes.get(),
            lexical_build_memory_bytes: usize::try_from(options.lexical_build_memory_bytes.get())
                .unwrap_or(usize::MAX),
            reservation_bytes: None,
        }
    }

    /// Caps the bound by the ledger the build will run under.
    #[cfg(feature = "vector-search")]
    pub(super) fn within(mut self, task: &RuntimeTaskContext) -> Self {
        self.reservation_bytes = task
            .memory_reservation()
            .map(|reservation| usize::try_from(reservation.memory_bytes()).unwrap_or(usize::MAX));
        self
    }

    /// The DiskANN construction budget selection may assume: the configured
    /// `rabitq_build_memory_bytes`, but never more than the build ledger
    /// leaves beside the concurrently live lexical build memory. The rest of
    /// the build (encoders, spool and copy buffers) must fit what remains; the
    /// ledger refuses rather than over-allocates if it does not. A reservation
    /// that cannot even hold the lexical build memory is a misconfiguration
    /// the build reports itself (typed `ResourceBudgetExceeded`), so it does
    /// not cap selection to nothing.
    #[cfg(feature = "vector-search")]
    fn diskann_budget(self) -> usize {
        match self
            .reservation_bytes
            .map(|reservation| reservation.saturating_sub(self.lexical_build_memory_bytes))
        {
            Some(headroom) if headroom != 0 => self.rabitq_build_memory_bytes.min(headroom),
            _ => self.rabitq_build_memory_bytes,
        }
    }

    #[cfg(not(feature = "vector-search"))]
    pub(super) fn default_options() -> Self {
        Self {
            lexical_build_memory_bytes: super::DEFAULT_LEXICAL_BUILD_MEMORY_BYTES,
            reservation_bytes: None,
        }
    }

    #[cfg(not(feature = "vector-search"))]
    pub(super) fn of(options: &SearchOutOfCoreGenerationBuildOptions) -> Self {
        Self {
            lexical_build_memory_bytes: usize::try_from(options.lexical_build_memory_bytes.get())
                .unwrap_or(usize::MAX),
            reservation_bytes: None,
        }
    }

    #[cfg(not(feature = "vector-search"))]
    pub(super) fn within(mut self, task: &RuntimeTaskContext) -> Self {
        self.reservation_bytes = task
            .memory_reservation()
            .map(|reservation| usize::try_from(reservation.memory_bytes()).unwrap_or(usize::MAX));
        self
    }

    /// The most sources one merge may hold open within the task's memory
    /// reservation (#2116). An overlapping merge keeps one cursor and one
    /// admitted document header per source live while it interleaves them,
    /// beside the lexical build memory; each header is bounded by the
    /// reader's `max_document_header_bytes`. Without a reservation, or with
    /// one that cannot even hold the lexical build memory (a misconfiguration
    /// the build reports itself), the window is not capped here.
    pub(super) fn window_cap(self, reader: &SearchOutOfCoreReader) -> usize {
        let per_source = reader
            .config
            .max_document_header_bytes
            .get()
            .saturating_add(MERGE_SOURCE_OVERHEAD_BYTES);
        match self
            .reservation_bytes
            .map(|reservation| reservation.saturating_sub(self.lexical_build_memory_bytes))
        {
            Some(headroom) if headroom != 0 => (headroom / per_source).max(2),
            _ => usize::MAX,
        }
    }
}

/// Feedback from staged merges to the next selection over the same root
/// (#2116). A merge stopped by the task's deadline or cancellation would be
/// reselected unchanged by the next attempt and stop again while new
/// segments keep arriving. (Memory is bounded before selection instead, by
/// `VectorBuildInputs::window_cap`.) After such
/// a stop the root's input cap becomes half the stopped merge's input bytes,
/// so the next attempt selects a smaller window (or other, smaller runs);
/// each completed merge raises the cap to a quarter above its own input, and
/// the cap is dropped once it no longer binds. Bytes rather than segment
/// counts, because the work a merge does follows its input: a pair of large
/// segments can exceed a deadline that dozens of small ones fit. The state
/// is per process and advisory: a restart only forgets it, and selection
/// stays valid at any cap.
///
/// A scheduled merge whose later QoS slice is refused (#2155) stopped part
/// way just as a deadline stop does, and is fed back the same way. An
/// up-front deferral, before staging began, changes nothing. A failed
/// merge's progress is not carried over: the next round copies its smaller
/// selection from the start. The redo stays bounded because each failure
/// halves the next round's input, so all redone work totals at most twice
/// the first attempt's input, down to the smallest adjacent pair, which the
/// uncapped fallback in `choose` always admits.
mod window_throttle {
    use super::{HawDBError, Result};
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    /// Roots with a binding cap. Bounded by the roots this process compacts.
    static CAPS: Mutex<BTreeMap<PathBuf, u64>> = Mutex::new(BTreeMap::new());

    /// Above any input byte limit a policy can admit: the cap is dropped.
    const RELEASED: u64 = 1 << 40;

    pub(in super::super) fn cap(root: &Path) -> u64 {
        CAPS.lock()
            .map_or(u64::MAX, |caps| caps.get(root).copied().unwrap_or(u64::MAX))
    }

    /// Records the outcome of staging (`published == false`) or publishing
    /// a merge of `bytes` input. Only a publication counts as completed.
    /// `slice_refused` marks a refusal of a later QoS slice, which counts as
    /// a stop.
    pub(super) fn observe<T>(
        root: &Path,
        bytes: u64,
        published: bool,
        slice_refused: bool,
        result: Result<T>,
    ) -> Result<T> {
        let Ok(mut caps) = CAPS.lock() else {
            return result;
        };
        match &result {
            Err(HawDBError::RuntimeTaskStopped(_)) => {
                let halved = bytes / 2;
                let cap = caps.entry(root.to_path_buf()).or_insert(halved);
                *cap = (*cap).min(halved);
            }
            Err(HawDBError::RuntimeAdmissionRefused(_)) if slice_refused => {
                let halved = bytes / 2;
                let cap = caps.entry(root.to_path_buf()).or_insert(halved);
                *cap = (*cap).min(halved);
            }
            Ok(_) if published => {
                if let Some(cap) = caps.get_mut(root) {
                    let grown = bytes.saturating_add(bytes / 4);
                    *cap = (*cap).max(grown);
                    if *cap >= RELEASED {
                        caps.remove(root);
                    }
                }
            }
            Ok(_) | Err(_) => {}
        }
        result
    }
}

#[cfg(all(test, feature = "background-maintenance"))]
pub(super) use slices::hook as slice_hook;
#[cfg(test)]
pub(super) use streaming::stop_after;
#[cfg(test)]
pub(super) use window_throttle::cap as window_cap_for_tests;

impl VectorBuildLimit {
    /// The limit for the output `options` would build against `reader`.
    ///
    /// Resolves the backend as the build binds it
    /// (`Options::bind_delta_identity`): the active vector index binding wins,
    /// otherwise the backend inherited from the pinned segments, otherwise the
    /// configured one. It copies no options, so a pre-admission work plan stays
    /// cheap.
    #[cfg(feature = "vector-search")]
    fn resolve(reader: &SearchOutOfCoreReader, options: VectorBuildInputs) -> Result<Option<Self>> {
        if crate::out_of_core::migration::source_vector_quantization(&reader.manifest)
            .drops_raw_vectors()
        {
            return Ok(None);
        }
        let Some(dimension) = reader.manifest.embedding_dimension else {
            return Ok(None);
        };
        let definition = if reader.manifest.vector_index_binding.is_some()
            || options.has_vector_index_descriptor
        {
            reader
                .manifest
                .vector_index_binding
                .as_deref()
                .map(crate::vector_index::decode)
                .transpose()?
        } else {
            None
        };
        let backend = if let Some(definition) = definition.as_ref() {
            Some(definition.backend())
        } else if let Some(projection) = reader
            .segments
            .iter()
            .find_map(|artifact| artifact.rabitq_projection.as_ref())
        {
            Some(projection.backend()?)
        } else {
            options.vector_backend
        };
        let metric = reader.manifest.vector_scoring.metric(definition.as_ref());
        let budget = options.diskann_budget();
        Ok(backend
            .and_then(|backend| crate::vector_index::diskann_build_config(backend, budget))
            .map(|mut config| {
                // As the DiskANN output builder's preflight, which caps the
                // configured budget the same way.
                config.max_working_bytes = config.max_working_bytes.min(budget);
                Self {
                    dimension,
                    metric,
                    config,
                }
            }))
    }

    #[cfg(not(feature = "vector-search"))]
    fn resolve(_: &SearchOutOfCoreReader, _: VectorBuildInputs) -> Result<Option<Self>> {
        Ok(None)
    }

    /// The backend `options`, once bound, actually build with.
    #[cfg(all(debug_assertions, feature = "vector-search"))]
    fn bound_backend(
        options: &SearchOutOfCoreGenerationBuildOptions,
    ) -> Option<hawdb_core::VectorIndexBackend> {
        options
            .vector_index_descriptor
            .as_ref()
            .map_or(options.vector_backend, |definition| {
                Some(definition.backend())
            })
    }

    /// Whether a DiskANN build over `vectors` source vectors is admitted.
    #[cfg(feature = "vector-search")]
    fn fits(&self, vectors: usize) -> Result<bool> {
        if vectors == 0 {
            return Ok(true);
        }
        if vectors > u32::MAX as usize || vectors > MAX_DISKANN_MERGE_VECTORS {
            return Ok(false);
        }
        // The output builder spills its source and builds over a read-only
        // mapping, so selection charges the mapped bound: graph, scratch and
        // build state, without a per-vector heap copy.
        match hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound_mapped(
            vectors,
            self.dimension,
            self.config,
        ) {
            Ok(_) => Ok(true),
            Err(hawdb_vector_projection::ProjectionError::ResourceBudgetExceeded { .. }) => {
                Ok(false)
            }
            // An invalid configuration fails every build; report it rather
            // than silently selecting nothing forever.
            Err(error) => Err(super::diskann::error(error)),
        }
    }

    #[cfg(feature = "vector-search")]
    fn matches_projection(
        &self,
        projection: &crate::out_of_core::vector_reader::Projection,
    ) -> Result<bool> {
        if !projection.is_diskann() {
            return Ok(false);
        }
        let manifest = projection.manifest();
        if manifest.dimension != self.dimension || projection.metric() != self.metric {
            return Ok(false);
        }
        let backend = projection.backend()?;
        let Some(base_cfg) =
            crate::vector_index::diskann_build_config(backend, self.config.max_working_bytes)
        else {
            return Ok(false);
        };
        Ok(base_cfg.max_degree == self.config.max_degree
            && base_cfg.build_beam == self.config.build_beam
            && base_cfg.alpha.to_bits() == self.config.alpha.to_bits()
            && base_cfg.lsg == self.config.lsg)
    }

    /// Selects the largest compatible base DiskANN segment in `slice` for
    /// incremental merge when deleted ratio `< 25%`, inserted small-layer
    /// vectors `<= MAX_DISKANN_INCREMENTAL_INSERT_VECTORS`, and incremental
    /// working memory fits `rabitq_build_memory_bytes`.
    #[cfg(feature = "vector-search")]
    fn select_incremental_base(&self, slice: &[SegmentFacts]) -> Result<Option<usize>> {
        let mut best: Option<(usize, DiskAnnSegmentFacts)> = None;
        for (idx, fact) in slice.iter().enumerate() {
            let Some(df) = fact.diskann else {
                continue;
            };
            if !df.compatible_with_target || df.node_count == 0 {
                continue;
            }
            if best.is_none_or(|(_, prev)| df.node_count > prev.node_count) {
                best = Some((idx, df));
            }
        }
        let Some((base_idx, df)) = best else {
            return Ok(None);
        };
        let deleted = df.node_count.saturating_sub(df.live_vectors);
        // Rebuild threshold: >= 25% deletions falls back to full rebuild bounds.
        if deleted.saturating_mul(4) >= df.node_count {
            return Ok(None);
        }
        let insert_count = slice
            .iter()
            .enumerate()
            .filter(|(idx, _)| *idx != base_idx)
            .try_fold(0usize, |total, (_, segment)| {
                add_vectors(total, segment.vectors)
            })?;
        if insert_count > MAX_DISKANN_INCREMENTAL_INSERT_VECTORS {
            return Ok(None);
        }
        match hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound_incremental_mapped(
            df.node_count,
            df.live_vectors,
            insert_count,
            self.dimension,
            self.config,
        ) {
            Ok(_) => Ok(Some(base_idx)),
            Err(hawdb_vector_projection::ProjectionError::ResourceBudgetExceeded { .. }) => {
                Ok(None)
            }
            Err(error) => Err(super::diskann::error(error)),
        }
    }

    #[cfg(feature = "vector-search")]
    fn fits_window(&self, slice: &[SegmentFacts]) -> Result<bool> {
        if self.select_incremental_base(slice)?.is_some() {
            return Ok(true);
        }
        let total_vectors = slice
            .iter()
            .try_fold(0usize, |total, segment| add_vectors(total, segment.vectors))?;
        self.fits(total_vectors)
    }

    #[cfg(not(feature = "vector-search"))]
    fn fits_window(&self, _: &[SegmentFacts]) -> Result<bool> {
        match *self {}
    }
}

/// Maximum vectors inserted into an existing base DiskANN graph during a
/// single incremental compaction (#wg-hawdb:#23).
#[cfg_attr(not(feature = "vector-search"), allow(dead_code))]
pub(crate) const MAX_DISKANN_INCREMENTAL_INSERT_VECTORS: usize = 32_768;

/// Work cap of one full-rebuild merge, separate from the memory bound. Used when
/// no compatible incremental base graph exists or when deleted/inserted counts
/// exceed the incremental thresholds (#wg-hawdb:#23).
#[cfg_attr(not(feature = "vector-search"), allow(dead_code))]
pub(crate) const MAX_DISKANN_MERGE_VECTORS: usize = 32_768;

/// Stored vectors in one active segment: an upper bound on the vectors its
/// visible documents contribute to a compaction output.
fn segment_vectors(reader: &SearchOutOfCoreReader, index: usize) -> Result<usize> {
    reader.segments[index]
        .layout
        .segments
        .iter()
        .try_fold(0usize, |total, segment| {
            total
                .checked_add(segment.vectors.entry_count)
                .ok_or_else(|| HawDBError::Storage("search segment vector count overflows".into()))
        })
}

fn select(
    reader: &SearchOutOfCoreReader,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    limit: Option<&VectorBuildLimit>,
    memory_window: usize,
    skipped: &mut usize,
    task: &RuntimeTaskContext,
) -> Result<Option<Selection>> {
    let caps = WindowCaps {
        sources: memory_window,
        bytes: window_throttle::cap(&reader.root),
    };
    let facts = segment_facts(reader, limit, task)?;
    let mutation_bytes = reader
        .manifest
        .mutation_runs
        .iter()
        .try_fold(0u64, |total, run| {
            total.checked_add(run.len).ok_or_else(|| {
                HawDBError::Storage("search mutation source byte count overflows".into())
            })
        })?;
    let mut fits =
        |slice: &[SegmentFacts]| limit.map_or(Ok(true), |limit| limit.fits_window(slice));
    let Some(window) = choose(
        &facts,
        mutation_bytes,
        policy,
        caps,
        &mut fits,
        skipped,
        task,
    )?
    else {
        return Ok(None);
    };
    #[cfg(feature = "vector-search")]
    let incremental_base_offset = limit
        .as_ref()
        .and_then(|limit| {
            limit
                .select_incremental_base(&facts[window.start..window.start + window.len])
                .transpose()
        })
        .transpose()?;
    let mut selection = candidate(
        reader,
        policy,
        window.start,
        window.len,
        window.bytes,
        #[cfg(feature = "vector-search")]
        incremental_base_offset,
    )?;
    // Every update publishes one mutation run, and runs are folded only by a
    // merge whose range holds a target. Updates target older, larger
    // segments that merge rarely, so the run list (and the manifest naming
    // each run) grew with the update count (#2116). Past a small count, a
    // merge that can afford it also folds every run into one.
    let consolidated = selection
        .source_bytes
        .checked_add(mutation_bytes)
        .filter(|bytes| *bytes <= policy.max_input_bytes.get());
    if let Some(bytes) = consolidated.filter(|_| {
        !selection.rewrite_mutations
            && reader.manifest.mutation_runs.len() >= MUTATION_RUN_CONSOLIDATION_COUNT
            && mutation_bytes <= reader.config.max_mutation_run_bytes.get()
    }) {
        selection.rewrite_mutations = true;
        selection.source_bytes = bytes;
    }
    Ok(Some(selection))
}

/// Active mutation runs at which a merge also folds them into one.
const MUTATION_RUN_CONSOLIDATION_COUNT: usize = 16;

/// Incremental DiskANN metadata for a segment holding a `FileDiskAnn` graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DiskAnnSegmentFacts {
    pub(super) node_count: usize,
    pub(super) live_vectors: usize,
    pub(super) compatible_with_target: bool,
}

/// What selection needs to know about one active segment, in manifest order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SegmentFacts {
    pub(super) level: u32,
    /// Every immutable artifact of the segment, as `segment_bytes` counts it.
    pub(super) bytes: u64,
    /// Stored vectors: an upper bound on the vectors its visible documents
    /// contribute to an output. Zero when no vector bound applies.
    pub(super) vectors: usize,
    /// A retraction targets this segment, so merging it rewrites (and counts)
    /// the complete mutation closure.
    pub(super) has_target: bool,
    /// Incremental DiskANN graph facts when this segment carries a DiskANN graph.
    pub(super) diskann: Option<DiskAnnSegmentFacts>,
}

/// An adjacent manifest range `[start, start + len)` and its complete input
/// bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Window {
    pub(super) start: usize,
    pub(super) len: usize,
    pub(super) bytes: u64,
}

fn segment_facts(
    reader: &SearchOutOfCoreReader,
    limit: Option<&VectorBuildLimit>,
    task: &RuntimeTaskContext,
) -> Result<Vec<SegmentFacts>> {
    let mut retraction_counts = std::collections::BTreeMap::<u64, usize>::new();
    for entry in reader.visibility.retractions() {
        *retraction_counts
            .entry(entry.target_segment_id)
            .or_insert(0) += 1;
    }
    reader
        .manifest
        .segments
        .iter()
        .enumerate()
        .map(|(index, segment)| {
            checkpoint(task)?;
            let retracted = retraction_counts
                .get(&segment.segment_id)
                .copied()
                .unwrap_or(0);
            #[cfg(feature = "vector-search")]
            let diskann = if let Some(limit) = limit {
                if let Some(projection) = reader.segments[index]
                    .rabitq_projection
                    .as_ref()
                    .filter(|projection| projection.is_diskann())
                {
                    let node_count = projection.manifest().document_count;
                    Some(DiskAnnSegmentFacts {
                        node_count,
                        live_vectors: node_count.saturating_sub(retracted),
                        compatible_with_target: limit.matches_projection(projection)?,
                    })
                } else {
                    None
                }
            } else {
                None
            };
            #[cfg(not(feature = "vector-search"))]
            let diskann = None;
            Ok(SegmentFacts {
                level: segment.level,
                bytes: segment_bytes(
                    segment,
                    reader.segments[index].lexical_projection.artifact_len(),
                )?,
                vectors: if limit.is_some() {
                    segment_vectors(reader, index)?
                } else {
                    0
                },
                has_target: retracted != 0,
                diskann,
            })
        })
        .collect()
}

/// Chooses at most one merge over `facts` (#2116).
///
/// Normal selection partitions every maximal run of adjacent same-level
/// segments into greedy windows: each window grows from its first segment
/// while the complete input stays within the level's byte limit, the stored
/// vectors fit the vector build bound and it holds at most
/// `max_merge_segments`. A window is eligible when it holds at least
/// `level_fan_in` segments, or at least two when the vector bound stopped it
/// (#2098). Among eligible windows the one removing the most segments wins,
/// then the lower level, then the earlier position. A backed-up level is
/// therefore folded in one merge instead of one pair at a time, and no level
/// starves another: whichever level holds the longest mergeable run goes
/// first.
///
/// Only when no normal window is eligible and the manifest holds at least
/// `crisis_segment_count` segments, the smallest adjacent pair of any levels
/// that fits the same limits is chosen.
///
/// `skipped` counts each window the vector bound stopped before the end of
/// its run, and each crisis pair it refused.
/// Caps on one window beyond the policy: the sources the memory reservation
/// admits, and the input bytes after an earlier merge of this root stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WindowCaps {
    pub(super) sources: usize,
    pub(super) bytes: u64,
}

impl WindowCaps {
    #[cfg(test)]
    pub(super) const NONE: Self = Self {
        sources: usize::MAX,
        bytes: u64::MAX,
    };
}

pub(super) fn choose(
    facts: &[SegmentFacts],
    mutation_bytes: u64,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    caps: WindowCaps,
    fits: &mut dyn FnMut(&[SegmentFacts]) -> Result<bool>,
    skipped: &mut usize,
    task: &RuntimeTaskContext,
) -> Result<Option<Window>> {
    if let Some(window) = choose_run(facts, mutation_bytes, policy, caps, fits, skipped, task)? {
        return Ok(Some(window));
    }
    let tiered_trigger = (policy.crisis_segment_count.get() / 2).max(policy.level_fan_in.get() + 2);
    if facts.len() >= tiered_trigger
        && let Some(window) =
            choose_tiered_size_ratio_run(facts, mutation_bytes, policy, caps, fits, skipped, task)?
    {
        return Ok(Some(window));
    }
    let crisis = if facts.len() >= policy.crisis_segment_count.get() {
        choose_crisis_pair(facts, mutation_bytes, policy, caps, fits, skipped, task)?
    } else {
        None
    };
    if crisis.is_some() {
        return Ok(crisis);
    }
    if caps.bytes != u64::MAX {
        // Never let a stop-derived cap exclude every merge: fall back to the
        // least work there is, the smallest adjacent pair within the policy.
        // Skips were already counted by the passes above.
        let uncapped = WindowCaps {
            bytes: u64::MAX,
            ..caps
        };
        return choose_crisis_pair(facts, mutation_bytes, policy, uncapped, fits, &mut 0, task);
    }
    Ok(None)
}

fn window_bytes(facts: &[SegmentFacts], mutation_bytes: u64) -> Result<u64> {
    let overflow = || HawDBError::Storage("search segment byte count overflows".into());
    let bytes = facts.iter().try_fold(0u64, |total, segment| {
        total.checked_add(segment.bytes).ok_or_else(overflow)
    })?;
    if facts.iter().any(|segment| segment.has_target) {
        bytes.checked_add(mutation_bytes).ok_or_else(overflow)
    } else {
        Ok(bytes)
    }
}

#[cfg(feature = "vector-search")]
fn add_vectors(total: usize, vectors: usize) -> Result<usize> {
    total
        .checked_add(vectors)
        .ok_or_else(|| HawDBError::Storage("search segment vector count overflows".into()))
}

fn choose_run(
    facts: &[SegmentFacts],
    mutation_bytes: u64,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    caps: WindowCaps,
    fits: &mut dyn FnMut(&[SegmentFacts]) -> Result<bool>,
    skipped: &mut usize,
    task: &RuntimeTaskContext,
) -> Result<Option<Window>> {
    let fan_in = policy.level_fan_in.get();
    // The memory admission and a stopped earlier attempt may cap a window
    // below `level_fan_in`; such a window still merges (as a vector-bound
    // prefix does), so a cap never stops compaction altogether.
    let max_len = policy
        .max_merge_segments
        .get()
        .max(fan_in)
        .min(caps.sources.max(2));
    let mut selected: Option<(Window, u32)> = None;
    let mut run_start = 0;
    while run_start < facts.len() {
        let level = facts[run_start].level;
        let run_end = facts[run_start..]
            .iter()
            .position(|segment| segment.level != level)
            .map_or(facts.len(), |offset| run_start + offset);
        let level_limit = policy.level_input_limit(level);
        let byte_limit = level_limit.min(caps.bytes);
        let mut start = run_start;
        while run_end - start >= 2 {
            checkpoint(task)?;
            // Grow greedily. The first segment alone is never refused: a
            // window of one is not a merge.
            let mut len = 1;
            let mut bytes = window_bytes(&facts[start..start + 1], mutation_bytes)?;
            let mut vector_stopped = false;
            let mut throttled = false;
            while start + len < run_end && len < max_len {
                let next_bytes = window_bytes(&facts[start..=start + len], mutation_bytes)?;
                if next_bytes > byte_limit {
                    throttled = next_bytes <= level_limit;
                    break;
                }
                if !fits(&facts[start..=start + len])? {
                    vector_stopped = true;
                    break;
                }
                len += 1;
                bytes = next_bytes;
            }
            if vector_stopped {
                *skipped += 1;
            }
            let capped = len == max_len || throttled;
            if len >= fan_in || ((vector_stopped || capped) && len >= 2) {
                let window = Window { start, len, bytes };
                if selected.as_ref().is_none_or(|(current, current_level)| {
                    window.len > current.len
                        || (window.len == current.len && level < *current_level)
                }) {
                    selected = Some((window, level));
                }
                start += len;
            } else {
                start += 1;
            }
        }
        run_start = run_end;
    }
    Ok(selected.map(|(window, _)| window))
}

/// Tiered size-ratio fallback for interleaved levels when `choose_run` finds
/// no adjacent same-level window. Merges adjacent segments across levels only
/// when either the largest segment is bounded by `ratio * other_bytes` (so a
/// large base segment is never rewritten for a tiny L0 burst) or the window
/// contains a compatible incremental DiskANN base graph that can absorb the
/// smaller neighbors without a full rebuild. Picks the window removing the most
/// segments, breaking ties by least total input bytes.
fn choose_tiered_size_ratio_run(
    facts: &[SegmentFacts],
    mutation_bytes: u64,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    caps: WindowCaps,
    fits: &mut dyn FnMut(&[SegmentFacts]) -> Result<bool>,
    skipped: &mut usize,
    task: &RuntimeTaskContext,
) -> Result<Option<Window>> {
    let fan_in = policy.level_fan_in.get();
    let ratio = u128::from(policy.level_size_ratio.get().max(2));
    let byte_limit = policy.max_input_bytes.get().min(caps.bytes);
    let max_len = policy
        .max_merge_segments
        .get()
        .max(fan_in)
        .min(caps.sources.max(2));
    let mut selected: Option<Window> = None;
    for start in 0..facts.len().saturating_sub(1) {
        checkpoint(task)?;
        let mut max_seg = facts[start].bytes;
        let mut sum_seg = facts[start].bytes;
        let mut best_for_start: Option<Window> = None;
        let mut vector_stopped = false;
        for len in 2..=max_len.min(facts.len() - start) {
            let seg = facts[start + len - 1];
            max_seg = max_seg.max(seg.bytes);
            sum_seg = match sum_seg.checked_add(seg.bytes) {
                Some(v) => v,
                None => break,
            };
            let slice = &facts[start..start + len];
            let bytes = window_bytes(slice, mutation_bytes)?;
            if bytes > byte_limit {
                break;
            }
            let other_bytes = sum_seg.saturating_sub(max_seg);
            let ratio_ok =
                other_bytes > 0 && u128::from(max_seg) <= ratio * u128::from(other_bytes);
            let can_incremental_absorb = len >= 3
                && slice.iter().any(|s| {
                    s.diskann
                        .is_some_and(|d| d.compatible_with_target && d.node_count > 0)
                });
            if !ratio_ok && !can_incremental_absorb {
                continue;
            }
            if !fits(slice)? {
                vector_stopped = true;
                break;
            }
            best_for_start = Some(Window { start, len, bytes });
        }
        if vector_stopped {
            *skipped += 1;
        }
        if let Some(window) = best_for_start
            && selected.as_ref().is_none_or(|current| {
                window.len > current.len
                    || (window.len == current.len && window.bytes < current.bytes)
            })
        {
            selected = Some(window);
        }
    }
    Ok(selected)
}

/// The smallest complete adjacent pair, across levels, within the hard input
/// limit and the vector build bound.
fn choose_crisis_pair(
    facts: &[SegmentFacts],
    mutation_bytes: u64,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    caps: WindowCaps,
    fits: &mut dyn FnMut(&[SegmentFacts]) -> Result<bool>,
    skipped: &mut usize,
    task: &RuntimeTaskContext,
) -> Result<Option<Window>> {
    let mut selected: Option<Window> = None;
    for start in 0..facts.len().saturating_sub(1) {
        checkpoint(task)?;
        let pair = &facts[start..start + 2];
        let bytes = window_bytes(pair, mutation_bytes)?;
        if bytes > policy.max_input_bytes.get().min(caps.bytes) {
            continue;
        }
        if !fits(pair)? {
            *skipped += 1;
            continue;
        }
        // Reduce descriptor fan-out with the least admitted rewrite IO.
        if selected
            .as_ref()
            .is_none_or(|current| bytes < current.bytes)
        {
            selected = Some(Window {
                start,
                len: 2,
                bytes,
            });
        }
    }
    Ok(selected)
}

fn candidate(
    reader: &SearchOutOfCoreReader,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    start: usize,
    len: usize,
    source_bytes: u64,
    #[cfg(feature = "vector-search")] incremental_base_offset: Option<usize>,
) -> Result<Selection> {
    let candidates = &reader.manifest.segments[start..start + len];
    let contains_segment = |id| candidates.iter().any(|segment| segment.segment_id == id);
    // A compacted artifact gets a new content-segment identity. Targets in
    // this range are absorbed; retain only entries targeting segments that
    // remain active outside the range and publish them as a new run.
    let contains_target = candidates
        .iter()
        .any(|segment| reader.visibility.has_target_segment(segment.segment_id));
    let source_level = candidates
        .iter()
        .fold(0, |level, segment| level.max(segment.level));
    let document_count = candidates.iter().try_fold(0usize, |total, segment| {
        total
            .checked_add(segment.document_count)
            .ok_or_else(|| HawDBError::Storage("search segment document count overflows".into()))
    })?;
    let logical_document_count = document_count
        .checked_sub(
            reader
                .visibility
                .retractions()
                .filter(|entry| contains_segment(entry.target_segment_id))
                .count(),
        )
        .ok_or_else(|| {
            HawDBError::Storage("search segment compaction visible count underflows".into())
        })?;
    let logical_documents_digest = reader
        .visibility
        .retractions()
        .filter(|entry| contains_segment(entry.target_segment_id))
        .fold(
            candidates.iter().fold(0u64, |digest, segment| {
                crate::lexical_projection::DocumentsDigest::combine(
                    digest,
                    segment.documents_digest,
                )
            }),
            |digest, entry| {
                crate::lexical_projection::DocumentsDigest::replace(
                    digest,
                    entry.retraction.documents_digest,
                    0,
                )
            },
        );
    let max_level = (policy.level_count.get() - 1).max(source_level);
    let target_level = source_level.saturating_add(1).min(max_level);
    Ok(Selection {
        start,
        end: start + len,
        first_segment_id: candidates[0].segment_id,
        last_segment_id: candidates[candidates.len() - 1].segment_id,
        target_level,
        document_count,
        logical_document_count,
        logical_documents_digest,
        rewrite_mutations: contains_target,
        source_bytes,
        #[cfg(feature = "vector-search")]
        incremental_base_offset,
    })
}

/// The `[first, last]` content segment IDs the policy selects for `options`,
/// and how many runs the vector bound shrank or skipped.
#[cfg(all(test, feature = "vector-search"))]
pub(super) fn selected_segment_ids(
    reader: &SearchOutOfCoreReader,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    options: &SearchOutOfCoreGenerationBuildOptions,
    task: &RuntimeTaskContext,
) -> Result<(Option<(u64, u64)>, usize)> {
    let inputs = VectorBuildInputs::of(options).within(task);
    let limit = VectorBuildLimit::resolve(reader, inputs)?;
    let mut skipped = 0;
    let window = inputs.window_cap(reader);
    let selected = select(reader, policy, limit.as_ref(), window, &mut skipped, task)?
        .map(|selection| (selection.first_segment_id, selection.last_segment_id));
    Ok((selected, skipped))
}

fn prepare_mutation_rewrite(
    reader: &SearchOutOfCoreReader,
    selection: &Selection,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<Option<CompactionMutationRewrite>> {
    if !selection.rewrite_mutations {
        return Ok(None);
    }
    // Selection also runs before QoS admission. Copy retained retractions only
    // during preparation, and keep their charge until the writer drops them.
    let candidates = &reader.manifest.segments[selection.start..selection.end];
    let retained_entries = || {
        reader.visibility.retractions().filter(|entry| {
            !candidates
                .iter()
                .any(|segment| segment.segment_id == entry.target_segment_id)
        })
    };
    let mut lease = memory.retained.reserve(0)?;
    let mut entries = Vec::new();
    reserve_capacity(&mut entries, retained_entries().count(), &mut lease)?;
    for entry in retained_entries() {
        checkpoint(task)?;
        lease.grow(checked_add(
            entry.document_id.len(),
            usize::try_from(entry.retraction.unique_terms.retained_bytes()?)
                .map_err(|_| HawDBError::Storage("retained mutation size exceeds usize".into()))?,
        )?)?;
        let owned = entry.clone();
        if owned.document_id.capacity() > entry.document_id.len() {
            return Err(HawDBError::Execution(
                "compaction mutation entries exceed admission".into(),
            ));
        }
        entries.push(owned);
    }
    entries.sort_unstable_by(|left, right| {
        left.document_id
            .cmp(&right.document_id)
            .then_with(|| left.target_segment_id.cmp(&right.target_segment_id))
    });
    let reopen_budget = crate::out_of_core::mutation_run::MutationRunBudget::new(
        reader.config.max_mutation_working_bytes.get(),
        usize::from(!entries.is_empty()),
        reader.manifest.segments.len() - (selection.end - selection.start) + 1,
    )?;
    Ok(Some(CompactionMutationRewrite {
        entries,
        analyzer_digest: crate::lexical_projection::analyzer_digest(reader.analyzer_lexicon()),
        max_run_bytes: reader.config.max_mutation_run_bytes.get(),
        reopen_budget,
        _memory: lease,
    }))
}

/// The byte length of every immutable artifact of one live segment: the
/// descriptor, payload, metadata payload, vector payload, layout, lexical
/// manifest, lexical projection artifact and vector index artifact.
fn segment_artifact_lengths(
    segment: &crate::out_of_core::SearchOutOfCoreSegmentManifest,
    lexical_artifact_bytes: u64,
) -> [u64; 8] {
    [
        segment.descriptor_len,
        segment.payload_len,
        segment.metadata_payload_len,
        segment.vector_payload_len,
        segment.layout_len,
        segment.lexical_manifest_len,
        lexical_artifact_bytes,
        segment.rabitq_artifact_len.unwrap_or_default(),
    ]
}

fn segment_bytes(
    segment: &crate::out_of_core::SearchOutOfCoreSegmentManifest,
    lexical_artifact_bytes: u64,
) -> Result<u64> {
    segment_artifact_lengths(segment, lexical_artifact_bytes)
        .into_iter()
        .try_fold(0u64, |total, bytes| {
            total
                .checked_add(bytes)
                .ok_or_else(|| HawDBError::Storage("search segment byte count overflows".into()))
        })
}

#[cfg(all(test, feature = "vector-search"))]
mod work_cap_tests {
    use super::*;

    /// One merge is capped by build work, not only by memory: the mapped bound
    /// alone would admit 556,902 vectors at d = 1024 and the default 128 MiB.
    #[test]
    fn merge_selection_is_capped_by_build_work_beside_the_memory_bound() {
        let backend = hawdb_core::VectorIndexBackend::default();
        let config = crate::vector_index::diskann_build_config(backend, 128 << 20).unwrap();
        let limit = VectorBuildLimit {
            dimension: 1024,
            metric: hawdb_core::VectorDistance::Cosine,
            config,
        };
        assert!(
            hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound_mapped(
                MAX_DISKANN_MERGE_VECTORS + 1,
                1024,
                config
            )
            .is_ok(),
            "the cap, not memory, must be what refuses this merge"
        );
        assert!(limit.fits(MAX_DISKANN_MERGE_VECTORS).unwrap());
        assert!(!limit.fits(MAX_DISKANN_MERGE_VECTORS + 1).unwrap());
        assert!(!limit.fits(556_902).unwrap());
    }

    #[test]
    fn incremental_merge_selection_enforces_delete_threshold_and_insert_cap() {
        let backend = hawdb_core::VectorIndexBackend::default();
        let config = crate::vector_index::diskann_build_config(backend, 128 << 20).unwrap();
        let limit = VectorBuildLimit {
            dimension: 1024,
            metric: hawdb_core::VectorDistance::Cosine,
            config,
        };
        let make_base = |live: usize| SegmentFacts {
            level: 1,
            bytes: 1_000_000,
            vectors: 100_000,
            has_target: live < 100_000,
            diskann: Some(DiskAnnSegmentFacts {
                node_count: 100_000,
                live_vectors: live,
                compatible_with_target: true,
            }),
        };
        let make_small = |vectors: usize| SegmentFacts {
            level: 0,
            bytes: 10_000,
            vectors,
            has_target: false,
            diskann: Some(DiskAnnSegmentFacts {
                node_count: vectors,
                live_vectors: vectors,
                compatible_with_target: true,
            }),
        };

        // 100K base + 1K small layer with 24,999 deleted (< 25%) -> incremental admitted.
        let under_threshold = [make_base(75_001), make_small(1_000)];
        assert_eq!(
            limit.select_incremental_base(&under_threshold).unwrap(),
            Some(0)
        );
        assert!(limit.fits_window(&under_threshold).unwrap());

        // 25,000 deleted (25%) -> falls back to MAX_DISKANN_MERGE_VECTORS and refuses
        // rather than silently rebuilding 100K on one thread.
        let at_threshold = [make_base(75_000), make_small(1_000)];
        assert_eq!(limit.select_incremental_base(&at_threshold).unwrap(), None);
        assert!(!limit.fits_window(&at_threshold).unwrap());

        // Insert count at cap (32,768) -> admitted; above cap (32,769) -> refused.
        let at_insert_cap = [
            make_base(100_000),
            make_small(MAX_DISKANN_INCREMENTAL_INSERT_VECTORS),
        ];
        assert_eq!(
            limit.select_incremental_base(&at_insert_cap).unwrap(),
            Some(0)
        );
        assert!(limit.fits_window(&at_insert_cap).unwrap());

        let over_insert_cap = [
            make_base(100_000),
            make_small(MAX_DISKANN_INCREMENTAL_INSERT_VECTORS + 1),
        ];
        assert_eq!(
            limit.select_incremental_base(&over_insert_cap).unwrap(),
            None
        );
        assert!(!limit.fits_window(&over_insert_cap).unwrap());
    }

    #[test]
    fn tiered_size_ratio_selects_interleaved_levels_without_waiting_for_crisis() {
        let policy = SearchOutOfCoreSegmentCompactionPolicy::default();
        let make = |level: u32, bytes: u64| SegmentFacts {
            level,
            bytes,
            vectors: 100,
            has_target: false,
            diskann: None,
        };
        let mb = 1024 * 1024;
        // Interleaved levels (< crisis_segment_count=16) so `choose_run` finds no
        // adjacent same-level window, while bounded size-ratio picks the middle run.
        let facts = [
            make(2, 10 * mb),
            make(0, mb),
            make(1, 2 * mb),
            make(0, mb),
            make(1, 2 * mb),
            make(0, mb),
            make(2, 10 * mb),
            make(0, mb),
        ];
        let mut skipped = 0;
        let window = choose(
            &facts,
            0,
            policy,
            WindowCaps::NONE,
            &mut |_| Ok(true),
            &mut skipped,
            &RuntimeTaskContext::default(),
        )
        .unwrap()
        .expect("tiered fallback should compact interleaved segments");
        assert!(
            window.len >= 4,
            "expected wide tiered window, got {window:?}"
        );

        // A giant base next to a single tiny segment must NOT trigger a rewrite
        // when no ratio-bounded window exists.
        let skewed = [
            make(3, 200 * mb),
            make(0, 50 * 1024),
            make(3, 200 * mb),
            make(1, 50 * 1024),
            make(3, 200 * mb),
            make(0, 50 * 1024),
            make(3, 200 * mb),
            make(1, 50 * 1024),
        ];
        let skewed_window = choose(
            &skewed,
            0,
            policy,
            WindowCaps::NONE,
            &mut |_| Ok(true),
            &mut skipped,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
        assert_eq!(skewed_window, None);
    }
}
