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

use super::*;
use crate::search::{
    SearchGenerationAdmission, SearchLexicalSourcePolicy, SearchLexicalTermPolicy,
    SearchOutOfCoreGenerationBuildOptions,
};
use crate::{RuntimeAdmissionCode, RuntimeAdmissionRefusal, RuntimeMemoryPressure};
use hawdb_core::time::Instant;
use std::num::NonZeroU64;

/// When the search projection's files are made durable (#27).
///
/// The graph's own write-ahead log keeps its durability setting either way;
/// this only concerns the derived projection files.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SearchProjectionDurability {
    /// Every publication syncs its files and directories (the default).
    #[default]
    PerPublish,
    /// Publications skip their file and directory syncs; the whole projection
    /// tree is synced at a checkpoint
    /// ([`EmbeddedStoreHandle::checkpoint_search_projection`], a clean close,
    /// or the unsynced limits of [`IncrementalSearchMaintenanceOptions`]),
    /// which also records the last durable generation. After a power loss the
    /// newest generations may be gone: recovery falls back to that last
    /// durable generation and the host catches it up from the graph change
    /// log instead of rebuilding the projection.
    AtCheckpoint,
}

/// How long a checkpoint queues for admission before it is refused.
const CHECKPOINT_ADMISSION_WAIT: std::time::Duration = std::time::Duration::from_millis(200);
/// Consecutive admission refusals after which the next checkpoint is admitted
/// in the Foreground pool.
pub const CHECKPOINT_STARVATION_REFUSALS: u64 = 3;
/// How long a clean-shutdown checkpoint waits for a full Foreground pool. The
/// pool is full only while other foreground work runs, which ends in
/// milliseconds to seconds; refusing at once would leave the whole unsynced
/// tail to the next open's replay. Bounded so a shutdown never hangs: after it
/// the refusal is returned and counted. Memory pressure is not waited on.
const SHUTDOWN_CHECKPOINT_FOREGROUND_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
/// Refusals a clean-shutdown checkpoint retries: another task holds or claims
/// the slot it needs (the request is an immediate Foreground one, so it can meet
/// a full Foreground pool, a full I/O, CPU or blocking pool, or an aged
/// Background waiter it contends with). All of them pass once that task ends.
/// `memory_pressure` and `memory_saturated` are not slot refusals and are never
/// retried.
const SHUTDOWN_CHECKPOINT_RETRY_CODES: [RuntimeAdmissionCode; 6] = [
    RuntimeAdmissionCode::ForegroundTaskSaturated,
    RuntimeAdmissionCode::IoSaturated,
    RuntimeAdmissionCode::QueuedAhead,
    RuntimeAdmissionCode::BackgroundTaskSaturated,
    RuntimeAdmissionCode::CpuSaturated,
    RuntimeAdmissionCode::BlockingTaskSaturated,
];
const SHUTDOWN_CHECKPOINT_RETRY_INTERVAL: std::time::Duration =
    std::time::Duration::from_millis(20);

/// Admission refusal codes that mean another task holds or claims the capacity
/// a checkpoint needs: a held slot, or another Background waiter selected ahead
/// of it in the queue (`queued_ahead`, which is what a queued call returns when
/// its wait ends while the slot is contended). `memory_pressure` is
/// deliberately not one of them (Foreground admission would bypass it), and
/// neither is `memory_saturated`: the shared memory budget is the same for both
/// pools, so a Foreground request would be refused for the same reason and only
/// compete with queries. `foreground_task_saturated` is not a Background
/// refusal.
const CHECKPOINT_STARVATION_CODES: [RuntimeAdmissionCode; 5] = [
    RuntimeAdmissionCode::IoSaturated,
    RuntimeAdmissionCode::QueuedAhead,
    RuntimeAdmissionCode::BackgroundTaskSaturated,
    RuntimeAdmissionCode::CpuSaturated,
    RuntimeAdmissionCode::BlockingTaskSaturated,
];

/// What one [`EmbeddedStoreHandle::checkpoint_search_projection`] made durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SearchProjectionCheckpoint {
    /// Files and directories synced.
    pub files: u64,
    pub directories: u64,
    /// Publications and file bytes whose syncs were deferred until now.
    pub publications: u64,
    pub bytes: u64,
}

/// The deferred-sync state of a projection opened with
/// [`SearchProjectionDurability::AtCheckpoint`], owned by that projection (so
/// by one store handle): the scope deregisters, and a clean drop makes the
/// tree durable, when the handle closes.
#[derive(Debug)]
pub(super) struct DeferredProjectionSync {
    root: PathBuf,
    pub(super) scope: hawdb_storage::durability::DeferredSyncScope,
    max_publications: u64,
    max_bytes: u64,
    /// The graph commit epoch the last durable generation covers (read before
    /// the sync, so never newer than what was synced). The change log keeps
    /// only a bounded window of epochs; a checkpoint is forced well before that
    /// window can slide past this epoch, so a power loss can always be caught
    /// up from the last durable generation instead of rebuilt.
    pub(super) synced_epoch: std::sync::atomic::AtomicU64,
    /// Whether `synced_epoch` is a real source epoch of the durable
    /// generation (usable to catch up from the change log) or only the
    /// graph's epoch at the checkpoint of a projection without one.
    synced_epoch_known: std::sync::atomic::AtomicBool,
    /// The generation of the last durable selector plus one (0: none yet).
    synced_generation_plus_one: std::sync::atomic::AtomicU64,
    /// The unsynced limits were reached during a publication: the next entry
    /// point runs the checkpoint before taking any store lock.
    inline_requested: std::sync::atomic::AtomicBool,
    /// Checkpoints refused by admission since the last one that was admitted
    /// (a host retrying every second would otherwise never know the Background
    /// pool starves it).
    consecutive_admission_refusals: std::sync::atomic::AtomicU64,
    /// Clean-shutdown checkpoints refused for good (after the bounded
    /// Foreground wait, or by Critical memory pressure). Never reset: a host
    /// that does not retire repair work on a refused shutdown reads it to see
    /// that the next open has to replay.
    shutdown_refusals: std::sync::atomic::AtomicU64,
    last_error: std::sync::Mutex<Option<String>>,
}

impl DeferredProjectionSync {
    pub(super) fn register(
        root: &Path,
        options: &IncrementalSearchMaintenanceOptions,
    ) -> Result<Option<Arc<Self>>> {
        if options.projection_durability != SearchProjectionDurability::AtCheckpoint {
            return Ok(None);
        }
        // A root another handle already defers, or one that cannot be resolved,
        // is a caller or precondition refusal, not store damage: a typed
        // semantic error (hosts map `Storage` to a poisoned runtime).
        let scope =
            hawdb_storage::durability::DeferredSyncScope::register(root).map_err(|error| {
                HawDBError::Semantic(format!(
                    "search projection deferred sync cannot cover {}: {error}",
                    root.display()
                ))
            })?;
        Ok(Some(Arc::new(Self {
            root: root.to_path_buf(),
            scope,
            max_publications: options.max_unsynced_publications.get(),
            max_bytes: options.max_unsynced_bytes.get(),
            synced_epoch: std::sync::atomic::AtomicU64::new(0),
            synced_epoch_known: std::sync::atomic::AtomicBool::new(false),
            synced_generation_plus_one: std::sync::atomic::AtomicU64::new(0),
            inline_requested: std::sync::atomic::AtomicBool::new(false),
            consecutive_admission_refusals: std::sync::atomic::AtomicU64::new(0),
            shutdown_refusals: std::sync::atomic::AtomicU64::new(0),
            last_error: std::sync::Mutex::new(None),
        })))
    }

    pub(super) fn checkpoint(
        &self,
        covered_epoch: Option<(u64, bool)>,
    ) -> Result<SearchProjectionCheckpoint> {
        let result =
            crate::search::projection_recovery::sync_projection_checkpoint(&self.root, &self.scope);
        let mut last = self
            .last_error
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        match result {
            Ok(report) => {
                *last = None;
                if let Some((epoch, known)) = covered_epoch {
                    self.synced_epoch
                        .store(epoch, std::sync::atomic::Ordering::Release);
                    self.synced_epoch_known
                        .store(known, std::sync::atomic::Ordering::Release);
                }
                if let Some(generation) = report.synced_generation {
                    self.synced_generation_plus_one.store(
                        generation.saturating_add(1),
                        std::sync::atomic::Ordering::Release,
                    );
                }
                Ok(SearchProjectionCheckpoint {
                    files: report.files,
                    directories: report.directories,
                    publications: report.publications,
                    bytes: report.bytes,
                })
            }
            Err(error) => {
                *last = Some(error.to_string());
                Err(error)
            }
        }
    }

    /// The unsynced limits are reached, or the graph change log is about to
    /// slide past the last durable epoch: a checkpoint is due.
    ///
    /// The change log keeps the epochs `(resume_floor, graph_commit_epoch]`
    /// and trims its oldest entries by an entry count and a byte bound. A
    /// checkpoint is due when the durable epoch is no longer in the newer half
    /// of what the log retains (so a trim by either bound is still far from
    /// it), and, while nothing was trimmed yet, when the graph has advanced
    /// half the entry window past it.
    pub(super) fn over_limit(
        &self,
        graph_commit_epoch: u64,
        resume_floor: u64,
        change_log_entries: Option<usize>,
    ) -> bool {
        let (publications, bytes) = self.scope.pending();
        if publications >= self.max_publications || bytes >= self.max_bytes {
            return true;
        }
        let synced = self.synced_epoch.load(std::sync::atomic::Ordering::Acquire);
        if resume_floor > 0 {
            let retained = graph_commit_epoch.saturating_sub(resume_floor);
            if synced < resume_floor.saturating_add(retained / 2) {
                return true;
            }
        }
        change_log_entries.is_some_and(|window| {
            graph_commit_epoch.saturating_sub(synced) >= (window as u64 / 2).max(1)
        })
    }
}

impl Drop for DeferredProjectionSync {
    fn drop(&mut self) {
        // A clean close makes the projection durable. Best effort: a busy
        // lease or an I/O error leaves the last checkpoint as the durable
        // generation, which recovery falls back to.
        if self.scope.pending() != (0, 0) {
            let _ = self.checkpoint(None);
        }
    }
}

/// Opt-in bounded in-memory batching of incremental search-projection delta
/// publications when [`SearchProjectionDurability::AtCheckpoint`] is enabled
/// (#2418).
///
/// Disabled by default (`IncrementalSearchMaintenanceOptions::batch_publish`
/// is `None`). Configuring `Some(...)` together with
/// [`SearchProjectionDurability::PerPublish`] is rejected explicitly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchProjectionBatchPublishOptions {
    /// Maximum buffered delta operation count before automatically flushing a
    /// new search generation (default `64`).
    pub max_pending_operations: std::num::NonZeroUsize,
    /// Maximum estimated in-memory pending overlay bytes accounted to
    /// `RuntimeGovernor` before automatically flushing (default `4 MiB`).
    pub max_pending_bytes: NonZeroU64,
    /// Maximum age of the oldest pending write before the next write flushes
    /// synchronously (default `100 ms`; no background threads).
    pub max_pending_age: std::time::Duration,
}

impl Default for SearchProjectionBatchPublishOptions {
    fn default() -> Self {
        Self {
            max_pending_operations: std::num::NonZeroUsize::new(64).unwrap(),
            max_pending_bytes: NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            max_pending_age: std::time::Duration::from_millis(100),
        }
    }
}

impl SearchProjectionBatchPublishOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_pending_operations(mut self, operations: std::num::NonZeroUsize) -> Self {
        self.max_pending_operations = operations;
        self
    }

    pub fn with_max_pending_bytes(mut self, bytes: NonZeroU64) -> Self {
        self.max_pending_bytes = bytes;
        self
    }

    pub fn with_max_pending_age(mut self, age: std::time::Duration) -> Self {
        self.max_pending_age = age;
        self
    }
}

#[derive(Default)]
pub(super) struct PendingSearchDeltaBatch {
    pub(super) overlay: crate::search::SearchOutOfCoreDeltaOverlay,
    pub(super) operation_count: usize,
    pub(super) oldest_write_at: Option<std::time::Instant>,
    pub(super) memory_leases: Vec<hawdb_qos::RuntimeRetainedMemory>,
    pub(super) leased_bytes: u64,
}

impl std::fmt::Debug for PendingSearchDeltaBatch {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PendingSearchDeltaBatch")
            .field("operation_count", &self.operation_count)
            .field("resident_bytes", &self.overlay.resident_bytes())
            .field("live_count", &self.overlay.live_count())
            .field("leased_bytes", &self.leased_bytes)
            .finish()
    }
}

impl PendingSearchDeltaBatch {
    pub(super) fn is_empty(&self) -> bool {
        self.operation_count == 0 && self.overlay.is_empty()
    }

    pub(super) fn should_flush(
        &self,
        options: &SearchProjectionBatchPublishOptions,
        now: std::time::Instant,
    ) -> bool {
        if self.is_empty() {
            return false;
        }
        self.operation_count >= options.max_pending_operations.get()
            || u64::try_from(self.overlay.resident_bytes()).unwrap_or(u64::MAX)
                >= options.max_pending_bytes.get()
            || self.oldest_write_at.is_some_and(|oldest| {
                now.saturating_duration_since(oldest) >= options.max_pending_age
            })
    }
}

/// Explicit development maintenance for an already bootstrapped projection.
/// This mode does not certify production serving or authorize storage cutover.
///
/// `#[non_exhaustive]`: build it with [`Default`] and the `with_*` methods (or
/// assign fields of a default value); a later field no longer breaks hosts.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncrementalSearchMaintenanceOptions {
    pub reader_config: SearchOutOfCoreConfig,
    pub build_options: SearchOutOfCoreGenerationBuildOptions,
    pub working_memory_bytes: NonZeroU64,
    /// Default [`SearchProjectionDurability::PerPublish`].
    pub projection_durability: SearchProjectionDurability,
    /// With `AtCheckpoint`: the next publication runs a checkpoint inline once
    /// this many publications are unsynced (default 256), so a host that
    /// rarely checkpoints cannot accumulate unsynced work without bound.
    pub max_unsynced_publications: NonZeroU64,
    /// With `AtCheckpoint`: the same for the total size of unsynced files
    /// (default 64 MiB).
    pub max_unsynced_bytes: NonZeroU64,
    /// Opt-in bounded in-memory batching of incremental delta publications
    /// (default `None`, preserving per-call generation publication). Only valid
    /// when `projection_durability == SearchProjectionDurability::AtCheckpoint`.
    pub batch_publish: Option<SearchProjectionBatchPublishOptions>,
    /// Lexical term admission and oversized-term policy for incremental
    /// builds, compactions, rebuilds, and queries.
    ///
    /// Defaults to [`SearchLexicalTermPolicy::default()`] with
    /// [`SearchLexicalOversizedTermPolicy::Skip`].
    pub lexical_term_policy: SearchLexicalTermPolicy,
}

impl Default for IncrementalSearchMaintenanceOptions {
    fn default() -> Self {
        Self {
            reader_config: SearchOutOfCoreConfig::default(),
            build_options: SearchOutOfCoreGenerationBuildOptions::default(),
            working_memory_bytes: NonZeroU64::new(256 * 1024 * 1024).unwrap(),
            projection_durability: SearchProjectionDurability::PerPublish,
            max_unsynced_publications: NonZeroU64::new(256).unwrap(),
            max_unsynced_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            batch_publish: None,
            lexical_term_policy: default_embedded_lexical_term_policy(),
        }
    }
}

impl IncrementalSearchMaintenanceOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_reader_config(mut self, reader_config: SearchOutOfCoreConfig) -> Self {
        self.reader_config = reader_config;
        self
    }

    pub fn with_build_options(
        mut self,
        build_options: SearchOutOfCoreGenerationBuildOptions,
    ) -> Self {
        self.build_options = build_options;
        self
    }

    pub fn with_working_memory_bytes(mut self, working_memory_bytes: NonZeroU64) -> Self {
        self.working_memory_bytes = working_memory_bytes;
        self
    }

    /// When the projection's files are made durable (default
    /// [`SearchProjectionDurability::PerPublish`]).
    pub fn with_projection_durability(mut self, durability: SearchProjectionDurability) -> Self {
        self.projection_durability = durability;
        self
    }

    /// With `AtCheckpoint`: the unsynced publication count and byte total at
    /// which the next publication runs a checkpoint inline.
    pub fn with_unsynced_limits(mut self, publications: NonZeroU64, bytes: NonZeroU64) -> Self {
        self.max_unsynced_publications = publications;
        self.max_unsynced_bytes = bytes;
        self
    }

    /// Enables opt-in bounded in-memory delta batching (`#2418`, requires
    /// [`SearchProjectionDurability::AtCheckpoint`]).
    pub fn with_batch_publish(mut self, options: SearchProjectionBatchPublishOptions) -> Self {
        self.batch_publish = Some(options);
        self
    }

    /// Configures the vector quantization mode for incremental search writes.
    pub fn with_vector_quantization(mut self, mode: crate::SearchVectorQuantizationMode) -> Self {
        self.build_options.vector_quantization = mode;
        self
    }

    /// Configures the lexical term admission and oversized-term policy.
    pub fn with_lexical_term_policy(mut self, policy: SearchLexicalTermPolicy) -> Self {
        self.lexical_term_policy = policy;
        self
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.batch_publish.is_some()
            && self.projection_durability != SearchProjectionDurability::AtCheckpoint
        {
            return Err(HawDBError::Semantic(
                "IncrementalSearchMaintenanceOptions.batch_publish requires SearchProjectionDurability::AtCheckpoint"
                    .into(),
            ));
        }
        if self.build_options.source_graph_commit_epoch.is_some()
            || self
                .build_options
                .import_source_graph_commit_epoch
                .is_some()
        {
            return Err(HawDBError::Semantic(
                "incremental maintenance epochs come from the active projection and unified changefeed".into(),
            ));
        }
        Ok(())
    }
}

/// Admission for an explicit search projection maintenance call (a delta
/// publication or a catch-up) that may queue for runtime capacity.
///
/// The resource pool is `Background` unless the caller explicitly selects
/// [`SearchMaintenancePriority::Foreground`] with [`Self::foreground`] for
/// work a user is waiting on. Task contexts still never promote background
/// maintenance: only this explicit field selects the Foreground pool. The
/// request reserves the search working memory (`working_memory_bytes`,
/// 256 MiB by default, or the larger blocking-operator budget) plus the
/// estimated input bytes, one CPU slot and one I/O slot.
///
/// - `wait`: what admission does when the pool is short. The default,
///   [`RuntimeAdmissionWait::Refuse`], refuses at once with a retryable
///   `RuntimeAdmissionRefused` (the behaviour of the entry points without
///   this argument). A plain refusing caller also yields with `queued_ahead`
///   to any queued waiter, so it rarely gets in while other maintenance
///   queues. Pass a wait window at least as long as the longest single
///   Background hold (an automatic checkpoint, a compaction or another
///   delta) so the call queues FIFO behind it instead of being refused.
/// - `deadline` and `cancellation`: bound the whole call. Stopping while
///   queued returns `RuntimeTaskStopped` and applies nothing; the store lock
///   wait honours them too.
///
/// The queue rank always matches the pool: the governor never ranks a request
/// above its pool, so waiters for this call queue FIFO with other work of the
/// same priority.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct SearchMaintenanceAdmission {
    /// The admission pool and queue rank the call uses; `Background` by
    /// default (see [`SearchMaintenancePriority`]).
    pub priority: SearchMaintenancePriority,
    pub wait: RuntimeAdmissionWait,
    pub deadline: Option<Instant>,
    pub cancellation: Option<hawdb_core::RuntimeCancellationToken>,
}

/// The admission pool a search maintenance call runs in.
///
/// `Background` (the default) is for work nobody is waiting on, such as
/// replay and compaction: it yields to Foreground work and, under sustained
/// Foreground load, can be starved. `Foreground` is for work a user is waiting
/// on, for example the search projection update that follows a user write: it
/// queues in the Foreground pool, first in first out with other Foreground
/// requests, so it makes progress under read load. Choose `Foreground` only
/// for work that is bounded and user-triggered; it competes with user reads for
/// the same slots and memory. Like Background maintenance it is still refused
/// (retryably, `memory_pressure`) under Critical memory pressure, because it
/// reserves the search working memory (256 MiB by default); the pressure is
/// checked before queueing and again once admitted. A catch-up holds one
/// Foreground slot, the store write lock and that reservation for all its
/// batches, so a Foreground catch-up with more than
/// [`SearchMaintenanceAdmission::MAX_FOREGROUND_CATCH_UP_BATCHES`] batches is
/// refused with `HawDBError::Semantic`.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SearchMaintenancePriority {
    #[default]
    Background,
    Foreground,
}

impl SearchMaintenancePriority {
    pub(super) fn work_priority(self) -> RuntimeWorkPriority {
        match self {
            Self::Background => RuntimeWorkPriority::Background,
            Self::Foreground => RuntimeWorkPriority::Foreground,
        }
    }
}

impl Default for SearchMaintenanceAdmission {
    fn default() -> Self {
        Self {
            priority: SearchMaintenancePriority::Background,
            wait: RuntimeAdmissionWait::Refuse,
            deadline: None,
            cancellation: None,
        }
    }
}

impl SearchMaintenanceAdmission {
    /// Refuses at once when capacity is short, like the plain entry points.
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs the call in the Foreground pool, for work a user is waiting on.
    pub fn foreground(self) -> Self {
        self.with_priority(SearchMaintenancePriority::Foreground)
    }

    pub fn with_priority(mut self, priority: SearchMaintenancePriority) -> Self {
        self.priority = priority;
        self
    }

    /// Waits up to `timeout` (from now) in the admission queue.
    pub fn with_wait(self, timeout: std::time::Duration) -> Self {
        let wait = Instant::now()
            .checked_add(timeout)
            .map_or(RuntimeAdmissionWait::Unbounded, RuntimeAdmissionWait::Until);
        self.with_wait_policy(wait)
    }

    pub fn with_wait_policy(mut self, wait: RuntimeAdmissionWait) -> Self {
        self.wait = wait;
        self
    }

    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    pub fn with_cancellation(mut self, cancellation: hawdb_core::RuntimeCancellationToken) -> Self {
        self.cancellation = Some(cancellation);
        self
    }

    /// The most batches one catch-up call may run in the Foreground pool.
    /// One permit covers the whole call, so a Foreground catch-up holds a
    /// Foreground slot, the store write lock and the working-memory
    /// reservation for every batch. A Foreground call asking for more is
    /// refused with `HawDBError::Semantic` before anything is admitted (a
    /// catch-up that cannot cover the backlog is refused as a prefix anyway,
    /// so cutting the batches would only turn into that error later); replay a
    /// long backlog with a Background admission.
    pub const MAX_FOREGROUND_CATCH_UP_BATCHES: usize = 4;

    /// Checks `max_batches` against this admission's pool.
    pub(super) fn check_catch_up_batches(&self, max_batches: usize) -> Result<()> {
        if self.priority == SearchMaintenancePriority::Foreground
            && max_batches > Self::MAX_FOREGROUND_CATCH_UP_BATCHES
        {
            return Err(HawDBError::Semantic(format!(
                "a Foreground search catch-up runs at most {} batches per call (asked for {max_batches}); replay a long backlog with a Background admission",
                Self::MAX_FOREGROUND_CATCH_UP_BATCHES
            )));
        }
        Ok(())
    }

    /// The task context the admission and the maintenance run under. Its
    /// admission priority and queue rank follow [`Self::priority`].
    pub(super) fn task_context(&self) -> RuntimeTaskContext {
        let priority = self.priority.work_priority();
        RuntimeTaskContext::new(self.cancellation.clone().unwrap_or_default(), self.deadline)
            .with_admission_priority(priority)
            .with_admission_queue_priority(priority)
            .with_admission_wait_policy(self.wait)
    }
}

impl EmbeddedStoreOpenOptions {
    /// Selects explicit development maintenance, retaining the configured paths.
    /// Opening requires a complete existing generation; it never recreates an
    /// absent or damaged search projection as an empty index.
    pub fn with_incremental_search_maintenance(
        mut self,
        options: IncrementalSearchMaintenanceOptions,
    ) -> Self {
        self.search_projection_open_mode =
            SearchProjectionOpenMode::IncrementalMaintenance(Box::new(options));
        self
    }
}

pub(super) struct PreflightedIncrementalSearchMigration {
    path: PathBuf,
    options: IncrementalSearchMaintenanceOptions,
    migration: crate::search::__startup_migration_internal::StartupSearchStorageMigration,
}

impl PreflightedIncrementalSearchMigration {
    pub(super) fn execute(
        mut self,
    ) -> Result<(
        OutOfCoreSearchProjection,
        crate::SearchStorageMigrationReport,
    )> {
        let (reader, report) = self.migration.execute()?;
        self.options.build_options.vector_quantization = reader.vector_quantization();
        self.options.build_options.analyzer_lexicon = reader.analyzer_lexicon().clone();
        let deferred_sync = DeferredProjectionSync::register(&self.path, &self.options)?;
        if let Some(sync) = &deferred_sync {
            // The migrated generation is the durable baseline (see
            // `open_incremental`).
            sync.checkpoint(
                reader
                    .source_graph_commit_epoch()
                    .map(|epoch| (epoch, true)),
            )?;
        }
        Ok((
            OutOfCoreSearchProjection {
                reader: Arc::new(reader),
                pending_overlay: None,
                deferred_sync,
                maintenance: Some((self.path, self.options)),
                pending_batch: None,
            },
            report,
        ))
    }
}

impl OutOfCoreSearchProjection {
    /// Preflights an opt-in pre-ready startup storage format migration without
    /// mutating disk, tying exclusive cross-process reader and publication
    /// ownership to the opening database's writable directory lease and
    /// verified `.search_projection.graph_binding` before any schema or format
    /// mutation commits.
    ///
    /// Startup migration runs before readiness and does not impose a host
    /// governor memory reservation or `working_memory_bytes` ceiling; streaming,
    /// batching, and lexical spilling keep peak working memory low while
    /// allowing larger allocations when needed to complete the upgrade.
    pub(super) fn preflight_incremental_with_storage_migration(
        path: &Path,
        options: IncrementalSearchMaintenanceOptions,
        migration: &crate::SearchStorageMigrationOptions,
        graph: &EmbeddedGraph,
    ) -> Result<PreflightedIncrementalSearchMigration> {
        options.validate()?;
        let graph_lease = graph.database().exclusive_directory_lease()?;
        let ownership =
            crate::search::__startup_migration_internal::StartupMigrationOwnership::from_database_lease(
                &graph_lease,
            )?;
        let preflighted =
            crate::search::__startup_migration_internal::preflight_startup_storage_migration_with_term_policy(
                path,
                options.reader_config.clone(),
                options.build_options.analyzer_lexicon.clone(),
                options.lexical_term_policy,
                SearchLexicalSourcePolicy::new(
                    options.build_options.lexical_max_document_source_bytes,
                )?
                .with_max_document_tokens(options.build_options.lexical_max_document_tokens),
                migration,
                ownership,
            )?;
        Ok(PreflightedIncrementalSearchMigration {
            path: path.to_path_buf(),
            options,
            migration: preflighted,
        })
    }

    pub(super) fn open_incremental(
        path: &Path,
        options: IncrementalSearchMaintenanceOptions,
    ) -> Result<Self> {
        Self::open_incremental_with_expected_quantization(path, options, None)
    }

    pub(super) fn open_incremental_with_expected_quantization(
        path: &Path,
        mut options: IncrementalSearchMaintenanceOptions,
        expected_quantization: Option<crate::SearchVectorQuantizationMode>,
    ) -> Result<Self> {
        options.validate()?;
        let reader = SearchOutOfCoreReader::open_with_lexical_policies(
            path,
            options.reader_config.clone(),
            options.build_options.analyzer_lexicon.clone(),
            options.lexical_term_policy,
            SearchLexicalSourcePolicy::new(
                options.build_options.lexical_max_document_source_bytes,
            )?
            .with_max_document_tokens(options.build_options.lexical_max_document_tokens),
        )?;
        let actual_quantization = reader.vector_quantization();
        let configured_quantization = expected_quantization.or_else(|| {
            (!options.build_options.vector_quantization.is_default())
                .then_some(options.build_options.vector_quantization)
        });
        if let Some(requested) = configured_quantization
            && requested != actual_quantization
        {
            return Err(HawDBError::Semantic(format!(
                "opened search projection uses vector quantization mode {actual_quantization:?}, but {requested:?} was configured without authorized startup migration"
            )));
        }
        options.build_options.vector_quantization = actual_quantization;
        let deferred_sync = DeferredProjectionSync::register(path, &options)?;
        if let Some(sync) = &deferred_sync {
            // The opened generation is the baseline: make it durable and record
            // it as the synced selector now, so a power loss before the first
            // checkpoint still has a durable fallback and a synced selector
            // that forces full verification.
            let baseline = reader.source_graph_commit_epoch();
            sync.checkpoint(baseline.map(|epoch| (epoch, true)))?;
        }
        Ok(Self {
            reader: Arc::new(reader),
            pending_overlay: None,
            deferred_sync,
            maintenance: Some((path.to_path_buf(), options)),
            pending_batch: None,
        })
    }

    pub(super) fn batch_publish_options(&self) -> Option<&SearchProjectionBatchPublishOptions> {
        self.maintenance
            .as_ref()
            .and_then(|(_, options)| options.batch_publish.as_ref())
    }

    pub(super) fn has_pending_batch(&self) -> bool {
        self.pending_batch
            .as_ref()
            .is_some_and(|batch| !batch.is_empty())
    }

    fn refresh_reader(&mut self) -> Result<crate::search::SearchOutOfCoreRefreshReport> {
        self.maintenance.as_ref().ok_or_else(|| {
            HawDBError::Semantic("qualified out-of-core search is not a maintenance target".into())
        })?;
        #[cfg(test)]
        if let Some(error) = super::search_refresh_health::refresh_fault::take() {
            return Err(error);
        }
        SearchOutOfCoreReader::refresh_shared(&mut self.reader)
    }
}

impl EmbeddedStore {
    /// Asks for the inline checkpoint once the unsynced limits of a projection
    /// that defers its syncs are reached. The tree sync itself must not run
    /// while this publication holds the store's write lock (queries would wait
    /// for the fsyncs), so it only raises a flag: the next maintenance entry
    /// point of the handle runs the checkpoint before it takes any lock (see
    /// [`EmbeddedStoreHandle::run_requested_search_projection_checkpoint`]).
    pub(super) fn checkpoint_search_projection_if_over_limit(&self) {
        let Some(projection) = self.out_of_core_search_projection() else {
            return;
        };
        let Some(sync) = projection.deferred_sync.as_ref() else {
            return;
        };
        let database = self.graph.database();
        let Ok(status) = database.search_projection_changefeed_status() else {
            return;
        };
        let window = database.config().max_search_projection_change_log_entries;
        if sync.over_limit(
            status.graph_commit_epoch,
            status.resume_floor_commit_epoch,
            window,
        ) {
            sync.inline_requested
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    /// The epoch a checkpoint taken now covers: the on-disk published
    /// projection's source epoch (never un-flushed in-memory `pending_overlay`
    /// batches), else the graph's (flagged unknown, so it is never offered as a
    /// catch-up start).
    pub(super) fn covered_search_epoch(&self) -> Option<(u64, bool)> {
        let projection = self.out_of_core_search_projection()?;
        match projection.reader.source_graph_commit_epoch() {
            Some(epoch) => Some((epoch, true)),
            None => self
                .graph
                .database()
                .search_projection_changefeed_status()
                .ok()
                .map(|status| (status.graph_commit_epoch, false)),
        }
    }
}

impl Drop for OutOfCoreSearchProjection {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        let Some((_, options)) = self.maintenance.as_ref() else {
            return;
        };
        let Some(mut batch) = self.pending_batch.take() else {
            return;
        };
        if batch.is_empty() {
            return;
        }
        self.pending_overlay = None;
        if let Ok(delta) = batch.overlay.to_search_projection_delta(Some(&self.reader)) {
            if !delta.upserts.is_empty() || !delta.deletes.is_empty() {
                if self
                    .reader
                    .publish_delta_for_shutdown(delta, options.build_options.clone())
                    .is_ok()
                {
                    let _ = SearchOutOfCoreReader::refresh_shared(&mut self.reader);
                }
            } else if let Some(target) = delta.source_graph_commit_epoch
                && Some(target) > self.reader.source_graph_commit_epoch()
                && self
                    .reader
                    .advance_source_graph_commit_epoch(target)
                    .is_ok()
            {
                let _ = SearchOutOfCoreReader::refresh_shared(&mut self.reader);
            }
        }
        batch.memory_leases.clear();
        if let Some(sync) = self.deferred_sync.take()
            && sync.scope.pending() != (0, 0)
        {
            let _ = sync.checkpoint(
                self.reader
                    .source_graph_commit_epoch()
                    .map(|epoch| (epoch, true)),
            );
        }
    }
}

impl EmbeddedStoreHandle {
    /// Publishes any buffered in-memory search projection deltas (#2418) to a
    /// new out-of-core generation on disk and atomically swaps readers. Returns
    /// `Ok(None)` when no pending deltas are buffered.
    pub fn flush_search_projection(&self) -> Result<Option<SearchProjectionDeltaReport>> {
        self.flush_search_projection_with_admission(&SearchMaintenanceAdmission::default())
    }

    /// [`Self::flush_search_projection`] with explicit [`SearchMaintenanceAdmission`].
    pub fn flush_search_projection_with_admission(
        &self,
        admission: &SearchMaintenanceAdmission,
    ) -> Result<Option<SearchProjectionDeltaReport>> {
        let task = admission.task_context();
        self.flush_search_projection_with_task(admission.priority.work_priority(), &task)
    }

    /// Reads any pending batch resident size from the lock-free published snapshot
    /// (`published_read`) without contending on the store's `read_store()` lock
    /// or bypassing caller deadlines when `write_store()` is held.
    pub(super) fn pending_search_overlay_bytes(&self) -> Result<Option<usize>> {
        if !self.batch_publish_enabled {
            return Ok(None);
        }
        let published = self.lock_published_read()?;
        Ok(published
            .as_ref()
            .and_then(|entry| match entry.search_projection.as_ref() {
                Some(PublishedSearchProjection::OutOfCore(projection)) => projection
                    .pending_overlay
                    .as_deref()
                    .filter(|overlay| !overlay.is_empty())
                    .map(crate::search::SearchOutOfCoreDeltaOverlay::resident_bytes),
                _ => None,
            }))
    }

    pub(super) fn flush_search_projection_with_task(
        &self,
        priority: RuntimeWorkPriority,
        task: &RuntimeTaskContext,
    ) -> Result<Option<SearchProjectionDeltaReport>> {
        let Some(estimated_bytes) = self.pending_search_overlay_bytes()? else {
            return Ok(None);
        };
        let (maintenance, mut store) = self.admit_and_write_store_for_maintenance(
            priority,
            estimated_bytes,
            task,
            "search_delta",
        )?;
        store.flush_incremental_search_with_permit(maintenance.permit(), task)
    }

    /// Makes the search projection durable up to now and records its active
    /// generation as the last durable one (#27).
    ///
    /// With [`SearchProjectionDurability::AtCheckpoint`] the projection's files
    /// and directories are synced here instead of by every publication: all
    /// files, then all directories, then the active selector is recorded
    /// (`SYNCED_SELECTOR_FILE`) and the root synced. Call it periodically and
    /// before a clean close; the unsynced limits of
    /// [`IncrementalSearchMaintenanceOptions`] run it inline when a host does
    /// not. With `PerPublish` (the default) it does nothing and returns zeros.
    /// It takes the publication lease: a publication in flight makes it fail
    /// with the usual retryable busy error and nothing is recorded.
    pub fn checkpoint_search_projection(&self) -> Result<SearchProjectionCheckpoint> {
        self.checkpoint_search_projection_admitted(false)
    }

    /// The checkpoint, admitted in the Foreground pool from the start when
    /// `foreground` is set (a clean shutdown must not wait for the Background
    /// pool), or once the projection is starved.
    pub(super) fn checkpoint_search_projection_admitted(
        &self,
        foreground: bool,
    ) -> Result<SearchProjectionCheckpoint> {
        if self.pending_search_overlay_bytes()?.is_some() {
            let admission = if foreground {
                SearchMaintenanceAdmission::new().foreground()
            } else {
                SearchMaintenanceAdmission::new()
            };
            self.flush_search_projection_with_admission(&admission)?;
        }
        let (sync, covered_epoch) = {
            let store = self.read_store()?;
            (
                store
                    .out_of_core_search_projection()
                    .and_then(|projection| projection.deferred_sync.clone()),
                store.covered_search_epoch(),
            )
        };
        let Some(sync) = sync else {
            return Ok(SearchProjectionCheckpoint::default());
        };
        self.read_store()?
            .ensure_out_of_core_search_projection_capacity("search_projection_checkpoint", 0)?;
        // A checkpoint queues briefly for the Background pool, and after
        // `CHECKPOINT_STARVATION_REFUSALS` refusals in a row it is admitted in
        // the Foreground pool: on a device with a Background I/O depth of one
        // (a FUSE mount, some cloud disks) another Background task can hold the
        // only slot for as long as it runs, and a deferred projection that
        // never checkpoints never retires a repair entry.
        let starved = foreground
            || sync
                .consecutive_admission_refusals
                .load(std::sync::atomic::Ordering::Acquire)
                >= CHECKPOINT_STARVATION_REFUSALS;
        let priority = if starved {
            RuntimeWorkPriority::Foreground
        } else {
            RuntimeWorkPriority::Background
        };
        // The wait is for the Background attempts only. A queued Foreground
        // waiter does not pass a Background waiter selected ahead of it (and
        // would come back `queued_ahead` again), whereas an immediate
        // Foreground-ranked request is blocked only by a waiter it contends
        // with (`contends_with_waiter`): Foreground I/O is not the Background
        // waiter's I/O, whether or not that waiter has aged. So the escalated
        // attempt does not queue.
        let mut task = RuntimeTaskContext::default()
            .with_admission_priority(priority)
            .with_admission_queue_priority(priority);
        if !starved {
            task = task.with_admission_wait(CHECKPOINT_ADMISSION_WAIT);
        }
        // The escalated request must not get through a Critical pressure that
        // always refused it as Background work (the same guard as #2391's
        // Foreground search maintenance): checked before queueing and again
        // once the permit is held. Not counted as starvation.
        let governor = self.read_store()?.graph.runtime_governor().clone();
        let critical = || {
            priority == RuntimeWorkPriority::Foreground
                && governor.snapshot().resources.memory.pressure == RuntimeMemoryPressure::Critical
        };
        let critical_refusal = || {
            HawDBError::RuntimeAdmissionRefused(
                RuntimeAdmissionRefusal::new("memory_pressure", 1, 0, true)
                    .with_context("foreground search checkpoint under critical memory pressure"),
            )
        };
        if critical() {
            return Err(critical_refusal());
        }
        let permit = match self.admit_typed_maintenance_context(priority, 64 << 10, 1, &task) {
            Ok(permit) => permit,
            Err(error) => {
                // Only a held slot counts as starvation. Memory pressure is
                // not: Foreground admission does not apply the Critical
                // refusal, so escalating on it would bypass it. It neither
                // counts nor resets.
                if matches!(
                    &error,
                    HawDBError::RuntimeAdmissionRefused(refusal)
                        if CHECKPOINT_STARVATION_CODES
                            .iter()
                            .any(|code| code.as_str() == refusal.code)
                ) {
                    sync.consecutive_admission_refusals
                        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                }
                return Err(error);
            }
        };
        if critical() {
            drop(permit);
            return Err(critical_refusal());
        }
        let _permit = permit;
        sync.consecutive_admission_refusals
            .store(0, std::sync::atomic::Ordering::Release);
        sync.checkpoint(covered_epoch)
    }

    /// Runs the checkpoint a publication asked for (its unsynced limits were
    /// reached) before the caller takes any store lock or admission, so the
    /// whole-tree fsync never blocks queries behind the store's write lock.
    /// A failure is recorded (see [`Self::search_projection_unsynced`]) and
    /// retried by the next entry point; it never fails the caller's work.
    pub(super) fn run_requested_search_projection_checkpoint(&self) {
        let requested = self.read_store().ok().and_then(|store| {
            store
                .out_of_core_search_projection()
                .and_then(|projection| projection.deferred_sync.clone())
                .filter(|sync| {
                    sync.inline_requested
                        .swap(false, std::sync::atomic::Ordering::AcqRel)
                })
        });
        if requested.is_some() {
            let _ = self.checkpoint_search_projection();
        }
    }

    /// The clean-shutdown checkpoint: Foreground from the start, retried for up
    /// to [`SHUTDOWN_CHECKPOINT_FOREGROUND_WAIT`] on a slot-saturation refusal
    /// (see `SHUTDOWN_CHECKPOINT_RETRY_CODES`). Any other refusal (Critical
    /// memory pressure included) is returned at once. **Blocks the calling
    /// thread for up to 5 s** (polling sleep): call it off an async executor
    /// thread (`spawn_blocking`). A final refusal is counted (see
    /// [`Self::search_projection_shutdown_checkpoint_refusals`]) and recorded as
    /// the projection's last error; the caller must then not retire anything
    /// that only the projection can replay.
    fn checkpoint_search_projection_for_shutdown(&self) -> Result<SearchProjectionCheckpoint> {
        let deadline = std::time::Instant::now() + SHUTDOWN_CHECKPOINT_FOREGROUND_WAIT;
        loop {
            match self.checkpoint_search_projection_admitted(true) {
                Err(HawDBError::RuntimeAdmissionRefused(refusal))
                    if SHUTDOWN_CHECKPOINT_RETRY_CODES
                        .iter()
                        .any(|code| code.as_str() == refusal.code)
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(SHUTDOWN_CHECKPOINT_RETRY_INTERVAL);
                }
                Err(error) => {
                    if matches!(error, HawDBError::RuntimeAdmissionRefused(_))
                        && let Ok(store) = self.read_store()
                        && let Some(sync) = store
                            .out_of_core_search_projection()
                            .and_then(|projection| projection.deferred_sync.as_ref())
                    {
                        sync.shutdown_refusals
                            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        *sync
                            .last_error
                            .lock()
                            .unwrap_or_else(|poison| poison.into_inner()) =
                            Some(format!("shutdown checkpoint refused: {error}"));
                    }
                    return Err(error);
                }
                Ok(checkpoint) => return Ok(checkpoint),
            }
        }
    }

    /// Clean-shutdown checkpoints that admission refused for good since the
    /// store opened (never reset), `None` for a projection that syncs per
    /// publication. Non-zero means the last shutdown did not make the projection
    /// durable: the host must keep every repair entry for the next open. Only
    /// admission refusals are counted: a host must treat **any** `Err` from
    /// [`Self::mark_search_projection_clean_shutdown`] (a tree-sync failure
    /// included) as "retire nothing".
    pub fn search_projection_shutdown_checkpoint_refusals(&self) -> Result<Option<u64>> {
        let store = self.read_store()?;
        Ok(store
            .out_of_core_search_projection()
            .and_then(|projection| projection.deferred_sync.as_ref())
            .map(|sync| {
                sync.shutdown_refusals
                    .load(std::sync::atomic::Ordering::Acquire)
            }))
    }

    /// Checkpoints the projection and then records a clean shutdown (see
    /// [`mark_clean_shutdown`](crate::search::projection_recovery::mark_clean_shutdown)).
    /// For a projection that defers its syncs the marker is written only after
    /// the checkpoint succeeded; on a checkpoint failure nothing is marked and
    /// the next open verifies every artifact. The bare `mark_clean_shutdown`
    /// refuses while publications are unsynced.
    pub fn mark_search_projection_clean_shutdown(&self) -> Result<()> {
        self.checkpoint_search_projection_for_shutdown()?;
        let root = {
            let store = self.read_store()?;
            store
                .out_of_core_search_projection()
                .and_then(|projection| projection.maintenance.as_ref())
                .map(|(root, _)| root.clone())
        };
        if let Some(root) = root {
            crate::search::projection_recovery::mark_clean_shutdown(root).map_err(|error| {
                HawDBError::Semantic(format!(
                    "the search projection could not be marked as cleanly shut down: {error}"
                ))
            })?;
        }
        Ok(())
    }

    /// How many checkpoints in a row admission refused, `None` for a
    /// projection that syncs per publication. From
    /// [`CHECKPOINT_STARVATION_REFUSALS`] on, the next checkpoint is admitted
    /// in the Foreground pool; the count returns to zero once one is admitted.
    pub fn search_projection_checkpoint_admission_refusals(&self) -> Result<Option<u64>> {
        let store = self.read_store()?;
        Ok(store
            .out_of_core_search_projection()
            .and_then(|projection| projection.deferred_sync.as_ref())
            .map(|sync| {
                sync.consecutive_admission_refusals
                    .load(std::sync::atomic::Ordering::Acquire)
            }))
    }

    /// Publications and file bytes whose syncs a projection opened with
    /// `AtCheckpoint` deferred since its last checkpoint, and the error of the
    /// last failed checkpoint (cleared by the next success). `None` for a
    /// projection that syncs per publication.
    pub fn search_projection_unsynced(&self) -> Result<Option<(u64, u64, Option<String>)>> {
        let store = self.read_store()?;
        Ok(store
            .out_of_core_search_projection()
            .and_then(|projection| projection.deferred_sync.as_ref())
            .map(|sync| {
                let (publications, bytes) = sync.scope.pending();
                let error = sync
                    .last_error
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .clone();
                (publications, bytes, error)
            }))
    }

    /// The source epoch of the last durable generation, usable as a catch-up
    /// start, for a projection that defers its syncs; `None` for a projection
    /// that syncs per publication or has no source epoch. The graph change log
    /// keeps a bounded window of epochs, and a checkpoint runs before that
    /// window can slide past this epoch.
    pub fn search_projection_synced_epoch(&self) -> Result<Option<u64>> {
        let store = self.read_store()?;
        Ok(store
            .out_of_core_search_projection()
            .and_then(|projection| projection.deferred_sync.as_ref())
            .and_then(|sync| {
                sync.synced_epoch_known
                    .load(std::sync::atomic::Ordering::Acquire)
                    .then(|| sync.synced_epoch.load(std::sync::atomic::Ordering::Acquire))
            }))
    }

    /// The generation the search projection serves now. Every on-disk publication
    /// (delta, catch-up batch, compaction) that has returned is covered by it,
    /// so a host that reads it after its own on-disk publication returns holds a
    /// serial at or above that publication's (a concurrent publication can
    /// only raise it, which only delays whatever is gated on it).
    ///
    /// Note: when [`SearchProjectionBatchPublishOptions`] (`batch_publish`) is
    /// enabled, writes staged in the in-memory pending overlay do not advance
    /// this on-disk generation until the batch is flushed, and an observed
    /// generation captured while a batch is pending remains at the pre-flush
    /// generation even after the batch flushes to a newer unsynced generation.
    /// Hosts retiring durability repair entries must gate retirement on
    /// [`Self::search_projection_can_retire_generation`] rather than comparing
    /// `search_projection_synced_generation()` against a previously captured
    /// `search_projection_generation()` alone.
    ///
    /// Generations are only comparable within one open of the store: after a
    /// power loss the projection falls back to a durable generation and the next
    /// publications are numbered from there again, so a generation lost with
    /// the unsynced tail is issued a second time. Work still waiting for a
    /// checkpoint when the host opens the store must be replayed and given a
    /// new generation, never compared with this run's. `None` without an
    /// out-of-core projection.
    pub fn search_projection_generation(&self) -> Result<Option<u64>> {
        let store = self.read_store()?;
        Ok(store
            .out_of_core_search_projection()
            .map(|projection| projection.reader.generation()))
    }

    /// Returns `true` when `batch_publish` currently holds unflushed search
    /// projection deltas in volatile RAM that have not yet been published to
    /// an on-disk generation.
    pub fn search_projection_has_unflushed_batch(&self) -> Result<bool> {
        let store = self.read_store()?;
        Ok(store.has_pending_search_delta_batch())
    }

    /// Returns `true` when every write up through `observed_generation` is
    /// power-loss durable and no volatile `batch_publish` overlay delta remains
    /// unflushed. When `batch_publish` is enabled, an `observed_generation`
    /// captured while a batch was pending remains at the pre-flush generation
    /// even after flush advances the on-disk generation, so retirement also
    /// requires the current on-disk generation to be synced before returning
    /// `true`. Hosts using `AtCheckpoint` (with or without `batch_publish`)
    /// should gate external repair-entry retirement on this check.
    pub fn search_projection_can_retire_generation(
        &self,
        observed_generation: u64,
    ) -> Result<bool> {
        let store = self.read_store()?;
        let Some(projection) = store.out_of_core_search_projection() else {
            return Ok(false);
        };
        if projection.has_pending_batch() {
            return Ok(false);
        }
        let current_generation = projection.reader.generation();
        let synced = match projection.deferred_sync.as_ref() {
            None => Some(current_generation),
            Some(sync) => sync
                .synced_generation_plus_one
                .load(std::sync::atomic::Ordering::Acquire)
                .checked_sub(1),
        };
        let required_generation = if projection
            .maintenance
            .as_ref()
            .is_some_and(|(_, opts)| opts.batch_publish.is_some())
        {
            observed_generation.max(current_generation)
        } else {
            observed_generation
        };
        Ok(synced.is_some_and(|generation| generation >= required_generation))
    }

    /// The newest generation that survives a power loss: with
    /// [`SearchProjectionDurability::AtCheckpoint`] the generation of the last
    /// successful checkpoint (or of the generation opened, before the first
    /// one); with `PerPublish` the generation served now, because every
    /// publication is durable when it returns. A host that keeps work only
    /// the projection can replay (for example a repair entry for a document the
    /// graph change log does not carry) must not retire it until this is at or
    /// above [`Self::search_projection_generation`] read after the
    /// publication, within the same open of the store (see
    /// [`Self::search_projection_generation`]). `None` without an out-of-core
    /// projection, or before any generation is durable.
    pub fn search_projection_synced_generation(&self) -> Result<Option<u64>> {
        let store = self.read_store()?;
        let Some(projection) = store.out_of_core_search_projection() else {
            return Ok(None);
        };
        Ok(match projection.deferred_sync.as_ref() {
            None => Some(projection.reader.generation()),
            Some(sync) => sync
                .synced_generation_plus_one
                .load(std::sync::atomic::Ordering::Acquire)
                .checked_sub(1),
        })
    }

    /// Attempts one bounded compaction on the host's background worker.
    /// Large artifact reads run without holding the store's write lock. Queries
    /// keep their pinned generation, and a concurrent publisher makes the
    /// compaction fail its generation check instead of replacing newer data.
    ///
    /// # Admission and memory
    ///
    /// After pinning the reader (below), the call admits one Background
    /// Maintenance permit of `max(blocking_operator_bytes, working_memory_bytes)`
    /// under the task's admission policy, holding no store lock. With the default `RuntimeAdmissionWait::Refuse`, a
    /// governor without that memory refuses at once with a retryable
    /// `RuntimeAdmissionRefused` before anything is selected or built. The
    /// build then charges every significant buffer, including the complete
    /// DiskANN construction bound, to a ledger capped at `working_memory_bytes`
    /// and refuses with `ResourceBudgetExceeded` rather than growing past it.
    /// The build runs under this permit (`SearchGenerationAdmission::from_permit`),
    /// so the compaction's own generation cleanup reclaims the superseded
    /// generations (#2098).
    ///
    /// # Store lock
    ///
    /// The store write lock is taken twice, only around reader refreshes: at
    /// the start, to attach the durable head (a no-op when unchanged), pin the
    /// store's immutable reader and read the maintenance configuration; and
    /// after publication, to attach the new generation. It is never held while
    /// admitting, selecting or building. Waiting for
    /// it honours the task: cancellation or the task deadline stops the wait
    /// with `RuntimeTaskStopped`. At the start nothing has been built yet. If
    /// the closing wait stops, the compaction's result is still returned: the
    /// merge does not change search results, and the store attaches the new
    /// generation at its next refresh (the next delta or compaction).
    ///
    /// # Selection
    ///
    /// Selection only picks a merge whose stored vectors fit the DiskANN
    /// build bound: `rabitq_build_memory_bytes` (128 MiB by default, capped by
    /// what `working_memory_bytes` leaves after `lexical_build_memory_bytes`),
    /// the backend's degree and beam, and the projection's dimension. A wider
    /// run shrinks to a fitting prefix. When no run fits, the call returns `Ok`
    /// with stop reason
    /// `SearchOutOfCoreSegmentCompactionStopReason::NoEligibleSegments` and
    /// does no work. It is never refused for the vector build budget, so a
    /// periodic host does not loop on a refusal.
    /// `ScheduledSearchOutOfCoreSegmentCompactionReport::skipped_for_vector_budget`
    /// tells "nothing to merge" (0) from "blocked by the budget" (> 0).
    ///
    /// The database's local QoS scheduler admits the merge in slices no
    /// larger than its per-work, class and total background limits (#2155),
    /// so a merge with more source documents than the per-work limit still
    /// runs. A later slice deferred for more than 5 seconds fails the call
    /// with a retryable `RuntimeAdmissionRefused` and halves the next round's
    /// selection input, as a deadline stop does. The tenant budget in `hint`
    /// is checked against the whole merge. Every round that does not complete
    /// a merge, including one whose merges the vector build budget blocks,
    /// advances
    /// `ScheduledSearchOutOfCoreSegmentCompactionReport::consecutive_unfinished_rounds`;
    /// after a failed round read it with
    /// [`Self::search_compaction_unfinished_rounds`].
    pub fn compact_search_projection_segments_with_context(
        &self,
        policy: crate::search::SearchOutOfCoreSegmentCompactionPolicy,
        hint: hawdb_qos::BackgroundWorkHint,
        task: RuntimeTaskContext,
    ) -> Result<crate::search::ScheduledSearchOutOfCoreSegmentCompactionReport> {
        if self.pending_search_overlay_bytes()?.is_some() {
            self.flush_search_projection_with_task(RuntimeWorkPriority::Background, &task)?;
        }
        let (reader, options, scheduler, (governor, request)) = {
            let mut store = self.write_store_with_task(&task)?;
            store.graph.check_runtime_context(&task)?;
            store
                .ensure_out_of_core_search_projection_capacity("search_projection_compaction", 0)?;
            let options = store
                .out_of_core_search_projection()
                .and_then(|projection| projection.maintenance.as_ref())
                .map(|(_, options)| options.clone())
                .ok_or_else(|| {
                    HawDBError::Semantic(
                        "segment compaction requires incremental search maintenance".into(),
                    )
                })?;
            // Attach the durable head (a no-op when it is unchanged) and pin
            // the store's immutable snapshot instead of opening a second,
            // uncharged reader over every segment.
            store.refresh_incremental_search_reader()?;
            let reader = store
                .out_of_core_search_projection()
                .map(|projection| projection.reader.clone())
                .ok_or_else(|| {
                    HawDBError::Semantic("incremental search maintenance is not configured".into())
                })?;
            (
                reader,
                options,
                store.graph.database().local_qos_scheduler(),
                {
                    let (governor, request) =
                        store.search_maintenance_request(RuntimeWorkPriority::Background, 0);
                    (governor, request.with_label("search_compaction"))
                },
            )
            // The store lock is released here, before admission and build.
        };
        // Admit without holding the store guard, so a waiting caller never
        // blocks the writer whose permit it waits for.
        let admission =
            admit_search_projection_maintenance_request(&governor, request, &task, false)?;
        let permit = admission.permit();
        let slot = crate::search::HostAdmissionSlot::new(permit);
        let lock_task = task.clone();
        let compaction_memory =
            hawdb_core::RuntimeMemoryReservation::new(options.working_memory_bytes.get(), 0);
        let controller = std::sync::Arc::new(CompactionYieldController::new(
            governor,
            admission.into_work(),
            slot.clone(),
        ));
        let base_task = controller.task_context().unwrap_or_else(|| task.clone());
        let task_reservation = base_task
            .memory_reservation()
            .map_or(compaction_memory, |existing| {
                existing.intersect(compaction_memory)
            });
        let task = base_task
            .with_memory_reservation(task_reservation)
            .with_yield_controller(controller.clone());
        let result = SearchGenerationAdmission::compact_scheduled_background_segments_managed(
            slot,
            &reader,
            &scheduler,
            policy,
            hint,
            options.build_options,
            task,
        );
        drop(reader);
        controller.clear_slot();
        drop(controller);
        if result.as_ref().is_ok_and(|r| r.compaction().is_some()) {
            // Return freed glibc arena pages after compaction completes (#2579).
            hawdb_qos::maybe_trim_process_heap(true);
        }
        // Publication may have completed even if its response was lost. Refresh
        // on execution errors too; never infer rollback from an error alone.
        match self.write_store_with_task(&lock_task) {
            Ok(mut store) => store.refresh_incremental_search_reader()?,
            // A merge leaves search results unchanged; the next refresh
            // attaches it. Report what the compaction itself did.
            Err(HawDBError::RuntimeTaskStopped(_)) => {}
            Err(error) => return Err(error),
        }
        result
    }

    /// Consecutive scheduled compaction rounds of this store's incremental
    /// search projection that did not complete a merge (#2155), as
    /// `ScheduledSearchOutOfCoreSegmentCompactionReport::consecutive_unfinished_rounds`
    /// reports it. A failed round returns no report, so a host reads the
    /// count here. Zero after a completed merge or a round with nothing to
    /// merge, or before any round in this process. A round whose merges are
    /// all blocked by the vector build budget (`NoEligibleSegments` with a
    /// positive `skipped_for_vector_budget`) counts as unfinished. Read-only: it takes the
    /// store's read lock briefly and no admission.
    pub fn search_compaction_unfinished_rounds(&self) -> Result<u64> {
        let store = self.read_store()?;
        let root = store
            .out_of_core_search_projection()
            .and_then(|projection| projection.maintenance.as_ref())
            .map(|(root, _)| root)
            .ok_or_else(|| {
                HawDBError::Semantic("incremental search maintenance is not configured".into())
            })?;
        Ok(
            crate::search::SearchOutOfCoreGenerationWriter::consecutive_unfinished_compaction_rounds(
                root,
            ),
        )
    }

    /// The previous search projection generation this store still retains:
    /// whether it awaits the current generation's verification, and the bytes
    /// only it owns (`None` without incremental search maintenance).
    /// Read-only; no admission.
    pub fn search_projection_previous_retention(
        &self,
    ) -> Result<Option<crate::search::projection_recovery::PreviousRetention>> {
        let root = {
            let store = self.read_store()?;
            store
                .out_of_core_search_projection()
                .and_then(|projection| projection.maintenance.as_ref())
                .map(|(root, _)| root.clone())
        };
        root.map(crate::search::projection_recovery::previous_generation_retention)
            .transpose()
    }

    /// Fully verifies (sha256) the current search projection generation and,
    /// only if it passes, releases the previous generation and the files only
    /// it owns (see
    /// [`crate::search::projection_recovery::verify_current_and_reclaim_previous`]).
    /// Anything that is not a definitive pass keeps the previous generation.
    ///
    /// If the host never calls this, `.prev` is never reclaimed and is
    /// retained indefinitely: a host (e.g. Mem) should call it after a
    /// compaction or content publication. The engine does not schedule it.
    ///
    /// Admitted as `Background` maintenance (a foreground task can preempt
    /// it) without holding the store lock, and the hashing does not hold the
    /// publication lease: a concurrent publication proceeds, and the
    /// verification then reports `Kept(SelectorChanged)` and reclaims
    /// nothing. The lease is taken only for the final re-read and reclaim.
    pub fn verify_search_projection_and_reclaim_previous(
        &self,
    ) -> Result<crate::search::projection_recovery::PreviousReclaim> {
        self.verify_search_projection_and_reclaim_previous_with_context(
            RuntimeTaskContext::default(),
        )
    }

    /// [`Self::verify_search_projection_and_reclaim_previous`] under the
    /// caller's task context: its cancellation token and deadline stop the
    /// hashing between buffers (typed `RuntimeTaskStopped`, nothing changed).
    ///
    /// Admission asks for the governor's blocking-operator working memory
    /// plus the 64 KiB hash buffer and one I/O slot: the closure is read
    /// sequentially through one stream, so one slot is its real concurrency;
    /// its total byte volume is bounded only by cancellation points
    /// (about every MiB), not by admission.
    pub fn verify_search_projection_and_reclaim_previous_with_context(
        &self,
        task: RuntimeTaskContext,
    ) -> Result<crate::search::projection_recovery::PreviousReclaim> {
        let root = {
            let store = self.read_store()?;
            store
                .out_of_core_search_projection()
                .and_then(|projection| projection.maintenance.as_ref())
                .map(|(root, _)| root.clone())
                .ok_or_else(|| {
                    HawDBError::Semantic("incremental search maintenance is not configured".into())
                })?
        };
        let task = task
            .with_admission_priority(RuntimeWorkPriority::Background)
            .with_admission_queue_priority(RuntimeWorkPriority::Background);
        let _permit = self.admit_typed_maintenance_context(
            RuntimeWorkPriority::Background,
            64 << 10,
            1,
            &task,
        )?;
        crate::search::projection_recovery::verify_current_and_reclaim_previous_with_task(
            root, &task,
        )
    }

    /// The live segments of this store's out-of-core search projection
    /// (#2140), or `None` when the store has no out-of-core search projection.
    /// See [`EmbeddedStore::search_projection_segment_counts`].
    ///
    /// Read-only: it takes the store's read lock briefly and no runtime
    /// admission, so it stays readable while background maintenance holds
    /// its permit or the background slot.
    pub fn search_projection_segment_counts(
        &self,
    ) -> Result<Option<crate::search::SearchProjectionSegmentCounts>> {
        Ok(self.read_store()?.search_projection_segment_counts())
    }

    /// Admits search projection maintenance under the caller's admission
    /// policy, labelled for `active_background_tasks`. The store guard is
    /// released before admission, so a waiting caller never blocks the writer
    /// whose permit it waits for.
    pub(super) fn admit_search_projection_maintenance_labelled(
        &self,
        priority: RuntimeWorkPriority,
        input_bytes: usize,
        task_context: &RuntimeTaskContext,
        label: &'static str,
    ) -> Result<SearchProjectionMaintenanceAdmission> {
        self.run_requested_search_projection_checkpoint();
        let (governor, request) = {
            let store = self.read_store()?;
            store.search_maintenance_request(priority, input_bytes)
        };
        admit_search_projection_maintenance_request(
            &governor,
            request.with_label(label),
            task_context,
            true,
        )
    }
}

/// Admitted search maintenance execution permit together with its up-front
/// floor memory owner. Keeping `_work` alive for the full operation lets
/// post-admission working/retained charges draw on the reserved floor rather
/// than failing behind concurrent readers.
#[derive(Debug)]
pub(super) struct SearchProjectionMaintenanceAdmission {
    // Drop the execution permit before closing the maintenance work owner.
    permit: Option<std::sync::Arc<RuntimePermit>>,
    work: hawdb_qos::RuntimeMaintenanceWork,
}

impl SearchProjectionMaintenanceAdmission {
    pub(super) fn permit(&self) -> std::sync::Arc<RuntimePermit> {
        self.permit
            .as_ref()
            .map(std::sync::Arc::clone)
            .expect("search maintenance admission retains an active execution permit")
    }

    fn into_work(mut self) -> hawdb_qos::RuntimeMaintenanceWork {
        self.permit.take();
        self.work
    }
}

/// Opaque, `#[must_use]` token owning a pre-admitted search maintenance
/// governor permit, its task context (deadline/cancellation), the handle it
/// was admitted against, and the admitted input byte budget (#2148).
///
/// Dropping the permit releases the governor slot and working-memory floor
/// without applying any delta or catch-up.
#[must_use = "dropping a SearchMaintenancePermit releases the admitted slot"]
#[derive(Debug)]
pub struct SearchMaintenancePermit {
    owner: std::sync::Weak<crate::DatabasePublicationOwner<EmbeddedStore>>,
    maintenance: SearchProjectionMaintenanceAdmission,
    task: RuntimeTaskContext,
    priority: RuntimeWorkPriority,
    admitted_input_bytes: usize,
    label: &'static str,
}

impl SearchMaintenancePermit {
    pub(super) fn new(
        owner: &Arc<crate::DatabasePublicationOwner<EmbeddedStore>>,
        maintenance: SearchProjectionMaintenanceAdmission,
        task: RuntimeTaskContext,
        priority: RuntimeWorkPriority,
        admitted_input_bytes: usize,
        label: &'static str,
    ) -> Self {
        Self {
            owner: Arc::downgrade(owner),
            maintenance,
            task,
            priority,
            admitted_input_bytes,
            label,
        }
    }

    /// Input byte budget admitted when this permit was issued.
    pub fn admitted_input_bytes(&self) -> usize {
        self.admitted_input_bytes
    }

    /// Admission pool priority this permit holds.
    pub fn priority(&self) -> SearchMaintenancePriority {
        match self.priority {
            RuntimeWorkPriority::Foreground => SearchMaintenancePriority::Foreground,
            RuntimeWorkPriority::Background => SearchMaintenancePriority::Background,
        }
    }

    pub(super) fn task(&self) -> &RuntimeTaskContext {
        &self.task
    }

    pub(super) fn work_priority(&self) -> RuntimeWorkPriority {
        self.priority
    }

    pub(super) fn execution_permit(&self) -> Arc<RuntimePermit> {
        self.maintenance.permit()
    }

    pub(super) fn validate(
        &self,
        owner: &Arc<crate::DatabasePublicationOwner<EmbeddedStore>>,
        expected_label: &'static str,
        input_bytes: usize,
    ) -> Result<()> {
        if !std::sync::Weak::ptr_eq(&self.owner, &Arc::downgrade(owner)) {
            return Err(HawDBError::Semantic(
                "search maintenance permit belongs to a different EmbeddedStoreHandle".into(),
            ));
        }
        if self.label != expected_label {
            return Err(HawDBError::Semantic(format!(
                "search maintenance permit was admitted for '{}' and cannot be used for '{expected_label}'",
                self.label
            )));
        }
        if input_bytes > self.admitted_input_bytes {
            return Err(HawDBError::from(hawdb_core::ResourceBudgetError {
                resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "search_maintenance_permit".into(),
                memory_class: None,
                requested: u64::try_from(input_bytes).unwrap_or(u64::MAX),
                used: 0,
                budget: u64::try_from(self.admitted_input_bytes).unwrap_or(u64::MAX),
                budget_option: hawdb_core::ResourceBudgetOption::AdmitSearchProjectionMaintenanceInputBytes,
                message: format!(
                    "search maintenance input ({input_bytes} bytes) exceeds admitted permit budget ({} bytes)",
                    self.admitted_input_bytes
                ),
                retryable: false,
            }));
        }
        Ok(())
    }
}

const COMPACTION_YIELD_COOLDOWN: std::time::Duration = std::time::Duration::from_millis(25);

#[derive(Debug)]
struct CompactionYieldController {
    governor: RuntimeGovernor,
    work: std::sync::Mutex<hawdb_qos::RuntimeMaintenanceWork>,
    slot: crate::search::HostAdmissionSlot,
    origin: std::time::Instant,
    next_check_nanos: std::sync::atomic::AtomicU64,
    yields: std::sync::atomic::AtomicU64,
}

impl CompactionYieldController {
    fn new(
        governor: RuntimeGovernor,
        work: hawdb_qos::RuntimeMaintenanceWork,
        slot: crate::search::HostAdmissionSlot,
    ) -> Self {
        Self {
            governor,
            work: std::sync::Mutex::new(work),
            slot,
            origin: std::time::Instant::now(),
            next_check_nanos: std::sync::atomic::AtomicU64::new(0),
            yields: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn task_context(&self) -> Option<RuntimeTaskContext> {
        self.work
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .task_context()
            .cloned()
    }

    fn clear_slot(&self) {
        self.slot.clear();
    }
}

impl hawdb_core::RuntimeYieldController for CompactionYieldController {
    fn maybe_yield(&self) -> Result<()> {
        if !self.governor.has_queued_waiters() {
            return Ok(());
        }
        let now_nanos = u64::try_from(self.origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
        if now_nanos
            < self
                .next_check_nanos
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(());
        }
        let cooldown_nanos =
            u64::try_from(COMPACTION_YIELD_COOLDOWN.as_nanos()).unwrap_or(u64::MAX);
        let mut work = self
            .work
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let yielded = work
            .yield_if_queued_waiters_with(|| self.slot.clear(), |permit| self.slot.set(permit))
            .map_err(HawDBError::from)?;
        let after_nanos = u64::try_from(self.origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.next_check_nanos.store(
            after_nanos.saturating_add(cooldown_nanos),
            std::sync::atomic::Ordering::Release,
        );
        if yielded {
            self.yields
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }

    fn yield_count(&self) -> u64 {
        self.yields.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// How long a search-maintenance caller holding a permit waits for the store
/// write lock before releasing the permit so queued Background work (such as
/// the automatic checkpoint owner) can proceed (#2145).
pub(super) const MAINTENANCE_STORE_LOCK_WAIT: std::time::Duration =
    std::time::Duration::from_millis(75);

fn admit_search_projection_maintenance_request(
    governor: &RuntimeGovernor,
    request: RuntimeWorkRequest,
    task_context: &RuntimeTaskContext,
    check_foreground_critical: bool,
) -> Result<SearchProjectionMaintenanceAdmission> {
    let caller_foreground =
        check_foreground_critical && request.priority == RuntimeWorkPriority::Foreground;
    // Critical memory pressure refuses Background requests in the
    // governor. A search publication reserves the search working memory
    // (256 MiB by default), so selecting the Foreground pool must not
    // let it through a pressure that always refused it before: it is
    // refused the same retryable way, and the caller retries or repairs
    // later. The pressure is checked before queueing and again once the
    // permit is held (a call that queued while the pressure was normal
    // is refused if it turned Critical meanwhile; the permit is
    // released on the refusal).
    let critical = || {
        caller_foreground
            && governor.snapshot().resources.memory.pressure == RuntimeMemoryPressure::Critical
    };
    let refusal = || {
        HawDBError::RuntimeAdmissionRefused(
            RuntimeAdmissionRefusal::new("memory_pressure", 1, 0, true)
                .with_context("foreground search maintenance under critical memory pressure"),
        )
    };
    if critical() {
        return Err(refusal());
    }
    let fitted =
        request.fitted_to_memory_capacity(governor.snapshot().limits.memory_capacity_bytes);
    let request = super::handle::prioritized_request(fitted, task_context);
    let total_bytes = request.memory_bytes;
    let owner_memory_bytes = total_bytes.min(64 * 1024).min(total_bytes / 2);
    let floor_bytes = total_bytes.saturating_sub(owner_memory_bytes);
    let working_ceiling_bytes = floor_bytes.max(1);
    let wait = task_context.admission_wait();
    let work = governor
        .admit_incremental_maintenance_request_with_floor_waiting(
            request,
            owner_memory_bytes,
            floor_bytes,
            working_ceiling_bytes,
            task_context.clone(),
            wait,
        )
        .map_err(|error| {
            if wait == hawdb_core::RuntimeAdmissionWait::Refuse
                && let hawdb_qos::RuntimeAdmissionWaitError::Refused {
                    error: ref inner, ..
                } = error
                && inner.is_retryable()
            {
                governor.record_admission_wait(request, inner.code, 0);
            }
            HawDBError::from(error)
        })?;
    if critical() {
        drop(work);
        return Err(refusal());
    }
    let permit = work.execution_permit().ok_or_else(|| {
        HawDBError::Execution("search maintenance admission lacked an execution permit".into())
    })?;
    Ok(SearchProjectionMaintenanceAdmission {
        permit: Some(permit),
        work,
    })
}

impl EmbeddedStore {
    /// The live segments of this store's out-of-core search projection, read
    /// from the manifest of the reader the store currently serves (#2140), or
    /// `None` when the store has no out-of-core search projection.
    ///
    /// The served reader is the attached head: every delta, catch-up and
    /// compaction step refreshes it after publishing, but a generation
    /// published by another writer is not visible until the next refresh.
    /// Unlike counting `search_projection_segments.<N>.hawdb` files, this
    /// excludes retired generations that cleanup has not reclaimed yet.
    pub fn search_projection_segment_counts(
        &self,
    ) -> Option<crate::search::SearchProjectionSegmentCounts> {
        self.out_of_core_search_projection()
            .map(|projection| projection.reader.segment_counts())
    }

    /// The governor and the request that admit search projection maintenance:
    /// `max(blocking_operator_bytes, working_memory_bytes) + input_bytes`.
    fn search_maintenance_request(
        &self,
        priority: RuntimeWorkPriority,
        input_bytes: usize,
    ) -> (RuntimeGovernor, RuntimeWorkRequest) {
        let working = u64::try_from(
            self.graph
                .database()
                .config()
                .execution_memory
                .blocking_operator_bytes
                .get(),
        )
        .unwrap_or(u64::MAX)
        .max(self.incremental_search_memory_bytes());
        (
            self.graph.runtime_governor().clone(),
            RuntimeWorkRequest::new(priority, RuntimeWorkKind::Maintenance)
                .with_cpu_slots(1)
                .with_memory_bytes(
                    working.saturating_add(u64::try_from(input_bytes).unwrap_or(u64::MAX)),
                )
                .with_io_slots(1)
                .with_blocking(true),
        )
    }

    pub(super) fn refresh_incremental_search_reader(&mut self) -> Result<()> {
        let projection = self.out_of_core_search_projection_mut().ok_or_else(|| {
            HawDBError::Semantic("incremental search maintenance is not configured".into())
        })?;
        // A failed refresh leaves the old immutable reader intact, whatever
        // the cause (#2117). Keep serving it, with its native pins and
        // maintenance configuration, so the same handle can retry once the
        // cause is fixed; propagate the error rather than pretending the
        // durable head was attached, and report it in `runtime_status()`.
        let result = projection.refresh_reader().map(|_| ());
        // Every publication refreshes the reader before and after it: the
        // unsynced limits of a deferring projection are enforced here, so the
        // next publication runs the inline checkpoint at the latest.
        self.checkpoint_search_projection_if_over_limit();
        self.record_search_projection_refresh(result)
    }

    fn incremental_search_memory_bytes(&self) -> u64 {
        self.out_of_core_search_projection()
            .and_then(|projection| projection.maintenance.as_ref())
            .map_or(0, |(_, options)| options.working_memory_bytes.get())
    }

    pub(super) fn incremental_search_enabled(&self) -> bool {
        self.incremental_search_memory_bytes() != 0
    }

    pub(super) fn batch_publish_enabled(&self) -> bool {
        self.out_of_core_search_projection()
            .is_some_and(|projection| projection.batch_publish_options().is_some())
    }

    pub(super) fn has_pending_search_delta_batch(&self) -> bool {
        self.out_of_core_search_projection()
            .is_some_and(OutOfCoreSearchProjection::has_pending_batch)
    }

    pub(super) fn stage_incremental_search_delta(
        &mut self,
        delta: SearchProjectionDelta,
        priority: RuntimeWorkPriority,
        caller: &RuntimeTaskContext,
    ) -> Result<(SearchProjectionDeltaReport, bool)> {
        caller
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let governor = self.graph.runtime_governor().clone();
        if governor.snapshot().resources.memory.pressure == RuntimeMemoryPressure::Critical {
            return Err(HawDBError::RuntimeAdmissionRefused(
                RuntimeAdmissionRefusal::new("memory_pressure", 1, 0, true).with_context(
                    "staged search delta buffer refused under critical memory pressure",
                ),
            ));
        }
        if !self.has_pending_search_delta_batch() {
            self.refresh_incremental_search_reader()?;
        }
        let projection = self.out_of_core_search_projection_mut().ok_or_else(|| {
            HawDBError::Semantic("incremental search maintenance is not configured".into())
        })?;
        let batch_options = projection
            .maintenance
            .as_ref()
            .and_then(|(_, options)| options.batch_publish.as_ref())
            .cloned()
            .ok_or_else(|| {
                HawDBError::Semantic("search projection batch publish is not enabled".into())
            })?;
        let build_options = projection
            .maintenance
            .as_ref()
            .expect("batch publish implies maintenance")
            .1
            .build_options
            .clone();
        let before_document_count = projection
            .reader
            .effective_document_count(projection.pending_overlay.as_deref());
        let current_leased = projection
            .pending_batch
            .as_ref()
            .map_or(0, |batch| batch.leased_bytes);
        let mut staged_overlay = projection
            .pending_batch
            .as_ref()
            .map(|batch| batch.overlay.clone())
            .unwrap_or_default();
        let overlay_report =
            staged_overlay.validate_and_apply(delta, &projection.reader, &build_options, caller)?;
        let new_resident = u64::try_from(staged_overlay.resident_bytes()).unwrap_or(u64::MAX);
        let extra_bytes = new_resident.saturating_sub(current_leased);
        let extra_lease = if extra_bytes > 0 {
            Some(
                governor
                    .reserve_retained_memory(priority, extra_bytes)
                    .map_err(HawDBError::from)?,
            )
        } else {
            None
        };
        let batch = projection
            .pending_batch
            .get_or_insert_with(PendingSearchDeltaBatch::default);
        batch.overlay = staged_overlay;
        batch.operation_count = batch
            .operation_count
            .saturating_add(overlay_report.operation_count);
        batch
            .oldest_write_at
            .get_or_insert_with(std::time::Instant::now);
        if let Some(lease) = extra_lease {
            batch.memory_leases.push(lease);
            batch.leased_bytes = batch.leased_bytes.saturating_add(extra_bytes);
        }
        let after_document_count = projection
            .reader
            .effective_document_count(Some(&batch.overlay));
        let should_flush = batch.should_flush(&batch_options, std::time::Instant::now());
        projection.pending_overlay = Some(Arc::new(batch.overlay.clone()));
        let report = SearchProjectionDeltaReport {
            artifact_type: "search_projection".to_string(),
            name: "search_projection".to_string(),
            action: if overlay_report.deleted_documents > 0 {
                "buffered_delta_mutation"
            } else {
                "buffered_segment_append"
            }
            .to_string(),
            before_document_count,
            after_document_count,
            upserted_documents: overlay_report.upserted_documents,
            deleted_documents: overlay_report.deleted_documents,
            operation_count: overlay_report.operation_count,
            source_graph_commit_epoch_before: overlay_report.source_graph_commit_epoch_before,
            source_graph_commit_epoch_after: overlay_report.source_graph_commit_epoch_after,
            source_graph_commit_epoch_updated: overlay_report.source_graph_commit_epoch_updated,
            projection_cleanup: None,
        };
        Ok((report, should_flush))
    }

    pub(super) fn merge_flush_delta_report(
        report: &mut SearchProjectionDeltaReport,
        flush_report: SearchProjectionDeltaReport,
    ) {
        report.after_document_count = flush_report.after_document_count;
        report.source_graph_commit_epoch_after = flush_report.source_graph_commit_epoch_after;
        report.source_graph_commit_epoch_updated |= flush_report.source_graph_commit_epoch_updated;
        report.projection_cleanup = flush_report.projection_cleanup;
    }

    pub(super) fn apply_batched_search_projection_delta(
        &mut self,
        delta: SearchProjectionDelta,
    ) -> Result<SearchProjectionDeltaReport> {
        let task = RuntimeTaskContext::default();
        let (mut report, should_flush) =
            self.stage_incremental_search_delta(delta, RuntimeWorkPriority::Background, &task)?;
        if should_flush {
            let estimated_bytes = self
                .out_of_core_search_projection()
                .and_then(|projection| projection.pending_batch.as_ref())
                .map_or(0, |batch| batch.overlay.resident_bytes());
            let permit = self.admit_incremental_search_maintenance(
                estimated_bytes,
                "search_delta_batch_flush",
            )?;
            if let Some(flush_report) =
                self.flush_incremental_search_with_permit(std::sync::Arc::new(permit), &task)?
            {
                Self::merge_flush_delta_report(&mut report, flush_report);
            }
        }
        Ok(report)
    }

    pub(super) fn flush_incremental_search_with_permit(
        &mut self,
        permit: std::sync::Arc<RuntimePermit>,
        caller: &RuntimeTaskContext,
    ) -> Result<Option<SearchProjectionDeltaReport>> {
        if !self.has_pending_search_delta_batch() {
            return Ok(None);
        }
        self.refresh_incremental_search_reader()?;
        let delta = {
            let projection = self.out_of_core_search_projection().ok_or_else(|| {
                HawDBError::Semantic("incremental search maintenance is not configured".into())
            })?;
            let Some(batch) = projection.pending_batch.as_ref().filter(|b| !b.is_empty()) else {
                return Ok(None);
            };
            batch
                .overlay
                .to_search_projection_delta(Some(&projection.reader))?
        };
        if delta.upserts.is_empty() && delta.deletes.is_empty() {
            let (before_count, reader_epoch, generation) = {
                let projection = self.out_of_core_search_projection().ok_or_else(|| {
                    HawDBError::Semantic("incremental search maintenance is not configured".into())
                })?;
                (
                    projection.reader.document_count(),
                    projection.reader.source_graph_commit_epoch(),
                    projection.reader.generation(),
                )
            };
            let mut epoch_updated = false;
            if let Some(target) = delta.source_graph_commit_epoch
                && Some(target) > reader_epoch
            {
                self.ensure_out_of_core_search_projection_capacity(
                    "search_projection_epoch_advance",
                    0,
                )?;
                let advance_res = {
                    let projection = self.out_of_core_search_projection().unwrap();
                    projection.reader.advance_source_graph_commit_epoch(target)
                };
                self.refresh_incremental_search_reader()?;
                advance_res?;
                epoch_updated = true;
            }
            if let Some(projection) = self.out_of_core_search_projection_mut() {
                projection.pending_batch = None;
                projection.pending_overlay = None;
            }
            let _ = generation;
            return Ok(Some(SearchProjectionDeltaReport {
                artifact_type: "search_projection".to_string(),
                name: "search_projection".to_string(),
                action: "incremental_batch_coalesced_empty".to_string(),
                before_document_count: before_count,
                after_document_count: before_count,
                upserted_documents: 0,
                deleted_documents: 0,
                operation_count: 0,
                source_graph_commit_epoch_before: reader_epoch,
                source_graph_commit_epoch_after: delta.source_graph_commit_epoch.or(reader_epoch),
                source_graph_commit_epoch_updated: epoch_updated,
                projection_cleanup: None,
            }));
        }
        let report =
            self.apply_incremental_search_delta_inner(delta, permit.clone(), caller, false, None)?;
        if let Some(projection) = self.out_of_core_search_projection_mut() {
            projection.pending_batch = None;
            projection.pending_overlay = None;
        }
        self.maybe_micro_compact_incremental_search(permit, caller);
        Ok(Some(report))
    }

    /// `permit` must be the maintenance admission that covers this delta; it
    /// governs the build, the publication and its generation cleanup.
    pub(super) fn apply_incremental_search_delta(
        &mut self,
        delta: SearchProjectionDelta,
        permit: std::sync::Arc<RuntimePermit>,
        caller: &RuntimeTaskContext,
    ) -> Result<SearchProjectionDeltaReport> {
        self.apply_incremental_search_delta_with_estimate(delta, permit, caller, None)
    }

    pub(super) fn apply_incremental_search_delta_with_estimate(
        &mut self,
        delta: SearchProjectionDelta,
        permit: std::sync::Arc<RuntimePermit>,
        caller: &RuntimeTaskContext,
        estimated_bytes: Option<u64>,
    ) -> Result<SearchProjectionDeltaReport> {
        self.apply_incremental_search_delta_inner(delta, permit, caller, true, estimated_bytes)
    }

    fn apply_incremental_search_delta_inner(
        &mut self,
        delta: SearchProjectionDelta,
        permit: std::sync::Arc<RuntimePermit>,
        caller: &RuntimeTaskContext,
        micro_compact: bool,
        estimated_bytes: Option<u64>,
    ) -> Result<SearchProjectionDeltaReport> {
        self.ensure_out_of_core_search_projection_write_capacity(
            "search_projection_write",
            || {
                estimated_bytes.unwrap_or_else(|| {
                    u64::try_from(search_projection_delta_bytes(&delta)).unwrap_or(u64::MAX)
                })
            },
        )?;
        const MAX_COMPACTION_REBASE_RETRIES: usize = 4;
        for attempt in 0..=MAX_COMPACTION_REBASE_RETRIES {
            // A previous response may have been lost after publication. Re-read the
            // durable head before retrying instead of assuming that it rolled back.
            self.refresh_incremental_search_reader()?;
            let result = {
                let projection = self.out_of_core_search_projection_mut().ok_or_else(|| {
                    HawDBError::Semantic("incremental search maintenance is not configured".into())
                })?;
                let (_, options) = projection.maintenance.as_ref().ok_or_else(|| {
                    HawDBError::Semantic(
                        "qualified search cannot publish maintenance deltas".into(),
                    )
                })?;
                // The configured working memory caps the permit's reservation. Owning
                // the permit lets cleanup verify under it (#1755): a governor-bound
                // task without its permit forms no read admission, so every embedded
                // incremental publication used to refuse its generation cleanup.
                // The caller's deadline and cancellation bound the build; the plain
                // entry points pass a default context.
                let task = caller.clone().with_memory_reservation(
                    hawdb_core::RuntimeMemoryReservation::new(
                        options.working_memory_bytes.get(),
                        0,
                    ),
                );
                SearchGenerationAdmission::from_permit(permit.clone())
                    .prepare_update_with_context(
                        &projection.reader,
                        delta.clone(),
                        options.build_options.clone(),
                        task,
                    )?
                    .finish()
            };
            self.refresh_incremental_search_reader()?;
            match result {
                Ok((report, _, _)) => {
                    if micro_compact {
                        self.maybe_micro_compact_incremental_search(permit, caller);
                    }
                    // Release transient flush/mutation arena pages back to the OS (#2579).
                    hawdb_qos::maybe_trim_process_heap(false);
                    return Ok(report);
                }
                Err(HawDBError::TransactionConflict { ref key, .. })
                    if key == "search projection base changed"
                        && attempt < MAX_COMPACTION_REBASE_RETRIES =>
                {
                    // Background compaction published a new manifest generation
                    // between refresh and commit under write_store exclusion;
                    // refresh to the compacted head and rebuild the delta (#2379).
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("compaction rebase retry loop always returns")
    }

    /// Best-effort bounded L0/L1 micro-compaction after burst incremental
    /// writes. Keeps live segment count, manifest size, and directory file
    /// count bounded even when external periodic compaction (`autotick`) is
    /// disabled, while never touching large base segments (`level_zero_target_bytes`
    /// = 2 MiB, `max_input_bytes` = 8 MiB) and never failing an already
    /// committed delta if compaction is cancelled, busy, or budget-limited.
    fn maybe_micro_compact_incremental_search(
        &mut self,
        permit: std::sync::Arc<RuntimePermit>,
        caller: &RuntimeTaskContext,
    ) {
        const BURST_LEVEL_WATERMARK: usize = 8;
        if !self.out_of_core_search_projection_is_healthy() {
            return;
        }
        const MICRO_COMPACT_MAX_MERGE_SEGMENTS: usize = 16;
        const MICRO_COMPACT_LEVEL_COUNT: u32 = 3;
        const MICRO_COMPACT_L0_TARGET_BYTES: u64 = 2 * 1024 * 1024;
        const MICRO_COMPACT_MAX_INPUT_BYTES: u64 = 8 * 1024 * 1024;
        const MICRO_COMPACT_LEVEL_SIZE_RATIO: u64 = 4;
        const MICRO_COMPACT_CRISIS_THRESHOLD: usize = 1024;
        const MAX_ROUNDS_PER_DELTA: usize = 2;

        let Ok(policy) = crate::search::SearchOutOfCoreSegmentCompactionPolicy::new(
            std::num::NonZeroUsize::new(BURST_LEVEL_WATERMARK).unwrap(),
            NonZeroU64::new(MICRO_COMPACT_MAX_INPUT_BYTES).unwrap(),
        )
        .and_then(|policy| {
            policy.with_level_zero_target_bytes(
                NonZeroU64::new(MICRO_COMPACT_L0_TARGET_BYTES).unwrap(),
            )
        })
        .and_then(|policy| {
            policy.with_level_size_ratio(NonZeroU64::new(MICRO_COMPACT_LEVEL_SIZE_RATIO).unwrap())
        })
        .and_then(|policy| {
            policy.with_max_merge_segments(
                std::num::NonZeroUsize::new(MICRO_COMPACT_MAX_MERGE_SEGMENTS).unwrap(),
            )
        })
        .map(|policy| {
            policy
                .with_level_count(std::num::NonZeroU32::new(MICRO_COMPACT_LEVEL_COUNT).unwrap())
                .with_crisis_segment_count(
                    std::num::NonZeroUsize::new(MICRO_COMPACT_CRISIS_THRESHOLD).unwrap(),
                )
        }) else {
            return;
        };

        for _ in 0..MAX_ROUNDS_PER_DELTA {
            if caller.checkpoint().is_err() {
                return;
            }
            let Some((reader, options)) =
                self.out_of_core_search_projection().and_then(|projection| {
                    let (_, options) = projection.maintenance.as_ref()?;
                    let counts = projection.reader.segment_counts();
                    let l0 = counts.segments_by_level().get(&0).copied().unwrap_or(0);
                    let l1 = counts.segments_by_level().get(&1).copied().unwrap_or(0);
                    (l0 >= BURST_LEVEL_WATERMARK || l1 >= BURST_LEVEL_WATERMARK)
                        .then(|| (projection.reader.clone(), options.clone()))
                })
            else {
                return;
            };
            let task =
                caller
                    .clone()
                    .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(
                        options.working_memory_bytes.get(),
                        0,
                    ));
            let compacted = SearchGenerationAdmission::from_permit(permit.clone())
                .compact_segments_with_context(&reader, policy, options.build_options, task);
            drop(reader);
            // Publication may have committed even if an error followed; refresh
            // best-effort so the served reader stays aligned with disk.
            let _ = self.refresh_incremental_search_reader();
            match compacted {
                Ok(Some(_)) => {
                    hawdb_qos::maybe_trim_process_heap(true);
                }
                Ok(None) | Err(_) => return,
            }
        }
    }

    pub(super) fn catch_up_incremental_search_with_batch_hydrator<F>(
        &mut self,
        max_changes: usize,
        max_projection: usize,
        max_batches: usize,
        mut hydrator: F,
        permit: std::sync::Arc<RuntimePermit>,
        caller: &RuntimeTaskContext,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        if max_changes == 0 || max_projection == 0 || max_batches == 0 {
            return Err(HawDBError::Semantic(
                "incremental catch-up requires nonzero change, projection and batch limits".into(),
            ));
        }
        if self.has_pending_search_delta_batch() {
            self.flush_incremental_search_with_permit(permit.clone(), caller)?;
        }
        self.refresh_incremental_search_reader()?;
        let projection = self.out_of_core_search_projection().ok_or_else(|| {
            HawDBError::Semantic("incremental search maintenance is not configured".into())
        })?;
        let start = projection.freshness();
        let graph_epoch = self.graph.database().commit_epoch()?;
        let task = permit.bind_task_context(caller.clone());
        let mut batch_count = 0usize;
        let mut operation_count = 0usize;
        while batch_count < max_batches {
            self.graph.check_runtime_context(&task)?;
            let cursor = self
                .search_projection_freshness()
                .and_then(|freshness| freshness.durable_source_graph_commit_epoch)
                .unwrap_or(0);
            let Some(mut batch) = self
                .graph
                .database()
                .build_search_projection_change_batch_after(cursor, Some(max_changes))?
            else {
                break;
            };
            let count = batch.operation_count();
            let mut snapshot = self.graph.database().begin_read_transaction()?;
            let relational = hydrator(&mut snapshot, &batch)?;
            batch.graph_delta_mut().max_operations = Some(max_projection);
            let delta = self
                .graph
                .database()
                .build_search_projection_change_delta_excluding(
                    batch,
                    relational,
                    &self.externally_owned_search_kinds,
                )?;
            drop(snapshot);
            if delta.operation_count() == 0
                && let Some(target) = delta.source_graph_commit_epoch
                && self.try_advance_incremental_search_epoch_for_empty_delta(target, &task)?
            {
                // Metadata-only selector advance: avoids staging and empty mutation runs.
            } else {
                self.apply_incremental_search_delta(delta, permit.clone(), caller)?;
            }
            batch_count = batch_count.saturating_add(1);
            operation_count = operation_count.saturating_add(count);
        }
        let end = self.search_projection_freshness().ok_or_else(|| {
            HawDBError::Storage("incremental search reader detached during catch-up".into())
        })?;
        Ok(crate::search::search_projection_catch_up_report(
            graph_epoch,
            start,
            end,
            batch_count,
            operation_count,
        ))
    }

    /// Publishes an empty catch-up delta as a metadata-only selector advance
    /// when the out-of-core projection already has a durable source epoch
    /// (`source <= target`). Returns `Ok(false)` when no source epoch exists
    /// yet (or `target < source`) so the caller falls back to full delta
    /// publication.
    fn try_advance_incremental_search_epoch_for_empty_delta(
        &mut self,
        target: u64,
        task: &RuntimeTaskContext,
    ) -> Result<bool> {
        self.graph.check_runtime_context(task)?;
        // A previous response may have been lost after publication.
        self.refresh_incremental_search_reader()?;
        let projection = self.out_of_core_search_projection().ok_or_else(|| {
            HawDBError::Semantic("incremental search maintenance is not configured".into())
        })?;
        if projection.maintenance.is_none() {
            return Err(HawDBError::Semantic(
                "qualified search cannot publish maintenance deltas".into(),
            ));
        }
        let Some(source) = projection.reader.source_graph_commit_epoch() else {
            return Ok(false);
        };
        if target < source {
            return Ok(false);
        }
        let result = projection.reader.advance_source_graph_commit_epoch(target);
        // Refresh even on error: never infer rollback from an error alone.
        self.refresh_incremental_search_reader()?;
        result?;
        Ok(true)
    }

    pub(super) fn admit_incremental_search_maintenance(
        &self,
        input_bytes: usize,
        label: &'static str,
    ) -> Result<RuntimePermit> {
        self.graph.try_admit_runtime(
            RuntimeWorkRequest::background_maintenance(
                self.incremental_search_memory_bytes()
                    .saturating_add(u64::try_from(input_bytes).unwrap_or(u64::MAX)),
            )
            .with_io_slots(1)
            .with_blocking(true)
            .with_label(label),
        )
    }
}
