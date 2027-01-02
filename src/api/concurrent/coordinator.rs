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

use super::super::transaction_locks::{LockRequest, LockScheduler};
use super::metrics::{Metrics, PhaseTimer};
use super::owner::{DatabaseOwner, DatabaseOwnerGuard, SharedDatabaseOwner};
use super::publication::PublishedConcurrentRead;
use super::{
    Database, QueryOutput, WalGroupCommitConfig, WalGroupCommitDelayPolicy, WalGroupCommitSnapshot,
    WalGroupCommitWaitDecision, DEFAULT_WAL_GROUP_COMMIT_MAX_DELAY,
};
use crate::error::{HawDBError, Result};
use hawdb_core::time::{Duration, Instant};
use std::collections::{BTreeMap, VecDeque};
use std::fmt::{self, Debug, Formatter};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(test)]
use std::sync::Barrier;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};

// Subprocess qualification only; absent from production control planes.
#[cfg(test)]
fn group_commit_process_crash(point: &str) {
    if std::env::var("HAWDB_TEST_GROUP_COMMIT_CRASH_POINT").as_deref() == Ok(point) {
        std::process::exit(86);
    }
}

const ADAPTIVE_FSYNC_BUCKET_COUNT: usize = 100;
const ADAPTIVE_FSYNC_BUCKET_DURATION: Duration = Duration::from_millis(100);
const ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES: u64 = 8;
// Keep the collection window proportional to device latency without letting it
// dominate the durability operation it is intended to amortize.
const ADAPTIVE_FSYNC_FRACTION_PER_MILLION: u64 = 75_000;
// Delays below this policy floor add scheduler jitter without useful batching.
const MIN_USEFUL_COALESCING_DELAY: Duration = Duration::from_micros(50);
// A follower is woken by the leader, so this interval is not a latency budget.
// It only decides how soon a follower notices that nobody is going to wake it,
// which is a broken invariant rather than a slow commit.
const GROUP_COMMIT_LIVENESS_CHECK_INTERVAL: Duration = Duration::from_millis(250);

pub(super) struct CommitSequencer {
    database: DatabaseOwner,
    pub(super) metrics: Metrics,
    published_read: RwLock<Option<Arc<PublishedConcurrentRead>>>,
    read_publication_failed: AtomicBool,
    checkpoint_control: Arc<super::super::automatic_checkpoint::Control>,
    group_commit: GroupCommitCoordinator,
    #[cfg(test)]
    cancel_after_group_flush: Mutex<Option<hawdb_core::RuntimeCancellationToken>>,
}

impl CommitSequencer {
    pub(super) fn new(database: Database, group_commit: WalGroupCommitConfig) -> Self {
        let checkpoint_control = database.runtime.checkpoint_control();
        Self::with_owner(
            DatabaseOwner::Direct(Box::new(Mutex::new(database))),
            checkpoint_control,
            group_commit,
        )
    }

    pub(super) fn shared(
        owner: Arc<dyn SharedDatabaseOwner>,
        group_commit: WalGroupCommitConfig,
    ) -> Result<Self> {
        let checkpoint_control = owner.lock()?.runtime.checkpoint_control();
        Ok(Self::with_owner(
            DatabaseOwner::Shared(owner),
            checkpoint_control,
            group_commit,
        ))
    }

    fn with_owner(
        database: DatabaseOwner,
        checkpoint_control: Arc<super::super::automatic_checkpoint::Control>,
        group_commit: WalGroupCommitConfig,
    ) -> Self {
        Self {
            database,
            metrics: Metrics::default(),
            // Opening a concurrent project must not take main's writer lease.
            // The first data operation publishes a complete, validated view;
            // a failed admission leaves this empty and remains retryable.
            published_read: RwLock::new(None),
            read_publication_failed: AtomicBool::new(false),
            checkpoint_control,
            group_commit: GroupCommitCoordinator::new(group_commit),
            #[cfg(test)]
            cancel_after_group_flush: Mutex::new(None),
        }
    }

    /// The checkpoint control of the sequenced database: a commit that
    /// yielded for a live-overlay drain waits on it after releasing the
    /// sequencer (#1933).
    pub(super) fn checkpoint_control(&self) -> &Arc<super::super::automatic_checkpoint::Control> {
        &self.checkpoint_control
    }

    pub(super) fn lock(&self) -> Result<CommitGuard<'_>> {
        let waiting = self.metrics.sequencer_wait.start();
        let database = self.database.lock()?;
        drop(waiting);
        Ok(CommitGuard {
            database,
            _hold_timer: self.metrics.sequencer_hold.start(),
            metrics: &self.metrics,
            retired: None,
            published: &self.published_read,
            read_publication_failed: &self.read_publication_failed,
            mutated: false,
        })
    }

    #[cfg(test)]
    pub(super) fn cancel_after_next_group_flush(
        &self,
        token: hawdb_core::RuntimeCancellationToken,
    ) -> Result<()> {
        *self
            .cancel_after_group_flush
            .lock()
            .map_err(|_| group_commit_coordinator_poisoned_error())? = Some(token);
        Ok(())
    }

    pub(super) fn read_view(&self) -> Result<Arc<PublishedConcurrentRead>> {
        self.try_adopt_read_handoff()?;
        if let DatabaseOwner::Shared(owner) = &self.database {
            let view = owner.read_view()?;
            self.ensure_read_usable(&view)?;
            return Ok(view);
        }
        let view = self
            .published_read
            .read()
            .map_err(|_| read_publication_poisoned_error())?
            .clone();
        let view = match view {
            Some(view) => view,
            None => {
                let database = self.lock()?;
                // Preserve writer -> publication lock order. Another first
                // reader or writer may have published while we waited.
                let published = self
                    .published_read
                    .read()
                    .map_err(|_| read_publication_poisoned_error())?;
                if let Some(view) = published.as_ref() {
                    Arc::clone(view)
                } else {
                    // Admission can invoke a host recovery callback. Do not
                    // hold the publication lock across that callback.
                    drop(published);
                    let view = capture_read_publication(&database, &self.metrics)?;
                    let mut publication = self
                        .published_read
                        .write()
                        .map_err(|_| read_publication_poisoned_error())?;
                    *publication = Some(Arc::clone(&view));
                    view
                }
            }
        };
        self.ensure_read_usable(&view)?;
        Ok(view)
    }

    fn try_adopt_read_handoff(&self) -> Result<()> {
        self.checkpoint_control.ensure_healthy()?;
        if !self.checkpoint_control.has_pending_handoff() {
            return Ok(());
        }
        // A cached read must remain available while a writer or group sync
        // owns the sequencer. That writer adopts before its next mutation.
        let Some(mut database) = self.database.try_lock()? else {
            return Ok(());
        };
        // Route through DerefMut so shared owners mark their guard dirty and
        // republish the adopted generation on drop.
        let db: &mut Database = &mut database;
        db.runtime.get_read()?;
        if self.checkpoint_control.has_pending_handoff() {
            return Ok(());
        }
        if database.publishes_on_drop() {
            return Ok(());
        }
        let next = match capture_read_publication(&database, &self.metrics) {
            Ok(next) => next,
            Err(error) => {
                self.read_publication_failed.store(true, Ordering::Release);
                return Err(error);
            }
        };
        let previous = self
            .published_read
            .write()
            .map_err(|_| read_publication_poisoned_error())?
            .replace(next);
        drop(database);
        // Destruction can release generation pins and old COW maps. Keep it
        // outside both publication and writer mutexes.
        drop(previous);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn prepare_sql(
        &self,
        sql_text: &str,
    ) -> Result<crate::relational_sql::PreparedRelationalSql> {
        let (prepared, _) = self.prepare_sql_with_cached_view(sql_text)?;
        Ok(prepared)
    }

    pub(super) fn prepare_sql_with_cached_view(
        &self,
        sql_text: &str,
    ) -> Result<(
        crate::relational_sql::PreparedRelationalSql,
        Option<Arc<PublishedConcurrentRead>>,
    )> {
        if let DatabaseOwner::Shared(owner) = &self.database {
            let view = owner.read_view()?;
            let prepared = view
                .snapshot
                .0
                .relational_plan_template_cache
                .prepare(sql_text)?;
            let reusable = !self.checkpoint_control.has_pending_handoff()
                && self.ensure_read_usable(&view).is_ok();
            return Ok((prepared, reusable.then_some(view)));
        }
        let view = self
            .published_read
            .read()
            .map_err(|_| read_publication_poisoned_error())?
            .clone();
        match view {
            Some(view) => {
                let prepared = view
                    .snapshot
                    .0
                    .relational_plan_template_cache
                    .prepare(sql_text)?;
                let reusable = !self.checkpoint_control.has_pending_handoff()
                    && self.ensure_read_usable(&view).is_ok();
                Ok((prepared, reusable.then_some(view)))
            }
            // Parsing has no data dependency. Keep cold catalog inspection
            // independent of main admission; steady reads retain their cache.
            None => Ok((
                crate::relational_sql::RelationalPlanTemplateCache::new(Some(0))
                    .prepare(sql_text)?,
                None,
            )),
        }
    }

    pub(super) fn storage_pressure_snapshot(
        &self,
    ) -> Result<hawdb_storage::pressure::StoragePressureSnapshot> {
        let database = self.lock()?;
        let excluded = match &self.database {
            DatabaseOwner::Shared(owner) => owner.idle_published_pin_id()?,
            DatabaseOwner::Direct(_) => {
                // Lock order is writer -> publication. A borrowed query retains
                // the publication Arc; an explicit read retains the pin Arc.
                let published = self
                    .published_read
                    .read()
                    .map_err(|_| read_publication_poisoned_error())?;
                published
                    .as_ref()
                    .and_then(PublishedConcurrentRead::idle_pin_id)
            }
        };
        let runtime = database.runtime.get()?;
        let oldest = runtime
            .reader_pins
            .lock()
            .expect("database reader pins lock should not be poisoned")
            .oldest_epoch_excluding(excluded);
        // Only the host metric excludes an idle internal publication. Actual
        // checkpoint/WAL reclamation still uses every physical-generation pin.
        Ok(runtime.store.storage_pressure_snapshot(oldest))
    }

    pub(super) fn reclaim_branch_storage(
        &self,
        limits: crate::BranchReclamationLimits,
    ) -> Result<crate::BranchReclamationReport> {
        let mut database = self.lock()?;
        match &self.database {
            DatabaseOwner::Shared(owner) => owner.retire_idle_published_view()?,
            DatabaseOwner::Direct(_) => {
                let retired = {
                    let mut published = self
                        .published_read
                        .write()
                        .map_err(|_| read_publication_poisoned_error())?;
                    // Retire only an idle internal view. Borrowed queries and
                    // explicit readers retain their own ownership and must keep
                    // blocking sweep. New readers then wait for the writer and
                    // its final publication.
                    if published
                        .as_ref()
                        .and_then(PublishedConcurrentRead::idle_pin_id)
                        .is_some()
                    {
                        published.take()
                    } else {
                        None
                    }
                };
                drop(retired);
            }
        }
        database.reclaim_branch_storage(limits)
    }

    pub(super) fn ensure_read_owner_healthy(&self) -> Result<()> {
        self.checkpoint_control.ensure_healthy()?;
        if self.read_publication_failed.load(Ordering::Acquire)
            || self.database.is_poisoned()
            || self.published_read.is_poisoned()
        {
            return Err(read_publication_poisoned_error());
        }
        Ok(())
    }

    fn ensure_read_usable(&self, view: &PublishedConcurrentRead) -> Result<()> {
        self.ensure_read_owner_healthy()?;
        view.snapshot.ensure_usable()
    }

    pub(super) fn finish_read<T>(
        &self,
        view: &PublishedConcurrentRead,
        result: Result<T>,
    ) -> Result<T> {
        if result.is_ok() {
            self.ensure_read_usable(view)?;
        }
        result
    }

    pub(super) fn execute_grouped(
        &self,
        task: impl FnOnce(&mut Database) -> Result<QueryOutput> + Send + 'static,
    ) -> Result<QueryOutput> {
        self.execute_grouped_with_admission(None, task)
    }

    pub(super) fn execute_grouped_with_admission(
        &self,
        admission: Option<Arc<hawdb_qos::RuntimePermit>>,
        task: impl FnOnce(&mut Database) -> Result<QueryOutput> + Send + 'static,
    ) -> Result<QueryOutput> {
        self.execute_grouped_with_admission_and_yield(
            admission,
            Arc::new(AtomicBool::new(false)),
            task,
        )
    }

    pub(super) fn execute_grouped_with_admission_and_yield(
        &self,
        admission: Option<Arc<hawdb_qos::RuntimePermit>>,
        yielded_for_drain: Arc<AtomicBool>,
        task: impl FnOnce(&mut Database) -> Result<QueryOutput> + Send + 'static,
    ) -> Result<QueryOutput> {
        if !self.group_commit.config.is_enabled() {
            let mut database = self.lock()?;
            let _execution = self.metrics.commit_execution.start();
            return task(&mut database);
        }
        let request = Arc::new(QueuedCommit::new_with_admission_and_yield(
            Box::new(task),
            admission,
            yielded_for_drain,
        ));
        {
            let mut state = self.group_commit.lock_state()?;
            state.metrics.submitted_commits = state.metrics.submitted_commits.saturating_add(1);
            state.queue.push_back(Arc::clone(&request));
            self.group_commit.available.notify_all();
        }
        #[cfg(test)]
        self.group_commit.wait_after_enqueue()?;
        loop {
            if let Some(result) = request.take_result()? {
                return result;
            }
            let mut state = self.group_commit.lock_state()?;
            if let Some(result) = request.take_result()? {
                return result;
            }
            let can_lead = !state.leader_active
                && state
                    .queue
                    .front()
                    .is_some_and(|front| Arc::ptr_eq(front, &request));
            if can_lead {
                state.leader_active = true;
                drop(state);
                self.run_group_commit()?;
                continue;
            }
            let waited = self
                .group_commit
                .available
                .wait_timeout(state, GROUP_COMMIT_LIVENESS_CHECK_INTERVAL)
                .map_err(|_| group_commit_coordinator_poisoned_error())?;
            state = waited.0;
            if waited.1.timed_out() {
                state.assert_commit_is_accounted_for(&request)?;
            }
            drop(state);
        }
    }

    pub(super) fn group_commit_snapshot(&self) -> Result<WalGroupCommitSnapshot> {
        let mut state = self.group_commit.lock_state()?;
        state.refresh_fsync_estimate(Instant::now());
        Ok(state.metrics)
    }

    #[cfg(test)]
    pub(super) fn set_group_commit_post_enqueue_barrier(
        &self,
        barrier: Arc<Barrier>,
    ) -> Result<()> {
        self.group_commit.set_post_enqueue_barrier(barrier)
    }

    #[cfg(test)]
    pub(super) fn set_group_commit_enqueue_gate(&self, gate: EnqueueTestGate) -> Result<()> {
        *self
            .group_commit
            .post_enqueue_gate
            .lock()
            .map_err(|_| group_commit_coordinator_poisoned_error())? = Some(gate);
        Ok(())
    }

    fn run_group_commit(&self) -> Result<()> {
        let _leader = GroupCommitLeaderGuard::new(&self.group_commit);
        if let Err(error) = self.wait_for_group_commit_peers() {
            self.fail_front_group(error.to_string())?;
            return Ok(());
        }

        let mut completed = Vec::new();
        let execution = catch_unwind(AssertUnwindSafe(|| {
            self.execute_group_commit_tasks(&mut completed)
        }));
        let flush = match execution {
            Ok(Ok(flush)) => flush,
            Ok(Err(error)) => {
                if completed.is_empty() {
                    self.fail_front_group(error.to_string())?;
                } else {
                    fail_completed_commits(
                        &mut completed,
                        format!("WAL group commit stopped before its durability barrier: {error}"),
                    );
                    self.record_failed_group(&completed);
                    complete_commit_requests(completed)?;
                    self.group_commit.available.notify_all();
                }
                return Ok(());
            }
            Err(_) => {
                fail_completed_commits(
                    &mut completed,
                    "WAL group commit task panicked; the commit sequencer is poisoned and the database must be closed and reopened".to_string(),
                );
                self.record_failed_group(&completed);
                complete_commit_requests(completed)?;
                self.group_commit.available.notify_all();
                return Ok(());
            }
        };

        let yielded_commits = completed
            .iter()
            .filter(|(request, _)| request.yielded_for_drain())
            .count() as u64;
        let completed_commits = completed
            .iter()
            .filter(|(request, result)| !request.yielded_for_drain() && result.is_ok())
            .count() as u64;
        {
            let mut state = self.group_commit.lock_state_recover();
            if flush.fsync_performed {
                state
                    .fsync_window
                    .record(Instant::now(), flush.fsync_micros);
            }
            state.metrics.submitted_commits = state
                .metrics
                .submitted_commits
                .saturating_sub(yielded_commits);
            state.metrics.drain_yield_count = state
                .metrics
                .drain_yield_count
                .saturating_add(yielded_commits);
            state.metrics.completed_commits = state
                .metrics
                .completed_commits
                .saturating_add(completed_commits);
            // A group that only yielded unapplied commits wrote and synced nothing (#2106).
            if yielded_commits < completed.len() as u64
                || flush.fsync_performed
                || flush.entry_count > 0
            {
                state.metrics.group_count = state.metrics.group_count.saturating_add(1);
            }
            state.metrics.shared_sync_count = state
                .metrics
                .shared_sync_count
                .saturating_add(u64::from(flush.fsync_performed));
            state.metrics.grouped_wal_entries = state
                .metrics
                .grouped_wal_entries
                .saturating_add(flush.entry_count as u64);
            state.metrics.grouped_wal_bytes = state
                .metrics
                .grouped_wal_bytes
                .saturating_add(flush.byte_count);
            state.metrics.max_observed_group_entries = state
                .metrics
                .max_observed_group_entries
                .max(flush.entry_count);
            state.metrics.max_observed_group_bytes =
                state.metrics.max_observed_group_bytes.max(flush.byte_count);
            state.metrics.total_fsync_micros = state
                .metrics
                .total_fsync_micros
                .saturating_add(flush.fsync_micros);
            state.refresh_fsync_estimate(Instant::now());
        }
        complete_commit_requests(completed)?;
        self.group_commit.available.notify_all();
        Ok(())
    }

    fn record_failed_group(&self, completed: &[(Arc<QueuedCommit>, Result<QueryOutput>)]) {
        let yielded_commits = completed
            .iter()
            .filter(|(request, _)| request.yielded_for_drain())
            .count() as u64;
        let mut state = self.group_commit.lock_state_recover();
        state.metrics.submitted_commits = state
            .metrics
            .submitted_commits
            .saturating_sub(yielded_commits);
        state.metrics.drain_yield_count = state
            .metrics
            .drain_yield_count
            .saturating_add(yielded_commits);
        if yielded_commits < completed.len() as u64 || completed.is_empty() {
            state.metrics.group_count = state.metrics.group_count.saturating_add(1);
        }
    }

    fn execute_group_commit_tasks(
        &self,
        completed: &mut Vec<(Arc<QueuedCommit>, Result<QueryOutput>)>,
    ) -> Result<crate::store::WalSyncGroupFlush> {
        let mut database = self.lock()?;
        database.begin_wal_sync_group()?;
        while completed.len() < self.group_commit.config.max_entries().get() {
            let request = {
                let mut state = self.group_commit.lock_state()?;
                state.queue.pop_front()
            };
            let Some(request) = request else {
                break;
            };
            let task = match request.take_task() {
                Ok(task) => task,
                Err(error) => {
                    completed.push((request, Err(error)));
                    continue;
                }
            };
            completed.push((
                request,
                Err(HawDBError::Execution(
                    "WAL group commit task panicked before recording a result".to_string(),
                )),
            ));
            let result_index = completed.len() - 1;
            let result = {
                let _execution = self.metrics.commit_execution.start();
                task(&mut database)
            };
            completed[result_index].1 = result;
            #[cfg(test)]
            if completed.len() == 1 {
                group_commit_process_crash("after_first_group_task");
            }
            // The group was admitted before any task ran. Inspect that bundle
            // without a new fallible admission after acknowledging mutations.
            // If a task unexpectedly removes it, stop collecting and let the
            // shared finish barrier report the failure to all completed callers.
            let Some(runtime) = database.runtime.peek() else {
                break;
            };
            if (runtime.store.relational_row_schema_checkpoint_required()
                && !runtime.store.relational_row_schema_checkpoint_can_wait())
                || runtime.store.wal_sync_group_progress().byte_count
                    >= self.group_commit.config.max_bytes().get()
            {
                break;
            }
        }

        #[cfg(test)]
        group_commit_process_crash("before_group_sync");
        let flush = {
            let _durability = self.metrics.group_durability.start();
            database.finish_wal_sync_group()
        };
        Ok(match flush {
            Ok(flush) => {
                #[cfg(test)]
                {
                    let token = self
                        .cancel_after_group_flush
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .take();
                    if let Some(token) = token {
                        token.cancel();
                    }
                }
                if let Err(error) =
                    database.complete_required_relational_row_checkpoint("group commit durability")
                {
                    let message = error.to_string();
                    for (_, result) in completed.iter_mut() {
                        if result.is_ok() {
                            *result = Err(error.clone().with_storage_outcome(
                                "wal_group_checkpoint",
                                crate::error::DiskCapacityRecovery::ReopenRequired,
                                message.clone(),
                            ));
                        }
                    }
                }
                flush
            }
            Err(error) => {
                let message = format!(
                    "WAL group durability barrier failed after mutation publication; close and reopen the database: {error}"
                );
                for (_, result) in completed.iter_mut() {
                    if result.is_ok() {
                        *result = Err(error.clone().with_storage_outcome(
                            "wal_group_sync",
                            crate::error::DiskCapacityRecovery::ReopenRequired,
                            message.clone(),
                        ));
                    }
                }
                Default::default()
            }
        })
    }

    fn wait_for_group_commit_peers(&self) -> Result<()> {
        if self.group_commit.config.max_entries().get() == 1 {
            self.group_commit
                .lock_state()?
                .record_wait_decision(WalGroupCommitWaitDecision::MaxEntriesBound, Duration::ZERO);
            return Ok(());
        }
        std::thread::yield_now();
        let mut state = self.group_commit.lock_state()?;
        if state.queue.len() < 2 {
            state.record_wait_decision(WalGroupCommitWaitDecision::SingleRequest, Duration::ZERO);
            return Ok(());
        }
        let delay = effective_group_commit_delay(&mut state, self.group_commit.config);
        if delay.is_zero() {
            return Ok(());
        }
        let deadline = Instant::now() + delay;
        state.metrics.coalescing_wait_count = state.metrics.coalescing_wait_count.saturating_add(1);
        // Windows timed condvar waits round a fractional millisecond up and
        // may sleep for a full scheduler tick. With a group already queued,
        // give ready peers one scheduling turn instead. The leader continues
        // collecting arrivals while executing tasks, before the sync barrier.
        #[cfg(windows)]
        if self.group_commit.config.delay_policy() == WalGroupCommitDelayPolicy::AdaptiveFsync
            && delay < Duration::from_millis(1)
        {
            let has_room = state.queue.len() < self.group_commit.config.max_entries().get();
            drop(state);
            if has_room && Instant::now() < deadline {
                std::thread::yield_now();
            }
            return Ok(());
        }
        while state.queue.len() < self.group_commit.config.max_entries().get() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let waited = self
                .group_commit
                .available
                .wait_timeout(state, remaining)
                .map_err(|_| group_commit_coordinator_poisoned_error())?;
            state = waited.0;
            if waited.1.timed_out() {
                break;
            }
        }
        Ok(())
    }

    fn fail_front_group(&self, message: String) -> Result<()> {
        let requests = {
            let mut state = self.group_commit.lock_state_recover();
            let count = state
                .queue
                .len()
                .min(self.group_commit.config.max_entries().get());
            let requests = state.queue.drain(..count).collect::<Vec<_>>();
            state.metrics.group_count = state.metrics.group_count.saturating_add(1);
            requests
        };
        let completed = requests
            .into_iter()
            .map(|request| {
                (
                    request,
                    Err(HawDBError::Storage(format!(
                        "WAL group commit could not start: {message}"
                    ))),
                )
            })
            .collect();
        complete_commit_requests(completed)?;
        self.group_commit.available.notify_all();
        Ok(())
    }
}

pub(super) struct CommitGuard<'a> {
    // Fields drop in declaration order after Drop::drop: unlock first, record
    // the completed hold, then release the retired view and its COW/pin owners.
    database: DatabaseOwnerGuard<'a>,
    _hold_timer: PhaseTimer<'a>,
    metrics: &'a Metrics,
    retired: Option<Arc<PublishedConcurrentRead>>,
    published: &'a RwLock<Option<Arc<PublishedConcurrentRead>>>,
    read_publication_failed: &'a AtomicBool,
    mutated: bool,
}

impl std::ops::Deref for CommitGuard<'_> {
    type Target = Database;

    fn deref(&self) -> &Self::Target {
        &self.database
    }
}

impl std::ops::DerefMut for CommitGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // Mutable access conservatively republishes even on a rejected
        // statement: variables/caches and physical generations can change
        // without advancing the logical commit epoch. Observation recorders
        // use their shared state and are refreshed independently on reads.
        self.mutated = true;
        &mut self.database
    }
}

impl Drop for CommitGuard<'_> {
    fn drop(&mut self) {
        if self.database.publishes_on_drop() {
            return;
        }
        if !self.mutated && !std::thread::panicking() {
            return;
        }
        // The guard spans the entire group durability barrier. An unfinished
        // group or unwind must never expose its partially published live state.
        if std::thread::panicking() {
            self.read_publication_failed.store(true, Ordering::Release);
            return;
        }
        let Some(runtime) = self.database.runtime.peek() else {
            return;
        };
        let usable =
            !runtime.store.wal_sync_group_active() && runtime.store.ensure_usable().is_ok();
        if !usable {
            self.read_publication_failed.store(true, Ordering::Release);
            return;
        }
        if self.read_publication_failed.load(Ordering::Acquire) {
            return;
        }
        let next = match capture_read_publication(&self.database, self.metrics) {
            Ok(next) => Some(next),
            Err(_) => {
                self.read_publication_failed.store(true, Ordering::Release);
                return;
            }
        };
        self.retired = std::mem::replace(
            &mut *self
                .published
                .write()
                .unwrap_or_else(|error| error.into_inner()),
            next,
        );
        // The retired view is dropped after the database mutex field, rather
        // than extending the writer critical section with COW destruction.
    }
}

fn capture_read_publication(
    database: &Database,
    metrics: &Metrics,
) -> Result<Arc<PublishedConcurrentRead>> {
    let _publication = metrics.read_publication.start();
    PublishedConcurrentRead::capture(database).map(Arc::new)
}

fn read_publication_poisoned_error() -> HawDBError {
    HawDBError::StorageIntegrity(
        "concurrent read publication is poisoned; close and reopen the database".to_string(),
    )
}

impl Debug for CommitSequencer {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CommitSequencer")
            .field("group_commit", &self.group_commit.config)
            .finish_non_exhaustive()
    }
}

type CommitTask = Box<dyn FnOnce(&mut Database) -> Result<QueryOutput> + Send + 'static>;

struct QueuedCommit {
    task: Mutex<Option<CommitTask>>,
    result: Mutex<Option<Result<QueryOutput>>>,
    yielded_for_drain: Arc<AtomicBool>,
    // The task closure is consumed before shared sync. Keep admission on the
    // request itself so it survives execution, sync and result publication.
    _admission: Option<Arc<hawdb_qos::RuntimePermit>>,
}

impl QueuedCommit {
    #[cfg(test)]
    fn new(task: CommitTask) -> Self {
        Self::new_with_admission(task, None)
    }

    #[cfg(test)]
    fn new_with_admission(
        task: CommitTask,
        admission: Option<Arc<hawdb_qos::RuntimePermit>>,
    ) -> Self {
        Self::new_with_admission_and_yield(task, admission, Arc::new(AtomicBool::new(false)))
    }

    fn new_with_admission_and_yield(
        task: CommitTask,
        admission: Option<Arc<hawdb_qos::RuntimePermit>>,
        yielded_for_drain: Arc<AtomicBool>,
    ) -> Self {
        Self {
            task: Mutex::new(Some(task)),
            result: Mutex::new(None),
            yielded_for_drain,
            _admission: admission,
        }
    }

    fn yielded_for_drain(&self) -> bool {
        self.yielded_for_drain.load(Ordering::Acquire)
    }

    fn take_task(&self) -> Result<CommitTask> {
        self.task
            .lock()
            .map_err(|_| group_commit_coordinator_poisoned_error())?
            .take()
            .ok_or_else(|| {
                HawDBError::Execution("WAL group commit task was already consumed".to_string())
            })
    }

    fn complete(&self, result: Result<QueryOutput>) -> Result<()> {
        *self
            .result
            .lock()
            .map_err(|_| group_commit_coordinator_poisoned_error())? = Some(result);
        Ok(())
    }

    fn take_result(&self) -> Result<Option<Result<QueryOutput>>> {
        Ok(self
            .result
            .lock()
            .map_err(|_| group_commit_coordinator_poisoned_error())?
            .take())
    }

    fn has_result(&self) -> Result<bool> {
        Ok(self
            .result
            .lock()
            .map_err(|_| group_commit_coordinator_poisoned_error())?
            .is_some())
    }
}

#[cfg(test)]
type EnqueueTestGate = Arc<(Mutex<bool>, Condvar)>;

struct GroupCommitCoordinator {
    config: WalGroupCommitConfig,
    state: Mutex<GroupCommitState>,
    available: Condvar,
    #[cfg(test)]
    post_enqueue_barrier: Mutex<Option<Arc<Barrier>>>,
    #[cfg(test)]
    post_enqueue_gate: Mutex<Option<EnqueueTestGate>>,
}

impl GroupCommitCoordinator {
    fn new(config: WalGroupCommitConfig) -> Self {
        Self {
            config,
            state: Mutex::new(GroupCommitState::new(config, Instant::now())),
            available: Condvar::new(),
            #[cfg(test)]
            post_enqueue_barrier: Mutex::new(None),
            #[cfg(test)]
            post_enqueue_gate: Mutex::new(None),
        }
    }

    #[cfg(test)]
    fn set_post_enqueue_barrier(&self, barrier: Arc<Barrier>) -> Result<()> {
        *self
            .post_enqueue_barrier
            .lock()
            .map_err(|_| group_commit_coordinator_poisoned_error())? = Some(barrier);
        Ok(())
    }

    #[cfg(test)]
    fn wait_after_enqueue(&self) -> Result<()> {
        let gate = self
            .post_enqueue_gate
            .lock()
            .map_err(|_| group_commit_coordinator_poisoned_error())?
            .clone();
        if let Some(gate) = gate {
            let (released, available) = &*gate;
            let guard = released
                .lock()
                .map_err(|_| group_commit_coordinator_poisoned_error())?;
            drop(
                available
                    .wait_while(guard, |released| !*released)
                    .map_err(|_| group_commit_coordinator_poisoned_error())?,
            );
        }

        let barrier = self
            .post_enqueue_barrier
            .lock()
            .map_err(|_| group_commit_coordinator_poisoned_error())?
            .clone();
        if let Some(barrier) = barrier {
            barrier.wait();
        }
        Ok(())
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, GroupCommitState>> {
        self.state
            .lock()
            .map_err(|_| group_commit_coordinator_poisoned_error())
    }

    fn lock_state_recover(&self) -> MutexGuard<'_, GroupCommitState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn release_leader(&self) {
        self.lock_state_recover().leader_active = false;
        self.available.notify_all();
    }
}

struct GroupCommitLeaderGuard<'a> {
    coordinator: &'a GroupCommitCoordinator,
}

impl<'a> GroupCommitLeaderGuard<'a> {
    fn new(coordinator: &'a GroupCommitCoordinator) -> Self {
        Self { coordinator }
    }
}

impl Drop for GroupCommitLeaderGuard<'_> {
    fn drop(&mut self) {
        self.coordinator.release_leader();
    }
}

fn fail_completed_commits(
    completed: &mut [(Arc<QueuedCommit>, Result<QueryOutput>)],
    message: String,
) {
    for (_, result) in completed {
        *result = Err(HawDBError::Storage(message.clone()));
    }
}

fn complete_commit_requests(
    completed: Vec<(Arc<QueuedCommit>, Result<QueryOutput>)>,
) -> Result<()> {
    let mut first_error = None;
    for (request, result) in completed {
        if let Err(error) = request.complete(result)
            && first_error.is_none()
        {
            first_error = Some(error);
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

struct GroupCommitState {
    queue: VecDeque<Arc<QueuedCommit>>,
    leader_active: bool,
    metrics: WalGroupCommitSnapshot,
    fsync_window: AdaptiveFsyncWindow,
}

impl GroupCommitState {
    fn new(config: WalGroupCommitConfig, now: Instant) -> Self {
        Self {
            queue: VecDeque::new(),
            leader_active: false,
            metrics: WalGroupCommitSnapshot {
                activation: config.activation(),
                delay_policy: config.delay_policy(),
                ..WalGroupCommitSnapshot::default()
            },
            fsync_window: AdaptiveFsyncWindow::new(now),
        }
    }

    fn refresh_fsync_estimate(&mut self, now: Instant) -> AdaptiveFsyncEstimate {
        let estimate = self.fsync_window.estimate(now);
        self.metrics.fsync_baseline_micros = estimate.baseline_micros;
        self.metrics.fsync_baseline_sample_count = estimate.sample_count;
        estimate
    }

    /// A follower only ever waits for a leader to complete it. Its request is
    /// either complete, still queued, or held by the active leader.
    ///
    /// The leader releases leadership through an RAII guard and completes every
    /// request it dequeued. The completion notification can race with the
    /// liveness timeout, so a completed result must be checked before treating
    /// an unowned request as inconsistent. If none of these states applies, no
    /// wakeup can arrive and waiting again would hang the caller forever.
    fn assert_commit_is_accounted_for(&self, request: &Arc<QueuedCommit>) -> Result<()> {
        if self.leader_active
            || self.queue.iter().any(|queued| Arc::ptr_eq(queued, request))
            || request.has_result()?
        {
            return Ok(());
        }
        Err(HawDBError::Execution(
            "WAL group commit request was dequeued without being completed; \
             the commit sequencer is inconsistent and the database must be \
             closed and reopened"
                .to_string(),
        ))
    }

    fn record_wait_decision(&mut self, decision: WalGroupCommitWaitDecision, delay: Duration) {
        let delay_micros = duration_micros(delay);
        self.metrics.last_wait_decision = decision;
        self.metrics.effective_delay_micros = delay_micros;
        self.metrics.max_observed_effective_delay_micros = self
            .metrics
            .max_observed_effective_delay_micros
            .max(delay_micros);
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct AdaptiveFsyncBucket {
    tick: Option<u64>,
    total_micros: u64,
    sample_count: u64,
}

struct AdaptiveFsyncWindow {
    origin: Instant,
    buckets: [AdaptiveFsyncBucket; ADAPTIVE_FSYNC_BUCKET_COUNT],
}

impl AdaptiveFsyncWindow {
    fn new(origin: Instant) -> Self {
        Self {
            origin,
            buckets: [AdaptiveFsyncBucket::default(); ADAPTIVE_FSYNC_BUCKET_COUNT],
        }
    }

    fn record(&mut self, now: Instant, fsync_micros: u64) {
        let tick = self.tick(now);
        let bucket_index = (tick % ADAPTIVE_FSYNC_BUCKET_COUNT as u64) as usize;
        let bucket = &mut self.buckets[bucket_index];
        if bucket.tick != Some(tick) {
            *bucket = AdaptiveFsyncBucket {
                tick: Some(tick),
                ..AdaptiveFsyncBucket::default()
            };
        }
        bucket.total_micros = bucket.total_micros.saturating_add(fsync_micros);
        bucket.sample_count = bucket.sample_count.saturating_add(1);
    }

    fn estimate(&self, now: Instant) -> AdaptiveFsyncEstimate {
        let current_tick = self.tick(now);
        let mut sample_count = 0u64;
        let mut baseline_micros = None;
        for bucket in &self.buckets {
            let Some(tick) = bucket.tick else {
                continue;
            };
            let age = current_tick.saturating_sub(tick);
            if age == 0 || age > ADAPTIVE_FSYNC_BUCKET_COUNT as u64 || tick > current_tick {
                continue;
            }
            // Excluding the in-progress bucket prevents a partial low average
            // from being mistaken for a faster durability baseline.
            sample_count = sample_count.saturating_add(bucket.sample_count);
            let average = bucket.total_micros.div_ceil(bucket.sample_count.max(1));
            baseline_micros =
                Some(baseline_micros.map_or(average, |baseline: u64| baseline.min(average)));
        }
        if sample_count < ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES {
            baseline_micros = None;
        }
        AdaptiveFsyncEstimate {
            baseline_micros,
            sample_count,
        }
    }

    fn tick(&self, now: Instant) -> u64 {
        let elapsed = now.saturating_duration_since(self.origin).as_nanos();
        let bucket_nanos = ADAPTIVE_FSYNC_BUCKET_DURATION.as_nanos().max(1);
        u64::try_from(elapsed / bucket_nanos).unwrap_or(u64::MAX)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct AdaptiveFsyncEstimate {
    baseline_micros: Option<u64>,
    sample_count: u64,
}

fn effective_group_commit_delay(
    state: &mut GroupCommitState,
    config: WalGroupCommitConfig,
) -> Duration {
    effective_group_commit_delay_at(state, config, Instant::now())
}

fn effective_group_commit_delay_at(
    state: &mut GroupCommitState,
    config: WalGroupCommitConfig,
    now: Instant,
) -> Duration {
    if config.delay_policy() == WalGroupCommitDelayPolicy::Fixed {
        let delay = config.max_delay();
        state.record_wait_decision(WalGroupCommitWaitDecision::FixedDelay, delay);
        return delay;
    }

    let estimate = state.refresh_fsync_estimate(now);
    let Some(baseline_micros) = estimate.baseline_micros else {
        state.metrics.adaptive_fallback_count =
            state.metrics.adaptive_fallback_count.saturating_add(1);
        // The adaptive cap may be intentionally larger for slow devices. Until
        // measurements justify that larger window, retain the known fixed
        // default while still honoring a caller's tighter bound.
        let fallback = config.max_delay().min(DEFAULT_WAL_GROUP_COMMIT_MAX_DELAY);
        if fallback < MIN_USEFUL_COALESCING_DELAY {
            state
                .record_wait_decision(WalGroupCommitWaitDecision::BelowUsefulDelay, Duration::ZERO);
            return Duration::ZERO;
        }
        state.record_wait_decision(WalGroupCommitWaitDecision::AdaptiveFallbackDelay, fallback);
        return fallback;
    };
    let derived_micros = u64::try_from(
        u128::from(baseline_micros) * u128::from(ADAPTIVE_FSYNC_FRACTION_PER_MILLION) / 1_000_000,
    )
    .unwrap_or(u64::MAX);
    let max_delay_micros = duration_micros(config.max_delay());
    let effective_micros = derived_micros.min(max_delay_micros);
    if derived_micros > max_delay_micros {
        state.metrics.adaptive_delay_clamp_count =
            state.metrics.adaptive_delay_clamp_count.saturating_add(1);
    }
    let delay = Duration::from_micros(effective_micros);
    if delay < MIN_USEFUL_COALESCING_DELAY {
        state.record_wait_decision(WalGroupCommitWaitDecision::BelowUsefulDelay, Duration::ZERO);
        return Duration::ZERO;
    }
    state.record_wait_decision(WalGroupCommitWaitDecision::AdaptiveDelay, delay);
    delay
}

fn duration_micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

#[derive(Debug, Default)]
pub(super) struct LockManager {
    state: Mutex<LockManagerState>,
}

#[derive(Debug, Clone)]
pub(super) struct LockSavepoint {
    requests: Vec<LockRequest>,
}

impl LockSavepoint {
    pub(super) fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }
}

#[derive(Debug, Default)]
struct LockManagerState {
    scheduler: LockScheduler,
    signals: BTreeMap<u64, Arc<Condvar>>,
}

impl LockManagerState {
    fn cancel(&mut self, id: u64) {
        self.signals.remove(&id);
        self.scheduler.cancel(id, notifier(&self.signals));
    }
}

// One pending request per transaction. Registration, predicate checks and
// retirement share the mutex passed to wait_timeout, so wakes cannot be lost.
fn notifier(signals: &BTreeMap<u64, Arc<Condvar>>) -> impl FnMut(u64) + '_ {
    |id| {
        if let Some(signal) = signals.get(&id) {
            signal.notify_one();
        }
    }
}

/// A lock wait timeout leaves a graph statement retryable, while deadlocks and
/// lock-manager failures must abort the transaction and release its locks.
#[derive(Debug)]
pub(super) enum LockAcquireError {
    Retryable(HawDBError),
    AbortTransaction(HawDBError),
}

impl LockAcquireError {
    pub(super) fn aborts_transaction(&self) -> bool {
        matches!(self, Self::AbortTransaction(_))
    }
}

impl From<LockAcquireError> for HawDBError {
    fn from(error: LockAcquireError) -> Self {
        match error {
            LockAcquireError::Retryable(error) | LockAcquireError::AbortTransaction(error) => error,
        }
    }
}

/// Longest uninterrupted lock wait for a transaction bound to a caller task,
/// so cancellation is observed promptly without a dedicated wakeup.
const TASK_BOUND_LOCK_WAIT_SLICE: Duration = Duration::from_millis(10);

impl LockManager {
    pub(super) fn savepoint(&self, transaction_id: u64) -> Result<LockSavepoint> {
        Ok(LockSavepoint {
            requests: self
                .lock_state()?
                .scheduler
                .table()
                .savepoint(transaction_id),
        })
    }

    pub(super) fn restore(&self, transaction_id: u64, savepoint: LockSavepoint) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let LockManagerState { scheduler, signals } = &mut *state;
        scheduler.restore(transaction_id, savepoint.requests, notifier(signals));
    }

    pub(super) fn covers_all(&self, transaction_id: u64, requests: &[LockRequest]) -> Result<bool> {
        Ok(self
            .lock_state()?
            .scheduler
            .table()
            .covers_all(transaction_id, requests))
    }

    #[cfg(test)]
    pub(super) fn is_waiting(&self, transaction_id: u64) -> bool {
        self.lock_state().unwrap().scheduler.waiting(transaction_id)
    }

    pub(super) fn acquire(
        &self,
        transaction_id: u64,
        requests: &[LockRequest],
        started: Instant,
        timeout: Duration,
    ) -> std::result::Result<(), LockAcquireError> {
        self.acquire_with_task(transaction_id, requests, started, timeout, None)
    }

    /// Like [`Self::acquire`], but a waiting acquisition also stops when
    /// `task` is cancelled or passes its deadline, with the typed
    /// `HawDBError::RuntimeTaskStopped`. The transaction then aborts.
    pub(super) fn acquire_with_task(
        &self,
        transaction_id: u64,
        requests: &[LockRequest],
        started: Instant,
        timeout: Duration,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> std::result::Result<(), LockAcquireError> {
        let mut state = self
            .lock_state()
            .map_err(LockAcquireError::AbortTransaction)?;
        let mut unique_requests = requests.to_vec();
        unique_requests.sort_by(LockRequest::acquisition_cmp);
        unique_requests.dedup();
        for request in unique_requests {
            if state
                .scheduler
                .table()
                .covers_all(transaction_id, std::slice::from_ref(&request))
            {
                continue;
            }
            let mut request = state
                .scheduler
                .table()
                .normalized_request(transaction_id, request);
            if state
                .scheduler
                .table()
                .covers_all(transaction_id, std::slice::from_ref(&request))
            {
                continue;
            }
            loop {
                let LockManagerState { scheduler, signals } = &mut *state;
                match scheduler.acquire_or_wait(transaction_id, request, notifier(signals)) {
                    Ok(None) => {
                        signals.remove(&transaction_id);
                        break;
                    }
                    Ok(Some(pending)) => request = pending,
                    Err(error) => {
                        state.cancel(transaction_id);
                        return Err(LockAcquireError::AbortTransaction(error));
                    }
                }
                let signal = Arc::clone(signals.entry(transaction_id).or_default());
                let remaining = timeout.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    state.cancel(transaction_id);
                    return Err(LockAcquireError::Retryable(lock_timeout_error(timeout)));
                }
                // A caller's deadline or cancellation also ends the wait.
                // Cancellation has no wakeup here, so a task-bound wait is
                // sliced and the task is checked again after each slice.
                let wait_for = match task {
                    Some(task) => {
                        if let Err(reason) = task.checkpoint() {
                            state.cancel(transaction_id);
                            return Err(LockAcquireError::AbortTransaction(reason.into()));
                        }
                        remaining
                            .min(task.remaining().unwrap_or(remaining))
                            .min(TASK_BOUND_LOCK_WAIT_SLICE)
                    }
                    None => remaining,
                };
                let waited = signal.wait_timeout(state, wait_for);
                let (next, wait) = match waited {
                    Ok(waited) => waited,
                    Err(poisoned) => {
                        let (mut recovered, _) = poisoned.into_inner();
                        recovered.cancel(transaction_id);
                        return Err(LockAcquireError::AbortTransaction(
                            lock_manager_poisoned_error(),
                        ));
                    }
                };
                state = next;
                if wait.timed_out() && started.elapsed() >= timeout {
                    state.cancel(transaction_id);
                    return Err(LockAcquireError::Retryable(lock_timeout_error(timeout)));
                }
            }
        }
        Ok(())
    }

    pub(super) fn release(&self, transaction_id: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let LockManagerState { scheduler, signals } = &mut *state;
        scheduler.release(transaction_id, notifier(signals));
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, LockManagerState>> {
        self.state.lock().map_err(|_| lock_manager_poisoned_error())
    }
}

#[derive(Debug)]
pub(super) struct TransactionIdAllocator {
    next: AtomicU64,
}

impl Default for TransactionIdAllocator {
    fn default() -> Self {
        Self {
            next: AtomicU64::new(1),
        }
    }
}

impl TransactionIdAllocator {
    pub(super) fn allocate(&self) -> Result<u64> {
        self.next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| {
                HawDBError::Execution("concurrent transaction id space is exhausted".to_string())
            })
    }
}

fn lock_manager_poisoned_error() -> HawDBError {
    HawDBError::Execution("concurrent lock manager is poisoned".to_string())
}

fn group_commit_coordinator_poisoned_error() -> HawDBError {
    HawDBError::Execution("WAL group commit coordinator is poisoned".to_string())
}

fn lock_timeout_error(timeout: Duration) -> HawDBError {
    HawDBError::Execution(format!(
        "transaction lock wait timed out after {} ms",
        timeout.as_millis()
    ))
}

#[cfg(test)]
mod group_commit_tests {
    use super::*;
    use std::num::{NonZeroU64, NonZeroUsize};

    fn test_config(max_entries: usize) -> WalGroupCommitConfig {
        WalGroupCommitConfig::benchmark_candidate(
            NonZeroUsize::new(max_entries).unwrap(),
            NonZeroU64::new(1024).unwrap(),
            Duration::ZERO,
        )
        .unwrap()
    }

    fn adaptive_test_config(max_delay: Duration) -> WalGroupCommitConfig {
        WalGroupCommitConfig::benchmark_adaptive_candidate(
            NonZeroUsize::new(8).unwrap(),
            NonZeroU64::new(1024).unwrap(),
            max_delay,
        )
        .unwrap()
    }

    #[cfg(windows)]
    #[test]
    fn adaptive_short_wait_preserves_fifo_and_defers_completion_until_execution() {
        let config = adaptive_test_config(Duration::from_micros(500));
        let sequencer = CommitSequencer::new(Database::new(), config);
        let first = Arc::new(QueuedCommit::new(successful_task()));
        let second = Arc::new(QueuedCommit::new(successful_task()));
        {
            let mut state = sequencer.group_commit.lock_state().unwrap();
            state.queue.push_back(Arc::clone(&first));
            state.queue.push_back(Arc::clone(&second));
        }
        sequencer.wait_for_group_commit_peers().unwrap();
        let state = sequencer.group_commit.lock_state().unwrap();
        assert_eq!(state.metrics.coalescing_wait_count, 1);
        assert_eq!(state.queue.len(), 2);
        assert!(Arc::ptr_eq(&state.queue[0], &first));
        assert!(Arc::ptr_eq(&state.queue[1], &second));
        drop(state);
        assert!(first.take_result().unwrap().is_none());
        assert!(second.take_result().unwrap().is_none());
    }

    #[test]
    fn queued_admission_outlives_consumed_callback_and_result_delivery() {
        let governor = hawdb_qos::RuntimeGovernor::detect(
            hawdb_qos::RuntimeGovernorConfig::shared_host(),
            hawdb_qos::IoConcurrencyBudget::new(2, 1),
        );
        let admission = Arc::new(
            governor
                .try_admit(hawdb_qos::RuntimeWorkRequest::mutation(
                    hawdb_qos::RuntimeWorkPriority::Foreground,
                    1,
                ))
                .unwrap(),
        );
        let request = QueuedCommit::new_with_admission(successful_task(), Some(admission.clone()));
        drop(admission); // The caller can disappear while the queue still owns work.
        let output = request.take_task().unwrap()(&mut Database::new()).unwrap();
        assert_eq!(governor.snapshot().active_foreground_tasks, 1);
        // The callback no longer exists. A real coordinator still has to sync.
        request.complete(Ok(output)).unwrap();
        assert_eq!(governor.snapshot().active_foreground_tasks, 1);
        request.take_result().unwrap().unwrap().unwrap();
        assert_eq!(governor.snapshot().active_foreground_tasks, 1);
        drop(request);
        assert_eq!(governor.snapshot().active_foreground_tasks, 0);
    }

    fn successful_task() -> CommitTask {
        Box::new(|_| Ok(QueryOutput::from_query_rows(Vec::new().into())))
    }

    #[test]
    fn liveness_check_distinguishes_completed_and_orphaned_requests() {
        let sequencer = CommitSequencer::new(Database::new(), test_config(2));
        let request = Arc::new(QueuedCommit::new(successful_task()));

        // Reproduce the state a leader would leave behind if it dequeued a
        // request and returned without completing it: no leader holds the
        // pipeline, and the request is in nobody's queue. Before this check
        // existed such a follower waited on the condvar forever, because the
        // only thread that could have woken it was already gone.
        let state = sequencer.group_commit.lock_state().unwrap();
        let error = state
            .assert_commit_is_accounted_for(&request)
            .expect_err("an unowned request must not be left waiting");
        assert!(
            error.to_string().contains("without being completed"),
            "unexpected error: {error}"
        );
        drop(state);

        // A request still queued, or one held by an active leader, is owned by
        // someone who will wake it, so waiting again is correct.
        let mut state = sequencer.group_commit.lock_state().unwrap();
        state.queue.push_back(Arc::clone(&request));
        assert!(state.assert_commit_is_accounted_for(&request).is_ok());
        state.queue.clear();
        state.leader_active = true;
        assert!(state.assert_commit_is_accounted_for(&request).is_ok());
        state.leader_active = false;

        // Completion and the timeout can become visible together. The request
        // is no longer owned at that point, but the next loop iteration can
        // still consume its result and must not report an inconsistency.
        request
            .complete(Ok(QueryOutput::from_query_rows(Vec::new().into())))
            .unwrap();
        assert!(state.assert_commit_is_accounted_for(&request).is_ok());
        assert!(request
            .take_result()
            .unwrap()
            .expect("completed request result must remain available")
            .is_ok());
    }

    #[test]
    fn panicking_group_commit_task_completes_followers_and_releases_leader() {
        let sequencer = CommitSequencer::new(Database::new(), test_config(2));
        let panicking = Arc::new(QueuedCommit::new(Box::new(|_| panic!("commit task panic"))));
        let follower = Arc::new(QueuedCommit::new(successful_task()));
        {
            let mut state = sequencer.group_commit.lock_state().unwrap();
            state.queue.push_back(Arc::clone(&panicking));
            state.queue.push_back(Arc::clone(&follower));
            state.leader_active = true;
        }

        sequencer.run_group_commit().unwrap();

        let panic_error = panicking
            .take_result()
            .unwrap()
            .expect("panicking request must complete")
            .unwrap_err();
        assert!(panic_error.to_string().contains("task panicked"));
        assert!(follower.take_result().unwrap().is_none());
        assert!(!sequencer.group_commit.lock_state().unwrap().leader_active);

        sequencer.group_commit.lock_state().unwrap().leader_active = true;
        sequencer.run_group_commit().unwrap();

        let follower_error = follower
            .take_result()
            .unwrap()
            .expect("queued follower must complete")
            .unwrap_err();
        assert!(follower_error.to_string().contains("sequencer is poisoned"));
        assert!(!sequencer.group_commit.lock_state().unwrap().leader_active);
    }

    #[test]
    fn consumed_group_commit_task_completes_the_group_and_releases_leader() {
        let sequencer = CommitSequencer::new(Database::new(), test_config(2));
        let consumed = Arc::new(QueuedCommit::new(successful_task()));
        drop(consumed.take_task().unwrap());
        let follower = Arc::new(QueuedCommit::new(successful_task()));
        {
            let mut state = sequencer.group_commit.lock_state().unwrap();
            state.queue.push_back(Arc::clone(&consumed));
            state.queue.push_back(Arc::clone(&follower));
            state.leader_active = true;
        }

        sequencer.run_group_commit().unwrap();

        let consumed_error = consumed
            .take_result()
            .unwrap()
            .expect("consumed request must complete")
            .unwrap_err();
        assert!(consumed_error.to_string().contains("already consumed"));
        assert!(follower
            .take_result()
            .unwrap()
            .expect("follower must complete")
            .is_ok());
        let state = sequencer.group_commit.lock_state().unwrap();
        assert!(!state.leader_active);
        assert_eq!(state.metrics.completed_commits, 1);
    }

    #[test]
    fn drain_yield_is_excluded_from_failed_group_metrics_and_real_error_is_retained() {
        let sequencer = CommitSequencer::new(Database::new(), test_config(2));

        // 1. A yield-only group leaves submitted == completed == 0 and group_count == 0.
        let yield_flag = Arc::new(AtomicBool::new(false));
        let task_flag = Arc::clone(&yield_flag);
        let yielding = Arc::new(QueuedCommit::new_with_admission_and_yield(
            Box::new(move |_| {
                task_flag.store(true, Ordering::Release);
                Err(HawDBError::branch_busy("automatic checkpoint capacity"))
            }),
            None,
            yield_flag,
        ));
        {
            let mut state = sequencer.group_commit.lock_state().unwrap();
            state.metrics.submitted_commits += 1;
            state.queue.push_back(Arc::clone(&yielding));
            state.leader_active = true;
        }
        sequencer.run_group_commit().unwrap();
        assert!(yielding.take_result().unwrap().unwrap().is_err());
        {
            let state = sequencer.group_commit.lock_state().unwrap();
            assert_eq!(state.metrics.submitted_commits, 0);
            assert_eq!(state.metrics.completed_commits, 0);
            assert_eq!(state.metrics.drain_yield_count, 1);
            assert_eq!(state.metrics.group_count, 0);
        }

        // 2. A group containing both a drain-yield and a real error still counts
        //    the real error as failed (submitted - completed == 1) and increments group_count.
        let yield_flag = Arc::new(AtomicBool::new(false));
        let task_flag = Arc::clone(&yield_flag);
        let yielding = Arc::new(QueuedCommit::new_with_admission_and_yield(
            Box::new(move |_| {
                task_flag.store(true, Ordering::Release);
                Err(HawDBError::branch_busy("automatic checkpoint capacity"))
            }),
            None,
            yield_flag,
        ));
        let failing = Arc::new(QueuedCommit::new(Box::new(|_| {
            Err(HawDBError::Execution("real failure".to_string()))
        })));
        {
            let mut state = sequencer.group_commit.lock_state().unwrap();
            state.metrics.submitted_commits += 2;
            state.queue.push_back(Arc::clone(&yielding));
            state.queue.push_back(Arc::clone(&failing));
            state.leader_active = true;
        }
        sequencer.run_group_commit().unwrap();
        assert!(failing.take_result().unwrap().unwrap().is_err());
        {
            let state = sequencer.group_commit.lock_state().unwrap();
            assert_eq!(state.metrics.submitted_commits, 1);
            assert_eq!(state.metrics.completed_commits, 0);
            assert_eq!(state.metrics.drain_yield_count, 2);
            assert_eq!(state.metrics.group_count, 1);
        }

        // 3. Re-entry succeeds cleanly: submitted == 2, completed == 1 (only the real error remains).
        let retry = Arc::new(QueuedCommit::new(successful_task()));
        {
            let mut state = sequencer.group_commit.lock_state().unwrap();
            state.metrics.submitted_commits += 1;
            state.queue.push_back(Arc::clone(&retry));
            state.leader_active = true;
        }
        sequencer.run_group_commit().unwrap();
        assert!(retry.take_result().unwrap().unwrap().is_ok());
        {
            let state = sequencer.group_commit.lock_state().unwrap();
            assert_eq!(state.metrics.submitted_commits, 2);
            assert_eq!(state.metrics.completed_commits, 1);
            assert_eq!(state.metrics.drain_yield_count, 2);
            assert_eq!(state.metrics.group_count, 2);
        }
    }

    #[test]
    fn adaptive_fsync_window_uses_completed_bucket_average_lower_envelope() {
        let origin = Instant::now();
        let mut window = AdaptiveFsyncWindow::new(origin);
        for _ in 0..ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES {
            window.record(origin + Duration::from_millis(1), 4_000);
        }
        assert_eq!(
            window.estimate(origin + Duration::from_millis(50)),
            AdaptiveFsyncEstimate::default()
        );
        assert_eq!(
            window.estimate(origin + ADAPTIVE_FSYNC_BUCKET_DURATION),
            AdaptiveFsyncEstimate {
                baseline_micros: Some(4_000),
                sample_count: ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES,
            }
        );

        for _ in 0..ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES {
            window.record(origin + Duration::from_millis(110), 8_000);
        }
        assert_eq!(
            window.estimate(origin + Duration::from_millis(200)),
            AdaptiveFsyncEstimate {
                baseline_micros: Some(4_000),
                sample_count: ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES * 2,
            }
        );
        assert_eq!(
            window.estimate(origin + Duration::from_millis(10_100)),
            AdaptiveFsyncEstimate {
                baseline_micros: Some(8_000),
                sample_count: ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES,
            }
        );
    }

    #[test]
    fn adaptive_delay_is_derived_from_the_completed_baseline() {
        let origin = Instant::now();
        let config = adaptive_test_config(Duration::from_micros(500));
        let mut state = GroupCommitState::new(config, origin);
        for _ in 0..ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES {
            state
                .fsync_window
                .record(origin + Duration::from_millis(1), 4_000);
        }
        assert_eq!(
            effective_group_commit_delay_at(
                &mut state,
                config,
                origin + ADAPTIVE_FSYNC_BUCKET_DURATION,
            ),
            Duration::from_micros(300)
        );
        assert_eq!(
            state.metrics.last_wait_decision,
            WalGroupCommitWaitDecision::AdaptiveDelay
        );
        assert_eq!(state.metrics.effective_delay_micros, 300);
    }

    #[test]
    fn adaptive_delay_uses_bounded_fallback_before_the_completed_sample_floor() {
        let origin = Instant::now();
        let config = adaptive_test_config(Duration::from_micros(500));
        let mut state = GroupCommitState::new(config, origin);
        for _ in 0..ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES - 1 {
            state
                .fsync_window
                .record(origin + Duration::from_millis(1), 4_000);
        }
        assert_eq!(
            effective_group_commit_delay_at(
                &mut state,
                config,
                origin + ADAPTIVE_FSYNC_BUCKET_DURATION,
            ),
            DEFAULT_WAL_GROUP_COMMIT_MAX_DELAY
        );
        assert_eq!(
            state.metrics.last_wait_decision,
            WalGroupCommitWaitDecision::AdaptiveFallbackDelay
        );
        assert_eq!(state.metrics.adaptive_fallback_count, 1);
        assert_eq!(
            state.metrics.fsync_baseline_sample_count,
            ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES - 1
        );

        let short_origin = Instant::now();
        let short_config = adaptive_test_config(Duration::from_micros(40));
        let mut short_state = GroupCommitState::new(short_config, short_origin);
        assert_eq!(
            effective_group_commit_delay_at(&mut short_state, short_config, short_origin),
            Duration::ZERO
        );
        assert_eq!(
            short_state.metrics.last_wait_decision,
            WalGroupCommitWaitDecision::BelowUsefulDelay
        );
        assert_eq!(short_state.metrics.adaptive_fallback_count, 1);
    }

    #[test]
    fn adaptive_delay_falls_back_after_the_recent_window_expires() {
        let origin = Instant::now();
        let config = adaptive_test_config(Duration::from_micros(500));
        let mut state = GroupCommitState::new(config, origin);
        for _ in 0..ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES {
            state
                .fsync_window
                .record(origin + Duration::from_millis(1), 4_000);
        }
        assert_eq!(
            effective_group_commit_delay_at(
                &mut state,
                config,
                origin + ADAPTIVE_FSYNC_BUCKET_DURATION,
            ),
            Duration::from_micros(300)
        );

        assert_eq!(
            effective_group_commit_delay_at(
                &mut state,
                config,
                origin + Duration::from_millis(10_200),
            ),
            DEFAULT_WAL_GROUP_COMMIT_MAX_DELAY
        );
        assert_eq!(
            state.metrics.last_wait_decision,
            WalGroupCommitWaitDecision::AdaptiveFallbackDelay
        );
        assert_eq!(state.metrics.adaptive_fallback_count, 1);
        assert_eq!(state.metrics.fsync_baseline_sample_count, 0);
    }

    #[test]
    fn adaptive_delay_matrix_tracks_fast_and_slow_fsync_baselines() {
        let cases = [
            (
                50,
                Duration::ZERO,
                WalGroupCommitWaitDecision::BelowUsefulDelay,
                0,
            ),
            (
                400,
                Duration::ZERO,
                WalGroupCommitWaitDecision::BelowUsefulDelay,
                0,
            ),
            (
                3_500,
                Duration::from_micros(262),
                WalGroupCommitWaitDecision::AdaptiveDelay,
                0,
            ),
            (
                20_000,
                Duration::from_micros(500),
                WalGroupCommitWaitDecision::AdaptiveDelay,
                1,
            ),
        ];
        for (fsync_micros, expected_delay, expected_decision, expected_clamps) in cases {
            let origin = Instant::now();
            let config = adaptive_test_config(Duration::from_micros(500));
            let mut state = GroupCommitState::new(config, origin);
            for _ in 0..ADAPTIVE_FSYNC_MIN_COMPLETED_SAMPLES {
                state
                    .fsync_window
                    .record(origin + Duration::from_millis(1), fsync_micros);
            }

            assert_eq!(
                effective_group_commit_delay_at(
                    &mut state,
                    config,
                    origin + ADAPTIVE_FSYNC_BUCKET_DURATION,
                ),
                expected_delay
            );
            assert_eq!(state.metrics.last_wait_decision, expected_decision);
            assert_eq!(state.metrics.adaptive_delay_clamp_count, expected_clamps);
        }
    }
}

#[cfg(test)]
mod lock_wait_tests {
    use super::*;
    use crate::api::transaction_locks::LockMode;
    use std::sync::mpsc;

    fn acquire(
        manager: &LockManager,
        id: u64,
        request: LockRequest,
        timeout: Duration,
    ) -> Result<()> {
        manager
            .acquire(id, &[request], Instant::now(), timeout)
            .map_err(Into::into)
    }

    fn wait_until_queued(manager: &LockManager, id: u64) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !manager.is_waiting(id) {
            assert!(Instant::now() < deadline, "waiter did not enter queue");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn lock_wait_queue_new_edge_wakes_indirectly_blocked_holder() {
        // W waits on A's node. B waits behind W with no conflicting owner.
        // When A queues behind B's relationship, B must be woken to pass W
        // even though nobody has yet released a lock.
        let manager = Arc::new(LockManager::default());
        let timeout = Duration::from_secs(10);
        let relationship = LockRequest::graph_relationship(LockMode::Exclusive, 1);
        acquire(
            &manager,
            1,
            LockRequest::graph_node(LockMode::Exclusive, 1),
            Duration::ZERO,
        )
        .unwrap();
        acquire(&manager, 2, relationship.clone(), Duration::ZERO).unwrap();
        let spawn = |id, request| {
            let other = Arc::clone(&manager);
            std::thread::spawn(move || {
                let result = acquire(&other, id, request, timeout);
                other.release(id);
                result
            })
        };
        let w = spawn(3, LockRequest::graph_all_nodes(LockMode::Exclusive));
        wait_until_queued(&manager, 3);
        let b = spawn(2, LockRequest::graph_node(LockMode::Exclusive, 2));
        wait_until_queued(&manager, 2);
        let a = spawn(1, relationship);
        for worker in [b, a, w] {
            worker.join().unwrap().unwrap();
        }
        assert!(manager.lock_state().unwrap().signals.is_empty());
    }

    #[test]
    #[ignore = "manual independent lock handoff measurement"]
    fn measure_wait_queue_handoff() {
        for n in [8_u64, 32, 64, 128, 512] {
            let manager = Arc::new(LockManager::default());
            let (sent, received) = mpsc::channel();
            let mut threads = Vec::new();
            for key in 1..=n {
                let request = LockRequest::graph_node(LockMode::Exclusive, key);
                acquire(&manager, key, request.clone(), Duration::ZERO).unwrap();
                let other = Arc::clone(&manager);
                let sent = sent.clone();
                threads.push(
                    std::thread::Builder::new()
                        .stack_size(512 * 1024)
                        .spawn(move || {
                            acquire(&other, n + key, request, Duration::from_secs(120)).unwrap();
                            sent.send(key).unwrap();
                        })
                        .unwrap(),
                );
            }
            for key in 1..=n {
                wait_until_queued(&manager, n + key);
            }
            let mut samples = Vec::with_capacity(n as usize);
            let start = Instant::now();
            for key in 1..=n {
                let before = Instant::now();
                manager.release(key);
                assert_eq!(received.recv_timeout(Duration::from_secs(30)).unwrap(), key);
                samples.push(before.elapsed().as_nanos());
            }
            let rate = n as f64 / start.elapsed().as_secs_f64();
            samples.sort_unstable();
            println!(
                "waiters={n} handoffs_per_sec={rate:.0} p50_ns={} p99_ns={}",
                samples[samples.len() / 2],
                samples[(samples.len() * 99).div_ceil(100) - 1]
            );
            for t in threads {
                t.join().unwrap();
            }
            for key in 1..=n {
                manager.release(n + key);
            }
        }
    }
    #[test]
    fn lock_wait_queue_stops_optimistic_arrivals_from_bypassing_older_owner() {
        let manager = Arc::new(LockManager::default());
        let optimistic = LockRequest::database(LockMode::OptimisticCommit);
        acquire(&manager, 1, optimistic.clone(), Duration::ZERO).unwrap();
        let (granted, received) = mpsc::channel();
        let (retire, retirement) = mpsc::channel();
        let other = Arc::clone(&manager);
        let waiter = std::thread::spawn(move || {
            acquire(
                &other,
                2,
                LockRequest::database(LockMode::Exclusive),
                Duration::from_secs(5),
            )
            .unwrap();
            granted.send(()).unwrap();
            retirement.recv_timeout(Duration::from_secs(5)).unwrap();
            other.release(2);
        });
        wait_until_queued(&manager, 2);
        for id in 3..35 {
            let result = manager.acquire(
                id,
                std::slice::from_ref(&optimistic),
                Instant::now(),
                Duration::ZERO,
            );
            manager.release(id);
            assert!(matches!(result, Err(LockAcquireError::Retryable(_))));
        }
        // Already-owned coverage is not a new grant and must remain usable.
        acquire(&manager, 1, optimistic.clone(), Duration::ZERO).unwrap();
        manager.release(1);
        received.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(acquire(&manager, 35, optimistic.clone(), Duration::ZERO).is_err());
        retire.send(()).unwrap();
        waiter.join().unwrap();
        acquire(&manager, 36, optimistic, Duration::ZERO).unwrap();
        manager.release(36);
    }

    #[test]
    fn lock_wait_queue_timeout_wakes_successor_without_owner_retirement() {
        let manager = Arc::new(LockManager::default());
        acquire(
            &manager,
            1,
            LockRequest::graph_node(LockMode::Shared, 1),
            Duration::ZERO,
        )
        .unwrap();
        let other = Arc::clone(&manager);
        let older = std::thread::spawn(move || {
            acquire(
                &other,
                2,
                LockRequest::database(LockMode::Exclusive),
                Duration::from_secs(1),
            )
        });
        wait_until_queued(&manager, 2);
        let (sent, received) = mpsc::channel();
        let other = Arc::clone(&manager);
        let younger = std::thread::spawn(move || {
            let result = acquire(
                &other,
                3,
                LockRequest::graph_node(LockMode::Exclusive, 2),
                Duration::from_secs(5),
            );
            sent.send(result).unwrap();
            other.release(3);
        });
        wait_until_queued(&manager, 3);
        assert!(older
            .join()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("transaction lock wait timed out"));
        received
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        younger.join().unwrap();
        assert!(manager
            .covers_all(1, &[LockRequest::graph_node(LockMode::Shared, 1)])
            .unwrap());
        manager.release(1);
    }

    #[test]
    fn lock_wait_queue_lets_a_lock_holder_pass_a_queued_database_exclusive() {
        // Maintenance `Database` X queues behind user transaction 1's row lock;
        // transaction 1 then asks for another lock. It must not queue behind
        // the X that waits for it (a certain deadlock, hawdb#24 / mem#85): it
        // is granted, and the X is granted once transaction 1 releases.
        let manager = Arc::new(LockManager::default());
        acquire(
            &manager,
            1,
            LockRequest::graph_node(LockMode::Exclusive, 1),
            Duration::ZERO,
        )
        .unwrap();
        let other = Arc::clone(&manager);
        let waiter = std::thread::spawn(move || {
            let result = acquire(
                &other,
                2,
                LockRequest::database(LockMode::Exclusive),
                Duration::from_secs(10),
            );
            other.release(2);
            result
        });
        wait_until_queued(&manager, 2);
        acquire(
            &manager,
            1,
            LockRequest::graph_node(LockMode::Exclusive, 2),
            Duration::from_secs(1),
        )
        .expect("a holder must pass the queued exclusive instead of deadlocking");
        // A transaction that holds nothing the X waits for still queues behind it.
        let blocked = manager
            .acquire(
                3,
                &[LockRequest::graph_node(LockMode::Exclusive, 9)],
                Instant::now(),
                Duration::ZERO,
            )
            .unwrap_err();
        assert!(matches!(blocked, LockAcquireError::Retryable(_)));
        manager.release(3);
        // The exclusive is not starved: it is granted once the holder is done.
        manager.release(1);
        waiter.join().unwrap().unwrap();
    }

    #[test]
    fn lock_wait_queue_holder_passes_repeatedly_and_new_arrivals_stay_behind() {
        let manager = Arc::new(LockManager::default());
        acquire(
            &manager,
            1,
            LockRequest::graph_node(LockMode::Exclusive, 1),
            Duration::ZERO,
        )
        .unwrap();
        let other = Arc::clone(&manager);
        let waiter = std::thread::spawn(move || {
            let result = acquire(
                &other,
                2,
                LockRequest::database(LockMode::Exclusive),
                Duration::from_secs(10),
            );
            other.release(2);
            result
        });
        wait_until_queued(&manager, 2);
        for node in 10..15 {
            acquire(
                &manager,
                1,
                LockRequest::graph_node(LockMode::Exclusive, node),
                Duration::from_secs(1),
            )
            .expect("the holder passes the queued exclusive every time");
            // A transaction that holds nothing the X waits for stays behind it.
            let blocked = manager
                .acquire(
                    3,
                    &[LockRequest::graph_node(LockMode::Exclusive, 100 + node)],
                    Instant::now(),
                    Duration::ZERO,
                )
                .unwrap_err();
            assert!(matches!(blocked, LockAcquireError::Retryable(_)));
            manager.release(3);
        }
        manager.release(1);
        waiter.join().unwrap().unwrap();
    }

    #[test]
    fn lock_wait_queue_holder_passes_a_waiter_that_only_indirectly_waits_for_it() {
        // A holds R1; maintenance X (W) waits for A; V holds nothing A needs and
        // queues behind W for R2. A then asks for R2: V waits for A only through
        // W. Queueing A behind V would close A -> V -> W -> A.
        let manager = Arc::new(LockManager::default());
        acquire(
            &manager,
            1,
            LockRequest::graph_node(LockMode::Exclusive, 1),
            Duration::ZERO,
        )
        .unwrap();
        let (granted, received) = mpsc::channel();
        let m = Arc::clone(&manager);
        let w = std::thread::spawn(move || {
            acquire(
                &m,
                2,
                LockRequest::database(LockMode::Exclusive),
                Duration::from_secs(10),
            )
            .unwrap();
            granted.send("W").unwrap();
            std::thread::sleep(Duration::from_millis(50));
            m.release(2);
        });
        wait_until_queued(&manager, 2);
        let (v_granted, v_received) = mpsc::channel();
        let m = Arc::clone(&manager);
        let v = std::thread::spawn(move || {
            acquire(
                &m,
                3,
                LockRequest::graph_node(LockMode::Exclusive, 2),
                Duration::from_secs(10),
            )
            .unwrap();
            v_granted.send("V").unwrap();
            m.release(3);
        });
        wait_until_queued(&manager, 3);
        acquire(
            &manager,
            1,
            LockRequest::graph_node(LockMode::Exclusive, 2),
            Duration::from_secs(1),
        )
        .expect("A passes both W and V instead of closing A -> V -> W -> A");
        manager.release(1);
        // W (the maintenance exclusive) is granted once A is done, then V; V is not starved.
        assert_eq!(received.recv_timeout(Duration::from_secs(5)).unwrap(), "W");
        assert_eq!(
            v_received.recv_timeout(Duration::from_secs(5)).unwrap(),
            "V"
        );
        w.join().unwrap();
        v.join().unwrap();
    }

    #[test]
    fn lock_wait_queue_still_detects_a_real_two_transaction_cycle() {
        let manager = Arc::new(LockManager::default());
        acquire(
            &manager,
            1,
            LockRequest::graph_node(LockMode::Exclusive, 1),
            Duration::ZERO,
        )
        .unwrap();
        acquire(
            &manager,
            2,
            LockRequest::graph_node(LockMode::Exclusive, 2),
            Duration::ZERO,
        )
        .unwrap();
        let other = Arc::clone(&manager);
        let waiter = std::thread::spawn(move || {
            let result = acquire(
                &other,
                2,
                LockRequest::graph_node(LockMode::Exclusive, 1),
                Duration::from_secs(5),
            );
            other.release(2);
            result
        });
        wait_until_queued(&manager, 2);
        let error = manager
            .acquire(
                1,
                &[LockRequest::graph_node(LockMode::Exclusive, 2)],
                Instant::now(),
                Duration::from_secs(1),
            )
            .unwrap_err();
        let LockAcquireError::AbortTransaction(error) = error else {
            panic!("a deadlock must abort its victim");
        };
        assert!(error
            .to_string()
            .contains("transaction 1 selected as victim"));
        manager.release(1);
        waiter.join().unwrap().unwrap();
    }
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
mod checkpoint_read_tests;
