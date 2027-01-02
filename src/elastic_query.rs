// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Native opt-in prepared read execution with independently owned memory.

use crate::{Database, HawDBError, QueryOutput, QueryRequest, RuntimeTaskContext};
use hawdb_core::time::{Duration, Instant};
use hawdb_core::{ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope};
use hawdb_executor::memory::ExecutionMemoryRequirements;
use hawdb_qos::unstable::{
    ElasticBenefitPolicy, ElasticMemoryError, ElasticMemoryPool, ElasticQueryMemorySnapshot,
};
use hawdb_qos::{RuntimeAdmissionWaitError, RuntimeGovernor, RuntimeWorkPriority};
use std::num::{NonZeroU64, NonZeroU8, NonZeroUsize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

pub(crate) mod observation;
use observation::ObservationGuard;
pub use observation::{
    ElasticQueryExecutionReport, ElasticQueryObservation, ElasticQueryOutcome, ElasticQueryPhase,
    ElasticQueryReport,
};

/// Attach the persistent clean segment cache to the query memory domain.
/// Existing unpinned cache entries are discarded; outstanding pins refuse the
/// attachment without changing cache ownership. Call at a host-controlled idle
/// boundary. In-memory databases without a segment cache are unsupported.
pub fn attach_elastic_cache(
    database: &Database,
    pool: &ElasticMemoryPool,
    floor: NonZeroU64,
    reclaim_batch: NonZeroU64,
) -> Result<(), ElasticQueryError> {
    database.attach_elastic_segment_cache(pool, floor, reclaim_batch)
}

/// Default elastic pool grant quantum (4 KiB, clamped to `pool_bytes`).
pub const DEFAULT_ELASTIC_V2_QUANTUM_BYTES: u64 = 4 * 1024;
/// Default bounded concurrent/retained owner inventory for a unified V2 domain.
pub const DEFAULT_ELASTIC_V2_MAX_OWNERS: usize = 64;
/// Default admission wait timeout for elastic read queries.
pub const DEFAULT_ELASTIC_V2_ADMISSION_TIMEOUT: Duration = Duration::from_secs(30);
/// Default protected clean-cache floor (4 KiB, clamped to cache and pool limits).
pub const DEFAULT_ELASTIC_V2_CACHE_FLOOR_BYTES: u64 = 4 * 1024;
/// Default clean-cache reclaim batch (64 KiB, clamped to cache and pool limits).
pub const DEFAULT_ELASTIC_V2_CACHE_RECLAIM_BATCH_BYTES: u64 = 64 * 1024;

/// Unified host configuration for the V2 elastic memory domain (governed query
/// pool + clean segment cache cooperation + benefit-aware scheduling + external
/// shortest-path graph state). All byte limits are explicit host choices; no
/// fraction of installed physical RAM is inferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElasticV2Config {
    pool_bytes: NonZeroU64,
    quantum_bytes: NonZeroU64,
    max_owners: NonZeroUsize,
    initial_bytes: NonZeroU64,
    hard_bytes: NonZeroU64,
    admission_timeout: Duration,
    benefit_policy: Option<ElasticBenefitPolicy>,
    external_graph_spill: bool,
    cache_cooperation: Option<(NonZeroU64, NonZeroU64)>,
}

impl ElasticV2Config {
    /// Creates a unified V2 configuration with explicit pool, initial target,
    /// and per-query hard ceiling. Defaults enable benefit-aware scheduling
    /// (1 s freshness, 5 s aging, max weight 4), external graph spill, and
    /// clean segment cache cooperation (clamped automatically to cache capacity
    /// on persistent databases and skipped on in-memory databases).
    pub fn new(
        pool_bytes: NonZeroU64,
        initial_bytes: NonZeroU64,
        hard_bytes: NonZeroU64,
    ) -> Result<Self, ElasticMemoryError> {
        if initial_bytes > hard_bytes || hard_bytes > pool_bytes {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        let quantum_bytes = NonZeroU64::new(DEFAULT_ELASTIC_V2_QUANTUM_BYTES.min(pool_bytes.get()))
            .expect("clamped quantum is non-zero");
        let max_owners =
            NonZeroUsize::new(DEFAULT_ELASTIC_V2_MAX_OWNERS).expect("default max owners > 0");
        let benefit_policy = Some(
            ElasticBenefitPolicy::new(
                Duration::from_secs(1),
                Duration::from_secs(5),
                NonZeroU8::new(4).expect("weight 4 is non-zero"),
            )
            .expect("default V2 benefit policy is valid"),
        );
        let cache_cooperation = if pool_bytes.get() >= 2 {
            let max_default_floor = (pool_bytes.get() / 4).max(1);
            let cache_floor =
                NonZeroU64::new(DEFAULT_ELASTIC_V2_CACHE_FLOOR_BYTES.min(max_default_floor))
                    .expect("clamped cache floor is non-zero");
            let cache_batch =
                NonZeroU64::new(DEFAULT_ELASTIC_V2_CACHE_RECLAIM_BATCH_BYTES.min(pool_bytes.get()))
                    .expect("clamped cache batch is non-zero");
            Some((cache_floor, cache_batch))
        } else {
            None
        };
        Ok(Self {
            pool_bytes,
            quantum_bytes,
            max_owners,
            initial_bytes,
            hard_bytes,
            admission_timeout: DEFAULT_ELASTIC_V2_ADMISSION_TIMEOUT,
            benefit_policy,
            external_graph_spill: true,
            cache_cooperation,
        })
    }

    pub fn with_quantum_bytes(mut self, quantum_bytes: NonZeroU64) -> Self {
        self.quantum_bytes = quantum_bytes;
        self
    }

    pub fn with_max_owners(mut self, max_owners: NonZeroUsize) -> Self {
        self.max_owners = max_owners;
        self
    }

    pub fn with_admission_timeout(mut self, admission_timeout: Duration) -> Self {
        self.admission_timeout = admission_timeout;
        self
    }

    pub fn with_benefit_policy(mut self, benefit_policy: Option<ElasticBenefitPolicy>) -> Self {
        self.benefit_policy = benefit_policy;
        self
    }

    pub fn with_external_graph_spill(mut self, enabled: bool) -> Self {
        self.external_graph_spill = enabled;
        self
    }

    pub fn with_cache_cooperation(
        mut self,
        floor_bytes: NonZeroU64,
        reclaim_batch_bytes: NonZeroU64,
    ) -> Result<Self, ElasticMemoryError> {
        if floor_bytes >= self.pool_bytes {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        self.cache_cooperation = Some((floor_bytes, reclaim_batch_bytes));
        Ok(self)
    }

    pub fn without_cache_cooperation(mut self) -> Self {
        self.cache_cooperation = None;
        self
    }

    pub const fn pool_bytes(&self) -> NonZeroU64 {
        self.pool_bytes
    }

    pub const fn quantum_bytes(&self) -> NonZeroU64 {
        self.quantum_bytes
    }

    pub const fn max_owners(&self) -> NonZeroUsize {
        self.max_owners
    }

    pub const fn initial_bytes(&self) -> NonZeroU64 {
        self.initial_bytes
    }

    pub const fn hard_bytes(&self) -> NonZeroU64 {
        self.hard_bytes
    }

    pub const fn admission_timeout(&self) -> Duration {
        self.admission_timeout
    }

    pub const fn benefit_policy(&self) -> Option<ElasticBenefitPolicy> {
        self.benefit_policy
    }

    pub const fn external_graph_spill(&self) -> bool {
        self.external_graph_spill
    }

    pub fn cache_floor_bytes(&self) -> Option<NonZeroU64> {
        self.cache_cooperation.map(|(floor, _)| floor)
    }

    pub fn cache_reclaim_batch_bytes(&self) -> Option<NonZeroU64> {
        self.cache_cooperation.map(|(_, batch)| batch)
    }

    pub fn query_options(&self) -> ElasticQueryOptions {
        ElasticQueryOptions {
            initial_bytes: self.initial_bytes,
            hard_bytes: self.hard_bytes,
            admission_timeout: self.admission_timeout,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ElasticV2Domain {
    pub(crate) pool: ElasticMemoryPool,
    pub(crate) options: ElasticQueryOptions,
}

impl ElasticV2Domain {
    pub(crate) fn activate(
        database: &Database,
        governor: RuntimeGovernor,
        config: ElasticV2Config,
    ) -> Result<Self, ElasticQueryError> {
        let cache_attachment = if let Some((floor, reclaim_batch)) = config.cache_cooperation
            && let Some(cache_snap) = database
                .segment_cache_snapshot()
                .map_err(ElasticQueryError::Query)?
            && cache_snap.capacity_bytes > 0
            && config.pool_bytes.get() >= 2
        {
            if config.max_owners.get() < 2 {
                return Err(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy));
            }
            let max_cache = cache_snap.capacity_bytes.min(config.pool_bytes.get());
            let max_floor = max_cache.min(config.pool_bytes.get() - 1);
            let eff_floor = NonZeroU64::new(floor.get().min(max_floor).max(1))
                .expect("clamped cache floor is non-zero");
            let eff_batch = NonZeroU64::new(reclaim_batch.get().min(max_cache).max(1))
                .expect("clamped cache reclaim batch is non-zero");
            Some((eff_floor, eff_batch))
        } else {
            None
        };
        let pool = ElasticMemoryPool::new_governed(
            governor,
            config.pool_bytes,
            config.quantum_bytes,
            config.max_owners,
        )
        .map_err(ElasticQueryError::Memory)?;
        pool.set_benefit_policy(config.benefit_policy);
        pool.set_external_graph_spill(config.external_graph_spill);
        if let Some((eff_floor, eff_batch)) = cache_attachment {
            database.attach_elastic_segment_cache(&pool, eff_floor, eff_batch)?;
        }
        Ok(Self {
            pool,
            options: config.query_options(),
        })
    }
}

/// Shared non-blocking handle for live V2 domain activation and rollback across
/// [`crate::HawDBEmbedded`] and [`crate::HawDBTokioEmbedded`].
#[derive(Debug, Default)]
pub(crate) struct ElasticV2Slot {
    enabled: AtomicBool,
    domain: RwLock<Option<Arc<ElasticV2Domain>>>,
}

impl ElasticV2Slot {
    #[inline]
    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    pub(crate) fn active(&self) -> Option<Arc<ElasticV2Domain>> {
        if !self.is_enabled() {
            return None;
        }
        self.domain
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub(crate) fn install(&self, domain: Arc<ElasticV2Domain>) -> Option<Arc<ElasticV2Domain>> {
        let mut guard = self
            .domain
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous = guard.replace(domain);
        self.enabled.store(true, Ordering::Release);
        previous
    }

    /// Non-blocking rollback: routes all subsequent queries back to fixed
    /// admission while allowing in-flight queries and retained result leases
    /// to drain cleanly under their original grants.
    pub(crate) fn clear(&self) -> Option<Arc<ElasticV2Domain>> {
        let mut guard = self
            .domain
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.enabled.store(false, Ordering::Release);
        guard.take()
    }
}

/// Indirection owned by [`crate::embedded_concurrent::owner::EmbeddedOwner`]
/// and shared with [`crate::HawDBTokioEmbedded`] so full handle replacement via
/// `with_embedded_mut` follows the replacement handle's distinct
/// [`ElasticV2Slot`] while isolating any outgoing handle and preserving
/// non-blocking rollback without taking the embedded mutex.
#[derive(Debug)]
pub(crate) struct ElasticV2SlotBinding {
    slot: RwLock<Arc<ElasticV2Slot>>,
}

impl ElasticV2SlotBinding {
    pub(crate) fn new(slot: Arc<ElasticV2Slot>) -> Self {
        Self {
            slot: RwLock::new(slot),
        }
    }

    #[cfg(all(test, feature = "tokio-runtime"))]
    pub(crate) fn is_enabled(&self) -> bool {
        self.slot
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_enabled()
    }

    #[cfg(feature = "tokio-runtime")]
    pub(crate) fn active(&self) -> Option<Arc<ElasticV2Domain>> {
        self.slot
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active()
    }

    #[cfg(feature = "tokio-runtime")]
    pub(crate) fn clear(&self) -> Option<Arc<ElasticV2Domain>> {
        self.slot
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear()
    }

    pub(crate) fn follow_replacement(&self, replacement: Arc<ElasticV2Slot>) {
        if Arc::ptr_eq(
            &self
                .slot
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            &replacement,
        ) {
            return;
        }
        let mut guard = self
            .slot
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if Arc::ptr_eq(&*guard, &replacement) {
            return;
        }
        let retired_replacement = replacement.clear();
        let previous = std::mem::replace(&mut *guard, replacement);
        let retired_previous = previous.clear();
        drop(guard);
        drop((retired_replacement, retired_previous));
    }
}

pub(crate) fn elastic_memory_error_to_hawdb_error(
    error: ElasticMemoryError,
    domain: &ElasticV2Domain,
) -> HawDBError {
    match error {
        ElasticMemoryError::Stopped(reason) => HawDBError::RuntimeTaskStopped(reason),
        ElasticMemoryError::Governor(error) => HawDBError::from(error),
        ElasticMemoryError::HardLimit => HawDBError::from(ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope: ResourceBudgetScope::Query,
            owner: "elastic query memory".to_string(),
            memory_class: None,
            requested: 0,
            used: 0,
            budget: domain.options.hard_bytes.get(),
            budget_option: hawdb_core::ResourceBudgetOption::ElasticV2ConfigHardBytes,
            message: format!("elastic query memory admission failed: {error}"),
            retryable: false,
        }),
        ElasticMemoryError::Capacity | ElasticMemoryError::TimedOut => {
            let snapshot = domain.pool.snapshot();
            HawDBError::from(ResourceBudgetError {
                resource: ResourceBudgetKind::MemoryBytes,
                scope: ResourceBudgetScope::SharedPool,
                owner: "elastic query memory".to_string(),
                memory_class: None,
                requested: 0,
                used: snapshot.granted_bytes,
                budget: snapshot.limit_bytes,
                budget_option: hawdb_core::ResourceBudgetOption::ElasticV2ConfigPoolBytes,
                message: format!("elastic query memory admission failed: {error}"),
                retryable: true,
            })
        }
        ElasticMemoryError::InvalidPolicy
        | ElasticMemoryError::Closed
        | ElasticMemoryError::IdentityExhausted => {
            HawDBError::Execution(format!("elastic query memory error: {error}"))
        }
    }
}

/// Explicit host choices; no percentage of installed RAM is inferred.
#[derive(Debug, Clone, Copy)]
pub struct ElasticQueryOptions {
    pub(crate) initial_bytes: NonZeroU64,
    pub(crate) hard_bytes: NonZeroU64,
    pub(crate) admission_timeout: Duration,
}

impl ElasticQueryOptions {
    pub fn new(
        initial_bytes: NonZeroU64,
        hard_bytes: NonZeroU64,
        admission_timeout: Duration,
    ) -> Result<Self, ElasticMemoryError> {
        if initial_bytes > hard_bytes {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        Ok(Self {
            initial_bytes,
            hard_bytes,
            admission_timeout,
        })
    }
}

/// Existing query result ownership, plus a separate experimental report.
#[derive(Debug)]
pub struct ElasticQueryOutput {
    pub output: QueryOutput,
    pub requirements: ExecutionMemoryRequirements,
    /// Snapshot before closing execution; result leases remain charged after
    /// return, but unused credits and CPU/I/O slots are released.
    pub memory: ElasticQueryMemorySnapshot,
}

#[derive(Debug)]
pub enum ElasticQueryError {
    Query(HawDBError),
    Memory(ElasticMemoryError),
    Admission(RuntimeAdmissionWaitError),
    UnsupportedStatement,
}

impl std::fmt::Display for ElasticQueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Query(error) => error.fmt(f),
            Self::Memory(error) => error.fmt(f),
            Self::Admission(error) => error.fmt(f),
            Self::UnsupportedStatement => {
                f.write_str("elastic prepared execution requires a read-only physical plan")
            }
        }
    }
}

impl std::error::Error for ElasticQueryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Query(error) => Some(error),
            Self::Memory(error) => Some(error),
            Self::Admission(error) => Some(error),
            Self::UnsupportedStatement => None,
        }
    }
}

/// Prepare once, admit the plan's startup floor, then execute that same plan.
/// The caller exclusively borrows the database while waiting; call this on a
/// synchronous worker, not on a Tokio runtime worker. Queued memory owns no CPU
/// slot. Mutations retain their existing fixed admission/publication protocol.
pub fn query_elastic(
    database: &mut Database,
    request: QueryRequest<'_>,
    pool: &ElasticMemoryPool,
    options: ElasticQueryOptions,
) -> Result<ElasticQueryOutput, ElasticQueryError> {
    let mut observation = ObservationGuard::begin(None)?;
    query_elastic_inner(database, request, pool, options, &mut observation)
}

/// Execute with a one-shot diagnostic observation, preserving the ordinary
/// result/error contract. Reusing an observation is refused before execution.
pub fn query_elastic_observed(
    database: &mut Database,
    request: QueryRequest<'_>,
    pool: &ElasticMemoryPool,
    options: ElasticQueryOptions,
    observation: &ElasticQueryObservation,
) -> Result<ElasticQueryOutput, ElasticQueryError> {
    let mut observation = ObservationGuard::begin(Some(observation))?;
    let result = query_elastic_inner(database, request, pool, options, &mut observation);
    observation.finish(ElasticQueryOutcome::from_result(&result));
    result
}

fn query_elastic_inner(
    database: &mut Database,
    request: QueryRequest<'_>,
    pool: &ElasticMemoryPool,
    options: ElasticQueryOptions,
    observation: &mut ObservationGuard,
) -> Result<ElasticQueryOutput, ElasticQueryError> {
    let context = request.task_context.cloned().unwrap_or_default();
    context
        .checkpoint()
        .map_err(|error| ElasticQueryError::Query(HawDBError::RuntimeTaskStopped(error)))?;
    if context.has_resource_controllers() || context.memory_reservation().is_some() {
        return Err(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy));
    }
    let deadline = Instant::now()
        .checked_add(options.admission_timeout)
        .ok_or(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy))?;
    let planning = pool
        .governor()
        .map(|governor| {
            governor.admit_waiting(
                crate::api::runtime_planning_request(
                    request.cypher.len(),
                    RuntimeWorkPriority::Foreground,
                ),
                &context,
                Some(deadline),
            )
        })
        .transpose()
        .map_err(ElasticQueryError::Admission)?;
    let mut prepared = database
        .prepare_runtime_request(request)
        .map_err(ElasticQueryError::Query)?;
    if !prepared.uses_read_snapshot() || prepared.uses_external_seed() {
        return Err(ElasticQueryError::UnsupportedStatement);
    }
    let requirements = prepared
        .elastic_memory_requirements()
        .ok_or(ElasticQueryError::UnsupportedStatement)?;
    if let Some(planning) = planning {
        let memory = planning
            .into_retained_memory()
            .ok_or(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy))?;
        prepared = prepared.with_planning_memory(memory);
    }
    execute_prepared_elastic_sync(
        database,
        prepared,
        requirements,
        request,
        context,
        ElasticSyncExecution {
            pool,
            options,
            deadline,
        },
        observation,
    )
}

pub(crate) struct ElasticSyncExecution<'a> {
    pub(crate) pool: &'a ElasticMemoryPool,
    pub(crate) options: ElasticQueryOptions,
    pub(crate) deadline: Instant,
}

trait ElasticSyncTarget {
    fn prepare_elastic_request(
        &mut self,
        request: QueryRequest<'_>,
    ) -> Result<crate::api::PreparedRuntimeQuery, HawDBError>;

    fn execute_elastic_prepared(
        &mut self,
        prepared: crate::api::PreparedRuntimeQuery,
        request: QueryRequest<'_>,
    ) -> Result<(QueryOutput, crate::api::QueryExecutionTrace), HawDBError>;
}

impl ElasticSyncTarget for Database {
    fn prepare_elastic_request(
        &mut self,
        request: QueryRequest<'_>,
    ) -> Result<crate::api::PreparedRuntimeQuery, HawDBError> {
        self.prepare_runtime_request(request)
    }

    fn execute_elastic_prepared(
        &mut self,
        prepared: crate::api::PreparedRuntimeQuery,
        request: QueryRequest<'_>,
    ) -> Result<(QueryOutput, crate::api::QueryExecutionTrace), HawDBError> {
        self.query_prepared_request_profile(prepared, request)
    }
}

impl ElasticSyncTarget for crate::api::DatabaseReadTransaction {
    fn prepare_elastic_request(
        &mut self,
        request: QueryRequest<'_>,
    ) -> Result<crate::api::PreparedRuntimeQuery, HawDBError> {
        self.prepare_runtime_request(request)
    }

    fn execute_elastic_prepared(
        &mut self,
        prepared: crate::api::PreparedRuntimeQuery,
        request: QueryRequest<'_>,
    ) -> Result<(QueryOutput, crate::api::QueryExecutionTrace), HawDBError> {
        let mut external = crate::executor::NoExternalReadOperator;
        self.query_prepared_request_traced(prepared, request, false, &mut external)
    }
}

pub(crate) fn execute_prepared_elastic_sync(
    database: &mut Database,
    prepared: crate::api::PreparedRuntimeQuery,
    requirements: ExecutionMemoryRequirements,
    request: QueryRequest<'_>,
    context: RuntimeTaskContext,
    exec: ElasticSyncExecution<'_>,
    observation: &mut ObservationGuard,
) -> Result<ElasticQueryOutput, ElasticQueryError> {
    let output_limits = elastic_output_limits(database.config(), exec.pool);
    execute_prepared_elastic_sync_with(
        database,
        prepared,
        requirements,
        request,
        context,
        exec,
        output_limits,
        observation,
    )
}

pub(crate) fn execute_prepared_elastic_sync_read_tx(
    transaction: &mut crate::api::DatabaseReadTransaction,
    prepared: crate::api::PreparedRuntimeQuery,
    requirements: ExecutionMemoryRequirements,
    request: QueryRequest<'_>,
    context: RuntimeTaskContext,
    exec: ElasticSyncExecution<'_>,
    observation: &mut ObservationGuard,
) -> Result<ElasticQueryOutput, ElasticQueryError> {
    let output_limits = elastic_output_limits(transaction.config(), exec.pool);
    execute_prepared_elastic_sync_with(
        transaction,
        prepared,
        requirements,
        request,
        context,
        exec,
        output_limits,
        observation,
    )
}

fn elastic_output_limits(
    config: &crate::DatabaseConfig,
    pool: &ElasticMemoryPool,
) -> Option<crate::QueryStreamOptions> {
    pool.governor().map(|governor| {
        let max_payload_bytes =
            crate::api::runtime_result_memory_budget(config, governor.result_budget_bytes());
        crate::QueryStreamOptions {
            max_rows: config.read_result_row_limit(),
            max_payload_bytes: Some(usize::try_from(max_payload_bytes).unwrap_or(usize::MAX)),
        }
    })
}

#[allow(clippy::too_many_arguments)]
fn execute_prepared_elastic_sync_with<T: ElasticSyncTarget>(
    target: &mut T,
    prepared: crate::api::PreparedRuntimeQuery,
    requirements: ExecutionMemoryRequirements,
    request: QueryRequest<'_>,
    context: RuntimeTaskContext,
    exec: ElasticSyncExecution<'_>,
    output_limits: Option<crate::QueryStreamOptions>,
    observation: &mut ObservationGuard,
) -> Result<ElasticQueryOutput, ElasticQueryError> {
    let ElasticSyncExecution {
        pool,
        options,
        deadline,
    } = exec;
    let mut prepared = Some(prepared);
    let execution_request = pool.governor().map(|governor| {
        // One execution lane until simultaneous parallel floors are admitted.
        // Memory is owned by the query grant, not by the execution permit.
        prepared
            .as_ref()
            .expect("prepared query exists before admission")
            .admission()
            .runtime_work_request_for_snapshot(0, governor.snapshot())
            .with_cpu_slots(1)
            .with_memory_bytes(0)
            .with_result_bytes(0)
    });
    let priority =
        execution_request.map_or(RuntimeWorkPriority::Foreground, |request| request.priority);
    let planning_bytes = pool.governor().map_or(0, |_| {
        prepared
            .as_ref()
            .expect("prepared query exists before admission")
            .planning_memory_bytes()
            .max(crate::api::runtime_planning_request(request.cypher.len(), priority).memory_bytes)
    });
    let policy = requirements
        .policy(options.initial_bytes, options.hard_bytes)
        .map_err(ElasticQueryError::Memory)?
        .with_priority(priority);
    let owner = match pool
        .try_admit_or_request(policy)
        .map_err(ElasticQueryError::Memory)?
    {
        Ok(owner) => {
            observation.attach(Some(owner.observation()));
            observation.phase(ElasticQueryPhase::Queued);
            owner
        }
        Err(mut pending) => {
            observation.attach(pending.observation());
            observation.phase(ElasticQueryPhase::Queued);
            match pending.try_admit() {
                Ok(Some(owner)) => owner,
                outcome => {
                    match outcome {
                        Ok(None) => {}
                        Err(ElasticMemoryError::Governor(error)) if error.retryable => {}
                        Err(error) => return Err(ElasticQueryError::Memory(error)),
                        Ok(Some(_)) => unreachable!(),
                    }
                    // On a governed pool, release governor-backed planning
                    // memory before waiting so queued plans never deadlock or
                    // starve queries that can free capacity
                    // (HawDBPreparedAdmission::QueuedPreparationReleasesMemory).
                    // Never charge rebuild planning memory against `owner`'s
                    // execution `hard_bytes` ceiling.
                    if planning_bytes > 0 {
                        drop(prepared.take());
                    }
                    pending
                        .admit_waiting(&context, deadline.saturating_duration_since(Instant::now()))
                        .map_err(ElasticQueryError::Memory)?
                }
            }
        }
    };
    let (execution, prepared) = match pool.governor().zip(execution_request) {
        None => (
            None,
            prepared.expect("ungoverned prepared query is retained across admission"),
        ),
        Some((governor, work)) => {
            let immediate = match prepared.take() {
                Some(plan) => {
                    let initial_retained = plan
                        .planning_memory_bytes()
                        .saturating_add(owner.granted_bytes());
                    match governor.try_admit(work.with_retained_memory_bytes(initial_retained)) {
                        Ok(permit) => Some((permit, plan)),
                        Err(error) if error.retryable || plan.planning_memory_bytes() > 0 => {
                            // Release governor-backed planning memory before
                            // blocking in the governor queue or retrying after
                            // a hard capacity refusal.
                            drop(plan);
                            None
                        }
                        Err(error) => {
                            return Err(ElasticQueryError::Admission(
                                hawdb_qos::RuntimeAdmissionWaitError::Refused {
                                    error,
                                    waited: None,
                                },
                            ));
                        }
                    }
                }
                None => None,
            };
            match immediate {
                Some((permit, plan)) => (Some(permit), plan),
                None => {
                    // Atomically acquire the execution lane and planning memory
                    // from the governor, then detach planning memory onto the
                    // rebuilt plan so `owner` keeps its full execution budget.
                    let mut permit = governor
                        .admit_waiting(
                            work.with_memory_bytes(planning_bytes)
                                .with_retained_memory_bytes(owner.granted_bytes()),
                            &context,
                            Some(deadline),
                        )
                        .map_err(ElasticQueryError::Admission)?;
                    let planning_memory = permit
                        .take_retained_memory()
                        .ok_or(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy))?;
                    let rebuilt = target
                        .prepare_elastic_request(request)
                        .map_err(ElasticQueryError::Query)?
                        .with_planning_memory(planning_memory);
                    if !rebuilt.uses_read_snapshot() || rebuilt.uses_external_seed() {
                        return Err(ElasticQueryError::UnsupportedStatement);
                    }
                    if rebuilt.elastic_memory_requirements() != Some(requirements) {
                        return Err(ElasticQueryError::Query(HawDBError::Execution(
                            "query admission changed during preparation; retry the query".into(),
                        )));
                    }
                    (Some(permit), rebuilt)
                }
            }
        }
    };
    let task: RuntimeTaskContext = match &execution {
        Some(execution) => owner.bind_execution_context(execution, context),
        None => owner.bind_task_context(
            context.with_admitted_parallelism(std::num::NonZeroUsize::new(1).unwrap()),
        ),
    }
    .map_err(ElasticQueryError::Memory)?;
    let request = match output_limits {
        Some(limits) => request
            .with_task_context(&task)
            .with_restrictive_output_limits(limits),
        None => request.with_task_context(&task),
    };
    observation.phase(ElasticQueryPhase::Running);
    let (output, trace) = target
        .execute_elastic_prepared(prepared, request)
        .map_err(ElasticQueryError::Query)?;
    if let Some(profile) = trace.execution_profile {
        observation.execution(profile);
    }
    let memory = owner.snapshot();
    drop((execution, owner));
    Ok(ElasticQueryOutput {
        output,
        requirements,
        memory,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn elastic_v2_slot_concurrent_install_and_clear_keeps_enabled_flag_consistent() {
        let pool = ElasticMemoryPool::new(
            NonZeroU64::new(64 << 10).unwrap(),
            NonZeroU64::new(4 << 10).unwrap(),
            NonZeroUsize::new(4).unwrap(),
        )
        .unwrap();
        let options = ElasticQueryOptions::new(
            NonZeroU64::new(4 << 10).unwrap(),
            NonZeroU64::new(32 << 10).unwrap(),
            Duration::from_secs(1),
        )
        .unwrap();
        let domain = Arc::new(ElasticV2Domain { pool, options });
        let slot = Arc::new(ElasticV2Slot::default());

        for _ in 0..256 {
            let start = Arc::new(Barrier::new(2));
            let s1 = Arc::clone(&slot);
            let d1 = Arc::clone(&domain);
            let b1 = Arc::clone(&start);
            let installer = std::thread::spawn(move || {
                b1.wait();
                for _ in 0..32 {
                    s1.install(Arc::clone(&d1));
                }
            });
            let s2 = Arc::clone(&slot);
            let b2 = Arc::clone(&start);
            let clearer = std::thread::spawn(move || {
                b2.wait();
                for _ in 0..32 {
                    s2.clear();
                }
            });
            installer.join().unwrap();
            clearer.join().unwrap();

            let enabled = slot.is_enabled();
            let active = slot.active().is_some();
            assert_eq!(
                enabled, active,
                "ElasticV2Slot enabled flag diverged from stored domain after concurrent install/clear"
            );
        }
    }

    #[cfg(feature = "tokio-runtime")]
    #[test]
    fn elastic_v2_slot_binding_clear_holds_read_guard_across_replacement() {
        use std::sync::TryLockError;

        let make_domain = |limit_kib: u64| {
            let pool = ElasticMemoryPool::new(
                NonZeroU64::new(limit_kib << 10).unwrap(),
                NonZeroU64::new(4 << 10).unwrap(),
                NonZeroUsize::new(4).unwrap(),
            )
            .unwrap();
            let options = ElasticQueryOptions::new(
                NonZeroU64::new(4 << 10).unwrap(),
                NonZeroU64::new(32 << 10).unwrap(),
                Duration::from_secs(1),
            )
            .unwrap();
            Arc::new(ElasticV2Domain { pool, options })
        };

        let domain_initial = make_domain(64);
        let domain_detached = make_domain(128);

        // Deterministic interleaving: pause `slot_a.clear()` via `slot_a.domain.write()`
        // and verify `binding.clear()` retains `binding.slot.read()` across the inner
        // clear so `follow_replacement` cannot detach `slot_a` mid-operation.
        {
            let slot_a = Arc::new(ElasticV2Slot::default());
            slot_a.install(Arc::clone(&domain_initial));
            let slot_b = Arc::new(ElasticV2Slot::default());
            let binding = Arc::new(ElasticV2SlotBinding::new(Arc::clone(&slot_a)));

            let pause_slot_a = slot_a.domain.write().unwrap();

            let clear_binding = Arc::clone(&binding);
            let clearer_started = Arc::new(AtomicBool::new(false));
            let clearer_started_flag = Arc::clone(&clearer_started);
            let clearer = std::thread::spawn(move || {
                clearer_started_flag.store(true, Ordering::Release);
                clear_binding.clear()
            });

            while !clearer_started.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut observed_read_guard_held = false;
            while Instant::now() < deadline {
                match binding.slot.try_write() {
                    Err(TryLockError::WouldBlock) => {
                        observed_read_guard_held = true;
                        break;
                    }
                    Ok(guard) => {
                        drop(guard);
                        std::thread::yield_now();
                    }
                    Err(TryLockError::Poisoned(_)) => panic!("binding lock poisoned"),
                }
            }
            assert!(
                observed_read_guard_held,
                "ElasticV2SlotBinding::clear must hold the binding read guard across slot.clear()"
            );

            let replace_binding = Arc::clone(&binding);
            let replace_slot_b = Arc::clone(&slot_b);
            let detached_slot_a = Arc::clone(&slot_a);
            let detached_domain = Arc::clone(&domain_detached);
            let replace_completed = Arc::new(AtomicBool::new(false));
            let replace_completed_flag = Arc::clone(&replace_completed);
            let replacer = std::thread::spawn(move || {
                replace_binding.follow_replacement(replace_slot_b);
                detached_slot_a.install(detached_domain);
                replace_completed_flag.store(true, Ordering::Release);
            });

            for _ in 0..32 {
                std::thread::yield_now();
            }
            assert!(
                !replace_completed.load(Ordering::Acquire),
                "follow_replacement must wait until in-flight binding.clear() finishes"
            );

            drop(pause_slot_a);
            let removed = clearer.join().unwrap();
            replacer.join().unwrap();

            assert!(
                removed
                    .as_ref()
                    .is_some_and(|domain| Arc::ptr_eq(domain, &domain_initial)),
                "concurrent binding.clear() must remove only the original domain, never the detached handle's new domain"
            );
            assert!(
                slot_a
                    .active()
                    .as_ref()
                    .is_some_and(|domain| Arc::ptr_eq(domain, &domain_detached)),
                "detached slot must retain its freshly installed domain"
            );
            assert!(!binding.is_enabled());
            assert!(binding.active().is_none());
        }

        // High-contention overlapping clear vs follow_replacement + detached install.
        for _ in 0..256 {
            let slot_a = Arc::new(ElasticV2Slot::default());
            slot_a.install(Arc::clone(&domain_initial));
            let slot_b = Arc::new(ElasticV2Slot::default());
            let binding = Arc::new(ElasticV2SlotBinding::new(Arc::clone(&slot_a)));
            let barrier = Arc::new(Barrier::new(2));

            let b1 = Arc::clone(&barrier);
            let clear_binding = Arc::clone(&binding);
            let clearer = std::thread::spawn(move || {
                b1.wait();
                clear_binding.clear()
            });

            let b2 = Arc::clone(&barrier);
            let replace_binding = Arc::clone(&binding);
            let replace_slot_b = Arc::clone(&slot_b);
            let detached_slot_a = Arc::clone(&slot_a);
            let detached_domain = Arc::clone(&domain_detached);
            let replacer = std::thread::spawn(move || {
                b2.wait();
                replace_binding.follow_replacement(replace_slot_b);
                detached_slot_a.install(detached_domain);
            });

            let removed = clearer.join().unwrap();
            replacer.join().unwrap();

            assert!(
                removed
                    .as_ref()
                    .is_none_or(|domain| !Arc::ptr_eq(domain, &domain_detached)),
                "Tokio disable must never remove a domain installed on the detached handle"
            );
            assert!(
                slot_a
                    .active()
                    .as_ref()
                    .is_some_and(|domain| Arc::ptr_eq(domain, &domain_detached)),
                "detached handle's freshly installed domain must remain active"
            );
            assert_eq!(binding.is_enabled(), binding.active().is_some());
            assert!(binding.active().is_none());
        }
    }

    #[test]
    fn queued_ungoverned_elastic_query_with_tight_hard_limit_succeeds() {
        let n = |bytes| NonZeroU64::new(bytes).unwrap();
        let pool =
            ElasticMemoryPool::new(n(64 << 10), n(4 << 10), NonZeroUsize::new(4).unwrap()).unwrap();
        let competing = pool
            .request(
                crate::experimental::ElasticMemoryPolicy::new(
                    n(64 << 10),
                    n(64 << 10),
                    n(64 << 10),
                )
                .unwrap(),
            )
            .unwrap()
            .try_admit()
            .unwrap()
            .unwrap();

        let worker_pool = pool.clone();
        let observation = ElasticQueryObservation::default();
        let worker_observation = observation.clone();
        let handle = std::thread::spawn(move || {
            let mut db = Database::new();
            let options =
                ElasticQueryOptions::new(n(4 << 10), n(32 << 10), Duration::from_secs(5)).unwrap();
            query_elastic_observed(
                &mut db,
                QueryRequest::new("UNWIND [1, 2, 3] AS x RETURN x ORDER BY x"),
                &worker_pool,
                options,
                &worker_observation,
            )
        });

        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while pool.snapshot().pending_queries == 0 {
            assert!(
                Instant::now() < wait_deadline,
                "timed out waiting for ungoverned elastic query to queue"
            );
            std::thread::yield_now();
        }
        assert_eq!(observation.report().phase, ElasticQueryPhase::Queued);

        drop(competing);
        let result = handle
            .join()
            .unwrap()
            .expect("queued ungoverned elastic query with tight hard_bytes must not hit HardLimit");
        assert_eq!(result.output.rows.len(), 3);
        drop(result);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn queued_governed_elastic_query_releases_planning_memory_without_hitting_hard_limit() {
        let n = |bytes| NonZeroU64::new(bytes).unwrap();
        let resources = hawdb_qos::RuntimeResourceSnapshot::from_parts(
            hawdb_qos::RuntimeResourceBudget::from_limits(
                NonZeroUsize::new(2).unwrap(),
                None,
                None,
            ),
            hawdb_qos::RuntimeMemorySnapshot::from_limits(
                Some(16 << 20),
                Some(16 << 20),
                None,
                None,
                None,
            ),
        );
        let governor = hawdb_qos::RuntimeGovernor::new(
            hawdb_qos::RuntimeGovernorConfig {
                memory_budget_bytes: Some(16 << 20),
                memory_fraction_per_million: 1_000_000,
                ..hawdb_qos::RuntimeGovernorConfig::shared_host()
            },
            resources,
            hawdb_qos::IoConcurrencyBudget::new(2, 2),
        );
        let pool = ElasticMemoryPool::new_governed(
            governor.clone(),
            n(4 << 20),
            n(4 << 10),
            NonZeroUsize::new(4).unwrap(),
        )
        .unwrap();
        let competing = pool
            .request(
                crate::experimental::ElasticMemoryPolicy::new(n(4 << 20), n(4 << 20), n(4 << 20))
                    .unwrap(),
            )
            .unwrap()
            .try_admit()
            .unwrap()
            .unwrap();
        assert_eq!(governor.snapshot().admitted_memory_bytes, 4 << 20);

        let worker_pool = pool.clone();
        let observation = ElasticQueryObservation::default();
        let worker_observation = observation.clone();
        let handle = std::thread::spawn(move || {
            let mut db = Database::new();
            // Hard limit (64 KiB) is far below the 1 MiB planning reservation.
            let options =
                ElasticQueryOptions::new(n(4 << 10), n(64 << 10), Duration::from_secs(5)).unwrap();
            query_elastic_observed(
                &mut db,
                QueryRequest::new("UNWIND [10, 20, 30] AS x RETURN x ORDER BY x"),
                &worker_pool,
                options,
                &worker_observation,
            )
        });

        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while pool.snapshot().pending_queries == 0
            || governor.snapshot().admitted_memory_bytes != (4 << 20)
        {
            assert!(
                Instant::now() < wait_deadline,
                "timed out waiting for governed elastic query to queue and release planning memory (pending={}, admitted={})",
                pool.snapshot().pending_queries,
                governor.snapshot().admitted_memory_bytes,
            );
            std::thread::yield_now();
        }
        // Only the competing grant may remain charged on the governor while queued.
        assert_eq!(pool.snapshot().pending_queries, 1);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 4 << 20);
        assert_eq!(governor.snapshot().active_cpu_slots, 0);

        drop(competing);
        let result = handle.join().unwrap().expect(
            "queued governed elastic query with tight hard_bytes must rebuild from governor without HardLimit",
        );
        assert_eq!(result.output.rows.len(), 3);
        drop(result);
        assert_eq!(pool.snapshot().granted_bytes, 0);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        assert_eq!(governor.snapshot().active_cpu_slots, 0);
    }

    #[test]
    fn governed_elastic_query_waiting_for_cpu_releases_planning_memory_without_hitting_hard_limit()
    {
        let n = |bytes| NonZeroU64::new(bytes).unwrap();
        let resources = hawdb_qos::RuntimeResourceSnapshot::from_parts(
            hawdb_qos::RuntimeResourceBudget::from_limits(
                NonZeroUsize::new(1).unwrap(),
                None,
                None,
            ),
            hawdb_qos::RuntimeMemorySnapshot::from_limits(
                Some(16 << 20),
                Some(16 << 20),
                None,
                None,
                None,
            ),
        );
        let governor = hawdb_qos::RuntimeGovernor::new(
            hawdb_qos::RuntimeGovernorConfig {
                memory_budget_bytes: Some(16 << 20),
                memory_fraction_per_million: 1_000_000,
                ..hawdb_qos::RuntimeGovernorConfig::shared_host()
            },
            resources,
            hawdb_qos::IoConcurrencyBudget::new(1, 1),
        );
        let pool = ElasticMemoryPool::new_governed(
            governor.clone(),
            n(4 << 20),
            n(4 << 10),
            NonZeroUsize::new(4).unwrap(),
        )
        .unwrap();

        // Prepare first (while CPU slot is free), then occupy the sole CPU slot
        // so `execute_prepared_elastic_sync` admits `owner` immediately and
        // blocks in `governor.admit_waiting`.
        let mut db = Database::new();
        let cypher = "UNWIND [1, 2, 3, 4] AS x RETURN x ORDER BY x";
        let planning = governor
            .try_admit(crate::api::runtime_planning_request(
                cypher.len(),
                RuntimeWorkPriority::Foreground,
            ))
            .unwrap();
        let prepared = db
            .prepare_runtime_request(QueryRequest::new(cypher))
            .unwrap()
            .with_planning_memory(planning.into_retained_memory().unwrap());
        let requirements = prepared.elastic_memory_requirements().unwrap();
        let cpu_holder = governor
            .try_admit(hawdb_qos::RuntimeWorkRequest::foreground_query(0, 0))
            .unwrap();

        let worker_pool = pool.clone();
        let handle = std::thread::spawn(move || {
            let options =
                ElasticQueryOptions::new(n(4 << 10), n(64 << 10), Duration::from_secs(5)).unwrap();
            let mut observation = ObservationGuard::begin(None).unwrap();
            execute_prepared_elastic_sync(
                &mut db,
                prepared,
                requirements,
                QueryRequest::new(cypher),
                RuntimeTaskContext::default(),
                ElasticSyncExecution {
                    pool: &worker_pool,
                    options,
                    deadline: Instant::now() + Duration::from_secs(5),
                },
                &mut observation,
            )
        });

        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while governor.snapshot().queued_admission_waiters == 0 {
            assert!(
                Instant::now() < wait_deadline,
                "timed out waiting for governed elastic query to queue on governor CPU slot"
            );
            std::thread::yield_now();
        }
        // Planning memory (1 MiB+) must be released before waiting in the governor queue:
        // only the elastic owner's execution grant remains charged.
        assert_eq!(
            governor.snapshot().admitted_memory_bytes,
            pool.snapshot().granted_bytes
        );
        assert!(pool.snapshot().granted_bytes <= (64 << 10));

        drop(cpu_holder);
        let result = handle.join().unwrap().expect(
            "governed elastic query queued on CPU must rebuild from governor without HardLimit",
        );
        assert_eq!(result.output.rows.len(), 4);
        drop(result);
        assert_eq!(pool.snapshot().granted_bytes, 0);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        assert_eq!(governor.snapshot().active_cpu_slots, 0);
    }
}
