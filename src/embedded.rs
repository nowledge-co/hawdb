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

use crate::blackbox::{write_blackbox_report, BlackboxReportOptions, BlackboxRunStatus};
#[cfg(feature = "nowledge-integration")]
use crate::embedded_store::{EmbeddedStore, EmbeddedStoreOpenOptions, EmbeddedStoreOpenReport};
use crate::store::DurabilityPolicy;
use crate::{
    AdaptiveVectorBackendPolicy, Database, DatabaseConfig, DatabaseReadTransaction, HawDBError,
    QueryOutput, QueryStreamOptions, Result, RetainedQueryCursor, RetainedQueryError,
    RetainedQueryOptions, RuntimeCapabilities, SearchIndex, SearchRangeReadConfig, Value,
};
use hawdb_core::{RuntimeCancellationReason, RuntimeTaskContext};
use hawdb_qos::{
    IoConcurrencyBudget, ProcessMemoryPolicy, RuntimeAdmissionError, RuntimeGovernor,
    RuntimeGovernorConfig, RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot,
    StorageDeviceProfile, StorageMediaKind,
};
#[cfg(all(test, feature = "nowledge-integration"))]
use hawdb_readiness::embedded_query_path::EMBEDDED_QUERY_PATH_READINESS_PROTOCOL;
#[cfg(feature = "nowledge-integration")]
use hawdb_readiness::embedded_query_path::{EmbeddedQueryEntrypoint, EmbeddedQueryPathReadiness};
use hawdb_storage::scan::SegmentReadScheduler;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EmbeddedDeploymentProfile {
    #[default]
    SharedHost,
    MobileEmbedded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmbeddedRuntimeResources {
    pub cpu: RuntimeResourceBudget,
    pub memory: RuntimeMemorySnapshot,
    pub storage_device: StorageDeviceProfile,
    pub storage_io: IoConcurrencyBudget,
}

impl EmbeddedRuntimeResources {
    pub fn foreground_segment_read_scheduler(
        self,
        max_coalesced_bytes: NonZeroU64,
    ) -> SegmentReadScheduler {
        SegmentReadScheduler::new(self.storage_io.foreground_depth, max_coalesced_bytes)
    }

    pub fn background_segment_read_scheduler(
        self,
        max_coalesced_bytes: NonZeroU64,
    ) -> SegmentReadScheduler {
        SegmentReadScheduler::new(self.storage_io.background_depth, max_coalesced_bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HawDBEmbeddedOpenOptions {
    pub path: PathBuf,
    pub config: DatabaseConfig,
    pub durability: DurabilityPolicy,
    pub deployment_profile: EmbeddedDeploymentProfile,
    pub storage_device: Option<StorageDeviceProfile>,
    pub storage_io: Option<IoConcurrencyBudget>,
    pub resource_snapshot: Option<RuntimeResourceSnapshot>,
    pub runtime_governor_config: Option<RuntimeGovernorConfig>,
}

#[derive(Debug)]
pub struct HawDBEmbedded {
    path: PathBuf,
    database: Database,
    deployment_profile: EmbeddedDeploymentProfile,
    runtime_resources: EmbeddedRuntimeResources,
    runtime_governor: RuntimeGovernor,
    transaction: Option<EmbeddedTransaction>,
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    elastic_v2: std::sync::Arc<crate::elastic_query::ElasticV2Slot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmbeddedQueryError {
    Database(HawDBError),
    Admission(RuntimeAdmissionError),
    Stopped(RuntimeCancellationReason),
}

impl Display for EmbeddedQueryError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(error) => Display::fmt(error, formatter),
            Self::Admission(error) => Display::fmt(error, formatter),
            Self::Stopped(reason) => write!(formatter, "runtime task stopped: {reason}"),
        }
    }
}

impl Error for EmbeddedQueryError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Database(error) => Some(error),
            Self::Admission(error) => Some(error),
            Self::Stopped(reason) => Some(reason),
        }
    }
}

impl From<HawDBError> for EmbeddedQueryError {
    fn from(error: HawDBError) -> Self {
        Self::Database(error)
    }
}

impl From<RuntimeAdmissionError> for EmbeddedQueryError {
    fn from(error: RuntimeAdmissionError) -> Self {
        Self::Admission(error)
    }
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
fn map_elastic_query_error_to_embedded(
    error: crate::elastic_query::ElasticQueryError,
    domain: &crate::elastic_query::ElasticV2Domain,
    governor: &RuntimeGovernor,
) -> EmbeddedQueryError {
    use crate::elastic_query::ElasticQueryError;
    use hawdb_qos::unstable::ElasticMemoryError;
    use hawdb_qos::RuntimeAdmissionWaitError;
    match error {
        ElasticQueryError::Query(HawDBError::RuntimeTaskStopped(reason)) => {
            governor.record_cancellation(reason);
            EmbeddedQueryError::Stopped(reason)
        }
        ElasticQueryError::Query(error) => EmbeddedQueryError::Database(error),
        ElasticQueryError::Admission(RuntimeAdmissionWaitError::Stopped(reason)) => {
            governor.record_cancellation(reason);
            EmbeddedQueryError::Stopped(reason)
        }
        ElasticQueryError::Admission(RuntimeAdmissionWaitError::Refused { error, .. }) => {
            EmbeddedQueryError::Admission(error)
        }
        ElasticQueryError::Memory(ElasticMemoryError::Stopped(reason)) => {
            governor.record_cancellation(reason);
            EmbeddedQueryError::Stopped(reason)
        }
        ElasticQueryError::Memory(ElasticMemoryError::Governor(error)) => {
            EmbeddedQueryError::Admission(error)
        }
        ElasticQueryError::Memory(other) => EmbeddedQueryError::Database(
            crate::elastic_query::elastic_memory_error_to_hawdb_error(other, domain),
        ),
        ElasticQueryError::UnsupportedStatement => {
            EmbeddedQueryError::Database(HawDBError::Execution(
                "elastic prepared execution requires a read-only physical plan".into(),
            ))
        }
    }
}

pub(crate) fn admit_prepared<T>(
    governor: &RuntimeGovernor,
    prepared: T,
    request: impl Fn(&RuntimeGovernor, Option<&T>) -> hawdb_qos::RuntimeWorkRequest,
) -> std::result::Result<(Option<T>, hawdb_qos::RuntimePermit), EmbeddedQueryError> {
    match admit_query(governor, request(governor, Some(&prepared))) {
        Ok(permit) => Ok((Some(prepared), permit)),
        Err(_) => {
            // Rebuild only after admission, under the execution reservation.
            // Retained preparation must not turn a fitting query into a
            // hard-capacity refusal or survive a synchronous busy result.
            drop(prepared);
            let permit = admit_query(governor, request(governor, None))?;
            Ok((None, permit))
        }
    }
}

pub(crate) fn admit_query(
    governor: &RuntimeGovernor,
    request: hawdb_qos::RuntimeWorkRequest,
) -> std::result::Result<hawdb_qos::RuntimePermit, EmbeddedQueryError> {
    // Fit requests exceeding governor capacity (e.g., 200-700 MiB cgroup
    // limits under default per-request reservations) so HawDBEmbedded and
    // EmbeddedConcurrent admit idle work and refuse busy work retryably
    // instead of returning non-retryable `memory_saturated` (#2003).
    let request =
        request.fitted_to_memory_capacity(governor.snapshot().limits.memory_capacity_bytes);
    match governor.try_admit(request) {
        Ok(permit) => Ok(permit),
        Err(error) => {
            if error.is_retryable() {
                governor.record_admission_wait(request, error.code, 0);
            }
            Err(EmbeddedQueryError::Admission(error))
        }
    }
}

pub(crate) fn check_query_context(
    governor: &RuntimeGovernor,
    context: &RuntimeTaskContext,
) -> std::result::Result<(), EmbeddedQueryError> {
    context.checkpoint().map_err(|reason| {
        governor.record_cancellation(reason);
        EmbeddedQueryError::Stopped(reason)
    })
}

impl HawDBEmbeddedOpenOptions {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self::for_profile(path, EmbeddedDeploymentProfile::SharedHost)
    }

    pub fn mobile(path: impl Into<PathBuf>) -> Self {
        Self::for_profile(path, EmbeddedDeploymentProfile::MobileEmbedded)
    }

    pub fn for_profile(
        path: impl Into<PathBuf>,
        deployment_profile: EmbeddedDeploymentProfile,
    ) -> Self {
        Self {
            path: path.into(),
            config: default_database_config(deployment_profile),
            durability: DurabilityPolicy::default(),
            deployment_profile,
            storage_device: None,
            storage_io: None,
            resource_snapshot: None,
            runtime_governor_config: None,
        }
    }

    pub fn with_config(mut self, config: DatabaseConfig) -> Self {
        self.config = config;
        self
    }

    /// Select commit durability explicitly. The default is
    /// [`DurabilityPolicy::SyncOnEveryWrite`]. Use
    /// [`DurabilityPolicy::SyncOnCheckpoint`] for OS-buffered WAL writes without
    /// per-commit synchronization, accepting loss of recent acknowledged writes
    /// after power failure. Checkpoint and branch publication barriers remain.
    pub fn with_durability(mut self, durability: DurabilityPolicy) -> Self {
        self.durability = durability;
        self
    }

    pub fn with_runtime_capabilities(mut self, capabilities: RuntimeCapabilities) -> Self {
        self.config.runtime_capabilities = capabilities;
        self
    }

    pub fn with_storage_io_budget(mut self, storage_io: IoConcurrencyBudget) -> Self {
        self.storage_io = Some(storage_io);
        self
    }

    pub fn with_storage_device_profile(mut self, storage_device: StorageDeviceProfile) -> Self {
        self.storage_device = Some(storage_device);
        self
    }

    pub fn with_resource_snapshot(mut self, resource_snapshot: RuntimeResourceSnapshot) -> Self {
        self.resource_snapshot = Some(resource_snapshot);
        self
    }

    pub fn with_runtime_governor_config(
        mut self,
        runtime_governor_config: RuntimeGovernorConfig,
    ) -> Self {
        self.runtime_governor_config = Some(runtime_governor_config);
        self
    }
}

/// Governor and resource view assembled the same way for durable and
/// in-memory opens, so both handles admit queries under identical policy.
struct EmbeddedRuntimeSetup {
    runtime_governor: RuntimeGovernor,
    runtime_resources: EmbeddedRuntimeResources,
}

fn embedded_runtime_setup(
    deployment_profile: EmbeddedDeploymentProfile,
    storage_device: StorageDeviceProfile,
    storage_io: Option<IoConcurrencyBudget>,
    resource_snapshot: Option<RuntimeResourceSnapshot>,
    governor_config: Option<RuntimeGovernorConfig>,
    process_memory_policy: Option<ProcessMemoryPolicy>,
) -> EmbeddedRuntimeSetup {
    let storage_io =
        storage_io.unwrap_or_else(|| default_io_budget(deployment_profile, storage_device));
    let governor_config =
        governor_config.unwrap_or_else(|| default_runtime_governor_config(deployment_profile));
    let (runtime_governor, resource_snapshot) = match (resource_snapshot, process_memory_policy) {
        (Some(resource_snapshot), Some(policy)) => {
            let governor = RuntimeGovernor::new_with_process_memory_policy(
                governor_config,
                resource_snapshot,
                storage_io,
                policy,
            );
            governor.pin_resources();
            (governor, resource_snapshot)
        }
        (Some(resource_snapshot), None) => {
            let governor = RuntimeGovernor::new(governor_config, resource_snapshot, storage_io);
            governor.pin_resources();
            (governor, resource_snapshot)
        }
        (None, Some(policy)) => {
            let governor = RuntimeGovernor::detect_with_process_memory_policy(
                governor_config,
                storage_io,
                policy,
            );
            let snapshot = governor.snapshot().resources;
            (governor, snapshot)
        }
        (None, None) => {
            let governor = RuntimeGovernor::detect(governor_config, storage_io);
            let snapshot = governor.snapshot().resources;
            (governor, snapshot)
        }
    };
    let cpu = resource_snapshot.cpu;
    EmbeddedRuntimeSetup {
        runtime_governor,
        runtime_resources: EmbeddedRuntimeResources {
            cpu,
            memory: resource_snapshot.memory,
            storage_device,
            storage_io,
        },
    }
}

impl HawDBEmbedded {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_options(HawDBEmbeddedOpenOptions::new(path.as_ref().to_path_buf()))
    }

    pub fn open_with_options(options: HawDBEmbeddedOpenOptions) -> Result<Self> {
        Self::open_with_runtime_policy(options, None)
    }

    /// Opens with a host-owned process RSS policy shared across embedded instances.
    ///
    /// The host must refresh the policy at a cadence shorter than its sample maximum
    /// age. Missing or stale samples reject new admitted work; active permits remain
    /// valid. Resource detection and the library work-memory budget stay separate.
    /// Tokio hosts can pass this handle to `HawDBTokioEmbedded::from_owned` or
    /// `HawDBTokioEmbedded::from_borrowed` to retain the same policy.
    ///
    /// This policy gates admitted queries only. Database opening and calls through
    /// `database()` or `database_mut()`, including raw mutations, bypass RSS
    /// admission and require a host-provided admission boundary.
    pub fn open_with_process_memory_policy(
        options: HawDBEmbeddedOpenOptions,
        process_memory_policy: ProcessMemoryPolicy,
    ) -> Result<Self> {
        Self::open_with_runtime_policy(options, Some(process_memory_policy))
    }

    fn open_with_runtime_policy(
        options: HawDBEmbeddedOpenOptions,
        process_memory_policy: Option<ProcessMemoryPolicy>,
    ) -> Result<Self> {
        let storage_device = options
            .storage_device
            .unwrap_or_else(|| StorageDeviceProfile::detect(&options.path));
        let setup = embedded_runtime_setup(
            options.deployment_profile,
            storage_device,
            options.storage_io,
            options.resource_snapshot,
            options.runtime_governor_config,
            process_memory_policy,
        );
        let mut database = Database::open_with_durability_and_config(
            &options.path,
            options.durability,
            options.config,
        )?;
        database.set_runtime_governor(setup.runtime_governor.clone());
        Ok(Self {
            path: options.path,
            database,
            deployment_profile: options.deployment_profile,
            runtime_resources: setup.runtime_resources,
            runtime_governor: setup.runtime_governor,
            transaction: None,
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            elastic_v2: std::sync::Arc::new(crate::elastic_query::ElasticV2Slot::default()),
        })
    }

    /// Opens an empty in-memory database behind the same runtime governor and
    /// admission path as [`HawDBEmbedded::open`].
    ///
    /// The database wraps `Database::new()`-style construction: no project
    /// path, no WAL, and no data survives `drop`. On
    /// `wasm32-unknown-unknown`, where persistent `open` returns a storage
    /// error, this is the constructor hosts use.
    pub fn open_in_memory() -> Self {
        Self::open_in_memory_with_config(DatabaseConfig::default())
    }

    /// Opens an in-memory database with an explicit `DatabaseConfig`,
    /// mirroring `Database::new_with_config` plus the embedded runtime
    /// governor.
    ///
    /// The handle always uses the `SharedHost` deployment profile. Its
    /// storage device is reported as `StorageMediaKind::Memory`; there is no
    /// device to discover and no durability policy to apply.
    pub fn open_in_memory_with_config(config: DatabaseConfig) -> Self {
        Self::open_in_memory_with_runtime_governor_config(config, None)
    }

    /// [`Self::open_in_memory_with_config`] with an explicit runtime governor
    /// configuration; `None` keeps the `SharedHost` default, as
    /// [`HawDBEmbeddedOpenOptions::runtime_governor_config`] does for a path.
    pub fn open_in_memory_with_runtime_governor_config(
        config: DatabaseConfig,
        runtime_governor_config: Option<RuntimeGovernorConfig>,
    ) -> Self {
        let deployment_profile = EmbeddedDeploymentProfile::SharedHost;
        let storage_device = StorageDeviceProfile::host_provided(StorageMediaKind::Memory, None);
        let setup = embedded_runtime_setup(
            deployment_profile,
            storage_device,
            None,
            None,
            runtime_governor_config,
            None,
        );
        let mut database = Database::new_with_config(config);
        database.set_runtime_governor(setup.runtime_governor.clone());
        Self {
            path: PathBuf::new(),
            database,
            deployment_profile,
            runtime_resources: setup.runtime_resources,
            runtime_governor: setup.runtime_governor,
            transaction: None,
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            elastic_v2: std::sync::Arc::new(crate::elastic_query::ElasticV2Slot::default()),
        }
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn open_embedded_store(
        options: EmbeddedStoreOpenOptions,
    ) -> Result<(EmbeddedStore, EmbeddedStoreOpenReport)> {
        EmbeddedStore::open_with_options(options)
    }

    /// Opens a persistent database and activates the unified V2 elastic memory
    /// domain (governed query pool, clean segment cache cooperation, benefit
    /// scheduling, and external graph spill) before any query runs.
    ///
    /// Experimental: default query admission remains fixed unless explicitly
    /// enabled here or via [`Self::enable_elastic_v2`].
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn open_with_elastic_v2(
        options: HawDBEmbeddedOpenOptions,
        elastic: crate::elastic_query::ElasticV2Config,
    ) -> std::result::Result<Self, crate::elastic_query::ElasticQueryError> {
        let mut embedded = Self::open_with_options(options)
            .map_err(crate::elastic_query::ElasticQueryError::Query)?;
        embedded.enable_elastic_v2(elastic)?;
        Ok(embedded)
    }

    /// Activates the unified V2 elastic memory domain on this handle.
    /// Subsequent eligible read queries through [`Self::query_admitted`],
    /// [`Self::query_with_params_admitted`], and [`Self::query_request_admitted`]
    /// transparently route through the V2 domain while mutations and unsupported
    /// statements retain fixed admission.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn enable_elastic_v2(
        &mut self,
        config: crate::elastic_query::ElasticV2Config,
    ) -> std::result::Result<
        hawdb_qos::unstable::ElasticMemoryPool,
        crate::elastic_query::ElasticQueryError,
    > {
        let domain = std::sync::Arc::new(crate::elastic_query::ElasticV2Domain::activate(
            &self.database,
            self.runtime_governor.clone(),
            config,
        )?);
        let pool = domain.pool.clone();
        self.elastic_v2.install(domain);
        Ok(pool)
    }

    /// Live rollback to fixed admission: subsequent queries route through the
    /// fixed governor immediately while already-returned results retain their
    /// original elastic grants until dropped. Note: persistent segment cache
    /// attachment is one-shot per `Database` lifetime and remains attached to
    /// the retired pool until the database is closed.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn disable_elastic_v2(&mut self) -> Option<hawdb_qos::unstable::ElasticMemoryPool> {
        self.elastic_v2.clear().map(|domain| domain.pool.clone())
    }

    /// Returns the active unified V2 elastic pool, if enabled.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn elastic_v2_pool(&self) -> Option<hawdb_qos::unstable::ElasticMemoryPool> {
        self.elastic_v2.active().map(|domain| domain.pool.clone())
    }

    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub(crate) fn elastic_v2_slot(&self) -> &std::sync::Arc<crate::elastic_query::ElasticV2Slot> {
        &self.elastic_v2
    }

    /// Returns the durable project path, or an empty path for an in-memory
    /// database opened with [`HawDBEmbedded::open_in_memory`].
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether this handle was opened in memory and has no durable path.
    pub fn is_in_memory(&self) -> bool {
        self.path.as_os_str().is_empty()
    }

    pub fn deployment_profile(&self) -> EmbeddedDeploymentProfile {
        self.deployment_profile
    }

    /// Returns current governor resources, including updates made by Tokio refresh.
    pub fn runtime_resources(&self) -> EmbeddedRuntimeResources {
        let resources = self.runtime_governor.snapshot().resources;
        EmbeddedRuntimeResources {
            cpu: resources.cpu,
            memory: resources.memory,
            ..self.runtime_resources
        }
    }

    pub fn runtime_governor(&self) -> &RuntimeGovernor {
        &self.runtime_governor
    }

    pub(crate) fn bind_runtime(&mut self, binding: &crate::api::EmbeddedRuntimeBinding) {
        self.database.bind_embedded_runtime(binding);
        self.runtime_governor = binding.governor().clone();
    }

    /// Refreshes host/cgroup resources unless the caller pinned the snapshot.
    ///
    /// Unlike earlier facade versions, explicit refresh also preserves a pin.
    /// To replace a pinned snapshot, call `update_runtime_resources`, optionally
    /// with `RuntimeResourceSnapshot::detect()`. Neither method samples process RSS.
    pub fn refresh_runtime_resources(&mut self) -> bool {
        self.runtime_governor.refresh_from_host()
    }

    pub fn update_runtime_resources(&mut self, resources: RuntimeResourceSnapshot) -> bool {
        self.runtime_governor.update_resources(resources)
    }

    pub(crate) fn runtime_capabilities(&self) -> RuntimeCapabilities {
        self.database.runtime_capabilities()
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn admitted_query_path_readiness(&self) -> EmbeddedQueryPathReadiness {
        EmbeddedQueryPathReadiness::admitted(EmbeddedQueryEntrypoint::AdmittedSync)
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn raw_database_query_path_readiness() -> EmbeddedQueryPathReadiness {
        EmbeddedQueryPathReadiness::raw_database()
    }

    pub fn query_admitted(
        &mut self,
        cypher_text: &str,
    ) -> std::result::Result<QueryOutput, EmbeddedQueryError> {
        self.query_with_params_admitted_context(
            cypher_text,
            &BTreeMap::new(),
            &RuntimeTaskContext::default(),
        )
    }

    pub fn query_with_params_admitted(
        &mut self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> std::result::Result<QueryOutput, EmbeddedQueryError> {
        self.query_with_params_admitted_context(
            cypher_text,
            parameters,
            &RuntimeTaskContext::default(),
        )
    }

    /// Experimental immutable numeric batches under this facade's shared governor.
    /// Source/planning workspace qualification remains incomplete.
    pub fn query_with_params_retained(
        &self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
        options: RetainedQueryOptions,
    ) -> std::result::Result<RetainedQueryCursor, RetainedQueryError> {
        if self.transaction.is_some() {
            return Err(HawDBError::Execution(
                "a user transaction is open on this database".into(),
            )
            .into());
        }
        self.database
            .query_with_params_retained(cypher_text, parameters, options)
    }

    /// Experimental indexed complete-node owners under the shared governor.
    pub fn query_with_params_retained_node(
        &self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
        options: RetainedQueryOptions,
    ) -> std::result::Result<crate::RetainedNodeCursor, RetainedQueryError> {
        if self.transaction.is_some() {
            return Err(HawDBError::Execution(
                "a user transaction is open on this database".into(),
            )
            .into());
        }
        self.database
            .query_with_params_retained_node(cypher_text, parameters, options)
    }

    pub fn query_with_params_admitted_context(
        &mut self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
        task_context: &RuntimeTaskContext,
    ) -> std::result::Result<QueryOutput, EmbeddedQueryError> {
        self.query_request_admitted(
            crate::QueryRequest::new(cypher_text)
                .with_params(parameters)
                .with_task_context(task_context),
        )
    }

    pub fn query_request_admitted(
        &mut self,
        query: crate::QueryRequest<'_>,
    ) -> std::result::Result<QueryOutput, EmbeddedQueryError> {
        let default_context = RuntimeTaskContext::default();
        let task_context = query.task_context.unwrap_or(&default_context);
        if self.transaction.is_some() {
            return Err(EmbeddedQueryError::Database(HawDBError::Execution(
                "a user transaction is open on this database".into(),
            )));
        }
        self.check_admitted_query_context(task_context)?;
        let planning_request = crate::api::runtime_planning_request(
            query.cypher.len(),
            hawdb_qos::RuntimeWorkPriority::Foreground,
        );
        let prepared = {
            let planning_permit = self.try_admit_query(planning_request)?;
            let prepared = self.database.prepare_runtime_request(query)?;
            prepared.with_planning_memory(
                planning_permit
                    .into_retained_memory()
                    .expect("control work owns a fixed memory reservation"),
            )
        };
        #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
        if !task_context.has_resource_controllers()
            && task_context.memory_reservation().is_none()
            && let Some(domain) = self.elastic_v2.active()
            && prepared.uses_read_snapshot()
            && !prepared.uses_external_seed()
            && prepared.admission().elastic_read_request().is_some()
            && let Some(requirements) = prepared.elastic_memory_requirements()
        {
            let deadline = hawdb_core::time::Instant::now()
                .checked_add(domain.options.admission_timeout)
                .ok_or_else(|| {
                    EmbeddedQueryError::Database(HawDBError::Execution(
                        "elastic admission timeout overflow".into(),
                    ))
                })?;
            let mut observation = crate::elastic_query::observation::ObservationGuard::begin(None)
                .map_err(|error| {
                    map_elastic_query_error_to_embedded(error, &domain, &self.runtime_governor)
                })?;
            let output = crate::elastic_query::execute_prepared_elastic_sync(
                &mut self.database,
                prepared,
                requirements,
                query,
                task_context.clone(),
                crate::elastic_query::ElasticSyncExecution {
                    pool: &domain.pool,
                    options: domain.options,
                    deadline,
                },
                &mut observation,
            )
            .map_err(|error| {
                map_elastic_query_error_to_embedded(error, &domain, &self.runtime_governor)
            })?;
            self.check_admitted_query_context(task_context)?;
            return Ok(output.output);
        }
        let admission = prepared.admission().clone();
        self.check_admitted_query_context(task_context)?;
        // Logical payload limits do not estimate the compact result owner's
        // retained capacity. Keep admission and output validation independent.
        let result_budget_bytes = self.admitted_result_budget_bytes();
        let is_mutation = admission.is_mutation;
        let streaming_eligible = admission.streaming_eligible;
        let (prepared, permit) = self.try_admit_prepared(prepared, |governor, prepared| {
            let request = admission
                .runtime_work_request_for_snapshot(result_budget_bytes, governor.snapshot());
            request
                .with_memory_bytes(request.memory_bytes.max(planning_request.memory_bytes))
                .with_retained_memory_bytes(
                    prepared.map_or(0, |value| value.planning_memory_bytes()),
                )
        })?;
        let request = permit.request();
        let prepared = match prepared {
            Some(prepared) => prepared,
            None => self.database.prepare_runtime_request(query)?,
        };
        if prepared.admission() != &admission {
            return Err(HawDBError::Execution(
                "query admission changed during preparation rebuild; retry the query".into(),
            )
            .into());
        }
        let execution_task_context = permit.bind_task_context(task_context.clone());
        let _permit = permit;
        let query = query.with_task_context(&execution_task_context);
        let result = if is_mutation || !streaming_eligible {
            self.database.query_prepared_request(prepared, query)
        } else {
            let max_payload_bytes = usize::try_from(request.result_bytes).unwrap_or(usize::MAX);
            self.database
                .begin_read_transaction_with_shared_plan_cache()?
                .query_prepared_request(
                    prepared,
                    query.with_restrictive_output_limits(QueryStreamOptions {
                        max_rows: self.database.config().read_result_row_limit(),
                        max_payload_bytes: Some(max_payload_bytes),
                    }),
                )
                .map(|result| result.output)
        };
        if !is_mutation {
            self.check_admitted_query_context(task_context)?;
        } else if result.is_err()
            && let Err(reason) = task_context.checkpoint()
        {
            self.runtime_governor.record_cancellation(reason);
            return Err(EmbeddedQueryError::Stopped(reason));
        }
        result.map_err(EmbeddedQueryError::Database)
    }

    pub fn query_sql_request_admitted(
        &mut self,
        query: crate::SqlQueryRequest<'_>,
    ) -> std::result::Result<QueryOutput, EmbeddedQueryError> {
        self.query_sql_request_admitted_with_result(query)
            .map(|result| result.output)
    }

    /// Admits, executes and commits one SQL statement under this facade's
    /// runtime governor, returning its rows together with the committed
    /// RowPage mutation outcome.
    ///
    /// `mutation` is what [`Database::query_sql_with_result_and_params`]
    /// reports. A saturated governor refuses the statement with
    /// [`EmbeddedQueryError::Admission`] before it is parsed or run, and a
    /// stopped task context with [`EmbeddedQueryError::Stopped`]. Reads run on
    /// a pinned snapshot and are recorded in the statement summary and
    /// slow-query log like the raw database's autocommit reads.
    pub fn query_sql_request_admitted_with_result(
        &mut self,
        query: crate::SqlQueryRequest<'_>,
    ) -> std::result::Result<crate::SqlStatementResult, EmbeddedQueryError> {
        if self.transaction.is_some() {
            return Err(HawDBError::Execution(
                "a user transaction is open on this database".into(),
            )
            .into());
        }
        let default_context = RuntimeTaskContext::default();
        let context = query.task_context.unwrap_or(&default_context);
        self.check_admitted_query_context(context)?;
        let planning_request = crate::api::runtime_planning_request(
            query.sql.len(),
            hawdb_qos::RuntimeWorkPriority::Foreground,
        );
        let prepared = {
            let permit = self.try_admit_query(planning_request)?;
            self.database
                .runtime_sql_planning_snapshot()
                .prepare(query.sql)?
                .with_planning_memory(
                    permit
                        .into_retained_memory()
                        .expect("control work owns fixed memory"),
                )
        };
        let uses_snapshot = prepared.uses_snapshot();
        let admitted_request = prepared.work_request(self.admitted_result_budget_bytes());
        let request = admitted_request.with_memory_bytes(
            admitted_request
                .memory_bytes
                .max(planning_request.memory_bytes),
        );
        let (prepared, permit) = self.try_admit_prepared(prepared, |_, prepared| {
            request.with_retained_memory_bytes(
                prepared.map_or(0, |value| value.planning_memory_bytes()),
            )
        })?;
        let prepared = match prepared {
            Some(prepared) => prepared,
            None => self
                .database
                .runtime_sql_planning_snapshot()
                .prepare(query.sql)?,
        };
        if prepared.work_request(admitted_request.result_bytes) != admitted_request {
            return Err(HawDBError::Execution(
                "SQL admission changed during preparation rebuild; retry the query".into(),
            )
            .into());
        }
        let context = permit.bind_task_context(context.clone());
        self.check_admitted_query_context(&context)?;
        let (prepared, _planning_memory) = prepared.into_statement(&self.database)?;
        let query = query.with_task_context(&context);
        // Branch catalog reads need only project metadata, which the raw
        // database serves without admitting (or waiting for) the runtime.
        let reads_snapshot =
            uses_snapshot && !matches!(prepared.statement(), crate::sql::SqlStatement::Branch(_));
        let result = if reads_snapshot {
            let started = hawdb_core::time::Instant::now();
            let statement_kind = crate::api::sql_statement_kind(prepared.statement());
            let result = self
                .database
                .begin_read_transaction_with_shared_plan_cache()
                .and_then(|snapshot| snapshot.query_sql_with_prepared_request(query, prepared));
            self.database
                .finish_snapshot_sql_read(query.sql, statement_kind, started, &result);
            result.map(|output| crate::SqlStatementResult {
                output,
                mutation: None,
            })
        } else {
            self.database
                .query_sql_with_prepared_request_with_result(query, prepared)
        };
        if uses_snapshot {
            self.check_admitted_query_context(&context)?;
        }
        result.map_err(EmbeddedQueryError::Database)
    }

    fn try_admit_prepared<T>(
        &self,
        prepared: T,
        request: impl Fn(&RuntimeGovernor, Option<&T>) -> hawdb_qos::RuntimeWorkRequest,
    ) -> std::result::Result<(Option<T>, hawdb_qos::RuntimePermit), EmbeddedQueryError> {
        admit_prepared(&self.runtime_governor, prepared, request)
    }

    fn try_admit_query(
        &self,
        request: hawdb_qos::RuntimeWorkRequest,
    ) -> std::result::Result<hawdb_qos::RuntimePermit, EmbeddedQueryError> {
        admit_query(&self.runtime_governor, request)
    }

    pub(crate) fn admitted_result_budget_bytes(&self) -> u64 {
        crate::api::runtime_result_memory_budget(
            self.database.config(),
            self.runtime_governor.result_budget_bytes(),
        )
    }

    fn check_admitted_query_context(
        &self,
        task_context: &RuntimeTaskContext,
    ) -> std::result::Result<(), EmbeddedQueryError> {
        check_query_context(&self.runtime_governor, task_context)
    }

    /// Returns the raw database, whose queries bypass facade admission policies.
    pub fn database(&self) -> &Database {
        &self.database
    }

    /// Returns the raw database, whose queries and mutations bypass facade
    /// admission policies. Hosts must provide their own boundary for these calls.
    pub fn database_mut(&mut self) -> &mut Database {
        &mut self.database
    }

    pub fn configure_search_index(&self, search_index: &mut SearchIndex) {
        search_index.set_runtime_capabilities(self.runtime_capabilities());
        let config = match self.deployment_profile {
            EmbeddedDeploymentProfile::SharedHost => {
                SearchRangeReadConfig::shared_host(self.runtime_resources.storage_io)
            }
            EmbeddedDeploymentProfile::MobileEmbedded => {
                SearchRangeReadConfig::mobile_embedded(self.runtime_resources.storage_io)
            }
        };
        search_index.set_range_read_config(config);
    }

    pub fn into_database(self) -> Database {
        self.database
    }

    /// Begins the engine's single user transaction on this handle, using the
    /// same transaction state as [`Database::begin_transaction`]. While the
    /// transaction is open, autocommit `query_*_admitted` calls fail and a
    /// second `begin_transaction` returns an error. `commit_transaction`
    /// publishes all staged mutations as one durable commit; a failed commit
    /// abandons the workspace like `DatabaseTransaction::commit`.
    /// `rollback_transaction` discards it. Statements run through
    /// `transaction_query*` and see their own writes.
    pub fn begin_transaction(&mut self) -> Result<()> {
        self.begin_transaction_with_options(crate::TransactionOptions::default())
    }

    /// Begins the engine's single user transaction on this handle with
    /// explicit [`crate::TransactionOptions`] (#3074).
    pub fn begin_transaction_with_options(
        &mut self,
        options: crate::TransactionOptions,
    ) -> Result<()> {
        if self.transaction.is_some() {
            return Err(HawDBError::Execution(
                "a user transaction is already open on this database".into(),
            ));
        }
        let (runtime, state) = self
            .database
            .transaction_parts_with_options(&options, None)?;
        self.transaction = Some(EmbeddedTransaction { runtime, state });
        Ok(())
    }

    /// Whether a user transaction is currently open on this handle.
    pub fn transaction_active(&self) -> bool {
        self.transaction.is_some()
    }

    /// Admits and returns the physical Cypher plan without executing the
    /// statement. A saturated governor refuses the call with
    /// [`EmbeddedQueryError::Admission`].
    pub fn explain_query_with_params_admitted(
        &mut self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> std::result::Result<crate::api::ExplainOutput, EmbeddedQueryError> {
        if self.transaction.is_some() {
            return Err(EmbeddedQueryError::Database(HawDBError::Execution(
                "a user transaction is open on this database".into(),
            )));
        }
        let context = RuntimeTaskContext::default();
        self.check_admitted_query_context(&context)?;
        let planning_request = crate::api::runtime_planning_request(
            cypher_text.len(),
            hawdb_qos::RuntimeWorkPriority::Foreground,
        );
        let _permit = self.try_admit_query(planning_request)?;
        self.database
            .explain_query_with_params(cypher_text, parameters)
            .map_err(EmbeddedQueryError::Database)
    }

    /// Runs one Cypher statement inside the open user transaction.
    pub fn transaction_query_with_params(
        &mut self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<QueryOutput> {
        self.transaction_query_request(
            crate::QueryRequest::new(cypher_text).with_params(parameters),
        )
    }

    /// Admitted form of [`Self::transaction_query_with_params`].
    pub fn transaction_query_with_params_admitted(
        &mut self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> std::result::Result<QueryOutput, EmbeddedQueryError> {
        self.transaction_query_request_admitted(
            crate::QueryRequest::new(cypher_text).with_params(parameters),
        )
    }

    /// Admits and runs one Cypher statement inside the open user transaction
    /// under this facade's runtime governor.
    ///
    /// A saturated governor refuses the statement with
    /// [`EmbeddedQueryError::Admission`] before anything is staged; the
    /// transaction stays open with its earlier statements intact. The
    /// statement's result budget is the admitted one.
    pub fn transaction_query_request_admitted(
        &mut self,
        query: crate::QueryRequest<'_>,
    ) -> std::result::Result<QueryOutput, EmbeddedQueryError> {
        if self.transaction.is_none() {
            return Err(no_user_transaction().into());
        }
        let default_context = RuntimeTaskContext::default();
        let task_context = query.task_context.unwrap_or(&default_context);
        self.check_admitted_query_context(task_context)?;
        let planning_request = crate::api::runtime_planning_request(
            query.cypher.len(),
            hawdb_qos::RuntimeWorkPriority::Foreground,
        );
        let (prepared, admission, planning_memory) = {
            let planning_permit = self.try_admit_query(planning_request)?;
            let prepared = {
                let transaction = self.transaction.as_mut().ok_or_else(no_user_transaction)?;
                let result = crate::api::prepare_graph_transaction_request_for_admission(
                    &transaction.runtime,
                    &mut transaction.state,
                    query,
                );
                if result.is_err() {
                    transaction.state.fail_read_dependencies();
                }
                result?
            };
            let planning_memory = planning_permit
                .into_retained_memory()
                .expect("control work owns a fixed memory reservation");
            (prepared.0, prepared.1, planning_memory)
        };
        let result_budget_bytes = self.admitted_result_budget_bytes();
        let planning_bytes = planning_memory.bytes();
        let (prepared, permit) =
            self.try_admit_prepared((prepared, planning_memory), |governor, retained| {
                let request = admission
                    .runtime_work_request_for_snapshot(result_budget_bytes, governor.snapshot());
                // Read-only statements charge `result_materialization` to the
                // `QueryMemoryLedger` (`memory_bytes`), so ensure a lightweight
                // scan reservation covers the admitted result budget without
                // widening `CHECKPOINT` or mutation floors.
                let min_memory_bytes = if admission.is_mutation {
                    planning_request.memory_bytes
                } else {
                    planning_request.memory_bytes.max(result_budget_bytes)
                };
                request
                    .with_memory_bytes(request.memory_bytes.max(min_memory_bytes))
                    .with_retained_memory_bytes(if retained.is_some() {
                        planning_bytes
                    } else {
                        0
                    })
            })?;
        let request = permit.request();
        let (prepared, _planning_memory) = match prepared {
            Some(pair) => (pair.0, Some(pair.1)),
            None => {
                let transaction = self.transaction.as_mut().ok_or_else(no_user_transaction)?;
                let result = crate::api::prepare_graph_transaction_request_for_admission(
                    &transaction.runtime,
                    &mut transaction.state,
                    query,
                );
                if result.is_err() {
                    transaction.state.fail_read_dependencies();
                }
                let (rebuilt, rebuilt_admission) = result?;
                if rebuilt_admission != admission {
                    return Err(HawDBError::Execution(
                        "query admission changed during preparation rebuild; retry the query"
                            .into(),
                    )
                    .into());
                }
                (rebuilt, None)
            }
        };
        let execution_task_context = permit.bind_task_context(task_context.clone());
        let _permit = permit;
        self.check_admitted_query_context(&execution_task_context)?;
        // Match `HawDBEmbedded::query_request_admitted`: mutations and
        // non-streaming statements enforce `MutationLimits` and configured
        // payload limits instead of clamping `max_payload_bytes` to the
        // request's read-streaming `result_bytes` (which may be smaller or 0).
        let output_limits = if admission.is_mutation || !admission.streaming_eligible {
            QueryStreamOptions::default()
        } else {
            let max_payload_bytes = usize::try_from(request.result_bytes).unwrap_or(usize::MAX);
            QueryStreamOptions {
                max_rows: self.database.config().read_result_row_limit(),
                max_payload_bytes: Some(max_payload_bytes),
            }
        };
        let transaction = self.transaction.as_mut().ok_or_else(no_user_transaction)?;
        let result = prepared
            .execute_with_limits(
                &transaction.runtime,
                &mut transaction.state,
                &execution_task_context,
                output_limits,
            )
            .map(|outcome| outcome.output);
        if result.is_err() {
            transaction.state.fail_read_dependencies();
        }
        if !admission.is_mutation {
            self.check_admitted_query_context(&execution_task_context)?;
        } else if result.is_err()
            && let Err(reason) = execution_task_context.checkpoint()
        {
            self.runtime_governor.record_cancellation(reason);
            return Err(EmbeddedQueryError::Stopped(reason));
        }
        result.map_err(EmbeddedQueryError::Database)
    }

    pub fn transaction_query_request(
        &mut self,
        request: crate::QueryRequest<'_>,
    ) -> Result<QueryOutput> {
        let transaction = self.transaction_mut()?;
        let result = crate::api::execute_concurrent_graph_transaction_request(
            &transaction.runtime,
            &mut transaction.state,
            request,
            None,
        )
        .map(|outcome| outcome.output);
        if result.is_err() {
            transaction.state.fail_read_dependencies();
        }
        result
    }

    /// Runs one SQL statement inside the open user transaction.
    pub fn transaction_query_sql_with_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> Result<QueryOutput> {
        self.transaction_query_sql_request(
            crate::SqlQueryRequest::new(sql_text).with_params(parameters),
        )
    }

    pub fn transaction_query_sql_request(
        &mut self,
        request: crate::SqlQueryRequest<'_>,
    ) -> Result<QueryOutput> {
        self.transaction_query_sql_request_with_result(request)
            .map(|result| result.output)
    }

    /// Runs one SQL statement inside the open user transaction and returns
    /// its rows together with the staged RowPage mutation outcome.
    ///
    /// `mutation` is `None` for queries, DDL and Strict Append writes. Its
    /// counts are provisional (`provisional == true`) until
    /// [`Self::commit_transaction`] publishes the transaction.
    pub fn transaction_query_sql_with_result_and_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> Result<crate::SqlStatementResult> {
        self.transaction_query_sql_request_with_result(
            crate::SqlQueryRequest::new(sql_text).with_params(parameters),
        )
    }

    /// Request form of [`Self::transaction_query_sql_with_result_and_params`].
    ///
    /// The statement is not admitted by the runtime governor; see
    /// [`Self::transaction_query_sql_request_admitted_with_result`]. Like
    /// autocommit SQL it fails closed on a poisoned storage handle, a storage
    /// integrity failure of a read poisons the handle, and it is recorded in
    /// the statement summary and slow-query log under its own text and
    /// statement kind, although its effects stay staged until commit.
    pub fn transaction_query_sql_request_with_result(
        &mut self,
        request: crate::SqlQueryRequest<'_>,
    ) -> Result<crate::SqlStatementResult> {
        let transaction = self.transaction.as_mut().ok_or_else(no_user_transaction)?;
        crate::api::execute_recorded_database_transaction_sql_request(
            &self.database,
            &transaction.runtime,
            &mut transaction.state,
            request,
            None,
        )
    }

    /// Admitted form of [`Self::transaction_query_sql_request`].
    pub fn transaction_query_sql_request_admitted(
        &mut self,
        request: crate::SqlQueryRequest<'_>,
    ) -> std::result::Result<QueryOutput, EmbeddedQueryError> {
        self.transaction_query_sql_request_admitted_with_result(request)
            .map(|result| result.output)
    }

    /// Admits and runs one SQL statement inside the open user transaction
    /// under this facade's runtime governor, as
    /// [`Self::query_sql_request_admitted_with_result`] does for autocommit
    /// SQL, and returns its rows with the staged RowPage mutation outcome.
    ///
    /// A saturated governor refuses the statement with
    /// [`EmbeddedQueryError::Admission`] before it is parsed or staged, and a
    /// stopped task context with [`EmbeddedQueryError::Stopped`]; the
    /// transaction stays open with its earlier statements staged. The
    /// statement's result budget is the admitted one. Otherwise it behaves
    /// as [`Self::transaction_query_sql_request_with_result`].
    pub fn transaction_query_sql_request_admitted_with_result(
        &mut self,
        query: crate::SqlQueryRequest<'_>,
    ) -> std::result::Result<crate::SqlStatementResult, EmbeddedQueryError> {
        if self.transaction.is_none() {
            return Err(no_user_transaction().into());
        }
        let default_context = RuntimeTaskContext::default();
        let context = query.task_context.unwrap_or(&default_context);
        self.check_admitted_query_context(context)?;
        let planning_request = crate::api::runtime_planning_request(
            query.sql.len(),
            hawdb_qos::RuntimeWorkPriority::Foreground,
        );
        let prepared = {
            let permit = self.try_admit_query(planning_request)?;
            let prepared = self
                .database
                .runtime_sql_planning_snapshot()
                .prepare(query.sql);
            self.fail_transaction_on_error(prepared)?
                .with_planning_memory(
                    permit
                        .into_retained_memory()
                        .expect("control work owns fixed memory"),
                )
        };
        let admitted_request = prepared.work_request(self.admitted_result_budget_bytes());
        let request = admitted_request.with_memory_bytes(
            admitted_request
                .memory_bytes
                .max(planning_request.memory_bytes),
        );
        let (prepared, permit) = self.try_admit_prepared(prepared, |_, prepared| {
            request.with_retained_memory_bytes(
                prepared.map_or(0, |value| value.planning_memory_bytes()),
            )
        })?;
        let prepared = match prepared {
            Some(prepared) => prepared,
            None => {
                let prepared = self
                    .database
                    .runtime_sql_planning_snapshot()
                    .prepare(query.sql);
                self.fail_transaction_on_error(prepared)?
            }
        };
        if prepared.work_request(admitted_request.result_bytes) != admitted_request {
            return Err(HawDBError::Execution(
                "SQL admission changed during preparation rebuild; retry the query".into(),
            )
            .into());
        }
        let uses_snapshot = prepared.uses_snapshot();
        let context = permit.bind_task_context(context.clone());
        let _permit = permit;
        self.check_admitted_query_context(&context)?;
        let (prepared, _planning_memory) = prepared.into_statement(&self.database)?;
        let transaction = self.transaction.as_mut().ok_or_else(no_user_transaction)?;
        let result = crate::api::execute_recorded_database_transaction_sql_request(
            &self.database,
            &transaction.runtime,
            &mut transaction.state,
            query.with_task_context(&context),
            Some(prepared),
        );
        if uses_snapshot {
            self.check_admitted_query_context(&context)?;
        }
        result.map_err(EmbeddedQueryError::Database)
    }

    /// A statement that fails before reaching the transaction still fails it,
    /// as one failing inside it does.
    fn fail_transaction_on_error<T>(&mut self, result: Result<T>) -> Result<T> {
        if result.is_err()
            && let Some(transaction) = &mut self.transaction
        {
            transaction.state.fail_read_dependencies();
        }
        result
    }

    /// Publishes the open transaction as one durable commit.
    pub fn commit_transaction(&mut self) -> Result<QueryOutput> {
        let mut transaction = self.take_transaction()?;
        crate::api::commit_database_transaction_state(
            &mut self.database,
            &mut transaction.state,
            false,
        )
        .map(|result| result.output)
    }

    /// Abandons the open transaction without committing.
    pub fn rollback_transaction(&mut self) -> Result<()> {
        self.take_transaction()?.state.rollback();
        Ok(())
    }

    /// Pins the published branch state for a stable read scope, equivalent to
    /// [`Database::begin_read_transaction`]. Statements that write fail with
    /// the engine's read-transaction error.
    pub fn begin_read_transaction(&self) -> Result<DatabaseReadTransaction> {
        self.database.begin_read_transaction()
    }

    /// Pins the published branch state for a stable read scope whose Cypher
    /// and SQL statements pass through this facade's runtime governor and
    /// admitted result budget. When `elastic_v2` is enabled on this handle,
    /// eligible Cypher reads route through the V2 elastic memory pool while
    /// SQL and unsupported statements keep fixed admission.
    pub fn begin_read_transaction_admitted(&self) -> Result<EmbeddedReadTransaction> {
        Ok(EmbeddedReadTransaction {
            transaction: self.database.begin_read_transaction()?,
            governor: self.runtime_governor.clone(),
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            elastic_v2: std::sync::Arc::clone(&self.elastic_v2),
        })
    }

    fn transaction_mut(&mut self) -> Result<&mut EmbeddedTransaction> {
        self.transaction.as_mut().ok_or_else(no_user_transaction)
    }

    fn take_transaction(&mut self) -> Result<EmbeddedTransaction> {
        self.transaction.take().ok_or_else(no_user_transaction)
    }

    pub fn write_slow_query_log_jsonl(&self, path: impl AsRef<Path>) -> Result<()> {
        self.database.write_slow_query_log_jsonl(path)
    }

    pub fn write_blackbox_report(
        &self,
        artifact_dir: impl Into<PathBuf>,
        output_dir: impl Into<PathBuf>,
        run_id: Option<String>,
        run_status: BlackboxRunStatus,
        exit_code: Option<i64>,
    ) -> Result<serde_json::Value> {
        write_blackbox_report(&BlackboxReportOptions {
            artifact_dir: artifact_dir.into(),
            output_dir: output_dir.into(),
            run_id,
            run_status,
            exit_code,
        })
    }
}

/// Owned runtime and statement state of the engine's single user
/// transaction, parked inside [`HawDBEmbedded`] between `begin_transaction`
/// and `commit_transaction`/`rollback_transaction`. Statement execution does
/// not borrow the database; only commit touches it.
#[derive(Debug)]
struct EmbeddedTransaction {
    runtime: crate::api::DatabaseTransactionRuntime,
    state: crate::api::DatabaseTransactionState,
}

/// Pinned read-only scope opened from [`HawDBEmbedded::begin_read_transaction_admitted`]
/// whose Cypher and SQL statements pass through the facade's runtime governor
/// and admitted result budget. When `elastic_v2` is active on the parent
/// [`HawDBEmbedded`], eligible Cypher reads route through the V2 elastic
/// memory pool; SQL and unsupported statements retain fixed admission.
pub struct EmbeddedReadTransaction {
    transaction: DatabaseReadTransaction,
    governor: RuntimeGovernor,
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    elastic_v2: std::sync::Arc<crate::elastic_query::ElasticV2Slot>,
}

impl EmbeddedReadTransaction {
    fn admitted_result_budget_bytes(&self) -> u64 {
        crate::api::runtime_result_memory_budget(
            self.transaction.config(),
            self.governor.result_budget_bytes(),
        )
    }

    /// Admits and runs one Cypher statement against the pinned snapshot.
    pub fn query_with_params_admitted(
        &mut self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> std::result::Result<QueryOutput, EmbeddedQueryError> {
        let task_context = RuntimeTaskContext::default();
        check_query_context(&self.governor, &task_context)?;
        let query = crate::QueryRequest::new(cypher_text)
            .with_params(parameters)
            .with_task_context(&task_context);
        let planning_request = crate::api::runtime_planning_request(
            cypher_text.len(),
            hawdb_qos::RuntimeWorkPriority::Foreground,
        );
        let prepared = {
            let planning_permit = admit_query(&self.governor, planning_request)?;
            self.transaction
                .prepare_runtime_request(query)?
                .with_planning_memory(
                    planning_permit
                        .into_retained_memory()
                        .expect("control work owns a fixed memory reservation"),
                )
        };
        #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
        if let Some(domain) = self.elastic_v2.active()
            && prepared.uses_read_snapshot()
            && !prepared.uses_external_seed()
            && prepared.admission().elastic_read_request().is_some()
            && let Some(requirements) = prepared.elastic_memory_requirements()
        {
            let deadline = hawdb_core::time::Instant::now()
                .checked_add(domain.options.admission_timeout)
                .ok_or_else(|| {
                    EmbeddedQueryError::Database(HawDBError::Execution(
                        "elastic admission timeout overflow".into(),
                    ))
                })?;
            let mut observation = crate::elastic_query::observation::ObservationGuard::begin(None)
                .map_err(|error| {
                    map_elastic_query_error_to_embedded(error, &domain, &self.governor)
                })?;
            let output = crate::elastic_query::execute_prepared_elastic_sync_read_tx(
                &mut self.transaction,
                prepared,
                requirements,
                query,
                task_context.clone(),
                crate::elastic_query::ElasticSyncExecution {
                    pool: &domain.pool,
                    options: domain.options,
                    deadline,
                },
                &mut observation,
            )
            .map_err(|error| map_elastic_query_error_to_embedded(error, &domain, &self.governor))?;
            check_query_context(&self.governor, &task_context)?;
            return Ok(output.output);
        }
        let admission = prepared.admission().clone();
        check_query_context(&self.governor, &task_context)?;
        let result_budget_bytes = self.admitted_result_budget_bytes();
        let (prepared, permit) = admit_prepared(&self.governor, prepared, |governor, prepared| {
            let request = admission
                .runtime_work_request_for_snapshot(result_budget_bytes, governor.snapshot());
            // `QueryOutputAccumulator` charges `result_materialization` into
            // `QueryMemoryLedger` (capped by `reservation.memory_bytes()`).
            // Lift lightweight read estimates up to `result_budget_bytes` so
            // materialized results within the admitted result budget fit
            // without changing `enforced_query_memory_budget`'s contract (#1892).
            request
                .with_memory_bytes(
                    request
                        .memory_bytes
                        .max(planning_request.memory_bytes)
                        .max(result_budget_bytes),
                )
                .with_retained_memory_bytes(
                    prepared.map_or(0, |value| value.planning_memory_bytes()),
                )
        })?;
        let request = permit.request();
        let prepared = match prepared {
            Some(prepared) => prepared,
            None => self.transaction.prepare_runtime_request(query)?,
        };
        if prepared.admission() != &admission {
            return Err(HawDBError::Execution(
                "query admission changed during preparation rebuild; retry the query".into(),
            )
            .into());
        }
        let execution_task_context = permit.bind_task_context(task_context.clone());
        let _permit = permit;
        let max_payload_bytes = usize::try_from(request.result_bytes).unwrap_or(usize::MAX);
        let result = self
            .transaction
            .query_prepared_request(
                prepared,
                query
                    .with_task_context(&execution_task_context)
                    .with_restrictive_output_limits(QueryStreamOptions {
                        max_rows: self.transaction.config().read_result_row_limit(),
                        max_payload_bytes: Some(max_payload_bytes),
                    }),
            )
            .map(|output| output.output);
        check_query_context(&self.governor, &execution_task_context)?;
        result.map_err(EmbeddedQueryError::Database)
    }

    /// Admits and runs one SQL statement against the pinned snapshot.
    pub fn query_sql_with_params_admitted(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> std::result::Result<QueryOutput, EmbeddedQueryError> {
        let task_context = RuntimeTaskContext::default();
        check_query_context(&self.governor, &task_context)?;
        let planning_request = crate::api::runtime_planning_request(
            sql_text.len(),
            hawdb_qos::RuntimeWorkPriority::Foreground,
        );
        let (prepared, planning_memory) = {
            let planning_permit = admit_query(&self.governor, planning_request)?;
            let prepared = self.transaction.prepare_sql(sql_text)?;
            let planning_memory = planning_permit
                .into_retained_memory()
                .expect("control work owns a fixed memory reservation");
            (prepared, planning_memory)
        };
        let uses_snapshot = crate::api::sql_statement_uses_snapshot(prepared.statement());
        let result_budget_bytes = self.admitted_result_budget_bytes();
        let admitted_request = crate::api::sql_work_request(
            self.transaction.config(),
            uses_snapshot,
            result_budget_bytes,
        );
        let request = admitted_request.with_memory_bytes(
            admitted_request
                .memory_bytes
                .max(planning_request.memory_bytes),
        );
        let planning_bytes = planning_memory.bytes();
        let (prepared, permit) = admit_prepared(
            &self.governor,
            (prepared, planning_memory),
            |_, retained| {
                request.with_retained_memory_bytes(if retained.is_some() {
                    planning_bytes
                } else {
                    0
                })
            },
        )?;
        let (prepared, _planning_memory) = match prepared {
            Some(pair) => (pair.0, Some(pair.1)),
            None => (self.transaction.prepare_sql(sql_text)?, None),
        };
        let execution_task_context = permit.bind_task_context(task_context.clone());
        let _permit = permit;
        let max_payload_bytes =
            usize::try_from(admitted_request.result_bytes).unwrap_or(usize::MAX);
        let query = crate::SqlQueryRequest::new(sql_text)
            .with_params(parameters)
            .with_task_context(&execution_task_context)
            .with_restrictive_output_limits(QueryStreamOptions {
                max_rows: self.transaction.config().read_result_row_limit(),
                max_payload_bytes: Some(max_payload_bytes),
            });
        let result = self
            .transaction
            .query_sql_with_prepared_request(query, prepared);
        check_query_context(&self.governor, &execution_task_context)?;
        result.map_err(EmbeddedQueryError::Database)
    }
}

fn no_user_transaction() -> HawDBError {
    HawDBError::Execution("no user transaction is open on this database".into())
}

fn default_database_config(profile: EmbeddedDeploymentProfile) -> DatabaseConfig {
    match profile {
        EmbeddedDeploymentProfile::SharedHost => DatabaseConfig::default(),
        EmbeddedDeploymentProfile::MobileEmbedded => DatabaseConfig {
            max_read_result_rows: Some(512),
            max_optimizer_groups: Some(256),
            max_wal_replay_entries: Some(100_000),
            max_wal_replay_bytes: Some(128 * 1024 * 1024),
            max_wal_record_bytes: Some(4 * 1024 * 1024),
            max_wal_batch_operations: Some(25_000),
            mutation_limits: hawdb_storage::mutation::MutationLimits {
                max_affected_rows: std::num::NonZeroUsize::new(25_000).unwrap(),
                max_operations: std::num::NonZeroUsize::new(25_000).unwrap(),
                max_result_rows: std::num::NonZeroUsize::new(512).unwrap(),
                max_result_payload_bytes: std::num::NonZeroUsize::new(8 * 1024 * 1024).unwrap(),
            },
            relational_work_policy:
                hawdb_storage::relational::RelationalWorkPolicy::mobile_embedded(),
            max_checkpoint_encoded_bytes: Some(64 * 1024 * 1024 * 1024),
            max_checkpoint_decoded_bytes: Some(256 * 1024 * 1024 * 1024),
            segment_cache_capacity_bytes: 32 * 1024 * 1024,
            max_search_projection_change_log_entries: Some(512),
            max_search_projection_change_log_bytes: Some(8 * 1024 * 1024),
            search_projection_relational_change_limits:
                hawdb_storage::relational::RelationalPrimaryKeyChangeCaptureLimits {
                    max_entries: std::num::NonZeroUsize::new(512).unwrap(),
                    max_bytes: std::num::NonZeroUsize::new(16 * 1024).unwrap(),
                },
            max_plan_cache_entries: Some(32),
            slow_query_log_capacity: 128,
            statement_summary_capacity: 128,
            runtime_capabilities: RuntimeCapabilities::mobile_embedded()
                .intersection(crate::compiled_runtime_capabilities()),
            adaptive_vector_backend_policy: AdaptiveVectorBackendPolicy {
                flat_scan_max_documents: 512,
                flat_scan_memory_budget_bytes: 4 * 1024 * 1024,
                ..AdaptiveVectorBackendPolicy::default()
            },
            ..DatabaseConfig::default()
        },
    }
}

fn default_io_budget(
    profile: EmbeddedDeploymentProfile,
    device: StorageDeviceProfile,
) -> IoConcurrencyBudget {
    match profile {
        EmbeddedDeploymentProfile::SharedHost => {
            IoConcurrencyBudget::shared_host_for_device(device)
        }
        EmbeddedDeploymentProfile::MobileEmbedded => {
            IoConcurrencyBudget::mobile_embedded_for_device(device)
        }
    }
}

fn default_runtime_governor_config(profile: EmbeddedDeploymentProfile) -> RuntimeGovernorConfig {
    match profile {
        EmbeddedDeploymentProfile::SharedHost => RuntimeGovernorConfig::shared_host(),
        EmbeddedDeploymentProfile::MobileEmbedded => RuntimeGovernorConfig::mobile_embedded(),
    }
}

#[cfg(test)]
mod tests;
