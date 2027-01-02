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

pub use hawdb_search::consumer::ConsumerReadPin as SearchProjectionConsumerReadPin;
pub(super) use hawdb_search::projection_consumer::ConsumerRegistry;
pub use hawdb_search::projection_consumer::{
    SearchProjectionConsumer, SearchProjectionConsumerCatchUpReport, SearchProjectionConsumerError,
    SearchProjectionConsumerId, SearchProjectionConsumerOptions, SearchProjectionConsumerReadiness,
    SearchProjectionConsumerRebuildReason, SearchProjectionConsumerResult,
    SearchProjectionConsumerState, SearchProjectionConsumerStatus,
};

use super::Database;
use crate::{
    DatabaseReadTransaction, HawDBError, Result, SearchIndex, SearchProjectionCatchUpReport,
    SearchProjectionChangeBatch, SearchProjectionRelationalDelta,
};
use hawdb_core::uuidv7::generate_uuidv7;
use hawdb_core::RuntimeTaskContext;
use hawdb_search::consumer::{
    CheckpointReceipt, ConsumerProjection, PreparedRegisteredConsumer, RegisteredConsumerError,
    RegisteredConsumerLimits, RegisteredConsumerPreparation, RegisteredConsumerRecovery,
};
use hawdb_search::projection_consumer::MAX_CONSUMERS;
use hawdb_storage::file_io as fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use SearchProjectionConsumerError as Error;
use SearchProjectionConsumerRebuildReason as Reason;
use SearchProjectionConsumerState as State;

mod covered;
mod definition;
pub use covered::{
    ProjectionConsumerCatchUpConfig, ProjectionConsumerCatchUpError,
    ProjectionConsumerCoverageSession, ProjectionConsumerPreparation,
    ProjectionConsumerPublication, ProjectionConsumerStagingSession,
    ProjectionCoveredConsumerUpdate, ProjectionPreparedConsumerUpdate,
};
pub use definition::{
    DefinedProjectionStagingSession, ProjectionDomainSpec, SearchProjectionDefinition,
    SearchProjectionInitializer,
};

/// How long a Consumer publication queues for its background admission when
/// the caller's task sets no admission wait. Background maintenance, such as
/// the automatic checkpoint, holds the background slot only briefly, so a
/// publication waits for it instead of refusing at once; on expiry it returns
/// the retryable `RuntimeAdmissionRefused` (`background_task_saturated`).
const CONSUMER_PUBLICATION_ADMISSION_WAIT: std::time::Duration =
    hawdb_core::DEFAULT_MAINTENANCE_ADMISSION_WAIT;

/// The admission wait policy for a Consumer publication under `task`: the
/// task's own policy when the caller set one (an explicit
/// [`RuntimeAdmissionWait::Refuse`] refuses at once), otherwise a wait of
/// [`CONSUMER_PUBLICATION_ADMISSION_WAIT`]. The task's cancellation and
/// deadline still stop a wait.
///
/// [`RuntimeAdmissionWait::Refuse`]: hawdb_core::RuntimeAdmissionWait::Refuse
fn consumer_publication_wait(task: &RuntimeTaskContext) -> hawdb_core::RuntimeAdmissionWait {
    task.admission_wait_or_default(CONSUMER_PUBLICATION_ADMISSION_WAIT)
}

/// Admits `request` for a Consumer publication under `task`, waiting in the
/// governor's queue as [`consumer_publication_wait`] decides.
fn admit_consumer_publication(
    governor: &hawdb_qos::RuntimeGovernor,
    request: hawdb_qos::RuntimeWorkRequest,
    task: &RuntimeTaskContext,
) -> std::result::Result<hawdb_qos::RuntimePermit, hawdb_qos::RuntimeAdmissionWaitError> {
    let wait_until = match consumer_publication_wait(task) {
        hawdb_core::RuntimeAdmissionWait::Refuse => {
            return governor.try_admit(request).map_err(|error| {
                hawdb_qos::RuntimeAdmissionWaitError::Refused {
                    error,
                    waited: None,
                }
            });
        }
        hawdb_core::RuntimeAdmissionWait::Until(deadline) => Some(deadline),
        hawdb_core::RuntimeAdmissionWait::Unbounded => None,
    };
    governor.admit_waiting(request, task, wait_until)
}

impl Database {
    /// Reclaim unreferenced immutable generations using the Consumer's original
    /// captured parent. Old read pins, the initial logical lease, all durable
    /// branch selections and unresolved operations remain roots. Failed work
    /// keeps durable retry evidence and releases this call's active resources.
    pub fn cleanup_search_projection_consumer(
        &mut self,
        consumer: &SearchProjectionConsumer,
        options: &hawdb_search::consumer::ConsumerCleanupOptions,
    ) -> SearchProjectionConsumerResult<hawdb_search::consumer::ConsumerCleanupReport> {
        hawdb_storage::branch_project::with_catalog_lock_wait(None, || {
            let _descriptor_operation = self.internal_descriptor_operation()?;
            self.consumer_writable_root()?;
            let permit = self.consumer_publication_permit()?;
            let request = self.runtime.get()?.store.prepare_search_consumer_cleanup(
                consumer.id().as_str(),
                consumer.projection().registered_locator()?,
            )?;
            Ok(consumer.projection().reclaim_registered_generations(
                request,
                options,
                permit,
                RuntimeTaskContext::default(),
            )?)
        })
    }

    /// Retry maintenance after the Consumer closes or unregisters. The path
    /// selects a parent to inspect, never deletion authority: canonical birth
    /// evidence and the complete source ledger must agree before any unlink.
    pub fn retry_search_projection_consumer_cleanup(
        &mut self,
        id: &SearchProjectionConsumerId,
        projection_directory: impl AsRef<Path>,
        options: &hawdb_search::consumer::ConsumerCleanupOptions,
    ) -> SearchProjectionConsumerResult<hawdb_search::consumer::ConsumerCleanupReport> {
        hawdb_storage::branch_project::with_catalog_lock_wait(None, || {
            let _descriptor_operation = self.internal_descriptor_operation()?;
            self.consumer_writable_root()?;
            let permit = self.consumer_publication_permit()?;
            let locator = normalize_consumer_target(projection_directory.as_ref())?;
            let request = self
                .runtime
                .get()?
                .store
                .prepare_search_consumer_cleanup(id.as_str(), &locator)?;
            Ok(hawdb_search::consumer::reclaim_generations(
                request,
                None,
                options,
                permit,
                RuntimeTaskContext::default(),
            )?)
        })
    }

    /// Acquires one application-owned projection using a stable logical ID.
    ///
    /// Existing registrations are reopened and verified against this source and
    /// their exact projection/registration/checkpoint identity. Only an absent
    /// registration in a healthy registry permits initialization. An unavailable
    /// registry, invalid receipt, expiry, or lost replay window is never rebuilt
    /// implicitly. After an uncertain publication, reload the durable registry
    /// before deciding whether creation is necessary.
    ///
    /// The ID identifies the application's projection definition (for example,
    /// `knowledge-v1`); callers must change it when changing the mapping. There is
    /// no pathname alias or adoption of an existing unregistered projection.
    /// `options` and `initialize` apply only to first creation. Reopening does not
    /// renew the registration. Retrying a retained preparation also uses its
    /// original options and immutable initializer output; new arguments do not
    /// replace that operation. A terminal unselected/stale creation is settled
    /// and returns an execution refusal; use a fresh target to rebuild it.
    /// Share the returned owner's immutable search index
    /// between query users; dropping it releases only its runtime lease.
    pub fn open_or_create_search_projection_consumer<F>(
        &mut self,
        id: SearchProjectionConsumerId,
        projection_directory: impl AsRef<Path>,
        options: SearchProjectionConsumerOptions,
        initialize: F,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer>
    where
        F: FnOnce(&mut DatabaseReadTransaction, &mut SearchIndex) -> Result<()>,
    {
        self.open_or_create_consumer_with_capacity::<MAX_CONSUMERS, F>(
            id,
            projection_directory.as_ref(),
            options,
            initialize,
        )
    }

    fn open_or_create_consumer_with_capacity<const CAPACITY: usize, F>(
        &mut self,
        id: SearchProjectionConsumerId,
        projection_directory: &Path,
        options: SearchProjectionConsumerOptions,
        initialize: F,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer>
    where
        F: FnOnce(&mut DatabaseReadTransaction, &mut SearchIndex) -> Result<()>,
    {
        hawdb_storage::branch_project::with_catalog_lock_wait(None, || {
            self.open_or_create_consumer_with_capacity_in_scope::<CAPACITY, F>(
                id,
                projection_directory,
                options,
                initialize,
            )
        })
    }

    fn open_or_create_consumer_with_capacity_in_scope<const CAPACITY: usize, F>(
        &mut self,
        id: SearchProjectionConsumerId,
        projection_directory: &Path,
        options: SearchProjectionConsumerOptions,
        initialize: F,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer>
    where
        F: FnOnce(&mut DatabaseReadTransaction, &mut SearchIndex) -> Result<()>,
    {
        let _descriptor_operation = self.internal_descriptor_operation()?;
        self.consumer_writable_root()?;
        self.reload_consumer_registry_if_unavailable()?;
        {
            let runtime = self.runtime.get()?;
            let registry = &runtime.projection_consumers;
            if registry.unavailable {
                return Err(Error::RebuildRequired(Reason::RegistryUnavailable));
            }
            // A foreign registry must not become an empty local registry merely
            // because it has no record under the requested logical ID.
            if registry.database_uuid.is_some()
                && registry.database_uuid != runtime.store.search_projection_database_identity()
            {
                return Err(Error::RebuildRequired(Reason::DatabaseIdentityMismatch));
            }
        }
        if self
            .runtime
            .get()?
            .projection_consumers
            .recovery
            .contains_key(id.as_str())
        {
            return self.create_consumer_with_capacity::<CAPACITY, F>(
                id,
                projection_directory,
                options,
                initialize,
            );
        }
        if self
            .runtime
            .get()?
            .projection_consumers
            .pending
            .contains(id.as_str())
        {
            let destination = normalize_consumer_target(projection_directory)?;
            let permit = self.consumer_publication_permit()?;
            let (request, context) = {
                let runtime = self.runtime.get()?;
                (
                    runtime.store.prepare_search_consumer_reopen(id.as_str())?,
                    runtime
                        .store
                        .file_descriptor_context()
                        .ok_or(Error::SourceNotDurable)?,
                )
            };
            let parent = fs::SourceDirectory::capture(
                destination.parent().ok_or(Error::InvalidHandle)?,
                &context,
            )
            .map_err(HawDBError::from)?;
            let recovered = (|| {
                publication_failpoint(PublicationStage::BeforeReopen)?;
                ConsumerProjection::open_registered(
                    request,
                    parent,
                    &destination,
                    permit,
                    RuntimeTaskContext::default(),
                    RegisteredConsumerLimits::default(),
                )
            })();
            match recovered {
                Ok(projection) => drop(projection),
                Err(HawDBError::StorageIntegrity(_)) => {
                    return Err(Error::RebuildRequired(Reason::CheckpointMismatch))
                }
                Err(error) => return Err(error.into()),
            }
            self.reload_consumer_registry_if_unavailable()?;
        }
        match self.search_projection_consumer_status(&id) {
            Ok(_) => self.open_search_projection_consumer(&id, projection_directory),
            Err(Error::InvalidHandle) => self.create_consumer_with_capacity::<CAPACITY, F>(
                id,
                projection_directory,
                options,
                initialize,
            ),
            Err(error) => Err(error),
        }
    }

    /// Initializes a complete application projection from one pinned source
    /// snapshot. The initializer must propagate incomplete hydration and budget
    /// errors; it owns the mapping of graph and relational rows into documents.
    /// The initializer must retain the in-memory builder and its default analyzer;
    /// custom analyzer rules are not persisted by the current snapshot format.
    /// Unavailable publication returns `HawDBError::CapabilityUnavailable`
    /// with `RuntimeCapability::SearchProjectionPublication`
    /// before initialization, checkpoint, directory creation, or registration.
    /// A registry update that finds the branch catalog metadata lock held
    /// (for example by the automatic checkpoint owner publishing a
    /// checkpoint) waits up to 5 s for it, then returns the retryable
    /// `BranchBusy { resource: "branch catalog metadata", waited }` (#2072).
    pub fn create_search_projection_consumer<F>(
        &mut self,
        id: SearchProjectionConsumerId,
        projection_directory: impl AsRef<Path>,
        options: SearchProjectionConsumerOptions,
        initialize: F,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer>
    where
        F: FnOnce(&mut DatabaseReadTransaction, &mut SearchIndex) -> Result<()>,
    {
        self.create_consumer_with_capacity::<MAX_CONSUMERS, F>(
            id,
            projection_directory.as_ref(),
            options,
            initialize,
        )
    }

    fn create_consumer_with_capacity<const CAPACITY: usize, F>(
        &mut self,
        id: SearchProjectionConsumerId,
        destination: &Path,
        options: SearchProjectionConsumerOptions,
        initialize: F,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer>
    where
        F: FnOnce(&mut DatabaseReadTransaction, &mut SearchIndex) -> Result<()>,
    {
        self.create_consumer_with_initializer::<CAPACITY, _>(
            id,
            destination,
            options,
            RuntimeTaskContext::default(),
            ConsumerProducer {
                projector: hawdb_search::consumer::RegisteredConsumerProjector::HostMapping,
                limits: registered_limits(),
            },
            |snapshot, index, _permit| initialize(snapshot, index),
        )
    }

    /// Creates and registers a Consumer. A registry update that finds the
    /// branch catalog metadata lock held (for example by the automatic
    /// checkpoint owner) waits for it until `task`'s wait deadline, or 5 s
    /// when it sets none, before returning the retryable `BranchBusy`
    /// (#2072).
    pub(super) fn create_consumer_with_initializer<const CAPACITY: usize, F>(
        &mut self,
        id: SearchProjectionConsumerId,
        destination: &Path,
        options: SearchProjectionConsumerOptions,
        task: RuntimeTaskContext,
        producer: ConsumerProducer,
        initialize: F,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer>
    where
        F: FnOnce(
            &mut DatabaseReadTransaction,
            &mut SearchIndex,
            &hawdb_qos::RuntimePermit,
        ) -> Result<()>,
    {
        let scope = task.clone();
        hawdb_storage::branch_project::with_catalog_lock_wait(Some(&scope), || {
            self.create_consumer_with_initializer_in_scope::<CAPACITY, F>(
                id,
                destination,
                options,
                task,
                producer,
                initialize,
            )
        })
    }

    fn create_consumer_with_initializer_in_scope<const CAPACITY: usize, F>(
        &mut self,
        id: SearchProjectionConsumerId,
        destination: &Path,
        options: SearchProjectionConsumerOptions,
        task: RuntimeTaskContext,
        producer: ConsumerProducer,
        initialize: F,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer>
    where
        F: FnOnce(
            &mut DatabaseReadTransaction,
            &mut SearchIndex,
            &hawdb_qos::RuntimePermit,
        ) -> Result<()>,
    {
        let ConsumerProducer { projector, limits } = producer;
        if task.has_resource_controllers() {
            return Err(HawDBError::Execution(
                "Consumer initialization task already has a resource controller".into(),
            )
            .into());
        }
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let _descriptor_operation = self.internal_descriptor_operation()?;
        self.consumer_writable_root()?;
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::SearchProjectionPublication)?;
        self.reload_consumer_registry_if_unavailable()?;
        self.runtime
            .get()?
            .store
            .verify_search_consumer_allocation_evidence()?;
        let destination = normalize_consumer_target(destination)?;
        let destination = destination.as_path();
        self.ensure_disk_capacity_admits_destination(
            "search_projection_consumer_create",
            destination,
        )?;
        let permit = if projector
            == hawdb_search::consumer::RegisteredConsumerProjector::CanonicalVectorField
        {
            self.vector_consumer_publication_permit(&task)?
        } else {
            self.consumer_publication_permit()?
        };
        let recovery = self
            .runtime
            .get_mut()?
            .projection_consumers
            .recovery
            .remove(id.as_str());
        if let Some(recovery) = recovery {
            if recovery.locator() != destination {
                self.runtime
                    .get_mut()?
                    .projection_consumers
                    .recovery
                    .insert(id.as_str().into(), recovery);
                return Err(Error::InvalidHandle);
            }
            match recovery.retry(&permit, task.clone()) {
                Ok(Some(prepared)) => {
                    return self.finish_consumer_creation(id, prepared, permit, task.clone())
                }
                Ok(None) => {}
                Err(error) => return Err(self.retain_consumer_recovery(&id, *error)?),
            }
        }
        if destination.try_exists().map_err(HawDBError::from)? {
            return Err(HawDBError::Storage(
                "consumer projection destination already exists".into(),
            )
            .into());
        }
        let parent = destination
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        if !parent.is_dir() {
            return Err(HawDBError::Storage("consumer projection parent must exist".into()).into());
        }
        let identity = self
            .runtime
            .get()?
            .store
            .search_projection_database_identity();
        let reinitialize_registry = self.runtime.get_mut()?.projection_consumers.unavailable
            || self
                .runtime
                .get_mut()?
                .projection_consumers
                .database_uuid
                .is_some_and(|registered_identity| Some(registered_identity) != identity);
        if !reinitialize_registry
            && self
                .runtime
                .get()?
                .projection_consumers
                .records
                .contains_key(id.as_str())
        {
            return Err(Error::AlreadyRegistered);
        }
        self.require_consumer_capacity::<CAPACITY>(reinitialize_registry)?;
        let expires_at_commit_epoch = self
            .runtime
            .get()?
            .store
            .commit_epoch()
            .checked_add(options.max_idle_commits().get())
            .ok_or_else(|| HawDBError::Semantic("consumer expiry epoch overflow".into()))?;
        let identity = self
            .runtime
            .get()?
            .store
            .search_projection_database_identity();
        match identity {
            Some(_) => {}
            None => {
                let identity = generate_uuidv7()?;
                self.runtime
                    .get_mut()?
                    .store
                    .set_search_projection_database_identity(identity);
            }
        };
        // Also retry this checkpoint after an earlier identity publication error.
        self.checkpoint()?;
        if reinitialize_registry {
            self.runtime
                .get()?
                .store
                .forget_search_consumer_selection(id.as_str())?;
        }
        let mut snapshot = self.begin_read_transaction_with_context(&task)?;
        let recovery_memory = permit
            .reserve_retained_memory(
                hawdb_storage::consumer_allocation::CONSUMER_SELECTION_MEMORY_BOUND,
            )
            .map_err(HawDBError::from_execution_error)?;
        let allocation = self
            .runtime
            .get()?
            .store
            .reserve_registered_search_consumer(
                id.as_str(),
                destination,
                hawdb_storage::consumer_allocation::ConsumerLeasePolicy {
                    max_idle_commits: options.max_idle_commits().get(),
                    expires_at_commit_epoch,
                },
            )?;
        let birth = allocation.begin_initial_generation(parent)?;
        let epoch = snapshot.commit_epoch();
        let prepared = ConsumerProjection::prepare_registered(
            birth,
            RegisteredConsumerPreparation {
                locator: destination,
                epoch,
                permit: Arc::clone(&permit),
                task: task.clone(),
                limits,
                recovery_memory,
                previous: None,
                projector,
            },
            |index| initialize(&mut snapshot, index, &permit),
        );
        drop(snapshot);
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return Err(self.retain_consumer_recovery(&id, *error)?),
        };
        self.finish_consumer_creation(id, prepared, permit, task.clone())
    }

    fn require_consumer_capacity<const CAPACITY: usize>(
        &self,
        reinitialize_registry: bool,
    ) -> SearchProjectionConsumerResult<()> {
        let registry = &self.runtime.get()?.projection_consumers;
        let records = if reinitialize_registry {
            0
        } else {
            registry.records.len()
        };
        if records.saturating_add(registry.recovery.len()) >= CAPACITY {
            return Err(Error::RegistryFull);
        }
        Ok(())
    }

    fn retain_consumer_recovery(
        &mut self,
        id: &SearchProjectionConsumerId,
        failure: RegisteredConsumerError,
    ) -> SearchProjectionConsumerResult<Error> {
        let (error, recovery) = failure.into_parts();
        if let Some(recovery) = recovery {
            self.runtime
                .get_mut()?
                .projection_consumers
                .recovery
                .insert(id.as_str().into(), recovery);
        }
        Ok(error.into())
    }

    fn finish_consumer_creation(
        &mut self,
        id: SearchProjectionConsumerId,
        mut prepared: PreparedRegisteredConsumer,
        permit: Arc<hawdb_qos::RuntimePermit>,
        task: RuntimeTaskContext,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer> {
        let root = match self.consumer_writable_root() {
            Ok(root) => root,
            Err(error) => {
                self.runtime
                    .get_mut()?
                    .projection_consumers
                    .recovery
                    .insert(
                        id.as_str().into(),
                        RegisteredConsumerRecovery::Prepared(Box::new(prepared)),
                    );
                return Err(error);
            }
        };
        let selected = (|| -> Result<_> {
            if prepared.selection_attempted() {
                return match prepared.admit_selection(Arc::clone(&permit), task.clone())?.resolve()? {
                    hawdb_storage::consumer_allocation::ConsumerSelectionResolution::Published(receipt) => Ok(Some(*receipt)),
                    hawdb_storage::consumer_allocation::ConsumerSelectionResolution::NotSelected => Ok(None),
                };
            }

            publication_failpoint(PublicationStage::AfterCheckpoint)?;
            self.runtime.get_mut()?.store.synchronize_source_prefix()?;
            let report = prepared.report();
            let receipt = {
                let runtime = self.runtime.get()?;
                if report.source_epoch != runtime.store.commit_epoch() {
                    drop(runtime);
                    prepared
                        .admit_selection(Arc::clone(&permit), task.clone())?
                        .resolve_or_cancel_unattempted()?;
                    return Ok(None);
                }
                runtime.store.verify_search_consumer_candidate_source(
                    prepared.reservation_binding()?,
                    report.source_epoch,
                    report.metadata_reference,
                )?;
                let mut attempt = prepared.admit_selection(Arc::clone(&permit), task.clone())?;
                publication_failpoint(PublicationStage::BeforeSelector)?;
                let pending = attempt.select()?;
                drop(runtime);
                publication_failpoint(PublicationStage::AfterSelector)?;
                let receipt = pending.finish()?;
                publication_failpoint(PublicationStage::AfterSelectorBarrier)?;
                receipt
            };
            Ok(Some(receipt))
        })();
        let receipt = match selected {
            Ok(Some(receipt)) => receipt,
            Ok(None) => {
                // The durable outcome is terminal. Release native custody and
                // its registry slot instead of advertising an endless retry.
                drop(prepared);
                self.reload_consumer_registry_if_unavailable()?;
                return Err(HawDBError::Execution(
                    "Consumer creation was not selected or its source advanced before selection; the operation is settled. Rebuild with a fresh target and initializer".into(),
                ).into());
            }
            Err(error) => {
                self.runtime
                    .get_mut()?
                    .projection_consumers
                    .recovery
                    .insert(
                        id.as_str().into(),
                        RegisteredConsumerRecovery::Prepared(Box::new(prepared)),
                    );
                return Err(error.into());
            }
        };
        let projection = match prepared.complete(receipt) {
            Ok(projection) => projection,
            Err(error) => return Err(self.retain_consumer_recovery(&id, *error)?),
        };
        self.reload_consumer_registry_if_unavailable()?;
        self.publish_consumer_registry(&root)?;
        self.runtime
            .get_mut()?
            .projection_consumers
            .verified
            .insert(id.as_str().into(), State::Active);
        Ok(SearchProjectionConsumer::from_projection(id, projection))
    }

    pub fn open_search_projection_consumer(
        &mut self,
        id: &SearchProjectionConsumerId,
        projection_directory: impl AsRef<Path>,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer> {
        self.open_search_projection_consumer_with_task(
            id,
            projection_directory,
            RuntimeTaskContext::default(),
        )
    }

    /// Reopen with an explicit working-memory ceiling and cancellation state.
    /// The task must be unbound. Its memory reservation is admitted against the
    /// host governor; an absent reservation retains the 64 MiB default.
    ///
    /// Reopening has no generation size limit of its own: the authenticated
    /// metadata records every artifact's length. The open Consumer keeps its
    /// segment descriptors resident, so the memory it needs grows with the row
    /// count. At 100,000 rows of 768 dimensions with a `BIGINT` primary key they
    /// needed about 164 MB, so the default is enough for roughly 40,000 such
    /// rows. A shortfall reports the bytes needed so far and does not require a
    /// rebuild.
    ///
    /// A registry update that finds the branch catalog metadata lock held
    /// waits for it until the task's wait deadline, or 5 s when it sets
    /// none, before returning the retryable `BranchBusy` (#2072).
    pub fn open_search_projection_consumer_with_task(
        &mut self,
        id: &SearchProjectionConsumerId,
        projection_directory: impl AsRef<Path>,
        task: RuntimeTaskContext,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer> {
        let scope = task.clone();
        hawdb_storage::branch_project::with_catalog_lock_wait(Some(&scope), || {
            self.open_search_projection_consumer_in_scope(id, projection_directory.as_ref(), task)
        })
    }

    fn open_search_projection_consumer_in_scope(
        &mut self,
        id: &SearchProjectionConsumerId,
        projection_directory: &Path,
        task: RuntimeTaskContext,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumer> {
        if task.has_resource_controllers() {
            return Err(
                HawDBError::Semantic("Consumer open requires an unbound task".into()).into(),
            );
        }
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let working_bytes = task
            .memory_reservation()
            .map_or(64 << 20, |reservation| reservation.memory_bytes());
        let _descriptor_operation = self.internal_descriptor_operation()?;
        self.ensure_writable()?;
        self.reload_consumer_registry_if_unavailable()?;
        if self
            .runtime
            .get()?
            .projection_consumers
            .recovery
            .contains_key(id.as_str())
        {
            let destination = normalize_consumer_target(projection_directory)?;
            let permit = self.consumer_publication_permit_with_limits(working_bytes, 0)?;
            let recovery = self
                .runtime
                .get_mut()?
                .projection_consumers
                .recovery
                .remove(id.as_str())
                .expect("retained recovery owner");
            if recovery.locator() != destination {
                self.runtime
                    .get_mut()?
                    .projection_consumers
                    .recovery
                    .insert(id.as_str().into(), recovery);
                return Err(Error::InvalidHandle);
            }
            return match recovery.retry(&permit, task.clone()) {
                Ok(Some(prepared)) => {
                    self.finish_consumer_creation(id.clone(), prepared, permit, task)
                }
                Ok(None) => Err(Error::InvalidHandle),
                Err(error) => Err(self.retain_consumer_recovery(id, *error)?),
            };
        }
        if !self
            .runtime
            .get()?
            .projection_consumers
            .pending
            .contains(id.as_str())
        {
            let status = self.search_projection_consumer_status(id)?;
            if let State::RebuildRequired(reason) = status.state {
                return Err(Error::RebuildRequired(reason));
            }
        }
        let destination = normalize_consumer_target(projection_directory)?;
        if self
            .runtime
            .get()?
            .store
            .search_consumer_registry_snapshot()?
            .entries
            .iter()
            .any(|entry| {
                entry.receipt.binding().consumer_id == id.as_str()
                    && Path::new(entry.receipt.binding().target_locator) != destination
            })
        {
            return Err(Error::InvalidHandle);
        }
        let permit = self.consumer_publication_permit_with_limits(working_bytes, 0)?;
        let (request, context) = {
            let runtime = self.runtime.get()?;
            (
                runtime.store.prepare_search_consumer_reopen(id.as_str())?,
                runtime
                    .store
                    .file_descriptor_context()
                    .ok_or(Error::SourceNotDurable)?,
            )
        };
        let parent = fs::SourceDirectory::capture(
            destination.parent().ok_or(Error::InvalidHandle)?,
            &context,
        )
        .map_err(HawDBError::from)?;
        let projection = match (|| {
            publication_failpoint(PublicationStage::BeforeReopen)?;
            ConsumerProjection::open_registered(
                request,
                parent,
                &destination,
                permit,
                task,
                registered_limits(),
            )
        })() {
            Ok(projection) => projection,
            Err(HawDBError::StorageIntegrity(_)) => {
                self.runtime
                    .get_mut()?
                    .projection_consumers
                    .verified
                    .insert(
                        id.as_str().into(),
                        State::RebuildRequired(Reason::CheckpointMismatch),
                    );
                return Err(Error::RebuildRequired(Reason::CheckpointMismatch));
            }
            Err(error) => return Err(name_reopen_memory(error, working_bytes).into()),
        };
        let consumer = SearchProjectionConsumer::from_projection(id.clone(), projection);
        self.reload_consumer_registry_if_unavailable()?;
        self.reconcile_consumer_checkpoint(&consumer)?;
        if let Err(error) = self.validate_consumer_receipt(&consumer) {
            if let Error::RebuildRequired(reason) = &error {
                self.runtime
                    .get_mut()?
                    .projection_consumers
                    .verified
                    .insert(id.as_str().into(), State::RebuildRequired(reason.clone()));
            }
            return Err(error);
        }
        self.runtime
            .get_mut()?
            .projection_consumers
            .verified
            .insert(id.as_str().into(), State::Active);
        self.note_reopen_memory(&consumer);
        Ok(consumer)
    }

    pub fn catch_up_search_projection_consumer<F>(
        &mut self,
        consumer: &mut SearchProjectionConsumer,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        batch_hydrator: F,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumerCatchUpReport>
    where
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        hawdb_storage::branch_project::with_catalog_lock_wait(None, || {
            self.catch_up_search_projection_consumer_in_scope(
                consumer,
                max_change_operations_per_batch,
                max_projection_operations_per_batch,
                max_batches,
                batch_hydrator,
            )
        })
    }

    fn catch_up_search_projection_consumer_in_scope<F>(
        &mut self,
        consumer: &mut SearchProjectionConsumer,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        mut batch_hydrator: F,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumerCatchUpReport>
    where
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        let _descriptor_operation = self.internal_descriptor_operation()?;
        if consumer.vector_index_descriptor()?.is_some() {
            return Err(HawDBError::Semantic(
                "schema-bound vector indexes require rebuild_vector_index maintenance".into(),
            )
            .into());
        }
        let root = self.consumer_writable_root()?;
        self.ensure_disk_capacity_admits_write("search_projection_consumer_publish", 0)?;
        self.reload_consumer_registry_if_unavailable()?;
        self.validate_consumer_receipt(consumer)?;
        self.ensure_disk_capacity_admits_directory(
            "search_projection_consumer_publish",
            consumer.projection().captured_parent()?,
            0,
        )?;
        self.runtime
            .get_mut()?
            .projection_consumers
            .verified
            .insert(consumer.id().as_str().into(), State::Active);
        if max_change_operations_per_batch == 0
            || max_projection_operations_per_batch == 0
            || max_batches == 0
        {
            return Err(HawDBError::Semantic(
                "consumer catch-up budgets must be greater than zero".into(),
            )
            .into());
        }
        let start = consumer.search_index()?.projection_freshness();
        let graph_commit_epoch = self.runtime.get()?.store.commit_epoch();
        let mut applied_batch_count = 0usize;
        let mut applied_operation_count = 0usize;
        while applied_batch_count < max_batches {
            let Some(mut batch) = self.build_search_projection_change_batch_from_freshness(
                consumer.search_index()?,
                Some(max_change_operations_per_batch),
            )?
            else {
                break;
            };
            let operation_count = batch.operation_count();
            let mut snapshot = self.begin_read_transaction()?;
            super::require_search_projection_source_epoch(
                batch.complete_through_commit_epoch(),
                snapshot.commit_epoch(),
            )?;
            let hydrated = batch_hydrator(&mut snapshot, &batch)?;
            drop(snapshot);
            batch.graph_delta_mut().max_operations = Some(max_projection_operations_per_batch);
            publication_failpoint(PublicationStage::BeforeCheckpoint)?;
            self.ensure_disk_capacity_admits_write("search_projection_consumer_publish", 0)?;
            self.ensure_disk_capacity_admits_directory(
                "search_projection_consumer_publish",
                consumer.projection().captured_parent()?,
                0,
            )?;
            let permit = self.consumer_publication_permit()?;
            let recovery_memory = permit
                .reserve_retained_memory(
                    hawdb_storage::consumer_allocation::CONSUMER_SELECTION_MEMORY_BOUND,
                )
                .map_err(HawDBError::from_execution_error)?;
            let allocation = self
                .runtime
                .get()?
                .store
                .reserve_search_consumer_update(consumer.projection().stationary_receipt()?)?;
            let birth = consumer.projection().prepare_successor_birth(allocation)?;
            let destination = consumer.projection().registered_locator()?.to_owned();
            let source_epoch = batch.complete_through_commit_epoch().ok_or_else(|| {
                HawDBError::StorageIntegrity("Consumer batch has no complete source epoch".into())
            })?;
            let preparation = ConsumerProjection::prepare_registered(
                birth,
                RegisteredConsumerPreparation {
                    locator: &destination,
                    epoch: source_epoch,
                    permit: Arc::clone(&permit),
                    task: RuntimeTaskContext::default(),
                    limits: RegisteredConsumerLimits::default(),
                    recovery_memory,
                    previous: Some(consumer.projection()),
                    projector: hawdb_search::consumer::RegisteredConsumerProjector::HostMapping,
                },
                |index| {
                    consumer.projection().copy_completed_documents_into(index)?;
                    self.apply_search_projection_change_batch(index, batch, hydrated)
                        .map(|_| ())
                },
            );
            let prepared = match preparation {
                Ok(prepared) => prepared,
                Err(error) => {
                    let (error, recovery) = error.into_parts();
                    if let Some(recovery) = recovery {
                        consumer
                            .projection_mut()
                            .retain_failed_preparation(recovery)?;
                    }
                    return Err(error.into());
                }
            };
            self.finish_consumer_successor(
                consumer,
                prepared,
                &permit,
                RuntimeTaskContext::default(),
                &root,
            )?;
            applied_batch_count = applied_batch_count.saturating_add(1);
            applied_operation_count = applied_operation_count.saturating_add(operation_count);
        }
        let end = consumer.search_index()?.projection_freshness();
        Ok(SearchProjectionConsumerCatchUpReport {
            catch_up: SearchProjectionCatchUpReport {
                graph_commit_epoch,
                start_applied_epoch: start.source_graph_commit_epoch,
                start_durable_epoch: start.durable_source_graph_commit_epoch,
                end_applied_epoch: end.source_graph_commit_epoch,
                end_durable_epoch: end.durable_source_graph_commit_epoch,
                applied_batch_count,
                applied_operation_count,
                complete: end.durable_source_graph_commit_epoch == Some(graph_commit_epoch),
            },
            consumer: self.search_projection_consumer_status(consumer.id())?,
        })
    }

    /// Complete replacement uses the same allocation, selection and uncertain
    /// outcome custody as incremental maintenance. It never updates in place.
    pub(super) fn rebuild_consumer_with_initializer<F>(
        &mut self,
        consumer: &mut SearchProjectionConsumer,
        task: RuntimeTaskContext,
        limits: RegisteredConsumerLimits,
        admission_error: &mut Option<hawdb_qos::RuntimeAdmissionError>,
        initialize: F,
    ) -> SearchProjectionConsumerResult<()>
    where
        F: FnOnce(
            &mut DatabaseReadTransaction,
            &mut SearchIndex,
            &hawdb_qos::RuntimePermit,
            &hawdb_core::VectorIndexDescriptor,
        ) -> Result<()>,
    {
        let scope = task.clone();
        hawdb_storage::branch_project::with_catalog_lock_wait(Some(&scope), || {
            self.rebuild_consumer_with_initializer_in_scope(
                consumer,
                task,
                limits,
                admission_error,
                initialize,
            )
        })
    }

    fn rebuild_consumer_with_initializer_in_scope<F>(
        &mut self,
        consumer: &mut SearchProjectionConsumer,
        task: RuntimeTaskContext,
        limits: RegisteredConsumerLimits,
        admission_error: &mut Option<hawdb_qos::RuntimeAdmissionError>,
        initialize: F,
    ) -> SearchProjectionConsumerResult<()>
    where
        F: FnOnce(
            &mut DatabaseReadTransaction,
            &mut SearchIndex,
            &hawdb_qos::RuntimePermit,
            &hawdb_core::VectorIndexDescriptor,
        ) -> Result<()>,
    {
        *admission_error = None;
        if task.has_resource_controllers() {
            return Err(HawDBError::Execution(
                "Consumer rebuild task already has a resource controller".into(),
            )
            .into());
        }
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let _descriptor_operation = self.internal_descriptor_operation()?;
        let root = self.consumer_writable_root()?;
        self.ensure_disk_capacity_admits_write("search_projection_consumer_publish", 0)?;
        self.reload_consumer_registry_if_unavailable()?;
        self.validate_consumer_receipt(consumer)?;
        self.ensure_disk_capacity_admits_directory(
            "search_projection_consumer_publish",
            consumer.projection().captured_parent()?,
            0,
        )?;
        // Keep the pre-effect governor refusal typed across the generic
        // Consumer result, without changing admission or custody ordering.
        let permit =
            self.admit_vector_consumer_publication(&task)
                .map_err(|error| match error {
                    crate::VectorIndexBuildError::Admission(error) => {
                        *admission_error = Some(error);
                        HawDBError::Execution(error.to_string())
                    }
                    crate::VectorIndexBuildError::Query(error) => error,
                    error => HawDBError::from_execution_error(error),
                })?;
        let mut snapshot = self.begin_read_transaction_with_context(&task)?;
        let recovery_memory = permit
            .reserve_retained_memory(
                hawdb_storage::consumer_allocation::CONSUMER_SELECTION_MEMORY_BOUND,
            )
            .map_err(HawDBError::from_execution_error)?;
        publication_failpoint(PublicationStage::BeforeCheckpoint)?;
        let allocation = self
            .runtime
            .get()?
            .store
            .reserve_search_consumer_update(consumer.projection().stationary_receipt()?)?;
        let birth = consumer.projection().prepare_successor_birth(allocation)?;
        let destination = consumer.projection().registered_locator()?.to_owned();
        let prepared = ConsumerProjection::prepare_registered(
            birth,
            RegisteredConsumerPreparation {
                locator: &destination,
                epoch: snapshot.commit_epoch(),
                permit: Arc::clone(&permit),
                task: task.clone(),
                limits,
                recovery_memory,
                previous: Some(consumer.projection()),
                projector:
                    hawdb_search::consumer::RegisteredConsumerProjector::CanonicalVectorField,
            },
            |index| {
                let definition = consumer.vector_index_descriptor()?.ok_or_else(|| {
                    HawDBError::Semantic("Consumer has no vector index definition".into())
                })?;
                initialize(&mut snapshot, index, &permit, definition)
            },
        );
        drop(snapshot);
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                let (error, recovery) = error.into_parts();
                if let Some(recovery) = recovery {
                    consumer
                        .projection_mut()
                        .retain_failed_preparation(recovery)?;
                }
                return Err(error.into());
            }
        };
        self.finish_consumer_successor(consumer, prepared, &permit, task, &root)
    }

    fn finish_consumer_successor(
        &mut self,
        consumer: &mut SearchProjectionConsumer,
        mut prepared: hawdb_search::consumer::PreparedRegisteredConsumer,
        permit: &Arc<hawdb_qos::RuntimePermit>,
        task: RuntimeTaskContext,
        root: &Path,
    ) -> SearchProjectionConsumerResult<()> {
        let report = prepared.report();
        let selection = (|| -> Result<_> {
            publication_failpoint(PublicationStage::AfterCheckpoint)?;
            self.runtime.get_mut()?.store.synchronize_source_prefix()?;
            let runtime = self.runtime.get()?;
            super::require_search_projection_source_epoch(
                Some(report.source_epoch),
                runtime.store.commit_epoch(),
            )?;
            runtime.store.verify_search_consumer_candidate_source(
                prepared.reservation_binding()?,
                report.source_epoch,
                report.metadata_reference,
            )?;
            let mut attempt = prepared.admit_selection(Arc::clone(permit), task)?;
            publication_failpoint(PublicationStage::BeforeSelector)?;
            let pending = attempt.select()?;
            drop(runtime);
            publication_failpoint(PublicationStage::AfterSelector)?;
            let receipt = pending.finish()?;
            publication_failpoint(PublicationStage::AfterSelectorBarrier)?;
            Ok(receipt)
        })();
        let selected = match selection {
            Ok(receipt) => receipt,
            Err(error) => {
                consumer
                    .projection_mut()
                    .retain_pending_publication(prepared)?;
                return Err(error.into());
            }
        };
        match prepared.complete(selected) {
            Ok(projection) => *consumer.projection_mut() = projection,
            Err(error) => {
                let (error, recovery) = error.into_parts();
                if let Some(recovery) = recovery {
                    consumer
                        .projection_mut()
                        .retain_failed_preparation(recovery)?;
                }
                return Err(error.into());
            }
        }
        let receipt = consumer.projection().receipt();
        self.acknowledge_consumer_checkpoint(consumer.id(), &receipt)?;
        self.publish_consumer_registry(root)?;
        self.runtime
            .get_mut()?
            .projection_consumers
            .verified
            .insert(consumer.id().as_str().into(), State::Active);
        Ok(())
    }

    pub fn renew_search_projection_consumer(
        &mut self,
        consumer: &SearchProjectionConsumer,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumerStatus> {
        hawdb_storage::branch_project::with_catalog_lock_wait(None, || {
            let _descriptor_operation = self.internal_descriptor_operation()?;
            let root = self.consumer_writable_root()?;
            self.ensure_disk_capacity_admits_write("search_projection_consumer_renew", 0)?;
            self.reload_consumer_registry_if_unavailable()?;
            self.validate_consumer_receipt(consumer)?;
            self.runtime
                .get_mut()?
                .projection_consumers
                .verified
                .insert(consumer.id().as_str().into(), State::Active);
            let epoch = self.runtime.get()?.store.commit_epoch();
            self.runtime
                .get()?
                .store
                .renew_search_consumer_lease(consumer.projection().stationary_receipt()?)?;
            {
                let mut runtime = self.runtime.get_mut()?;
                let record = runtime
                    .projection_consumers
                    .records
                    .get_mut(consumer.id().as_str())
                    .ok_or(Error::InvalidHandle)?;
                record.expires_at_commit_epoch = epoch
                    .checked_add(record.max_idle_commits)
                    .ok_or_else(|| HawDBError::Semantic("consumer expiry epoch overflow".into()))?;
            }
            self.publish_consumer_registry(&root)?;
            self.search_projection_consumer_status(consumer.id())
        })
    }

    pub fn unregister_search_projection_consumer(
        &mut self,
        id: &SearchProjectionConsumerId,
    ) -> SearchProjectionConsumerResult<()> {
        hawdb_storage::branch_project::with_catalog_lock_wait(None, || {
            self.unregister_search_projection_consumer_in_scope(id)
        })
    }

    fn unregister_search_projection_consumer_in_scope(
        &mut self,
        id: &SearchProjectionConsumerId,
    ) -> SearchProjectionConsumerResult<()> {
        let _descriptor_operation = self.internal_descriptor_operation()?;
        self.ensure_writable()?;
        self.reload_consumer_registry_if_unavailable()?;
        if self
            .runtime
            .get()?
            .projection_consumers
            .recovery
            .contains_key(id.as_str())
        {
            let permit = self.consumer_publication_permit()?;
            let recovery = self
                .runtime
                .get_mut()?
                .projection_consumers
                .recovery
                .remove(id.as_str())
                .expect("retained creation");
            let prepared = match recovery.retry(&permit, RuntimeTaskContext::default()) {
                Ok(prepared) => prepared,
                Err(error) => return Err(self.retain_consumer_recovery(id, *error)?),
            };
            if let Some(mut prepared) = prepared {
                let outcome = (|| {
                    prepared
                        .admit_selection(permit, RuntimeTaskContext::default())?
                        .resolve_or_cancel_unattempted()
                })();
                if let Err(error) = outcome {
                    self.runtime
                        .get_mut()?
                        .projection_consumers
                        .recovery
                        .insert(
                            id.as_str().into(),
                            RegisteredConsumerRecovery::Prepared(Box::new(prepared)),
                        );
                    return Err(error.into());
                }
            }
            // A lost successful reply may have committed the registration.
            // Resolve it before revocation; never interpret it as rollback.
            self.reload_consumer_registry_if_unavailable()?;
        }
        let root = self
            .runtime
            .get()?
            .store
            .search_projection_registry_root()
            .ok_or(Error::SourceNotDurable)?
            .to_path_buf();
        if self.runtime.get_mut()?.projection_consumers.unavailable {
            return Err(Error::RebuildRequired(Reason::RegistryUnavailable));
        }
        self.runtime
            .get()?
            .store
            .forget_search_consumer_selection(id.as_str())?;
        if self
            .runtime
            .get_mut()?
            .projection_consumers
            .records
            .remove(id.as_str())
            .is_none()
        {
            return Ok(());
        }
        self.runtime
            .get_mut()?
            .projection_consumers
            .verified
            .remove(id.as_str());
        self.publish_consumer_registry(&root)
    }

    /// Remember, for this process, what reopening this Consumer needs. Best
    /// effort: it runs after the operation has succeeded and must not fail it.
    pub(super) fn note_reopen_memory(&mut self, consumer: &SearchProjectionConsumer) {
        if let Some(bytes) = consumer.projection().reopen_memory_at_least_bytes()
            && let Ok(mut runtime) = self.runtime.get_mut()
        {
            runtime
                .projection_consumers
                .reopen_memory
                .insert(consumer.id().as_str().into(), bytes);
        }
    }

    pub fn search_projection_consumer_status(
        &self,
        id: &SearchProjectionConsumerId,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumerStatus> {
        let native = self
            .runtime
            .get()?
            .store
            .search_consumer_registry_snapshot()?;
        if native.pending.iter().any(|pending| pending == id.as_str()) {
            return Err(HawDBError::ProjectionBusy.into());
        }
        if self.runtime.get()?.projection_consumers.unavailable {
            return Err(Error::RebuildRequired(Reason::RegistryUnavailable));
        }
        let runtime = self.runtime.get()?;
        let record = runtime
            .projection_consumers
            .records
            .get(id.as_str())
            .ok_or(Error::InvalidHandle)?;
        let changefeed = self
            .runtime
            .get()?
            .store
            .search_projection_changefeed_status();
        let identity = self
            .runtime
            .get()?
            .store
            .search_projection_database_identity();
        let state = self.runtime.get()?.projection_consumers.state(
            record,
            identity,
            changefeed.graph_commit_epoch,
            changefeed.resume_floor_commit_epoch,
        );
        let registry = &self.runtime.get()?.projection_consumers;
        let minimum = self
            .runtime
            .get()?
            .projection_consumers
            .records
            .values()
            .filter(|record| {
                registry.state(
                    record,
                    identity,
                    changefeed.graph_commit_epoch,
                    changefeed.resume_floor_commit_epoch,
                ) == State::Active
            })
            .map(|record| record.durable_complete_through_epoch)
            .min();
        Ok(SearchProjectionConsumerStatus {
            consumer_id: id.clone(),
            state,
            durable_complete_through_commit_epoch: Some(record.durable_complete_through_epoch),
            expires_at_commit_epoch: record.expires_at_commit_epoch,
            minimum_valid_consumer_commit_epoch: minimum,
            reopen_memory_at_least_bytes: runtime
                .projection_consumers
                .reopen_memory
                .get(id.as_str())
                .copied(),
            changefeed,
        })
    }

    pub fn search_projection_consumer_readiness(
        &self,
        consumer: &SearchProjectionConsumer,
        max_operations: Option<usize>,
    ) -> SearchProjectionConsumerResult<SearchProjectionConsumerReadiness> {
        let mut status = self.search_projection_consumer_status(consumer.id())?;
        match self.validate_consumer_receipt(consumer) {
            Ok(()) => {}
            Err(Error::RebuildRequired(reason)) => status.state = State::RebuildRequired(reason),
            Err(error) => return Err(error),
        }
        let freshness = consumer.projection_freshness()?;
        let changefeed = status.changefeed.readiness_after(
            freshness.source_graph_commit_epoch,
            freshness.durable_source_graph_commit_epoch,
            true,
            max_operations,
        );
        Ok(SearchProjectionConsumerReadiness {
            consumer: status,
            changefeed,
        })
    }

    /// Resolve a retained selection with fresh admission and mirror its actual
    /// completed receipt. Later graph writes do not invalidate the old outcome.
    pub fn resolve_search_projection_consumer_publication(
        &mut self,
        consumer: &mut SearchProjectionConsumer,
    ) -> SearchProjectionConsumerResult<()> {
        hawdb_storage::branch_project::with_catalog_lock_wait(None, || {
            let _descriptor_operation = self.internal_descriptor_operation()?;
            let root = self.consumer_writable_root()?;
            let permit = self.consumer_publication_permit()?;
            consumer
                .projection_mut()
                .resolve_registered_publication(permit, RuntimeTaskContext::default())?;
            self.reconcile_consumer_checkpoint(consumer)?;
            self.publish_consumer_registry(&root)
        })
    }

    fn reconcile_consumer_checkpoint(
        &mut self,
        consumer: &SearchProjectionConsumer,
    ) -> SearchProjectionConsumerResult<()> {
        consumer.projection().stationary_receipt()?;
        self.reload_consumer_registry_if_unavailable()?;
        self.validate_consumer_receipt(consumer)?;
        if self.runtime.get()?.projection_consumers.needs_publication {
            let root = self.consumer_writable_root()?;
            self.publish_consumer_registry(&root)?;
        }
        Ok(())
    }

    /// Hosts can obtain query admission from the same database governor used
    /// for Consumer construction; a configured host governor is always reused.
    pub fn search_projection_consumer_read_permit(
        &mut self,
        request: hawdb_qos::RuntimeWorkRequest,
    ) -> Result<hawdb_qos::RuntimePermit> {
        self.consumer_governor()?
            .try_admit(request)
            .map_err(HawDBError::from)
    }

    fn consumer_governor(&mut self) -> Result<hawdb_qos::RuntimeGovernor> {
        let governor = self
            .retained_runtime
            .governor(2)
            .map_err(HawDBError::from_execution_error)?
            .clone();
        if self.runtime_governor.is_none() {
            self.set_runtime_governor(governor.clone());
        }
        Ok(governor)
    }

    fn consumer_publication_permit(&mut self) -> Result<Arc<hawdb_qos::RuntimePermit>> {
        self.consumer_publication_permit_with_results(0)
    }

    fn consumer_publication_permit_with_results(
        &mut self,
        result_bytes: u64,
    ) -> Result<Arc<hawdb_qos::RuntimePermit>> {
        self.consumer_publication_permit_with_limits(64 << 20, result_bytes)
    }

    fn vector_consumer_publication_permit(
        &mut self,
        task: &RuntimeTaskContext,
    ) -> Result<Arc<hawdb_qos::RuntimePermit>> {
        self.admit_vector_consumer_publication(task)
            .map_err(|error| match error {
                crate::VectorIndexBuildError::Query(error) => error,
                error => HawDBError::from_execution_error(error),
            })
    }

    fn admit_vector_consumer_publication(
        &mut self,
        task: &RuntimeTaskContext,
    ) -> std::result::Result<Arc<hawdb_qos::RuntimePermit>, crate::VectorIndexBuildError> {
        let working_bytes = task.memory_reservation().map_or(64 << 20, |reservation| {
            reservation.memory_bytes().max(64 << 20)
        });
        let request = hawdb_qos::RuntimeWorkRequest::background_maintenance(working_bytes)
            .with_label("search_consumer")
            .with_io_wave_slots(1);
        admit_consumer_publication(&self.consumer_governor()?, request, task)
            .map(Arc::new)
            .map_err(|error| match error {
                hawdb_qos::RuntimeAdmissionWaitError::Refused { error, .. } => {
                    crate::VectorIndexBuildError::Admission(error)
                }
                hawdb_qos::RuntimeAdmissionWaitError::Stopped(reason) => {
                    crate::VectorIndexBuildError::Query(HawDBError::RuntimeTaskStopped(reason))
                }
            })
    }

    fn consumer_publication_permit_with_limits(
        &mut self,
        working_bytes: u64,
        result_bytes: u64,
    ) -> Result<Arc<hawdb_qos::RuntimePermit>> {
        self.consumer_publication_permit_for_task(
            working_bytes,
            result_bytes,
            &RuntimeTaskContext::default(),
        )
    }

    /// Admits a Consumer publication as background maintenance, queueing for
    /// the background slot up to [`consumer_publication_wait_until`]. Callers
    /// hold no store guard here.
    fn consumer_publication_permit_for_task(
        &mut self,
        working_bytes: u64,
        result_bytes: u64,
        task: &RuntimeTaskContext,
    ) -> Result<Arc<hawdb_qos::RuntimePermit>> {
        let request = hawdb_qos::RuntimeWorkRequest::background_maintenance(working_bytes)
            .with_label("search_consumer")
            .with_result_bytes(result_bytes)
            .with_io_wave_slots(1);
        admit_consumer_publication(&self.consumer_governor()?, request, task)
            .map(Arc::new)
            .map_err(|error| match error {
                hawdb_qos::RuntimeAdmissionWaitError::Refused { error, waited } => {
                    HawDBError::RuntimeAdmissionRefused(error.refusal().with_waited(waited))
                }
                hawdb_qos::RuntimeAdmissionWaitError::Stopped(reason) => {
                    HawDBError::RuntimeTaskStopped(reason)
                }
            })
    }

    fn reload_consumer_registry_if_unavailable(&mut self) -> SearchProjectionConsumerResult<()> {
        let mut runtime = self.runtime.get_mut()?;
        let identity = runtime.store.search_projection_database_identity();
        let snapshot = runtime.store.search_consumer_registry_snapshot()?;
        let mut recovered = ConsumerRegistry::from_native(snapshot, identity)?;
        let previous = &runtime.projection_consumers;
        recovered.needs_publication = previous.needs_publication
            || previous.unavailable
            || previous.database_uuid != identity
            || previous.records != recovered.records;
        for (id, state) in &previous.verified {
            if previous.records.get(id) == recovered.records.get(id)
                && recovered.records.contains_key(id)
            {
                recovered.verified.insert(id.clone(), state.clone());
            }
        }
        recovered.recovery = std::mem::take(&mut runtime.projection_consumers.recovery);
        recovered.reopen_memory = std::mem::take(&mut runtime.projection_consumers.reopen_memory);
        runtime.projection_consumers = recovered;
        Ok(())
    }

    fn consumer_writable_root(&self) -> SearchProjectionConsumerResult<PathBuf> {
        self.ensure_writable()?;
        if self.runtime.get()?.store.wal_sync_group_active() {
            return Err(Error::SourceNotDurable);
        }
        self.runtime
            .get()?
            .store
            .search_projection_registry_root()
            .map(Path::to_path_buf)
            .ok_or(Error::SourceNotDurable)
    }

    fn validate_consumer_receipt(
        &self,
        consumer: &SearchProjectionConsumer,
    ) -> SearchProjectionConsumerResult<()> {
        self.validate_consumer_receipt_at_retained_epoch(
            consumer,
            consumer.projection().receipt().source_epoch,
        )
    }

    // Only a complete covered update can replace the old receipt's replay
    // requirement with its proven E. Other lifecycle operations still require C.
    fn validate_consumer_receipt_at_retained_epoch(
        &self,
        consumer: &SearchProjectionConsumer,
        retained_epoch: u64,
    ) -> SearchProjectionConsumerResult<()> {
        consumer.projection().require_completed_view()?;
        let status = self.search_projection_consumer_status(consumer.id())?;
        let runtime = self.runtime.get()?;
        let record = runtime
            .projection_consumers
            .records
            .get(consumer.id().as_str())
            .ok_or(Error::InvalidHandle)?;
        let binding = consumer.projection().binding();
        if Some(binding.database_uuid)
            != self
                .runtime
                .get()?
                .store
                .search_projection_database_identity()
        {
            return Err(Error::RebuildRequired(Reason::DatabaseIdentityMismatch));
        }
        if binding.consumer_id != consumer.id().as_str()
            || binding.registration_uuid.to_string() != record.registration_uuid
        {
            return Err(Error::InvalidHandle);
        }
        if binding.projection_uuid.to_string() != record.projection_uuid {
            return Err(Error::RebuildRequired(Reason::ProjectionIdentityMismatch));
        }
        if let State::RebuildRequired(reason) = status.state {
            match reason {
                Reason::RetentionLimitExceeded {
                    resume_floor_commit_epoch,
                } if retained_epoch >= resume_floor_commit_epoch => {}
                _ => return Err(Error::RebuildRequired(reason)),
            }
        }
        let receipt = consumer.projection().receipt();
        if receipt.binding.checkpoint_uuid.to_string() != record.checkpoint_uuid
            || receipt.encoded_len != record.snapshot_encoded_len
            || receipt.sha256 != record.snapshot_sha256
            || receipt.source_epoch != record.durable_complete_through_epoch
        {
            return Err(Error::RebuildRequired(Reason::CheckpointMismatch));
        }
        if !consumer.projection().binding_is_valid() {
            return Err(Error::RebuildRequired(Reason::UntrackedProjectionMutation));
        }
        let freshness = consumer.projection_freshness()?;
        if freshness.source_graph_commit_epoch != Some(receipt.source_epoch)
            || freshness.has_uncheckpointed_changes
        {
            return Err(Error::RebuildRequired(Reason::UntrackedProjectionMutation));
        }
        Ok(())
    }

    fn acknowledge_consumer_checkpoint(
        &mut self,
        id: &SearchProjectionConsumerId,
        receipt: &CheckpointReceipt,
    ) -> SearchProjectionConsumerResult<()> {
        publication_failpoint(PublicationStage::BeforeAcknowledge)?;
        let native = self
            .runtime
            .get()?
            .store
            .search_consumer_registry_snapshot()?;
        let actual = native
            .entries
            .iter()
            .find(|entry| entry.receipt.binding().consumer_id == id.as_str())
            .ok_or(Error::RebuildRequired(Reason::CheckpointMismatch))?;
        let binding = actual.receipt.binding();
        let metadata = actual.receipt.metadata_reference();
        if receipt.binding.database_uuid != binding.database_uuid
            || receipt.binding.registration_uuid != binding.registration_uuid
            || receipt.binding.projection_uuid != binding.projection_uuid
            || receipt.binding.checkpoint_uuid != binding.checkpoint_uuid
            || receipt.source_epoch != actual.receipt.source_epoch()
            || receipt.encoded_len != metadata.byte_length
            || receipt.sha256 != metadata.sha256.to_string()
        {
            return Err(Error::RebuildRequired(Reason::CheckpointMismatch));
        }
        let identity = self
            .runtime
            .get()?
            .store
            .search_projection_database_identity();
        let epoch = self.runtime.get()?.store.commit_epoch();
        let mut runtime = self.runtime.get_mut()?;
        let record = runtime
            .projection_consumers
            .records
            .get_mut(id.as_str())
            .ok_or(Error::InvalidHandle)?;
        if Some(receipt.binding.database_uuid) != identity
            || receipt.binding.consumer_id != id.as_str()
            || receipt.binding.registration_uuid.to_string() != record.registration_uuid
            || receipt.binding.projection_uuid.to_string() != record.projection_uuid
            || receipt.source_epoch > epoch
            || receipt.source_epoch < record.durable_complete_through_epoch
        {
            return Err(Error::RebuildRequired(Reason::CheckpointMismatch));
        }
        // The complete native receipt above is the publication authority. A
        // full rebuild can select a new generation at the same source epoch;
        // cached checkpoint bytes must not reject that verified successor.
        record.checkpoint_uuid = receipt.binding.checkpoint_uuid.to_string();
        record.durable_complete_through_epoch = receipt.source_epoch;
        record.snapshot_encoded_len = receipt.encoded_len;
        record.snapshot_sha256 = receipt.sha256.clone();
        Ok(())
    }

    fn publish_consumer_registry(&mut self, _root: &Path) -> SearchProjectionConsumerResult<()> {
        let mut runtime = self.runtime.get_mut()?;
        let directory = runtime
            .store
            .captured_search_consumer_registry_directory()?;
        if let Err(error) = runtime.projection_consumers.publish_captured(
            &directory,
            || publication_failpoint(PublicationStage::BeforeRegistry),
            || publication_failpoint(PublicationStage::AfterRegistry),
        ) {
            runtime.projection_consumers.unavailable = true;
            return Err(error.into());
        }
        runtime.projection_consumers.needs_publication = false;
        Ok(())
    }
}

fn normalize_consumer_target(destination: &Path) -> Result<PathBuf> {
    let name = destination.file_name().ok_or_else(|| {
        HawDBError::Semantic("Consumer target requires a final child name".into())
    })?;
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    Ok(parent.canonicalize()?.join(name))
}

/// A reopen that ran out of working memory leaves the index intact, so say how
/// much it needs at least and where to give it more.
fn name_reopen_memory(error: HawDBError, given: u64) -> HawDBError {
    match error {
        HawDBError::ResourceBudgetExceeded(mut budget)
            if budget.resource == hawdb_core::ResourceBudgetKind::MemoryBytes =>
        {
            let at_least = budget.used.saturating_add(budget.requested);
            budget.message = format!(
                "reopening this Consumer needs at least {at_least} bytes of working memory and \
                 was given {given}; later allocations can need more. Set it with the task memory \
                 reservation of Database::open_search_projection_consumer_with_task, or Python \
                 open_vector_index(memory_bytes=...). The index does not need a rebuild: {}",
                budget.message
            );
            budget.requested = at_least;
            budget.used = 0;
            budget.budget = given;
            budget.budget_option =
                hawdb_core::ResourceBudgetOption::RuntimeTaskContextMemoryReservationMemoryBytes;
            HawDBError::ResourceBudgetExceeded(budget)
        }
        error => error,
    }
}

/// What a new Consumer generation is built as, and within which bounds.
#[derive(Debug, Clone, Copy)]
pub(super) struct ConsumerProducer {
    pub(super) projector: hawdb_search::consumer::RegisteredConsumerProjector,
    pub(super) limits: RegisteredConsumerLimits,
}

#[cfg(test)]
thread_local! {
    static LIMITS_OVERRIDE: std::cell::Cell<Option<RegisteredConsumerLimits>> = const { std::cell::Cell::new(None) };
}

fn registered_limits() -> RegisteredConsumerLimits {
    #[cfg(test)]
    if let Some(limits) = LIMITS_OVERRIDE.take() {
        return limits;
    }
    RegisteredConsumerLimits::default()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublicationStage {
    BeforeReopen,
    BeforeCheckpoint,
    AfterCheckpoint,
    BeforeSelector,
    AfterSelector,
    AfterSelectorBarrier,
    BeforeAcknowledge,
    BeforeRegistry,
    AfterRegistry,
}

#[cfg(test)]
thread_local! {
    static PUBLICATION_FAILURE: std::cell::Cell<Option<(PublicationStage, bool)>> = const { std::cell::Cell::new(None) };
}

fn publication_failpoint(_stage: PublicationStage) -> Result<()> {
    #[cfg(test)]
    if let Some((stage, crash)) = PUBLICATION_FAILURE.get()
        && stage == _stage
    {
        PUBLICATION_FAILURE.set(None);
        if crash {
            std::process::exit(86);
        }
        return Err(HawDBError::Storage(format!(
            "injected consumer publication failure at {stage:?}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
