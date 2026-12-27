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

use super::{Database, DatabaseTransaction};
use crate::error::{HawDBError, Result};
use crate::value::Value;
use hawdb_relational::system_schema::{
    decode_applied_system_schema_migration_query_row, engine_system_schema_registry,
    read_applied_system_schema_migrations, system_schema_migration_id,
    validate_applied_system_schema_migrations, validate_engine_system_schema_registry_table,
    validate_system_schema_registry, AppliedSystemSchemaMigration, SystemSchemaLedger,
    ENGINE_SYSTEM_SCHEMA_OWNER, ENGINE_SYSTEM_SCHEMA_REGISTRY_INSERT_SQL,
    ENGINE_SYSTEM_SCHEMA_REGISTRY_TABLE,
};
#[cfg(feature = "nowledge-integration")]
use hawdb_relational::system_schema::{
    is_engine_system_schema_bootstrap, state_with_engine_system_schema,
    validate_engine_system_schema_state,
};
pub use hawdb_relational::{
    SchemaMigration, SchemaMigrationRegistry, SchemaMigrationReport, SchemaMigrationStatus,
    SystemSchemaMigration, SystemSchemaRegistry, SystemSchemaStatus, SystemSchemaUpgradeReport,
};
#[cfg(feature = "nowledge-integration")]
use hawdb_storage::relational::RelationalState;

/// The outcome of applying system schema registries through
/// [`crate::EmbeddedStoreHandle::apply_schema_migration_registry_context`] or
/// [`crate::EmbeddedStoreHandle::apply_system_schema_registries_context`] on
/// an already-open database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaMigrationApplyReport {
    /// One report per supplied registry, in slice order, exactly as
    /// [`Database::apply_system_schema_registries`] returns them: the
    /// installed version before and after, the versions this call applied
    /// (empty when nothing was pending) and the commit epochs around it.
    pub registries: Vec<SystemSchemaUpgradeReport>,
    /// Whether the post-schema checkpoint ran: on an out-of-core store a
    /// registry graph index whose persistent projection is not published
    /// yet is checkpointed before the call returns (#2030), so seeks can use
    /// it at once. Always false on a resident or in-memory store, whose
    /// indexes are served from memory without one, and false when nothing
    /// awaited a projection. It can be true with nothing applied: a
    /// checkpoint that failed after an earlier apply committed is retried.
    /// A commit that rewrites existing SQL rows may
    /// also run the canonical row checkpoint inside that commit (#1942); this
    /// flag does not report that one.
    pub checkpointed: bool,
    /// Why the post-schema checkpoint failed, when it ran after the
    /// migrations had already committed. The migrations and their records
    /// are then durable (`registries` shows them applied), `checkpointed` is
    /// false, and the next apply retries the checkpoint. A host must not treat
    /// this as a failed apply.
    pub checkpoint_error: Option<HawDBError>,
    /// Time queued in the runtime governor's maintenance admission. The
    /// database write access is never held during it.
    pub admission_wait: std::time::Duration,
    /// Time spent acquiring the handle's exclusive database write access
    /// after admission (waiting for in-flight writers and readers of the
    /// store guard to finish).
    pub write_lock_wait: std::time::Duration,
    /// Time the exclusive write access was held while planning, applying,
    /// committing and (when `checkpointed`) checkpointing, excluding the
    /// admission and lock waits above. Other readers and writers of the
    /// handle may wait for this long, plus the read publication refresh on
    /// release.
    pub write_lock_held: std::time::Duration,
}

impl SchemaMigrationApplyReport {
    /// Whether any registry applied at least one migration.
    pub fn applied_any(&self) -> bool {
        self.registries
            .iter()
            .any(|report| !report.applied_versions.is_empty())
    }
}

/// What applying registries committed, and whether it checkpointed.
pub(crate) struct SchemaMigrationApplyOutcome {
    pub(crate) reports: Vec<SystemSchemaUpgradeReport>,
    pub(crate) checkpointed: bool,
    /// The post-schema checkpoint failed after the migrations committed.
    pub(crate) checkpoint_error: Option<HawDBError>,
}

/// How the post-schema checkpoint of an apply is admitted (#2070).
///
/// An apply commits its migrations first and may then run one checkpoint
/// that publishes the persistent projection of a new graph index on an
/// out-of-core store. That checkpoint is either admitted by itself, like
/// [`Database::checkpoint`], or runs under an explicit maintenance admission
/// the caller already made for the whole apply.
pub(crate) enum PostSchemaCheckpoint<'a> {
    /// [`Database::checkpoint`]: one explicit maintenance admission of its
    /// own (the 64 KiB owner charge plus the working-memory floor, under the
    /// default 5 s maintenance wait), made before the automatic owner is
    /// suspended. The caller must hold no runtime permit, store lock or
    /// transaction at that point: the `Database` facade and the open-time
    /// applies, which hold none. On a read-only database no checkpoint ever
    /// runs, so this mode is never exercised there.
    SelfAdmitting,
    /// The caller made the apply's single explicit maintenance admission
    /// before it took the write access (the embedded store handle): the
    /// 64 KiB explicit checkpoint owner charge, the checkpoint
    /// working-memory floor and the task-scoped I/O slot. Migration statements
    /// run bound to its incremental memory controller (#2101), and the
    /// post-schema checkpoint runs under it with
    /// `CheckpointAdmission::Admitted` without admitting again.
    #[cfg_attr(not(feature = "nowledge-integration"), allow(dead_code))]
    Admitted(&'a mut hawdb_storage::background::ExplicitCheckpointAdmission),
}

/// Builds a non-cancellable, deadline-free task context that carries an
/// admitted maintenance controller for schema migration statements (#2101).
/// The caller checks cancellation for the last time before entering the
/// migration batch so a batch is never interrupted mid-way.
fn schema_migration_task_context(
    admission: &hawdb_storage::background::ExplicitCheckpointAdmission,
) -> hawdb_core::RuntimeTaskContext {
    let admitted = admission.task();
    let mut context = hawdb_core::RuntimeTaskContext::default();
    if let Some(controller) = admitted.memory_controller() {
        context = context.with_memory_controller(std::sync::Arc::clone(controller));
    }
    if let Some(reservation) = admitted.memory_reservation() {
        context = context.with_memory_reservation(reservation);
    }
    context
}

/// Maps a refused incremental migration charge to a typed
/// `ResourceBudgetExceeded` error before commit / WAL append (#2101).
fn schema_migration_memory_refusal(error: &hawdb_core::RuntimeMemoryError) -> HawDBError {
    let (requested, available, retryable) = match error {
        hawdb_core::RuntimeMemoryError::ReservationExceeded {
            requested_bytes,
            available_bytes,
        } => (*requested_bytes, *available_bytes, false),
        hawdb_core::RuntimeMemoryError::AdmissionDenied {
            requested_bytes,
            available_bytes,
            retryable,
        } => (*requested_bytes, *available_bytes, *retryable),
        hawdb_core::RuntimeMemoryError::Pressure => (0, 0, true),
        hawdb_core::RuntimeMemoryError::Stopped(reason) => {
            return HawDBError::RuntimeTaskStopped(*reason);
        }
        hawdb_core::RuntimeMemoryError::Closed => {
            return HawDBError::Execution("schema migration memory controller is closed".into());
        }
    };
    hawdb_core::ResourceBudgetError {
        resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
        scope: hawdb_core::ResourceBudgetScope::Operator,
        owner: "schema migration".into(),
        memory_class: Some(hawdb_core::MemoryClass::SchemaMigrationWorkingMemory),
        requested,
        used: 0,
        budget: available,
        budget_option:
            hawdb_core::ResourceBudgetOption::RuntimeTaskContextMemoryReservationMemoryBytes,
        message: format!("schema migration exceeded available working memory: {error}"),
        retryable,
    }
    .into()
}

/// Reserves incremental working memory for a pending Cypher graph index build
/// before committing the migration batch (#2101).
fn reserve_cypher_index_migration_memory(
    database: &Database,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    statement: &str,
) -> Result<Option<Box<dyn hawdb_core::RuntimeMemoryPermit>>> {
    use hawdb_core::schema::IndexKind;
    use hawdb_cypher::ast::Statement;
    let Some(task) = task_context else {
        return Ok(None);
    };
    if task.memory_controller().is_none() {
        return Ok(None);
    }
    let (label, properties, kind) = match parse_system_schema_cypher(statement)? {
        Statement::CreateIndex(index) => (index.label, vec![index.property], IndexKind::Equality),
        Statement::CreateRangeIndex(index) => (index.label, vec![index.property], IndexKind::Range),
        Statement::CreateCompositeIndex(index) => {
            (index.label, index.properties, IndexKind::Equality)
        }
        Statement::CreateFullTextIndex(index) => {
            (index.label, vec![index.property], IndexKind::FullText)
        }
        _ => return Ok(None),
    };
    let bytes = {
        let runtime = database.runtime.get()?;
        runtime.store.estimate_property_index_build_bytes(
            &runtime.catalog,
            &label,
            &properties,
            kind,
        )
    };
    if bytes == 0 {
        return Ok(None);
    }
    task.reserve_working_memory(bytes)
        .map_err(|error| schema_migration_memory_refusal(&error))
}

/// A registry's pending suffix, verified before any write.
struct SystemSchemaPlan<'a> {
    registry: &'a SchemaMigrationRegistry,
    previous_version: u64,
    pending: Vec<&'a SchemaMigration>,
}

/// Validates the Cypher section of every migration: graph schema DDL only.
///
/// Registries carry durable, versioned schema; data-modifying, transaction
/// control or read statements would make an upgrade depend on graph contents.
fn parse_system_schema_cypher(statement: &str) -> Result<hawdb_cypher::ast::Statement> {
    Ok(match hawdb_cypher::parse(statement)? {
        hawdb_cypher::ast::Statement::CypherQuery(query) if query.system_variables.is_empty() => {
            query.statement
        }
        other => other,
    })
}

fn validate_system_schema_cypher(registry: &SchemaMigrationRegistry) -> Result<()> {
    use hawdb_cypher::ast::Statement;
    for migration in registry.migrations() {
        for statement in migration.cypher_statements() {
            let parsed = parse_system_schema_cypher(statement)?;
            let allowed = matches!(
                parsed,
                Statement::CreateIndex(_)
                    | Statement::CreateCompositeIndex(_)
                    | Statement::CreateRangeIndex(_)
                    | Statement::CreateFullTextIndex(_)
                    | Statement::CreateUniqueConstraint(_)
                    | Statement::CreateNodePropertyExistsConstraint(_)
                    | Statement::CreateRelationshipUniqueConstraint(_)
                    | Statement::CreateRelationshipPropertyExistsConstraint(_)
            );
            if !allowed {
                return Err(HawDBError::Semantic(format!(
                    "system schema {} migration {} Cypher statements must create graph \
                     indexes or constraints: {statement}",
                    registry.owner(),
                    migration.version()
                )));
            }
        }
    }
    Ok(())
}

/// Validates a set of registries a host supplied together.
pub(crate) fn validate_system_schema_registries(
    registries: &[SchemaMigrationRegistry],
) -> Result<()> {
    let engine_registry = engine_system_schema_registry();
    let mut owners = std::collections::BTreeSet::new();
    for registry in registries {
        validate_system_schema_registry(registry)?;
        validate_system_schema_cypher(registry)?;
        if registry.owner() == ENGINE_SYSTEM_SCHEMA_OWNER && registry != &engine_registry {
            return Err(HawDBError::Semantic(format!(
                "system schema owner {ENGINE_SYSTEM_SCHEMA_OWNER} is reserved by the engine"
            )));
        }
        if !owners.insert(registry.owner()) {
            return Err(HawDBError::Semantic(format!(
                "system schema owner {} is registered more than once",
                registry.owner()
            )));
        }
    }
    Ok(())
}

/// Writes one migration record through the privileged registry path, the only
/// one that may write the registry table.
fn insert_migration_record(
    transaction: &mut DatabaseTransaction<'_>,
    owner: &str,
    version: u64,
    name: &str,
    checksum: &str,
) -> Result<()> {
    let bound_version = i64::try_from(version).map_err(|_| {
        HawDBError::Semantic(format!(
            "system schema {owner} migration version {version} exceeds BIGINT"
        ))
    })?;
    transaction.query_system_schema_sql_with_params(
        ENGINE_SYSTEM_SCHEMA_REGISTRY_INSERT_SQL,
        &[
            Value::String(system_schema_migration_id(owner, version)),
            Value::String(owner.to_string()),
            Value::Int(bound_version),
            Value::String(name.to_string()),
            Value::String(checksum.to_string()),
        ],
    )?;
    Ok(())
}

/// The version that the engine's own system schema registry ends at in this
/// build. [`Database::schema_migration_status`] compares it with the version
/// installed in an open database.
pub fn engine_system_schema_expected_version() -> u64 {
    engine_system_schema_registry().current_version()
}

impl Database {
    /// Restores the application owners' migration records of a logical dump
    /// into this fresh import target, in one transaction, and returns how many
    /// were written. The target keeps the engine records its own bootstrap
    /// wrote, and it must hold no other record.
    ///
    /// Only logical dump import calls this, with a ledger it has validated.
    /// It reaches the registry table through fixed INSERTs of typed records
    /// and executes nothing else from the dump.
    pub(crate) fn restore_system_schema_ledger(
        &mut self,
        ledger: &SystemSchemaLedger,
    ) -> Result<u64> {
        let engine = engine_system_schema_registry();
        let bootstrapped = self
            .plan_system_schema_registry(&engine)?
            .pending
            .is_empty();
        let records = self.system_schema_record_count()?;
        if !bootstrapped || records != engine.current_version() {
            return Err(HawDBError::Storage(
                "system schema records can only be restored into a fresh database".to_string(),
            ));
        }
        let mut written = 0;
        let mut transaction = self.begin_transaction()?;
        for (owner, applied) in ledger.application_owners() {
            for record in applied {
                insert_migration_record(
                    &mut transaction,
                    owner,
                    record.version(),
                    record.name(),
                    record.checksum(),
                )?;
                written += 1;
            }
        }
        if written == 0 {
            transaction.rollback();
        } else {
            transaction.commit()?;
        }
        Ok(written)
    }

    /// Requires the registry table to hold the engine's records and exactly
    /// the application records of `ledger`.
    pub(crate) fn verify_restored_system_schema_ledger(
        &mut self,
        ledger: &SystemSchemaLedger,
    ) -> Result<()> {
        let engine = engine_system_schema_registry();
        let mut expected = engine.current_version();
        let mut matches = self
            .plan_system_schema_registry(&engine)?
            .pending
            .is_empty();
        for (owner, applied) in ledger.application_owners() {
            expected += applied.len() as u64;
            matches &= self
                .read_applied_migrations_query(owner, applied.len().saturating_add(1))?
                .as_slice()
                == applied;
        }
        if !matches || self.system_schema_record_count()? != expected {
            return Err(HawDBError::StorageIntegrity(
                "restored system schema records do not match their source".to_string(),
            ));
        }
        Ok(())
    }

    fn system_schema_record_count(&mut self) -> Result<u64> {
        let output = self.query_sql("SELECT COUNT(*) AS n FROM hawdb_schema_migrations")?;
        let count = output
            .value_rows()
            .next()
            .and_then(|row| match row.first() {
                Some(Value::Int(count)) => u64::try_from(*count).ok(),
                _ => None,
            });
        count.ok_or_else(|| {
            HawDBError::StorageIntegrity(
                "COUNT(*) on the system schema registry returned no count".to_string(),
            )
        })
    }

    pub(crate) fn apply_engine_system_schema(&mut self) -> Result<SchemaMigrationReport> {
        let mut reports = self
            // The engine registry is SQL-only, so it never makes a
            // post-schema checkpoint due: nothing is admitted here.
            .apply_system_schema_registries_inner(
                &[&engine_system_schema_registry()],
                &mut PostSchemaCheckpoint::SelfAdmitting,
            )?
            .reports;
        Ok(reports
            .pop()
            .expect("one system schema report per registry"))
    }

    /// Former name of [`Self::apply_schema_migration_registry`]; a plain
    /// alias kept for existing embedders (to be deprecated in a later
    /// release).
    pub fn apply_system_schema_registry(
        &mut self,
        registry: &SchemaMigrationRegistry,
    ) -> Result<SchemaMigrationReport> {
        self.apply_schema_migration_registry(registry)
    }

    /// Former name of [`Self::apply_schema_migration_registries`]; a plain
    /// alias kept for existing embedders.
    pub fn apply_system_schema_registries(
        &mut self,
        registries: &[SchemaMigrationRegistry],
    ) -> Result<Vec<SchemaMigrationReport>> {
        self.apply_schema_migration_registries(registries)
    }

    /// Former name of [`Self::schema_migration_status`]; a plain alias kept
    /// for existing embedders.
    pub fn system_schema_status(
        &mut self,
        registries: &[SchemaMigrationRegistry],
    ) -> Result<Vec<SchemaMigrationStatus>> {
        self.schema_migration_status(registries)
    }

    /// Applies an ordered, append-only system schema owned by the engine or an
    /// embedding application.
    ///
    /// All pending DDL and its migration records are committed in one WAL
    /// transaction. Existing records are checksum-verified before any write.
    pub fn apply_schema_migration_registry(
        &mut self,
        registry: &SchemaMigrationRegistry,
    ) -> Result<SchemaMigrationReport> {
        let mut reports = self.apply_schema_migration_registries(std::slice::from_ref(registry))?;
        Ok(reports
            .pop()
            .expect("one system schema report per registry"))
    }

    /// Applies several system schema registries, one per owner, as one
    /// upgrade.
    ///
    /// Every registry is validated and its applied records checksum-verified
    /// before any write. The pending migrations of all owners are then staged,
    /// in slice order, in one transaction and published by one WAL commit, so
    /// either every registry reaches its current version or none advances.
    /// A schema commit that rewrites existing rows runs a canonical row
    /// checkpoint before returning; one commit pays it once rather than once
    /// per registry. New empty tables and their indexes leave it to the next
    /// ordinary checkpoint, or to the first commit that writes a row to one
    /// of them (#1942).
    ///
    /// Reports are returned in slice order. The engine registry is applied
    /// first, in its own transaction, when it is pending.
    pub fn apply_schema_migration_registries(
        &mut self,
        registries: &[SchemaMigrationRegistry],
    ) -> Result<Vec<SchemaMigrationReport>> {
        // No permit, lock or transaction is held when the post-schema
        // checkpoint admits itself (#2070).
        let outcome = self.apply_schema_migration_registries_with_outcome(
            registries,
            &mut PostSchemaCheckpoint::SelfAdmitting,
        )?;
        // `Database` callers keep the historical contract: a failed
        // post-schema checkpoint is returned as the error (the migrations
        // are committed and the next apply retries the checkpoint).
        if let Some(error) = outcome.checkpoint_error {
            return Err(error);
        }
        Ok(outcome.reports)
    }

    /// [`Self::apply_schema_migration_registries`], also reporting whether the
    /// post-schema checkpoint ran.
    ///
    /// `checkpoint` selects how that checkpoint is admitted (#2070):
    /// [`PostSchemaCheckpoint::SelfAdmitting`] for a caller that holds no
    /// permit, lock or transaction, or [`PostSchemaCheckpoint::Admitted`]
    /// with the explicit maintenance admission the caller made for the whole
    /// apply (as [`crate::EmbeddedStoreHandle::apply_schema_migration_registries_context`]
    /// does), under which it runs without admitting again. At most one
    /// checkpoint runs per call: the engine registry is SQL-only and never
    /// makes one due. An enabled columnar shadow build admits its own
    /// builder reservation after publication in both modes.
    pub(crate) fn apply_schema_migration_registries_with_outcome(
        &mut self,
        registries: &[SchemaMigrationRegistry],
        checkpoint: &mut PostSchemaCheckpoint<'_>,
    ) -> Result<SchemaMigrationApplyOutcome> {
        let engine_registry = engine_system_schema_registry();
        validate_system_schema_registries(registries)?;
        // Application registries are recorded in the engine registry table,
        // so the engine schema must be current before they are planned.
        let engine_outcome =
            self.apply_system_schema_registries_inner(&[&engine_registry], checkpoint)?;
        let engine_report = engine_outcome
            .reports
            .into_iter()
            .next()
            .expect("one system schema report per registry");
        let application = registries
            .iter()
            .filter(|registry| registry.owner() != ENGINE_SYSTEM_SCHEMA_OWNER)
            .collect::<Vec<_>>();
        let application_outcome =
            self.apply_system_schema_registries_inner(&application, checkpoint)?;
        let checkpointed = engine_outcome.checkpointed || application_outcome.checkpointed;
        let checkpoint_error = engine_outcome
            .checkpoint_error
            .or(application_outcome.checkpoint_error);
        let mut application_reports = application_outcome.reports.into_iter();
        let reports = registries
            .iter()
            .map(|registry| {
                if registry.owner() == ENGINE_SYSTEM_SCHEMA_OWNER {
                    engine_report.clone()
                } else {
                    application_reports
                        .next()
                        .expect("one system schema report per application registry")
                }
            })
            .collect();
        Ok(SchemaMigrationApplyOutcome {
            reports,
            checkpointed: checkpointed && checkpoint_error.is_none(),
            checkpoint_error,
        })
    }

    /// Reports the installed and expected versions of the engine's system
    /// schema, then of every given registry in slice order, without applying
    /// anything. It is available on read-only handles.
    ///
    /// Registries are validated and applied records checksum-verified as
    /// [`Self::apply_schema_migration_registries`] would, so a drifted or future
    /// schema is an error rather than a status. The engine registry is always
    /// reported, once, as the first entry.
    ///
    /// [`Database::open`] refuses a database whose engine schema is not
    /// current when it is opened read-only, with
    /// [`HawDBError::SchemaMigrationRequired`]. An engine entry is
    /// therefore pending only on an in-memory handle that recorded no schema
    /// yet.
    pub fn schema_migration_status(
        &mut self,
        registries: &[SchemaMigrationRegistry],
    ) -> Result<Vec<SchemaMigrationStatus>> {
        let engine_registry = engine_system_schema_registry();
        validate_system_schema_registries(registries)?;
        let registry_table_present = self.system_schema_registry_table_present()?;
        std::iter::once(&engine_registry)
            .chain(
                registries
                    .iter()
                    .filter(|registry| registry.owner() != ENGINE_SYSTEM_SCHEMA_OWNER),
            )
            .map(|registry| {
                let installed_version = if registry_table_present {
                    self.plan_system_schema_registry(registry)?.previous_version
                } else {
                    0
                };
                let expected_version = registry.current_version();
                Ok(SchemaMigrationStatus {
                    owner: registry.owner().to_string(),
                    installed_version,
                    expected_version,
                    pending: installed_version < expected_version,
                })
            })
            .collect()
    }

    fn system_schema_registry_table_present(&self) -> Result<bool> {
        Ok(self
            .runtime
            .get()?
            .store
            .relational_state()
            .table_schema(ENGINE_SYSTEM_SCHEMA_REGISTRY_TABLE)
            .is_some())
    }

    /// Plans every registry before any write, then commits all pending
    /// migrations in one transaction.
    fn apply_system_schema_registries_inner(
        &mut self,
        registries: &[&SchemaMigrationRegistry],
        checkpoint: &mut PostSchemaCheckpoint<'_>,
    ) -> Result<SchemaMigrationApplyOutcome> {
        let commit_epoch_before = self.commit_epoch()?;
        let mut plans = Vec::with_capacity(registries.len());
        for registry in registries {
            plans.push(self.plan_system_schema_registry(registry)?);
        }
        let pending_owners = plans
            .iter()
            .filter(|plan| !plan.pending.is_empty())
            .collect::<Vec<_>>();
        if !pending_owners.is_empty() && self.config.read_only {
            let plan = pending_owners[0];
            return Err(HawDBError::SchemaMigrationRequired {
                owner: plan.registry.owner().to_string(),
                installed_version: plan.previous_version,
                expected_version: plan.registry.current_version(),
            });
        }

        let mut applied_versions = Vec::with_capacity(plans.len());
        let mut migration_guard = if !pending_owners.is_empty() {
            let mut runtime = self.runtime.get_mut()?;
            let runtime = &mut *runtime;
            runtime
                .store
                .begin_authoritative_schema_migration(&runtime.catalog)?
        } else {
            None
        };
        if !pending_owners.is_empty() {
            let migration_task = match &mut *checkpoint {
                PostSchemaCheckpoint::Admitted(admission) => {
                    let blocking_ceiling =
                        u64::try_from(self.config.execution_memory.blocking_operator_bytes.get())
                            .unwrap_or(u64::MAX);
                    admission.raise_working_ceiling(blocking_ceiling);
                    Some(schema_migration_task_context(admission))
                }
                PostSchemaCheckpoint::SelfAdmitting => None,
            };
            let mut migration_memory_permits = Vec::new();
            // Pre-reserve estimated working memory for pending Cypher index
            // builds before opening/committing the migration transaction so
            // any governor refusal aborts cleanly before WAL append (#2101).
            let reserve_result = (|| -> Result<()> {
                if migration_task.is_some() {
                    for plan in &plans {
                        for migration in &plan.pending {
                            for statement in migration.cypher_statements() {
                                if let Some(permit) = reserve_cypher_index_migration_memory(
                                    self,
                                    migration_task.as_ref(),
                                    statement,
                                )? {
                                    migration_memory_permits.push(permit);
                                }
                            }
                        }
                    }
                }
                Ok(())
            })();
            let commit_result = reserve_result.and_then(|()| -> Result<()> {
                let mut transaction = self.begin_transaction_inner(migration_task.clone())?;
                for plan in &plans {
                    let registry = plan.registry;
                    let mut versions = Vec::with_capacity(plan.pending.len());
                    for migration in &plan.pending {
                        for statement in migration.statements() {
                            if registry.owner() == ENGINE_SYSTEM_SCHEMA_OWNER {
                                transaction.query_system_schema_sql(statement)?;
                            } else {
                                transaction.query_internal_sql(statement)?;
                            }
                        }
                        for statement in migration.cypher_statements() {
                            transaction.query(statement)?;
                        }
                        insert_migration_record(
                            &mut transaction,
                            registry.owner(),
                            migration.version(),
                            migration.name(),
                            &migration.checksum(registry.owner()),
                        )?;
                        versions.push(migration.version());
                    }
                    applied_versions.push(versions);
                }
                transaction.commit()?;
                Ok(())
            });
            drop(migration_memory_permits);
            if let Err(error) = commit_result {
                if let Some(guard) = migration_guard.take() {
                    let _ = self
                        .runtime
                        .get_mut()?
                        .store
                        .finish_authoritative_schema_migration(guard);
                }
                return Err(error);
            }
        } else {
            applied_versions.resize_with(plans.len(), Vec::new);
        }

        // An index created on an out-of-core handle serves seeks only after a
        // checkpoint publishes its persistent projection (#2019). Publish it
        // now, before the host's first write, so that write does not scan the
        // label. The check also runs when nothing is pending, so a checkpoint
        // that failed after an earlier commit is retried on the next apply.
        let checkpoint_due = !self.config.read_only
            && (self.registry_graph_indexes_await_checkpoint(registries)?
                || migration_guard.is_some()
                    && self
                        .runtime
                        .get()?
                        .store
                        .needs_authoritative_schema_checkpoint());
        let mut checkpoint_error = None;
        if checkpoint_due {
            // The migrations are already recorded. A failure here is reported
            // beside them, not as a failed apply; the next apply retries it.
            #[cfg(any(test, feature = "test-support", debug_assertions))]
            let injected = fail_system_schema_checkpoint_hook();
            #[cfg(not(any(test, feature = "test-support", debug_assertions)))]
            let injected = Ok(());
            // A refusal of an incremental charge beyond the admitted floor
            // (an oversized record) is a typed `ResourceBudgetExceeded`, as
            // for any explicit checkpoint, and is reported the same way.
            let result = injected.and_then(|()| match checkpoint {
                PostSchemaCheckpoint::SelfAdmitting => self.checkpoint(),
                PostSchemaCheckpoint::Admitted(admission) => {
                    self.checkpoint_with_admission(super::CheckpointAdmission::Admitted(admission))
                }
            });
            if let Err(error) = result {
                checkpoint_error = Some(error);
            }
        }
        let checkpointed = checkpoint_due && checkpoint_error.is_none();
        if let Some(guard) = migration_guard.take() {
            if let Some(error) = checkpoint_error {
                // The migration committed while the store was temporarily
                // downgraded from Authoritative to Shadow. Without the
                // post-migration checkpoint we cannot re-enter Authoritative
                // in place, so fail closed and require reopen rather than
                // leaving a live Authoritative handle stuck in Shadow mode.
                if let Ok(runtime) = self.runtime.get() {
                    runtime.store.mark_post_wal_apply_poisoned();
                }
                return Err(error);
            }
            self.runtime
                .get_mut()?
                .store
                .finish_authoritative_schema_migration(guard)?;
        }

        let commit_epoch_after = self.commit_epoch()?;
        let reports = plans
            .into_iter()
            .zip(applied_versions)
            .map(|(plan, applied_versions)| {
                let pending = !applied_versions.is_empty();
                SchemaMigrationReport {
                    owner: plan.registry.owner().to_string(),
                    previous_version: plan.previous_version,
                    current_version: if pending {
                        plan.registry.current_version()
                    } else {
                        plan.previous_version
                    },
                    applied_versions,
                    commit_epoch_before,
                    commit_epoch_after: if pending {
                        commit_epoch_after
                    } else {
                        commit_epoch_before
                    },
                }
            })
            .collect();
        Ok(SchemaMigrationApplyOutcome {
            reports,
            checkpointed,
            checkpoint_error,
        })
    }

    /// Whether an out-of-core handle holds a registry graph index that seeks
    /// cannot use yet because its persistent projection is not published.
    fn registry_graph_indexes_await_checkpoint(
        &self,
        registries: &[&SchemaMigrationRegistry],
    ) -> Result<bool> {
        use hawdb_cypher::ast::Statement;
        use hawdb_storage::property_projection::PersistentPropertyProjectionKind as Kind;
        let runtime = self.runtime.get()?;
        if !runtime.store.is_out_of_core() {
            return Ok(false);
        }
        for registry in registries {
            for migration in registry.migrations() {
                for statement in migration.cypher_statements() {
                    let (label, properties, kind) = match parse_system_schema_cypher(statement)? {
                        Statement::CreateIndex(index) => {
                            (index.label, vec![index.property], Kind::Equality)
                        }
                        Statement::CreateRangeIndex(index) => {
                            (index.label, vec![index.property], Kind::Range)
                        }
                        Statement::CreateCompositeIndex(index) => {
                            (index.label, index.properties, Kind::CompositeEquality)
                        }
                        _ => continue,
                    };
                    let Some(label_id) = runtime.catalog.label_id(&label) else {
                        continue;
                    };
                    // The residency report's unserved indexes use this too.
                    if !runtime.store.persistent_projection_serves_index(
                        label_id,
                        &properties,
                        kind,
                    ) {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    /// Verifies a registry against its applied records without writing.
    fn plan_system_schema_registry<'a>(
        &mut self,
        registry: &'a SchemaMigrationRegistry,
    ) -> Result<SystemSchemaPlan<'a>> {
        validate_system_schema_registry(registry)?;
        validate_system_schema_cypher(registry)?;
        let registry_table_present = self.system_schema_registry_table_present()?;

        if registry_table_present {
            validate_engine_system_schema_registry_table(
                self.runtime.get()?.store.relational_state(),
            )?;
        } else if registry.owner() != ENGINE_SYSTEM_SCHEMA_OWNER {
            return Err(HawDBError::Storage(
                "system schema registry table is missing after engine bootstrap".to_string(),
            ));
        }

        let applied = if registry_table_present {
            let max_rows = registry.migrations().len().saturating_add(1);
            if self
                .runtime
                .get()?
                .store
                .relational_state()
                .materialized_rows_resident()
            {
                read_applied_system_schema_migrations(
                    self.runtime.get()?.store.relational_state(),
                    registry.owner(),
                    max_rows,
                )?
            } else {
                self.read_applied_migrations_query(registry.owner(), max_rows)?
            }
        } else {
            Vec::new()
        };
        validate_applied_system_schema_migrations(registry, &applied, registry_table_present)?;

        let previous_version = applied
            .last()
            .map_or(0, AppliedSystemSchemaMigration::version);
        let pending = registry
            .migrations()
            .iter()
            .filter(|migration| migration.version() > previous_version)
            .collect();
        Ok(SystemSchemaPlan {
            registry,
            previous_version,
            pending,
        })
    }

    fn read_applied_migrations_query(
        &mut self,
        owner: &str,
        max_rows: usize,
    ) -> Result<Vec<AppliedSystemSchemaMigration>> {
        let limit = i64::try_from(max_rows).map_err(|_| {
            HawDBError::Execution("system schema migration read limit exceeds BIGINT".to_string())
        })?;
        let output = self.query_sql_with_params_bounded(
            "SELECT version, name, checksum FROM hawdb_schema_migrations \
             WHERE owner = $1 ORDER BY version ASC LIMIT $2",
            &[Value::String(owner.to_string()), Value::Int(limit)],
            Some(max_rows),
        )?;
        output
            .rows
            .iter()
            .map(|row| decode_applied_system_schema_migration_query_row(owner, row))
            .collect()
    }

    #[cfg(feature = "nowledge-integration")]
    pub(super) fn has_only_engine_system_schema_bootstrap(&self) -> Result<bool> {
        is_engine_system_schema_bootstrap(self.runtime.get()?.store.relational_state())
    }

    #[cfg(feature = "nowledge-integration")]
    pub(super) fn validate_hawdb_lightning_system_schema(state: &RelationalState) -> Result<()> {
        validate_engine_system_schema_state(state)
    }

    #[cfg(feature = "nowledge-integration")]
    pub(super) fn hawdb_lightning_relational_state(&self) -> Result<RelationalState> {
        state_with_engine_system_schema(self.runtime.get()?.store.relational_state())
    }
}

#[cfg(test)]
mod facade_tests {
    use super::{
        reserve_cypher_index_migration_memory, SchemaMigration, SchemaMigrationRegistry,
        SchemaMigrationReport,
    };
    use crate::{Database, HawDBError};
    use hawdb_core::{
        RuntimeMemoryController, RuntimeMemoryError, RuntimeMemoryPermit, RuntimeTaskContext,
    };
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    #[derive(Debug)]
    struct TestController {
        charged: AtomicU64,
        refuse_retryable: bool,
    }

    #[derive(Debug)]
    struct TestPermit(u64);

    impl RuntimeMemoryPermit for TestPermit {
        fn bytes(&self) -> u64 {
            self.0
        }
    }

    impl RuntimeMemoryController for TestController {
        fn reserve(
            &self,
            bytes: u64,
            _ceiling: u64,
        ) -> std::result::Result<Box<dyn RuntimeMemoryPermit>, RuntimeMemoryError> {
            self.charged.fetch_add(bytes, Ordering::AcqRel);
            if self.refuse_retryable {
                return Err(RuntimeMemoryError::AdmissionDenied {
                    requested_bytes: bytes,
                    available_bytes: 0,
                    retryable: true,
                });
            }
            Ok(Box::new(TestPermit(bytes)))
        }
    }

    #[test]
    fn facade_reexports_relational_system_schema_contracts_without_conversion() {
        let _: fn(SchemaMigration) -> hawdb_relational::SchemaMigration = |value| value;
        let _: fn(SchemaMigrationRegistry) -> hawdb_relational::SchemaMigrationRegistry =
            |value| value;
        let _: fn(SchemaMigrationReport) -> hawdb_relational::SchemaMigrationReport = |value| value;
    }

    #[test]
    fn cypher_index_migration_charges_controller_and_maps_retryable_refusal() {
        let mut db = Database::new();
        db.query("CREATE (:Memory {k: 'a'})").unwrap();
        db.query("CREATE (:Memory {k: 'b'})").unwrap();

        let allowing = Arc::new(TestController {
            charged: AtomicU64::new(0),
            refuse_retryable: false,
        });
        let allow_task = RuntimeTaskContext::default().with_memory_controller(allowing.clone());
        let permit = reserve_cypher_index_migration_memory(
            &db,
            Some(&allow_task),
            "CREATE INDEX ON :Memory(k)",
        )
        .unwrap()
        .expect("pending index build must reserve working memory");
        assert!(permit.bytes() > 0);
        assert_eq!(allowing.charged.load(Ordering::Acquire), permit.bytes());
        drop(permit);

        let refusing = Arc::new(TestController {
            charged: AtomicU64::new(0),
            refuse_retryable: true,
        });
        let refuse_task = RuntimeTaskContext::default().with_memory_controller(refusing.clone());
        let error = reserve_cypher_index_migration_memory(
            &db,
            Some(&refuse_task),
            "CREATE INDEX ON :Memory(k)",
        )
        .unwrap_err();
        assert!(refusing.charged.load(Ordering::Acquire) > 0);
        assert!(matches!(
            error,
            HawDBError::ResourceBudgetExceeded(ref refused)
                if refused.memory_class == Some(hawdb_core::MemoryClass::SchemaMigrationWorkingMemory)
                    && refused.retryable
        ));
        assert!(error.is_retryable());
    }
}

#[cfg(any(test, feature = "test-support", debug_assertions))]
thread_local! {
    static FAIL_SYSTEM_SCHEMA_CHECKPOINT: std::cell::Cell<u32> =
        const { std::cell::Cell::new(0) };
}

/// While alive, the next `count` post-schema checkpoints on this thread fail
/// before running, so tests can observe a checkpoint failure that follows
/// committed migrations (#2046).
#[cfg(any(test, feature = "test-support", debug_assertions))]
#[doc(hidden)]
#[must_use]
pub struct FailSystemSchemaCheckpoint(());

#[cfg(any(test, feature = "test-support", debug_assertions))]
impl FailSystemSchemaCheckpoint {
    pub fn arm(count: u32) -> Self {
        FAIL_SYSTEM_SCHEMA_CHECKPOINT.with(|left| left.set(count));
        Self(())
    }
}

#[cfg(any(test, feature = "test-support", debug_assertions))]
impl Drop for FailSystemSchemaCheckpoint {
    fn drop(&mut self) {
        FAIL_SYSTEM_SCHEMA_CHECKPOINT.with(|left| left.set(0));
    }
}

#[cfg(any(test, feature = "test-support", debug_assertions))]
fn fail_system_schema_checkpoint_hook() -> Result<()> {
    FAIL_SYSTEM_SCHEMA_CHECKPOINT.with(|left| {
        if left.get() == 0 {
            return Ok(());
        }
        left.set(left.get() - 1);
        Err(HawDBError::Execution(
            "injected post-schema checkpoint failure".to_string(),
        ))
    })
}
