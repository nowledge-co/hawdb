// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Applying schema migration registries to an open store through the shared
//! handle, under maintenance admission.

use super::*;
use crate::{SchemaMigrationApplyReport, SchemaMigrationRegistry};

/// The `operation` of the [`HawDBError::ReadOnly`] a read-only handle returns
/// when a registry has pending migrations.
const APPLY_OPERATION: &str = "apply_schema_migration_registry";

/// The `resource` of the [`HawDBError::BranchBusy`] a call returns while
/// another schema migration apply runs on the same handle.
pub(super) const APPLY_IN_PROGRESS: &str = "schema migration apply in progress";

impl EmbeddedStoreHandle {
    /// Applies one schema migration registry to this already-open database, as
    /// [`crate::Database::apply_schema_migration_registry`] does at open time;
    /// see [`Self::apply_schema_migration_registries_context`].
    pub fn apply_schema_migration_registry_context(
        &self,
        registry: &SchemaMigrationRegistry,
        task_context: &RuntimeTaskContext,
    ) -> Result<SchemaMigrationApplyReport> {
        self.apply_schema_migration_registries_context(std::slice::from_ref(registry), task_context)
    }

    /// Applies schema migration registries (for example Cypher `CREATE INDEX`
    /// migrations) to this already-open database from any thread, with the
    /// semantics of [`crate::Database::apply_schema_migration_registries`]: the
    /// engine registry first, then every pending application migration in
    /// one transaction, applied migrations skipped after checksum
    /// verification, and the post-schema checkpoint that publishes the
    /// persistent projection of a new graph index on an out-of-core store.
    ///
    /// Order and bounds:
    ///
    /// 1. Registries are validated and the per-handle apply guard is taken
    ///    (see below). Then the call is admitted exactly once, as foreground
    ///    explicit maintenance (#2070), before it takes any store write
    ///    access and before the automatic checkpoint owner is suspended. On a
    ///    writable handle that single admission reserves everything the
    ///    apply can need: the migration batch's working memory (the
    ///    blocking-operator memory, `execution_memory.blocking_operator_bytes`)
    ///    as the owner charge, the checkpoint working-memory floor
    ///    ([`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`]) and one
    ///    task-scoped I/O slot; the post-schema checkpoint later runs under
    ///    it and admits nothing again. The context's priority and admission
    ///    wait apply, and no store guard or write access is held while it
    ///    queues, so other readers and writers proceed and background
    ///    checkpoints keep running. The default context refuses at once
    ///    rather than waiting; set
    ///    [`RuntimeTaskContext::with_admission_wait`] to queue. This differs
    ///    on purpose from [`Self::checkpoint_context`], whose default context
    ///    waits up to `DEFAULT_MAINTENANCE_ADMISSION_WAIT`
    ///    (5 s): hosts call this from their open or upgrade flow and decide
    ///    themselves whether and how long to wait, so pass an explicit wait
    ///    and treat a retryable refusal as "try again later".
    /// 2. The exclusive database write access is then taken, bounded by the
    ///    database lock timeout ([`crate::DEFAULT_PESSIMISTIC_LOCK_TIMEOUT`]).
    ///    Writers on the handle, and readers that need the store guard, may
    ///    wait for it to be released; no online index build is attempted.
    /// 3. Cancellation and the deadline are checked before admission, after
    ///    it and once the write access is held, returning
    ///    [`HawDBError::RuntimeTaskStopped`] with nothing applied. After that
    ///    last check the batch runs to completion: it is never interrupted
    ///    midway and never leaves a half-built index.
    ///
    /// Admission refusals are typed and returned before anything is written
    /// ([`HawDBError::RuntimeAdmissionRefused`]): retryable when other work
    /// holds the memory, CPU or I/O slot (`memory_saturated`,
    /// `io_saturated`, ..., with `waited` set after a bounded wait), and
    /// non-retryable, at once and without queueing, when the governor's
    /// memory capacity is below
    /// [`Self::schema_migration_apply_capacity_required_bytes`].
    ///
    /// Any failing migration step rolls the whole batch back: no DDL and no
    /// migration record is published, the error is returned and the handle
    /// stays usable, so a later call applies every pending migration again.
    /// This covers the migrations only. If the post-schema checkpoint fails
    /// after they committed (an I/O error, or a working-memory charge beyond
    /// the admitted floor refused for an oversized record, which is a typed
    /// retryable [`HawDBError::ResourceBudgetExceeded`]), the call returns
    /// `Ok` with the migrations shown applied, `checkpointed == false` and
    /// the typed failure in [`SchemaMigrationApplyReport::checkpoint_error`];
    /// the next call retries the checkpoint.
    /// One apply runs per handle (shared by its clones) at a time. A call
    /// made while another is in progress returns
    /// `HawDBError::BranchBusy { resource: "schema migration apply in progress" }`
    /// at once, before admission and without taking any lock or applying
    /// anything; it is retryable, and a retry after the first call finished
    /// finds its migrations applied and skips them. An index is therefore
    /// never built twice.
    ///
    /// On a read-only handle no checkpoint can run, so the admission is the
    /// typed maintenance permit of the migration working memory alone (no
    /// checkpoint floor). A registry with nothing pending returns its report
    /// (no migration applied, `checkpointed == false`). A registry with a
    /// pending migration returns
    /// `HawDBError::ReadOnly { operation: "apply_schema_migration_registry" }`
    /// and writes nothing; open the store writable to apply it.
    pub fn apply_schema_migration_registries_context(
        &self,
        registries: &[SchemaMigrationRegistry],
        task_context: &RuntimeTaskContext,
    ) -> Result<SchemaMigrationApplyReport> {
        task_context.checkpoint()?;
        crate::api::validate_system_schema_registries(registries)?;
        // Released on every path when `_applying` drops.
        let _applying = match self.system_schema_apply.try_lock() {
            Ok(guard) => guard,
            // The guard protects no data; a panicked apply leaves none behind.
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => {
                return Err(HawDBError::BranchBusy {
                    resource: APPLY_IN_PROGRESS,
                })
            }
        };
        // Unset waits keep refusing at once, as before #2070.
        let admission_context = match task_context.explicit_admission_wait() {
            Some(_) => task_context.clone(),
            None => task_context
                .clone()
                .with_admission_wait_policy(RuntimeAdmissionWait::Refuse),
        };
        let read_only = self.read_store()?.graph.database().config().read_only;
        let admission_started = Instant::now();
        // The apply's single admission (#2070), with no store guard held and
        // the automatic owner not suspended while it queues.
        let mut admission = if read_only {
            SchemaApplyAdmission::ReadOnly {
                _permit: self.admit_typed_maintenance_context(
                    RuntimeWorkPriority::Foreground,
                    0,
                    1,
                    &admission_context,
                )?,
            }
        } else {
            SchemaApplyAdmission::Writable(Box::new(
                self.admit_schema_migration_apply(&admission_context)?,
            ))
        };
        let admission_wait = admission_started.elapsed();
        task_context.checkpoint()?;
        // Admission first, then the write access: never queue while holding it.
        let lock_started = Instant::now();
        let mut store = self.write_store()?;
        let write_lock_wait = lock_started.elapsed();
        // The last stop point; from here the batch runs to completion.
        task_context.checkpoint()?;
        let held_started = Instant::now();
        let database = store.graph_mut().database_mut();
        let mut checkpoint = match &mut admission {
            SchemaApplyAdmission::Writable(admission) => {
                crate::api::PostSchemaCheckpoint::Admitted(admission)
            }
            // A read-only database never makes a post-schema checkpoint due.
            SchemaApplyAdmission::ReadOnly { .. } => {
                crate::api::PostSchemaCheckpoint::SelfAdmitting
            }
        };
        let outcome = database
            .apply_schema_migration_registries_with_outcome(registries, &mut checkpoint)
            .map_err(|error| match error {
                HawDBError::SchemaMigrationRequired { .. } if read_only => HawDBError::ReadOnly {
                    operation: APPLY_OPERATION,
                },
                other => other,
            })?;
        let write_lock_held = held_started.elapsed();
        drop(store);
        drop(admission);
        Ok(SchemaMigrationApplyReport {
            registries: outcome.reports,
            checkpointed: outcome.checkpointed,
            checkpoint_error: outcome.checkpoint_error,
            admission_wait,
            write_lock_wait,
            write_lock_held,
        })
    }

    /// The runtime governor memory capacity
    /// [`Self::apply_schema_migration_registries_context`] needs on this
    /// writable handle (#2070): the migration batch's working memory
    /// (`execution_memory.blocking_operator_bytes`, 64 MiB by default) plus
    /// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`], both reserved up
    /// front by the apply's single admission so that the post-schema
    /// checkpoint can run under it. This is more than
    /// [`Self::explicit_checkpoint_capacity_required_bytes`] by the
    /// migration share.
    ///
    /// The migration share is a fixed reservation, not unused headroom: the
    /// migration statements run with the default task context, so their
    /// operators (an index built over existing rows, for example) are bounded
    /// per operator by `blocking_operator_bytes` but are not charged to the
    /// governor incrementally. This reservation is the only governor
    /// accounting for that memory. (The checkpoint's own memory, by contrast,
    /// is charged incrementally, which is why an explicit checkpoint needs
    /// only the floor.)
    ///
    /// It has the same meaning as the explicit checkpoint requirement: the
    /// minimum governor memory capacity at which the apply can succeed.
    /// Below it the apply is refused at once, before anything is written and
    /// without waiting, with a non-retryable
    /// [`HawDBError::RuntimeAdmissionRefused`] (`memory_saturated`,
    /// `requested` equal to this value). It is not a guarantee against
    /// retryable refusals while other work holds memory. While an automatic
    /// checkpoint is running, the apply needs that round's floor of free
    /// governor memory on top, as documented for explicit checkpoints,
    /// otherwise it is refused retryably. A read-only handle reserves no
    /// checkpoint floor (it can never checkpoint), so it needs only the
    /// migration share.
    pub fn schema_migration_apply_capacity_required_bytes(&self) -> Result<u64> {
        let store = self.read_store()?;
        Ok(
            schema_migration_working_memory_bytes(store.graph.database())
                .saturating_add(crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES),
        )
    }

    /// The apply's single explicit maintenance admission on a writable
    /// handle (#2070), made like [`Self::checkpoint_context`]'s: planned on
    /// an owned snapshot taken without the write guard, then admitted with
    /// no store guard held and the automatic owner not suspended. The owner
    /// charge is the migration working memory plus the checkpoint owner's
    /// fixed 64 KiB, so with the rest of the floor the requirement is
    /// [`Self::schema_migration_apply_capacity_required_bytes`].
    fn admit_schema_migration_apply(
        &self,
        task_context: &RuntimeTaskContext,
    ) -> Result<hawdb_storage::background::ExplicitCheckpointAdmission> {
        let (governor, plan_source, migration_bytes) = {
            let store = self.read_store()?;
            let database = store.graph.database();
            (
                store.graph.runtime_governor().clone(),
                database.explicit_checkpoint_plan_source()?,
                schema_migration_working_memory_bytes(database),
            )
        };
        // Invariant (#2070): no store guard, runtime guard or suspension is held while queued.
        crate::api::admit_explicit_checkpoint(
            &plan_source,
            &governor,
            task_context,
            migration_bytes
                .saturating_add(hawdb_storage::background::EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES),
            true,
            false,
        )
    }
}

/// What the single admission of a schema migration apply holds until the
/// call returns.
enum SchemaApplyAdmission {
    /// Writable handle: migration working memory, checkpoint floor and I/O
    /// slot, lent to the post-schema checkpoint.
    Writable(Box<hawdb_storage::background::ExplicitCheckpointAdmission>),
    /// Read-only handle: the migration working memory only; no checkpoint
    /// can run.
    ReadOnly {
        /// Held, never read, until the call returns.
        _permit: RuntimePermit,
    },
}

/// The working memory a schema migration batch is admitted with: the
/// blocking-operator memory, as the typed maintenance permit charged before
/// #2070 (`admit_typed_maintenance_context`).
fn schema_migration_working_memory_bytes(database: &crate::Database) -> u64 {
    u64::try_from(
        database
            .config()
            .execution_memory
            .blocking_operator_bytes
            .get(),
    )
    .unwrap_or(u64::MAX)
}
