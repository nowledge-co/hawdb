// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::{ensure_autocommit, HawDBEmbedded};
use crate::api::{PublishedConcurrentRead, SharedDatabaseGuard, SharedDatabaseOwner};
use crate::{ConcurrentDatabase, Database, DatabaseInstanceIdentity, HawDBError, Result};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError};

#[derive(Debug)]
pub(crate) struct EmbeddedOwner {
    state: Mutex<HawDBEmbedded>,
    metadata: RwLock<Arc<crate::api::RuntimeSqlPlanningSnapshot>>,
    runtime_binding: crate::api::EmbeddedRuntimeBinding,
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    elastic_v2: Arc<crate::elastic_query::ElasticV2Slot>,
    published: RwLock<Option<Arc<PublishedConcurrentRead>>>,
    failed: AtomicBool,
    user_transaction: AtomicBool,
    // Ordinary writers share this gate. Direct host mutation/context replacement
    // needs its exclusive side because it does not use semantic transaction locks.
    administration: RwLock<()>,
}

#[derive(Debug)]
pub(crate) struct ConcurrentRuntime {
    identity: DatabaseInstanceIdentity,
    database: ConcurrentDatabase,
}

impl EmbeddedOwner {
    pub(crate) fn new(mut embedded: HawDBEmbedded) -> Self {
        let runtime_binding =
            crate::api::EmbeddedRuntimeBinding::new(embedded.runtime_governor().clone());
        embedded.bind_runtime(&runtime_binding);
        let user_transaction = embedded.transaction_active();
        #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
        let elastic_v2 = Arc::clone(embedded.elastic_v2_slot());
        Self {
            metadata: RwLock::new(Arc::new(
                embedded.database().runtime_sql_planning_snapshot(),
            )),
            runtime_binding,
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            elastic_v2,
            state: Mutex::new(embedded),
            published: RwLock::new(None),
            failed: AtomicBool::new(false),
            user_transaction: AtomicBool::new(user_transaction),
            administration: RwLock::new(()),
        }
    }

    #[cfg(all(
        feature = "tokio-runtime",
        not(all(target_arch = "wasm32", target_os = "unknown"))
    ))]
    pub(crate) fn elastic_v2_slot(&self) -> &Arc<crate::elastic_query::ElasticV2Slot> {
        &self.elastic_v2
    }

    pub(crate) fn inspect(&self) -> MutexGuard<'_, HawDBEmbedded> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(crate) fn autocommit(&self) -> Result<MutexGuard<'_, HawDBEmbedded>> {
        self.ensure_usable()?;
        let state = self.state.lock().map_err(|_| poisoned())?;
        self.ensure_usable()?;
        ensure_autocommit(&state)?;
        Ok(state)
    }

    pub(crate) fn execution(&self) -> Result<RwLockReadGuard<'_, ()>> {
        let guard = self.administration.read().map_err(|_| poisoned())?;
        self.ensure_usable()?;
        Ok(guard)
    }

    pub(crate) fn administration(&self) -> RwLockWriteGuard<'_, ()> {
        self.administration
            .write()
            .unwrap_or_else(|error| error.into_inner())
    }

    pub(crate) fn direct_write(&self) -> EmbeddedGuard<'_> {
        EmbeddedGuard {
            state: self.inspect(),
            owner: self,
            refresh: false,
            dirty: false,
            retired: None,
        }
    }

    pub(crate) fn concurrent(
        self: &Arc<Self>,
        cached: &Mutex<Option<ConcurrentRuntime>>,
    ) -> Result<ConcurrentDatabase> {
        self.ensure_usable()?;
        let identity = self.sql_planning()?.identity.clone();
        let mut cached = cached.lock().map_err(|_| poisoned())?;
        if let Some(cached) = cached.as_ref()
            && cached.identity == identity
        {
            return Ok(cached.database.clone());
        }
        let database = ConcurrentDatabase::with_shared_owner(self.clone())?;
        *cached = Some(ConcurrentRuntime {
            identity,
            database: database.clone(),
        });
        Ok(database)
    }

    pub(crate) fn governor(&self) -> &crate::RuntimeGovernor {
        self.runtime_binding.governor()
    }

    pub(crate) fn sql_planning(&self) -> Result<Arc<crate::api::RuntimeSqlPlanningSnapshot>> {
        self.ensure_usable()?;
        Ok(self.metadata.read().map_err(|_| poisoned())?.clone())
    }

    pub(crate) fn view(&self) -> Result<Arc<PublishedConcurrentRead>> {
        let view = self.read_view()?;
        if view.needs_checkpoint_handoff()? {
            // Cached reads must not wait for a writer or group durability.
            // An idle owner can adopt a completed physical generation instead
            // of keeping the old checkpoint pinned until the next mutation.
            if let Some(mut database) = self.try_lock()? {
                view.adopt_checkpoint_handoff(&mut database)?;
                drop(database);
                return self.read_view();
            }
        }
        Ok(view)
    }

    pub(crate) fn finish_read<T>(&self, result: Result<T>) -> Result<T> {
        if result.is_ok() {
            self.ensure_usable()?;
            let view = self.published.read().map_err(|_| poisoned())?.clone();
            if let Some(view) = view {
                view.needs_checkpoint_handoff()?;
                view.snapshot.ensure_usable()?;
            }
        }
        result
    }

    fn ensure_usable(&self) -> Result<()> {
        if self.is_poisoned() {
            Err(poisoned())
        } else if self.user_transaction.load(Ordering::Acquire) {
            Err(HawDBError::Execution(
                "a user transaction is open on this database".into(),
            ))
        } else {
            Ok(())
        }
    }

    fn guard<'a>(
        &'a self,
        state: MutexGuard<'a, HawDBEmbedded>,
    ) -> Result<SharedDatabaseGuard<'a>> {
        self.ensure_usable()?;
        ensure_autocommit(&state)?;
        Ok(Box::new(DatabaseGuard(EmbeddedGuard {
            state,
            owner: self,
            refresh: true,
            dirty: false,
            retired: None,
        })))
    }
}

impl SharedDatabaseOwner for EmbeddedOwner {
    fn lock(&self) -> Result<SharedDatabaseGuard<'_>> {
        self.guard(self.state.lock().map_err(|_| poisoned())?)
    }

    fn try_lock(&self) -> Result<Option<SharedDatabaseGuard<'_>>> {
        match self.state.try_lock() {
            Ok(state) => self.guard(state).map(Some),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Poisoned(_)) => Err(poisoned()),
        }
    }

    fn is_poisoned(&self) -> bool {
        self.failed.load(Ordering::Acquire)
            || self.state.is_poisoned()
            || self.metadata.is_poisoned()
            || self.published.is_poisoned()
            || self.administration.is_poisoned()
    }

    fn read_view(&self) -> Result<Arc<PublishedConcurrentRead>> {
        self.ensure_usable()?;
        if let Some(view) = self.published.read().map_err(|_| poisoned())?.as_ref() {
            view.snapshot.ensure_usable()?;
            return Ok(Arc::clone(view));
        }
        let state = self.autocommit()?;
        if let Some(view) = self.published.read().map_err(|_| poisoned())?.as_ref() {
            view.snapshot.ensure_usable()?;
            return Ok(Arc::clone(view));
        }
        // Keep state -> publication lock order, and never retain the publication
        // lock across runtime admission/recovery callbacks during cold capture.
        let view = Arc::new(PublishedConcurrentRead::capture(state.database())?);
        // Deferred persistent opens have no branch template cache until capture
        // admits the runtime. Subsequent SQL preparation must use that cache.
        *self.metadata.write().map_err(|_| poisoned())? = Arc::new(view.sql_planning.clone());
        *self.published.write().map_err(|_| poisoned())? = Some(Arc::clone(&view));
        Ok(view)
    }

    fn idle_published_pin_id(&self) -> Result<Option<u64>> {
        let published = self.published.read().map_err(|_| poisoned())?;
        Ok(published
            .as_ref()
            .and_then(PublishedConcurrentRead::idle_pin_id))
    }

    fn retire_idle_published_view(&self) -> Result<()> {
        let retired = {
            let mut published = self.published.write().map_err(|_| poisoned())?;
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
        Ok(())
    }
}

pub(crate) struct EmbeddedGuard<'a> {
    // Field order releases the canonical mutex before retiring an old source.
    state: MutexGuard<'a, HawDBEmbedded>,
    owner: &'a EmbeddedOwner,
    refresh: bool,
    dirty: bool,
    retired: Option<Arc<PublishedConcurrentRead>>,
}

impl Deref for EmbeddedGuard<'_> {
    type Target = HawDBEmbedded;
    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

impl DerefMut for EmbeddedGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.dirty = true;
        &mut self.state
    }
}

impl Drop for EmbeddedGuard<'_> {
    fn drop(&mut self) {
        if !self.dirty {
            return;
        }
        if std::thread::panicking() {
            self.owner.failed.store(true, Ordering::Release);
            return;
        }
        if !self.refresh {
            // Administration can replace either the full embedded handle or
            // its database. Keep admission, storage and new retained work on
            // the stable governor also used by in-flight work and Tokio.
            self.state.bind_runtime(&self.owner.runtime_binding);
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            if !Arc::ptr_eq(self.state.elastic_v2_slot(), &self.owner.elastic_v2) {
                // Full handle replacement invalidates any prior V2 domain and
                // rebinds the replacement to the shared Tokio/owner slot.
                self.owner.elastic_v2.clear();
                self.state
                    .rebind_elastic_v2_slot(Arc::clone(&self.owner.elastic_v2));
            }
        }
        self.owner
            .user_transaction
            .store(self.state.transaction_active(), Ordering::Release);
        *self
            .owner
            .metadata
            .write()
            .unwrap_or_else(|error| error.into_inner()) =
            Arc::new(self.state.database().runtime_sql_planning_snapshot());
        let next = if self.refresh {
            match PublishedConcurrentRead::capture(self.state.database()) {
                Ok(view) => Some(Arc::new(view)),
                Err(_) => {
                    self.owner.failed.store(true, Ordering::Release);
                    return;
                }
            }
        } else {
            // Administrative callbacks can select an unopened branch. Invalidate
            // lazily instead of opening its runtime just to release this guard.
            None
        };
        let mut published = self
            .owner
            .published
            .write()
            .unwrap_or_else(|error| error.into_inner());
        self.retired = std::mem::replace(&mut *published, next);
    }
}

struct DatabaseGuard<'a>(EmbeddedGuard<'a>);
impl Deref for DatabaseGuard<'_> {
    type Target = Database;
    fn deref(&self) -> &Self::Target {
        self.0.database()
    }
}
impl DerefMut for DatabaseGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0.database_mut()
    }
}

fn poisoned() -> HawDBError {
    HawDBError::StorageIntegrity(
        "embedded database publication is poisoned; close and reopen".into(),
    )
}
