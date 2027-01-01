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

use std::ops::Range;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError, TryLockError};
use std::thread::{self, ThreadId};

use hawdb::{
    DatabaseConfig, DurabilityPolicy, EmbeddedDeploymentProfile, EmbeddedReadTransaction,
    HawDBEmbedded, HawDBEmbeddedOpenOptions, QueryCounters as EngineQueryCounters, QueryOutput,
    QueryRowRef, QueryRows, RuntimeGovernorConfig, SqlQueryRequest, SqlStatementResult,
    StorageUpgradePolicy, Value,
};
use pyo3::exceptions::{PyIndexError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDict, PyList, PySequenceMethods, PyString, PyTuple};

use crate::arrow_table;
use crate::errors::{format_embedded_error, format_hawdb_error, StorageError};
use crate::value::{
    parameter_sequence, py_dict_to_params, py_list_to_params, py_sequence_to_params, value_to_py,
};

/// An open HawDB database.
///
/// Follows the embedded-database idiom (`sqlite3`, `duckdb`): each
/// `execute` call runs one statement and commits on success. `execute`,
/// `execute_sql`, `explain`, `executemany`, `executemany_sql`, and statements
/// inside `transaction()` and `read_transaction()` pass the embedded facade's
/// query admission and result budgets, so statements keep HawDB's
/// bounded-resource behavior; a saturated runtime raises `AdmissionError`
/// before the statement runs.
///
/// `Database()` opens an empty in-memory database; `Database(path)` opens
/// a durable project directory.
///
/// Calls that can wait on the engine release the GIL while they wait:
/// opening, statements, `transaction()`, `commit`, `rollback`,
/// `read_transaction()`, checkpoints and `close`. Other Python threads keep
/// running while one thread waits, for example at an automatic checkpoint's
/// capacity fence (#2163). A handle stays bound to the thread that opened it;
/// calling it from another thread raises `RuntimeError` instead of panicking.
#[pyclass(module = "hawdb", name = "Database")]
pub struct Database {
    owner: ThreadId,
    open: AtomicBool,
    inner: Mutex<Option<HawDBEmbedded>>,
    path: Option<PathBuf>,
}

pub(crate) const DATABASE_CLOSED: &str = "database is closed";
const DATABASE_BUSY: &str = "database is already in use";
pub(crate) const TRANSACTION_CLOSED: &str = "transaction is closed";
pub(crate) const READ_TRANSACTION_CLOSED: &str = "read transaction is closed";
pub(crate) const READ_TRANSACTION_BUSY: &str = "read transaction is already in use";

pub(crate) fn check_thread_owner(owner: ThreadId, kind: &str) -> PyResult<()> {
    if thread::current().id() == owner {
        Ok(())
    } else {
        Err(PyRuntimeError::new_err(format!(
            "{kind} must be used from the thread that created it"
        )))
    }
}

pub(crate) fn lock_slot<T>(slot: &Mutex<Option<T>>) -> MutexGuard<'_, Option<T>> {
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

fn try_lock_slot<'a, T>(
    slot: &'a Mutex<Option<T>>,
    busy_message: &'static str,
) -> PyResult<MutexGuard<'a, Option<T>>> {
    match slot.try_lock() {
        Ok(guard) => Ok(guard),
        Err(TryLockError::Poisoned(error)) => Ok(error.into_inner()),
        Err(TryLockError::WouldBlock) => Err(PyRuntimeError::new_err(busy_message)),
    }
}

pub(crate) fn take_open_slot<T>(
    open: &AtomicBool,
    slot: &Mutex<Option<T>>,
    closed_message: &'static str,
    busy_message: &'static str,
) -> PyResult<T> {
    let mut guard = try_lock_slot(slot, busy_message)?;
    if !open.load(Ordering::Acquire) {
        return Err(PyRuntimeError::new_err(closed_message));
    }
    guard
        .take()
        .ok_or_else(|| PyRuntimeError::new_err(busy_message))
}

pub(crate) fn with_open_slot_detached<T: Send, R: Send>(
    py: Python<'_>,
    open: &AtomicBool,
    slot: &Mutex<Option<T>>,
    closed_message: &'static str,
    busy_message: &'static str,
    f: impl FnOnce(&mut T) -> R + Send,
) -> PyResult<R> {
    let mut inner = take_open_slot(open, slot, closed_message, busy_message)?;
    let (result, inner) = py.detach(move || {
        let result = catch_unwind(AssertUnwindSafe(|| f(&mut inner)));
        (result, inner)
    });
    // Restore `inner` even if `f` panicked so `close()` and `Drop` still release it.
    *lock_slot(slot) = Some(inner);
    match result {
        Ok(value) => Ok(value),
        Err(payload) => resume_unwind(payload),
    }
}

pub(crate) fn close_slot<T: Send>(
    py: Python<'_>,
    open: &AtomicBool,
    slot: &Mutex<Option<T>>,
    busy_message: &'static str,
) -> PyResult<()> {
    let inner = {
        let mut guard = try_lock_slot(slot, busy_message)?;
        if !open.load(Ordering::Acquire) {
            return Ok(());
        }
        let inner = guard
            .take()
            .ok_or_else(|| PyRuntimeError::new_err(busy_message))?;
        open.store(false, Ordering::Release);
        inner
    };
    py.detach(move || drop(inner));
    Ok(())
}

impl Database {
    #[allow(clippy::too_many_arguments)]
    fn open_impl(
        py: Python<'_>,
        path: Option<PathBuf>,
        read_only: bool,
        max_read_result_rows: Option<usize>,
        max_read_result_payload_bytes: Option<usize>,
        namespace_durability_anchor: Option<PathBuf>,
        release_mapped_pages_after_search: bool,
        storage_upgrade_policy: Option<String>,
        upgrade_backup_dir: Option<PathBuf>,
    ) -> PyResult<Self> {
        hawdb_binding_zstd::install();
        let upgrade_policy =
            parse_storage_upgrade_policy(storage_upgrade_policy.as_deref(), upgrade_backup_dir)?;
        let with_open_options = |mut config: DatabaseConfig| {
            config.namespace_durability_anchor = namespace_durability_anchor.clone();
            config.release_mapped_pages_after_search = release_mapped_pages_after_search;
            config.storage_upgrade_policy = upgrade_policy.clone();
            if let Some(rows) = max_read_result_rows {
                config.max_read_result_rows = Some(rows);
            }
            if let Some(bytes) = max_read_result_payload_bytes {
                config.max_read_result_payload_bytes = Some(bytes);
            }
            config
        };
        let Some(path) = path else {
            if read_only {
                return Err(PyValueError::new_err("read_only requires a database path"));
            }
            if namespace_durability_anchor.is_some() {
                return Err(PyValueError::new_err(
                    "namespace_durability_anchor requires a database path",
                ));
            }
            if !matches!(upgrade_policy, StorageUpgradePolicy::Upgrade) {
                return Err(PyValueError::new_err(
                    "storage_upgrade_policy requires a database path",
                ));
            }
            let config = with_open_options(DatabaseConfig::default());
            let governor = runtime_governor_config(&config);
            return Ok(Self {
                owner: thread::current().id(),
                open: AtomicBool::new(true),
                inner: Mutex::new(Some(py.detach(|| {
                    HawDBEmbedded::open_in_memory_with_runtime_governor_config(
                        config,
                        Some(governor),
                    )
                }))),
                path: None,
            });
        };
        let path = prepare_database_path(&path, read_only)?;
        let options = if read_only {
            let config = with_open_options(DatabaseConfig {
                read_only: true,
                recovery_mode: hawdb::RecoveryMode::Strict,
                ..Default::default()
            });
            HawDBEmbeddedOpenOptions {
                path: path.clone(),
                durability: DurabilityPolicy::default(),
                deployment_profile: EmbeddedDeploymentProfile::SharedHost,
                storage_device: None,
                storage_io: None,
                resource_snapshot: None,
                runtime_governor_config: Some(runtime_governor_config(&config)),
                config,
            }
        } else {
            let options = HawDBEmbeddedOpenOptions::new(path.clone());
            let config = with_open_options(options.config);
            HawDBEmbeddedOpenOptions {
                runtime_governor_config: Some(runtime_governor_config(&config)),
                config,
                ..options
            }
        };
        // Opening takes the project's file locks, reads its metadata and
        // finishes pending branch creations; branch recovery itself is
        // deferred to the first statement or transaction.
        let inner = py.detach(move || HawDBEmbedded::open_with_options(options));
        match inner {
            Ok(inner) => Ok(Self {
                owner: thread::current().id(),
                open: AtomicBool::new(true),
                inner: Mutex::new(Some(inner)),
                path: Some(path),
            }),
            Err(error) => Err(format_hawdb_error(&error)),
        }
    }

    pub(crate) fn check_owner(&self) -> PyResult<()> {
        check_thread_owner(self.owner, "Database")
    }

    pub(crate) fn ensure_open(&self) -> PyResult<()> {
        if self.open.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(PyRuntimeError::new_err(DATABASE_CLOSED))
        }
    }

    pub(crate) fn take_embedded(&self) -> PyResult<HawDBEmbedded> {
        take_open_slot(&self.open, &self.inner, DATABASE_CLOSED, DATABASE_BUSY)
    }

    pub(crate) fn restore_embedded(&self, embedded: HawDBEmbedded) {
        *lock_slot(&self.inner) = Some(embedded);
    }

    pub(crate) fn with_embedded_detached<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut HawDBEmbedded) -> R + Send,
    ) -> PyResult<R> {
        with_open_slot_detached(
            py,
            &self.open,
            &self.inner,
            DATABASE_CLOSED,
            DATABASE_BUSY,
            f,
        )
    }

    fn execute_batch(
        slf: Py<Self>,
        py: Python<'_>,
        rows: &Bound<'_, PyAny>,
        execute: impl FnOnce(&Transaction) -> PyResult<()>,
    ) -> PyResult<()> {
        {
            let database = slf.borrow(py);
            database.check_owner()?;
            database.ensure_open()?;
        }
        if parameter_sequence(rows)?.is_empty()? {
            return Ok(());
        }
        let transaction = Self::transaction(slf, py)?;
        execute(&transaction)?;
        transaction.commit(py)?;
        Ok(())
    }
}

pub(crate) fn prepare_database_path(path: &Path, read_only: bool) -> PyResult<PathBuf> {
    if path.as_os_str().is_empty() {
        return Err(PyValueError::new_err(
            "database path is empty; pass no path for an in-memory database",
        ));
    }
    if path == Path::new(":memory:") {
        return Err(PyValueError::new_err(
            "\":memory:\" is not supported; pass no path for an in-memory database",
        ));
    }
    // Keep the handle's path reusable after chdir without resolving symlinks.
    let path = std::path::absolute(path).map_err(|error| {
        StorageError::new_err(format!(
            "cannot resolve database path {}: {error}",
            path.display()
        ))
    })?;
    match path.metadata() {
        Ok(metadata) if !metadata.is_dir() => {
            return Err(StorageError::new_err(format!(
                "database path is not a directory: {}",
                path.display()
            )));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // Windows can report NotFound when an ancestor is a regular file.
            // Existence alone does not establish that the parent is a directory.
            if let Some(parent) = path.parent() {
                match parent.metadata() {
                    Ok(metadata) if !metadata.is_dir() => {
                        return Err(StorageError::new_err(format!(
                            "parent of database path {} is not a directory: {}",
                            path.display(),
                            parent.display()
                        )));
                    }
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                        return Err(StorageError::new_err(format!(
                            "cannot inspect parent of database path {}: {error}",
                            path.display()
                        )));
                    }
                    Err(_) if !read_only => {
                        return Err(StorageError::new_err(format!(
                            "parent directory does not exist: {}",
                            parent.display()
                        )));
                    }
                    _ => {}
                }
            }
        }
        Err(error) => {
            return Err(StorageError::new_err(format!(
                "cannot inspect database path {}: {error}",
                path.display()
            )));
        }
        Ok(_) => {}
    }
    Ok(path)
}

/// The handle's runtime governor, whose per-statement result budget is the
/// database's read payload ceiling (`max_read_result_payload_bytes`, 64 MiB by
/// default) instead of the profile's 16 MiB, as for an `EmbeddedStore`.
/// Admitted statements reserve that budget at admission, so SQL keeps the
/// ceiling it had before it was admitted.
///
/// Python's `max_read_result_payload_bytes=None` keeps the engine default
/// (`Some(64 MiB)`) and never reaches this function as `None`. A
/// `DatabaseConfig` whose ceiling is `None` would mean no payload ceiling on
/// the raw path; here the governor would keep the profile's 16 MiB result
/// budget, so admitted statements would be capped at 16 MiB.
fn runtime_governor_config(config: &DatabaseConfig) -> RuntimeGovernorConfig {
    let mut governor = RuntimeGovernorConfig::shared_host();
    if let Some(bytes) = config.max_read_result_payload_bytes {
        governor.result_budget_bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    }
    governor
}

pub(crate) fn parse_storage_upgrade_policy(
    policy: Option<&str>,
    backup_dir: Option<PathBuf>,
) -> PyResult<StorageUpgradePolicy> {
    match policy.unwrap_or("upgrade") {
        "upgrade" => {
            if backup_dir.is_some() {
                return Err(PyValueError::new_err(
                    "upgrade_backup_dir is only valid when storage_upgrade_policy='backup_then_upgrade'",
                ));
            }
            Ok(StorageUpgradePolicy::Upgrade)
        }
        "refuse" => {
            if backup_dir.is_some() {
                return Err(PyValueError::new_err(
                    "upgrade_backup_dir is only valid when storage_upgrade_policy='backup_then_upgrade'",
                ));
            }
            Ok(StorageUpgradePolicy::Refuse)
        }
        "backup_then_upgrade" => {
            let Some(backup_dir) = backup_dir else {
                return Err(PyValueError::new_err(
                    "storage_upgrade_policy='backup_then_upgrade' requires upgrade_backup_dir",
                ));
            };
            if backup_dir.as_os_str().is_empty() {
                return Err(PyValueError::new_err("upgrade_backup_dir must not be empty"));
            }
            Ok(StorageUpgradePolicy::BackupThenUpgrade { backup_dir })
        }
        other => Err(PyValueError::new_err(format!(
            "unknown storage_upgrade_policy {other:?}; expected 'upgrade', 'refuse', or 'backup_then_upgrade'"
        ))),
    }
}

#[pymethods]
impl Database {
    #[new]
    #[pyo3(signature = (path = None, read_only = false, *, max_read_result_rows = None, max_read_result_payload_bytes = None, namespace_durability_anchor = None, release_mapped_pages_after_search = false, storage_upgrade_policy = None, upgrade_backup_dir = None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        path: Option<PathBuf>,
        read_only: bool,
        max_read_result_rows: Option<usize>,
        max_read_result_payload_bytes: Option<usize>,
        namespace_durability_anchor: Option<PathBuf>,
        release_mapped_pages_after_search: bool,
        storage_upgrade_policy: Option<String>,
        upgrade_backup_dir: Option<PathBuf>,
    ) -> PyResult<Self> {
        Self::open_impl(
            py,
            path,
            read_only,
            max_read_result_rows,
            max_read_result_payload_bytes,
            namespace_durability_anchor,
            release_mapped_pages_after_search,
            storage_upgrade_policy,
            upgrade_backup_dir,
        )
    }

    /// Absolute project path this database is bound to, without resolving
    /// symlinks, or None for an in-memory database.
    #[getter]
    fn path(&self) -> PyResult<Option<String>> {
        self.check_owner()?;
        Ok(self.path.as_ref().map(|path| path.display().to_string()))
    }

    /// Whether the database still has a live handle.
    #[getter]
    fn is_open(&self) -> PyResult<bool> {
        self.check_owner()?;
        Ok(self.open.load(Ordering::Acquire))
    }

    /// Runs one Cypher statement and returns the materialized result.
    ///
    /// `params` is an optional dict of `$name` parameters; values may be
    /// None/bool/int/float/str/bytes/uuid.UUID/list/tuple/dict.
    #[pyo3(signature = (cypher, params = None))]
    pub(crate) fn execute(
        &self,
        py: Python<'_>,
        cypher: &str,
        params: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<QueryResult> {
        self.check_owner()?;
        #[cfg(feature = "boundary-profiling")]
        let conversion =
            crate::boundary_profile::PhaseTimer::start(crate::boundary_profile::Phase::Parameters);
        let params = match params {
            Some(dict) => py_dict_to_params(dict)?,
            None => Default::default(),
        };
        #[cfg(feature = "boundary-profiling")]
        drop(conversion);
        #[cfg(feature = "boundary-profiling")]
        let engine =
            crate::boundary_profile::PhaseTimer::start(crate::boundary_profile::Phase::Engine);
        let output = self
            .with_embedded_detached(py, |database| {
                database.query_with_params_admitted(cypher, &params)
            })?
            .map_err(|error| format_embedded_error(&error))?;
        #[cfg(feature = "boundary-profiling")]
        drop(engine);
        Ok(QueryResult::from_output(output))
    }

    /// Returns the physical Cypher plan without executing the statement.
    /// Admitted like `execute`: a saturated runtime raises `AdmissionError`.
    #[pyo3(signature = (cypher, params = None))]
    fn explain(
        &self,
        py: Python<'_>,
        cypher: &str,
        params: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<String> {
        self.check_owner()?;
        let params = params
            .map(py_dict_to_params)
            .transpose()?
            .unwrap_or_default();
        let result = self.with_embedded_detached(py, |database| {
            if database.transaction_active() {
                return None;
            }
            Some(
                database
                    .explain_query_with_params_admitted(cypher, &params)
                    .map(|output| output.physical_plan.explain(0)),
            )
        })?;
        let Some(result) = result else {
            return Err(PyRuntimeError::new_err(
                "a transaction is open on this database",
            ));
        };
        result.map_err(|error| format_embedded_error(&error))
    }

    /// Experimental retained numeric query; unsupported shapes refuse without
    /// an owned-result fallback. Parameter conversion remains input work.
    #[pyo3(signature = (cypher, params = None, *, options = None))]
    fn execute_retained(
        &self,
        py: Python<'_>,
        cypher: &str,
        params: Option<&Bound<'_, PyDict>>,
        options: Option<PyRef<'_, crate::retained::RetainedOptions>>,
    ) -> PyResult<crate::retained::RetainedCursor> {
        self.check_owner()?;
        let options = match options {
            Some(options) => options.inner,
            None => crate::retained::options(py, None, None, None, false, false)?,
        };
        let params = params
            .map(py_dict_to_params)
            .transpose()?
            .unwrap_or_default();
        let module = py.import("hawdb._hawdb")?.into_any().unbind();
        let cursor = self
            .with_embedded_detached(py, |database| {
                database.query_with_params_retained(cypher, &params, options)
            })?
            .map_err(|error| crate::retained::error(py, &error))?;
        Ok(crate::retained::RetainedCursor::new(cursor, module))
    }

    /// Indexed complete-node views; recursive payload stays in native owners.
    #[pyo3(signature = (cypher, params = None, *, options = None))]
    fn execute_retained_node(
        &self,
        py: Python<'_>,
        cypher: &str,
        params: Option<&Bound<'_, PyDict>>,
        options: Option<PyRef<'_, crate::retained::RetainedOptions>>,
    ) -> PyResult<crate::retained::node::RetainedNodeCursor> {
        self.check_owner()?;
        let options = options.map_or_else(
            || crate::retained::options(py, None, None, None, true, false),
            |options| Ok(options.inner),
        )?;
        let options = crate::retained::node::node_options(py, options)?;
        let params = params
            .map(py_dict_to_params)
            .transpose()?
            .unwrap_or_default();
        let module = py.import("hawdb._hawdb")?.into_any().unbind();
        let cursor = self
            .with_embedded_detached(py, |database| {
                database.query_with_params_retained_node(cypher, &params, options)
            })?
            .map_err(|source| crate::retained::error(py, &source))?;
        Ok(crate::retained::node::RetainedNodeCursor::new(
            cursor, module,
        ))
    }

    /// Explicit resource observation; interpreter/application RSS is separate.
    fn retained_snapshot_copy<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        self.check_owner()?;
        let snapshot = {
            let guard = try_lock_slot(&self.inner, DATABASE_BUSY)?;
            if !self.open.load(Ordering::Acquire) {
                return Err(PyRuntimeError::new_err(DATABASE_CLOSED));
            }
            let database = guard
                .as_ref()
                .ok_or_else(|| PyRuntimeError::new_err(DATABASE_BUSY))?;
            database.database().retained_result_snapshot()
        };
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };
        let result = PyDict::new(py);
        result.set_item("budget_bytes", snapshot.budget_bytes)?;
        result.set_item("handle_limit", snapshot.handle_limit)?;
        result.set_item("retained_bytes", snapshot.retained_bytes)?;
        result.set_item("peak_retained_bytes", snapshot.peak_retained_bytes)?;
        result.set_item("buffer_owners", snapshot.buffer_owners)?;
        result.set_item("view_handles", snapshot.view_handles)?;
        result.set_item("peak_view_handles", snapshot.peak_view_handles)?;
        result.set_item("backpressure_events", snapshot.backpressure_events)?;
        Ok(Some(result))
    }

    /// Runs one SQL statement and returns the materialized result.
    ///
    /// `params` is an optional list of positional parameters with the same
    /// supported value types as `execute`. For an INSERT, UPDATE or DELETE
    /// on a RowPage table, `affected_rows` of the result is the committed
    /// row count. Admitted like `execute`: a saturated runtime raises
    /// `AdmissionError` (`retryable` for a transient shortage) and runs
    /// nothing.
    #[pyo3(signature = (sql, params = None))]
    pub(crate) fn execute_sql(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyList>>,
    ) -> PyResult<QueryResult> {
        self.check_owner()?;
        #[cfg(feature = "boundary-profiling")]
        let conversion =
            crate::boundary_profile::PhaseTimer::start(crate::boundary_profile::Phase::Parameters);
        let values = match params {
            Some(list) => py_list_to_params(list)?,
            None => Vec::new(),
        };
        #[cfg(feature = "boundary-profiling")]
        drop(conversion);
        #[cfg(feature = "boundary-profiling")]
        let engine =
            crate::boundary_profile::PhaseTimer::start(crate::boundary_profile::Phase::Engine);
        let result = self.with_embedded_detached(py, |database| {
            if database.transaction_active() {
                return None;
            }
            Some(database.query_sql_request_admitted_with_result(
                SqlQueryRequest::new(sql).with_params(&values),
            ))
        })?;
        let Some(result) = result else {
            return Err(PyRuntimeError::new_err(
                "a transaction is open on this database",
            ));
        };
        let result = result.map_err(|error| format_embedded_error(&error))?;
        #[cfg(feature = "boundary-profiling")]
        drop(engine);
        Ok(QueryResult::from_sql_result(result))
    }

    /// Runs one Cypher statement for each parameter dict in one transaction.
    /// Returns None; an empty sequence opens no transaction.
    fn executemany(
        slf: Py<Self>,
        py: Python<'_>,
        cypher: &str,
        rows: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        Self::execute_batch(slf, py, rows, |transaction| {
            transaction.executemany(py, cypher, rows)
        })
    }

    /// Runs one SQL statement for each positional parameter sequence in one transaction.
    /// Returns None; an empty sequence opens no transaction.
    fn executemany_sql(
        slf: Py<Self>,
        py: Python<'_>,
        sql: &str,
        rows: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        Self::execute_batch(slf, py, rows, |transaction| {
            transaction.executemany_sql(py, sql, rows)
        })
    }

    /// Begins an explicit multi-statement transaction.
    ///
    /// `with db.transaction() as tx:` runs `tx.execute`/`tx.execute_sql`
    /// inside one transaction: leaving the block without an exception
    /// commits, an exception rolls back and re-raises. Nested calls on the
    /// same database fail while a transaction is open.
    fn transaction(slf: Py<Self>, py: Python<'_>) -> PyResult<Transaction> {
        let owner = {
            let database = slf.borrow(py);
            database.check_owner()?;
            database
                .with_embedded_detached(py, |embedded| embedded.begin_transaction())?
                .map_err(|error| format_hawdb_error(&error))?;
            database.owner
        };
        Ok(Transaction {
            db: slf,
            owner,
            active: AtomicBool::new(true),
        })
    }

    /// Pins the current committed state for a stable read scope.
    ///
    /// `with db.read_transaction() as tx:` runs `tx.execute`/`tx.execute_sql`
    /// against one snapshot; write statements raise the engine's
    /// read-transaction error.
    fn read_transaction(&self, py: Python<'_>) -> PyResult<ReadTransaction> {
        self.check_owner()?;
        let inner = self
            .with_embedded_detached(py, |database| database.begin_read_transaction_admitted())?
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(ReadTransaction {
            owner: self.owner,
            open: AtomicBool::new(true),
            inner: Mutex::new(Some(inner)),
        })
    }

    /// Publishes a checkpoint of the committed state and blocks until it is
    /// durable. An in-memory database has nothing to publish.
    ///
    /// Fails while a transaction is open on this database, and on a read-only
    /// database. Like the engine call, it passes no query admission.
    fn checkpoint(&self, py: Python<'_>) -> PyResult<()> {
        self.check_owner()?;
        let result = self.with_embedded_detached(py, |database| {
            if database.transaction_active() {
                return None;
            }
            Some(database.database_mut().checkpoint())
        })?;
        let Some(result) = result else {
            return Err(PyRuntimeError::new_err(
                "a transaction is open on this database",
            ));
        };
        result.map_err(|error| format_hawdb_error(&error))
    }

    /// Publishes a pending relational schema checkpoint now and returns
    /// whether one ran. DDL that only changes empty tables (such as `CREATE
    /// TABLE`) leaves it pending; otherwise the first commit that writes a
    /// row to such a table runs it. Returns `False` when nothing is pending.
    ///
    /// Fails like `checkpoint` while a transaction is open and on a read-only
    /// database with a pending schema checkpoint.
    fn settle_pending_schema_checkpoints(&self, py: Python<'_>) -> PyResult<bool> {
        self.check_owner()?;
        let result = self.with_embedded_detached(py, |database| {
            if database.transaction_active() {
                return None;
            }
            Some(database.database_mut().settle_pending_schema_checkpoints())
        })?;
        let Some(result) = result else {
            return Err(PyRuntimeError::new_err(
                "a transaction is open on this database",
            ));
        };
        result.map_err(|error| format_hawdb_error(&error))
    }

    /// Creates and registers a persistent vector index over a SQL `VECTOR(n)`
    /// column (`column=...`) or a graph node property (`property=...`).
    #[pyo3(signature = (name, directory, *, table, column = None, property = None, distance = "cosine", backend = "diskann", max_idle_commits = 100, memory_bytes = None, max_documents = None, max_generation_bytes = None, max_degree = 32, build_beam = 128, alpha_milli = 1200, bit_width = 4, segment_rows = 1024, transform_seed = 0))]
    #[allow(clippy::too_many_arguments)]
    fn create_vector_index(
        &self,
        py: Python<'_>,
        name: &str,
        directory: PathBuf,
        table: &str,
        column: Option<String>,
        property: Option<String>,
        distance: &str,
        backend: &str,
        max_idle_commits: u64,
        memory_bytes: Option<usize>,
        max_documents: Option<usize>,
        max_generation_bytes: Option<u64>,
        max_degree: u32,
        build_beam: u32,
        alpha_milli: u32,
        bit_width: u8,
        segment_rows: u32,
        transform_seed: u64,
    ) -> PyResult<crate::retrieval::VectorIndex> {
        crate::retrieval::create_vector_index(
            self,
            py,
            name,
            directory,
            table,
            column,
            property,
            distance,
            backend,
            max_idle_commits,
            memory_bytes,
            max_documents,
            max_generation_bytes,
            max_degree,
            build_beam,
            alpha_milli,
            bit_width,
            segment_rows,
            transform_seed,
        )
    }

    /// Reopens a previously registered persistent vector index.
    #[pyo3(signature = (name, directory, *, memory_bytes = None))]
    fn open_vector_index(
        &self,
        py: Python<'_>,
        name: &str,
        directory: PathBuf,
        memory_bytes: Option<u64>,
    ) -> PyResult<crate::retrieval::VectorIndex> {
        crate::retrieval::open_vector_index(self, py, name, directory, memory_bytes)
    }

    /// Returns registry status for a registered vector index consumer.
    #[pyo3(signature = (name))]
    fn vector_index_status<'py>(
        &self,
        py: Python<'py>,
        name: &str,
    ) -> PyResult<Bound<'py, PyDict>> {
        crate::retrieval::vector_index_status(self, py, name)
    }

    /// Unregisters a vector index consumer from the database registry.
    #[pyo3(signature = (name))]
    fn unregister_vector_index(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        crate::retrieval::unregister_vector_index(self, py, name)
    }

    /// Incrementally catches up a vector index to the current commit epoch.
    #[pyo3(signature = (index, *, distance = None, backend = None, memory_bytes = None, max_documents = None, max_generation_bytes = None, max_degree = None, build_beam = None, alpha_milli = None, bit_width = None, segment_rows = None, transform_seed = None))]
    #[allow(clippy::too_many_arguments)]
    fn catch_up_vector_index<'py>(
        &self,
        py: Python<'py>,
        index: &crate::retrieval::VectorIndex,
        distance: Option<&str>,
        backend: Option<&str>,
        memory_bytes: Option<usize>,
        max_documents: Option<usize>,
        max_generation_bytes: Option<u64>,
        max_degree: Option<u32>,
        build_beam: Option<u32>,
        alpha_milli: Option<u32>,
        bit_width: Option<u8>,
        segment_rows: Option<u32>,
        transform_seed: Option<u64>,
    ) -> PyResult<Bound<'py, PyDict>> {
        crate::retrieval::catch_up_vector_index(
            self,
            py,
            index,
            distance,
            backend,
            memory_bytes,
            max_documents,
            max_generation_bytes,
            max_degree,
            build_beam,
            alpha_milli,
            bit_width,
            segment_rows,
            transform_seed,
        )
    }

    /// Rebuilds a vector index from the current canonical snapshot.
    #[pyo3(signature = (index, *, distance = None, backend = None, memory_bytes = None, max_documents = None, max_generation_bytes = None, max_degree = None, build_beam = None, alpha_milli = None, bit_width = None, segment_rows = None, transform_seed = None))]
    #[allow(clippy::too_many_arguments)]
    fn rebuild_vector_index(
        &self,
        py: Python<'_>,
        index: &crate::retrieval::VectorIndex,
        distance: Option<&str>,
        backend: Option<&str>,
        memory_bytes: Option<usize>,
        max_documents: Option<usize>,
        max_generation_bytes: Option<u64>,
        max_degree: Option<u32>,
        build_beam: Option<u32>,
        alpha_milli: Option<u32>,
        bit_width: Option<u8>,
        segment_rows: Option<u32>,
        transform_seed: Option<u64>,
    ) -> PyResult<()> {
        crate::retrieval::rebuild_vector_index(
            self,
            py,
            index,
            distance,
            backend,
            memory_bytes,
            max_documents,
            max_generation_bytes,
            max_degree,
            build_beam,
            alpha_milli,
            bit_width,
            segment_rows,
            transform_seed,
        )
    }

    /// Searches a bound vector index for approximate nearest neighbors.
    #[pyo3(signature = (index, embedding, *, top_k = 10, candidates = 64, permit_memory_bytes = 67_108_864, permit_result_bytes = 1_048_576))]
    #[allow(clippy::too_many_arguments)]
    fn vector_search<'py>(
        &self,
        py: Python<'py>,
        index: &crate::retrieval::VectorIndex,
        embedding: Vec<f32>,
        top_k: usize,
        candidates: usize,
        permit_memory_bytes: u64,
        permit_result_bytes: u64,
    ) -> PyResult<Bound<'py, PyList>> {
        crate::retrieval::vector_search(
            self,
            py,
            index,
            embedding,
            top_k,
            candidates,
            permit_memory_bytes,
            permit_result_bytes,
        )
    }

    /// Runs a Cypher query containing `CALL vector_index_search(...)` against
    /// a bound node-property vector index.
    #[pyo3(signature = (index, cypher, params = None, *, permit_memory_bytes = 67_108_864, permit_result_bytes = 1_048_576, index_working_bytes = 16_777_216, index_result_bytes = 262_144))]
    #[allow(clippy::too_many_arguments)]
    fn query_vector_index<'py>(
        &self,
        py: Python<'py>,
        index: &crate::retrieval::VectorIndex,
        cypher: &str,
        params: Option<&Bound<'py, PyDict>>,
        permit_memory_bytes: u64,
        permit_result_bytes: u64,
        index_working_bytes: usize,
        index_result_bytes: usize,
    ) -> PyResult<Bound<'py, PyList>> {
        crate::retrieval::query_vector_index(
            self,
            py,
            index,
            cypher,
            params,
            permit_memory_bytes,
            permit_result_bytes,
            index_working_bytes,
            index_result_bytes,
        )
    }

    /// Runs a SQL query containing `vector_index_search(...)` against a bound
    /// SQL-column vector index.
    #[pyo3(signature = (index, sql, params = None, *, permit_memory_bytes = 67_108_864, permit_result_bytes = 1_048_576, index_working_bytes = 16_777_216, index_result_bytes = 262_144))]
    #[allow(clippy::too_many_arguments)]
    fn query_vector_index_sql<'py>(
        &self,
        py: Python<'py>,
        index: &crate::retrieval::VectorIndex,
        sql: &str,
        params: Option<&Bound<'py, PyList>>,
        permit_memory_bytes: u64,
        permit_result_bytes: u64,
        index_working_bytes: usize,
        index_result_bytes: usize,
    ) -> PyResult<Bound<'py, PyList>> {
        crate::retrieval::query_vector_index_sql(
            self,
            py,
            index,
            sql,
            params,
            permit_memory_bytes,
            permit_result_bytes,
            index_working_bytes,
            index_result_bytes,
        )
    }

    /// Builds an in-memory `SearchProjection` over canonical graph nodes.
    #[pyo3(signature = (*, max_rows = None))]
    fn build_search_projection(
        &self,
        py: Python<'_>,
        max_rows: Option<usize>,
    ) -> PyResult<crate::retrieval::SearchProjection> {
        crate::retrieval::build_search_projection(self, py, max_rows)
    }

    /// Rebuilds an existing `SearchProjection` from the current graph state.
    #[pyo3(signature = (projection, *, max_rows = None))]
    fn rebuild_search_projection<'py>(
        &self,
        py: Python<'py>,
        projection: &crate::retrieval::SearchProjection,
        max_rows: Option<usize>,
    ) -> PyResult<Bound<'py, PyDict>> {
        crate::retrieval::rebuild_search_projection(self, py, projection, max_rows)
    }

    /// Runs a BM25 full-text search over the database's canonical nodes.
    #[pyo3(signature = (query_text, *, limit = 10, offset = 0, metadata_filters = None))]
    fn fulltext_search<'py>(
        &self,
        py: Python<'py>,
        query_text: &str,
        limit: usize,
        offset: usize,
        metadata_filters: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyList>> {
        crate::retrieval::fulltext_search(self, py, query_text, limit, offset, metadata_filters)
    }

    /// Runs a full-text, vector, or hybrid RRF search over canonical nodes.
    #[pyo3(signature = (query_text = "", query_embedding = None, *, mode = "hybrid", limit = 10, offset = 0, rank_window = None, vector_weight = 1.0, text_weight = 1.0, metadata_filters = None))]
    #[allow(clippy::too_many_arguments)]
    fn hybrid_search<'py>(
        &self,
        py: Python<'py>,
        query_text: &str,
        query_embedding: Option<Vec<f32>>,
        mode: &str,
        limit: usize,
        offset: usize,
        rank_window: Option<usize>,
        vector_weight: f64,
        text_weight: f64,
        metadata_filters: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        crate::retrieval::hybrid_search(
            self,
            py,
            query_text,
            query_embedding,
            mode,
            limit,
            offset,
            rank_window,
            vector_weight,
            text_weight,
            metadata_filters,
        )
    }

    /// Convenience wrapper over `SearchIndex` BM25 + vector RRF hybrid search.
    ///
    /// Note: Rust `hawdb` does not define a separate `Database::retrieve_knowledge`
    /// method; this delegates to `SearchIndex::try_search_with_options`, selecting
    /// `"hybrid"` when both text and embedding are provided, `"text"` when only
    /// text is provided, and `"vector"` when only an embedding is provided.
    #[pyo3(signature = (query_text = "", query_embedding = None, *, limit = 10, offset = 0, rank_window = None, vector_weight = 1.0, text_weight = 1.0, metadata_filters = None))]
    #[allow(clippy::too_many_arguments)]
    fn retrieve_knowledge<'py>(
        &self,
        py: Python<'py>,
        query_text: &str,
        query_embedding: Option<Vec<f32>>,
        limit: usize,
        offset: usize,
        rank_window: Option<usize>,
        vector_weight: f64,
        text_weight: f64,
        metadata_filters: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        crate::retrieval::retrieve_knowledge(
            self,
            py,
            query_text,
            query_embedding,
            limit,
            offset,
            rank_window,
            vector_weight,
            text_weight,
            metadata_filters,
        )
    }

    /// Closes the database handle. Safe to call more than once.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.check_owner()?;
        // Closing stops the background checkpoint owner, which can wait for
        // its current unit of work.
        close_slot(py, &self.open, &self.inner, DATABASE_BUSY)
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        slf.borrow(py).check_owner()?;
        Ok(slf)
    }

    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: &Bound<'_, pyo3::types::PyAny>,
        _exc_value: &Bound<'_, pyo3::types::PyAny>,
        _traceback: &Bound<'_, pyo3::types::PyAny>,
    ) -> PyResult<bool> {
        self.close(py)?;
        Ok(false)
    }

    fn __repr__(&self) -> String {
        let state = if self.open.load(Ordering::Acquire) {
            "open"
        } else {
            "closed"
        };
        match &self.path {
            Some(path) => format!("hawdb.Database({:?}, {})", path.display(), state),
            None => format!("hawdb.Database(<in-memory>, {})", state),
        }
    }
}

/// Rows of one statement result.
///
/// The engine's result is materialized when the query returns, and fetching
/// never touches the engine again. Rows become Python objects only as they
/// are fetched: each fetch builds new dicts (or tuples) that the caller owns,
/// so the result never keeps a Python copy of a row it has handed out.
/// `to_arrow()`, `to_pandas()` and `to_polars()` convert every row at once,
/// without moving the fetch cursor.
#[pyclass(module = "hawdb", name = "QueryResult")]
pub struct QueryResult {
    /// The engine's rows, moved out of its `QueryOutput` without a copy.
    /// They stay alive, and keep their result-memory charge, until the
    /// result is dropped; fetches convert from them.
    rows: QueryRows,
    cursor: usize,
    affected_rows: Option<usize>,
    counters: EngineQueryCounters,
    /// Lazily interned Python column keys shared across every dict fetch and
    /// `fetchone()`/`__next__()` call on this result.
    column_keys: PyOnceLock<Vec<Py<PyString>>>,
}

impl QueryResult {
    pub(crate) fn from_output(output: QueryOutput) -> Self {
        Self {
            rows: output.rows,
            cursor: 0,
            affected_rows: None,
            counters: output.counters,
            column_keys: PyOnceLock::new(),
        }
    }

    /// Converts a SQL statement result, keeping its RowPage mutation count.
    pub(crate) fn from_sql_result(result: SqlStatementResult) -> Self {
        Self {
            affected_rows: result.mutation.map(|mutation| mutation.affected_rows),
            ..Self::from_output(result.output)
        }
    }

    fn column_keys(&self, py: Python<'_>) -> &[Py<PyString>] {
        self.column_keys.get_or_init(py, || {
            self.rows
                .schema()
                .columns()
                .iter()
                .map(|name| PyString::intern(py, name).unbind())
                .collect()
        })
    }

    fn row_to_dict<'py>(
        py: Python<'py>,
        keys: &[Py<PyString>],
        row: QueryRowRef<'_>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let dict = PyDict::new(py);
        for (name, value) in keys.iter().zip(row.values()) {
            dict.set_item(name.bind(py), value_to_py(py, value)?)?;
        }
        Ok(dict)
    }

    fn dicts<'py>(
        &self,
        py: Python<'py>,
        range: Range<usize>,
    ) -> PyResult<Vec<Bound<'py, PyDict>>> {
        #[cfg(feature = "boundary-profiling")]
        let _conversion =
            crate::boundary_profile::PhaseTimer::start(crate::boundary_profile::Phase::Results);
        if range.is_empty() {
            return Ok(Vec::new());
        }
        let keys = self.column_keys(py);
        let mut out = Vec::with_capacity(range.len());
        for index in range {
            let row = self.rows.row(index).expect("row ordinal is in range");
            out.push(Self::row_to_dict(py, keys, row)?);
        }
        Ok(out)
    }

    fn tuples<'py>(
        &self,
        py: Python<'py>,
        range: Range<usize>,
    ) -> PyResult<Vec<Bound<'py, PyTuple>>> {
        #[cfg(feature = "boundary-profiling")]
        let _conversion =
            crate::boundary_profile::PhaseTimer::start(crate::boundary_profile::Phase::Results);
        let mut out = Vec::with_capacity(range.len());
        for index in range {
            let row = self.rows.row(index).expect("row ordinal is in range");
            out.push(PyTuple::new(
                py,
                row.values()
                    .map(|value| value_to_py(py, value))
                    .collect::<PyResult<Vec<_>>>()?,
            )?);
        }
        Ok(out)
    }

    /// The next `size` rows from the cursor, clamped to the row count.
    fn next_range(&self, size: usize) -> Range<usize> {
        self.cursor..self.cursor.saturating_add(size).min(self.rows.len())
    }
}

#[pymethods]
impl QueryResult {
    /// Column names of the result, in declaration order.
    #[getter]
    fn columns(&self) -> Vec<String> {
        self.rows.schema().columns().to_vec()
    }

    /// Number of rows in the result, fetched or not.
    #[getter]
    pub(crate) fn row_count(&self) -> usize {
        self.rows.len()
    }

    /// Rows inserted, updated or deleted by a SQL INSERT, UPDATE or DELETE
    /// on a RowPage table, or None for any other statement (queries, DDL,
    /// branch commands, Strict Append writes, Cypher). Conflict no-ops of
    /// `ON CONFLICT DO NOTHING` are not counted. Inside a transaction the
    /// count is of staged rows, published on commit.
    #[getter]
    fn affected_rows(&self) -> Option<usize> {
        self.affected_rows
    }

    /// The write operations this statement executed, as `QueryCounters`.
    ///
    /// All zero for a read-only statement, a statement whose pattern matched
    /// nothing, any SQL statement (see `affected_rows`), and the result of a
    /// transaction's `commit()`.
    #[getter]
    fn counters(&self) -> QueryCounters {
        QueryCounters(self.counters)
    }

    /// Returns the next row as a new dict, or None when exhausted.
    fn fetchone<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        #[cfg(feature = "boundary-profiling")]
        let _conversion =
            crate::boundary_profile::PhaseTimer::start(crate::boundary_profile::Phase::Results);
        if self.cursor >= self.rows.len() {
            return Ok(None);
        }
        let keys = self.column_keys(py);
        let row = self.rows.row(self.cursor).expect("row ordinal is in range");
        let dict = Self::row_to_dict(py, keys, row)?;
        self.cursor += 1;
        Ok(Some(dict))
    }

    /// Returns up to `size` rows starting at the cursor, as new dicts.
    #[pyo3(signature = (size = 1))]
    fn fetchmany<'py>(
        &mut self,
        py: Python<'py>,
        size: usize,
    ) -> PyResult<Vec<Bound<'py, PyDict>>> {
        let range = self.next_range(size);
        let rows = self.dicts(py, range.clone())?;
        self.cursor = range.end;
        Ok(rows)
    }

    /// Returns up to `size` rows starting at the cursor, as new tuples in
    /// column order. Shares the cursor with the dict fetches.
    #[pyo3(signature = (size = 1))]
    fn fetchmany_tuples<'py>(
        &mut self,
        py: Python<'py>,
        size: usize,
    ) -> PyResult<Vec<Bound<'py, PyTuple>>> {
        let range = self.next_range(size);
        let rows = self.tuples(py, range.clone())?;
        self.cursor = range.end;
        Ok(rows)
    }

    /// Returns every remaining row from the cursor, as new dicts.
    pub(crate) fn fetchall<'py>(&mut self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyDict>>> {
        self.fetchmany(py, usize::MAX)
    }

    fn __len__(&self) -> usize {
        self.rows.len()
    }

    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        self.fetchone(py)
    }

    /// Every row as a `pyarrow.Table` with one column per result column, in
    /// result order, independent of the fetch cursor.
    ///
    /// Each column's Arrow type is inferred from the engine's values, and a
    /// column whose values no single Arrow type holds exactly raises
    /// `TypeError`. Needs PyArrow (the `arrow` extra), imported on first use.
    fn to_arrow<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        arrow_table::to_arrow(py, &self.rows)
    }

    /// `to_arrow()` converted by `pyarrow.Table.to_pandas()`, with integer
    /// columns as pandas' nullable `Int64` and integers in nested values
    /// kept as Python integers, so none is rounded through float64. Needs
    /// pandas and PyArrow (the `pandas` extra).
    fn to_pandas<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        arrow_table::to_pandas(py, &self.rows)
    }

    /// `to_arrow()` converted by `polars.from_arrow()`. A column that needs
    /// `decimal256`, which Polars cannot import, raises `TypeError`. Needs
    /// Polars and PyArrow (the `polars` extra).
    fn to_polars<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        arrow_table::to_polars(py, &self.rows)
    }

    /// The first non-null value of column `column` in the whole result,
    /// independent of the fetch cursor, or None when every value is null.
    ///
    /// Scans the engine's values and converts only the one it returns; the
    /// DB-API derives `description` type codes from it.
    fn _first_non_null(&self, py: Python<'_>, column: usize) -> PyResult<Option<Py<PyAny>>> {
        if column >= self.rows.schema().len() {
            return Err(PyIndexError::new_err("column index out of range"));
        }
        self.rows
            .value_rows()
            .map(|values| &values[column])
            .find(|value| !matches!(value, Value::Null))
            .map(|value| value_to_py(py, value))
            .transpose()
    }

    /// Notebook HTML table of the first rows; the plain `repr` is unchanged.
    ///
    /// Always renders from the first row, independent of the fetch cursor.
    /// The row cap lives in `hawdb._display`; only rows within it are
    /// converted, so large results do not build a full list to draw a few rows.
    fn _repr_html_(&self, py: Python<'_>) -> PyResult<String> {
        let display = py.import("hawdb._display")?;
        let limit: usize = display.getattr("DISPLAY_ROW_LIMIT")?.extract()?;
        let rows = self.dicts(py, 0..limit.min(self.rows.len()))?;
        display
            .getattr("render_html")?
            .call1((self.columns(), rows, self.rows.len()))?
            .extract()
    }

    /// Rows `start..stop` for notebook display, as new dicts, independent of
    /// the fetch cursor.
    ///
    /// `stop` defaults to the row count; both bounds are clamped to it.
    #[pyo3(signature = (start = 0, stop = None))]
    fn _display_rows<'py>(
        &self,
        py: Python<'py>,
        start: usize,
        stop: Option<usize>,
    ) -> PyResult<Vec<Bound<'py, PyDict>>> {
        let stop = stop.unwrap_or(self.rows.len()).min(self.rows.len());
        self.dicts(py, start.min(stop)..stop)
    }

    fn __repr__(&self) -> String {
        format!(
            "hawdb.QueryResult(columns={:?}, rows={})",
            self.rows.schema().columns(),
            self.rows.len()
        )
    }
}

/// How many write operations one Cypher statement executed, in the spirit of
/// Neo4j's `SummaryCounters`; read from `QueryResult.counters`.
///
/// The counters count write operations executed, not how much stored data
/// changed: `SET n.p = v` counts 1 in `properties_set` even when `n.p`
/// already equals `v`, and each property written by a `CREATE` counts too.
/// A statement whose pattern matches nothing and every read-only statement
/// report all zeros. `properties_set == 0` does not imply that the statement
/// matched no node; use the returned rows to learn what it matched. Inside a
/// transaction each statement reports only its own counters, and `commit()`
/// reports none.
///
/// The Cypher dialect does not parse `REMOVE`, `SET n:Label`, `DROP INDEX`
/// or `DROP CONSTRAINT` yet, so `labels_removed`, `indexes_removed` and
/// `constraints_removed` are always 0 for now.
#[pyclass(module = "hawdb", name = "QueryCounters", frozen, eq, hash)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct QueryCounters(EngineQueryCounters);

#[pymethods]
impl QueryCounters {
    /// Nodes created.
    #[getter]
    fn nodes_created(&self) -> u64 {
        self.0.nodes_created
    }

    /// Nodes deleted.
    #[getter]
    fn nodes_deleted(&self) -> u64 {
        self.0.nodes_deleted
    }

    /// Relationships created.
    #[getter]
    fn relationships_created(&self) -> u64 {
        self.0.relationships_created
    }

    /// Relationships deleted, including those removed by `DETACH DELETE`.
    #[getter]
    fn relationships_deleted(&self) -> u64 {
        self.0.relationships_deleted
    }

    /// Property writes executed, whether or not the value changed.
    #[getter]
    fn properties_set(&self) -> u64 {
        self.0.properties_set
    }

    /// Labels actually added to a node.
    #[getter]
    fn labels_added(&self) -> u64 {
        self.0.labels_added
    }

    /// Labels actually removed from a node.
    #[getter]
    fn labels_removed(&self) -> u64 {
        self.0.labels_removed
    }

    /// Indexes created; an index that already exists counts 0.
    #[getter]
    fn indexes_added(&self) -> u64 {
        self.0.indexes_added
    }

    /// Indexes dropped.
    #[getter]
    fn indexes_removed(&self) -> u64 {
        self.0.indexes_removed
    }

    /// Constraints created; a constraint that already exists counts 0.
    #[getter]
    fn constraints_added(&self) -> u64 {
        self.0.constraints_added
    }

    /// Constraints dropped.
    #[getter]
    fn constraints_removed(&self) -> u64 {
        self.0.constraints_removed
    }

    /// Whether the statement executed any write counted here.
    fn contains_updates(&self) -> bool {
        self.0.contains_updates()
    }

    fn __repr__(&self) -> String {
        let EngineQueryCounters {
            nodes_created,
            nodes_deleted,
            relationships_created,
            relationships_deleted,
            properties_set,
            labels_added,
            labels_removed,
            indexes_added,
            indexes_removed,
            constraints_added,
            constraints_removed,
        } = self.0;
        format!(
            "hawdb.QueryCounters(nodes_created={nodes_created}, nodes_deleted={nodes_deleted}, \
             relationships_created={relationships_created}, \
             relationships_deleted={relationships_deleted}, properties_set={properties_set}, \
             labels_added={labels_added}, labels_removed={labels_removed}, \
             indexes_added={indexes_added}, indexes_removed={indexes_removed}, \
             constraints_added={constraints_added}, constraints_removed={constraints_removed})"
        )
    }
}

/// An open multi-statement transaction on a [`Database`].
///
/// Obtained from `db.transaction()`. Statements run inside the engine's
/// single user transaction and see their own writes. `commit()` publishes
/// all staged mutations; `rollback()` discards them. Leaving a `with` block
/// commits on success and rolls back on exception. Calling into the parent
/// `Database` while a transaction is open raises `RuntimeError`. The
/// transaction pins the snapshot it began with until it ends, even if it
/// only reads, which holds back checkpoint reclamation.
#[pyclass(module = "hawdb", name = "Transaction")]
pub struct Transaction {
    db: Py<Database>,
    owner: ThreadId,
    active: AtomicBool,
}

impl Transaction {
    fn check_owner(&self) -> PyResult<()> {
        check_thread_owner(self.owner, "Transaction")
    }

    fn required(&self) -> PyResult<()> {
        if self.active.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(PyRuntimeError::new_err(TRANSACTION_CLOSED))
        }
    }

    /// Rolls the transaction back if it is still open; used by `__exit__`
    /// on the exception path and by `rollback`.
    fn abandon(&self, py: Python<'_>) -> PyResult<()> {
        self.check_owner()?;
        if !self.active.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        // Dropping a large staged write set is not free.
        self.db
            .borrow(py)
            .with_embedded_detached(py, |embedded| embedded.rollback_transaction())?
            .map_err(|error| format_hawdb_error(&error))
    }

    fn execute_chunked_batch<P: Send + Sync>(
        &self,
        py: Python<'_>,
        rows: &Bound<'_, PyAny>,
        mut convert_row: impl FnMut(&Bound<'_, PyAny>) -> PyResult<P>,
        mut execute_chunk: impl FnMut(&mut HawDBEmbedded, &[P]) -> Result<(), hawdb::EmbeddedQueryError>
            + Send,
    ) -> PyResult<()> {
        const EXECUTEMANY_CHUNK_ROWS: usize = 256;
        self.check_owner()?;
        self.required()?;
        let result = (|| -> PyResult<()> {
            let mut iter = parameter_sequence(rows)?.try_iter()?;
            let mut chunk = Vec::with_capacity(EXECUTEMANY_CHUNK_ROWS);
            loop {
                chunk.clear();
                for _ in 0..EXECUTEMANY_CHUNK_ROWS {
                    let Some(row) = iter.next() else {
                        break;
                    };
                    chunk.push(convert_row(&row?)?);
                }
                if chunk.is_empty() {
                    break;
                }
                self.db
                    .borrow(py)
                    .with_embedded_detached(py, |embedded| execute_chunk(embedded, &chunk))?
                    .map_err(|error| format_embedded_error(&error))?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            // There are no savepoints: a caught batch error must not leave a
            // committable prefix in the caller's transaction.
            if let Err(rollback_error) = self.abandon(py) {
                rollback_error.set_cause(py, Some(error));
                return Err(rollback_error);
            }
            return Err(error);
        }
        Ok(())
    }
}

#[pymethods]
impl Transaction {
    /// Runs one Cypher statement inside the transaction. Same signature and
    /// parameter types as `Database.execute`. Admitted like `Database.execute`;
    /// an `AdmissionError` stages nothing and leaves the transaction open.
    #[pyo3(signature = (cypher, params = None))]
    pub(crate) fn execute(
        &self,
        py: Python<'_>,
        cypher: &str,
        params: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<QueryResult> {
        self.check_owner()?;
        let params = match params {
            Some(dict) => py_dict_to_params(dict)?,
            None => Default::default(),
        };
        self.required()?;
        let output = self
            .db
            .borrow(py)
            .with_embedded_detached(py, |embedded| {
                embedded.transaction_query_with_params_admitted(cypher, &params)
            })?
            .map_err(|error| format_embedded_error(&error))?;
        Ok(QueryResult::from_output(output))
    }

    /// Runs one SQL statement inside the transaction. Same signature and
    /// parameter types as `Database.execute_sql`. `affected_rows` of the
    /// result counts the rows the statement staged; they are published only
    /// when the transaction commits. Admitted like `Database.execute_sql`;
    /// an `AdmissionError` stages nothing and leaves the transaction open.
    /// The statement is recorded in the slow-query log and statement
    /// summary, and refused once the handle is poisoned.
    #[pyo3(signature = (sql, params = None))]
    pub(crate) fn execute_sql(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyList>>,
    ) -> PyResult<QueryResult> {
        self.check_owner()?;
        let values = match params {
            Some(list) => py_list_to_params(list)?,
            None => Vec::new(),
        };
        self.required()?;
        let result = self
            .db
            .borrow(py)
            .with_embedded_detached(py, |embedded| {
                embedded.transaction_query_sql_request_admitted_with_result(
                    SqlQueryRequest::new(sql).with_params(&values),
                )
            })?
            .map_err(|error| format_embedded_error(&error))?;
        Ok(QueryResult::from_sql_result(result))
    }

    /// Runs a batch of Cypher bindings without committing the outer transaction.
    /// Returns None; any batch failure (including `AdmissionError`) rolls back
    /// and closes the transaction.
    fn executemany(&self, py: Python<'_>, cypher: &str, rows: &Bound<'_, PyAny>) -> PyResult<()> {
        self.execute_chunked_batch(
            py,
            rows,
            |row| py_dict_to_params(row.cast::<PyDict>()?),
            |embedded, chunk| {
                for params in chunk {
                    embedded.transaction_query_with_params_admitted(cypher, params)?;
                }
                Ok(())
            },
        )
    }

    /// Runs a batch of SQL bindings without committing the outer transaction.
    /// Returns None; any batch failure rolls back and closes the transaction.
    fn executemany_sql(&self, py: Python<'_>, sql: &str, rows: &Bound<'_, PyAny>) -> PyResult<()> {
        self.execute_chunked_batch(
            py,
            rows,
            |row| py_sequence_to_params(parameter_sequence(row)?),
            |embedded, chunk| {
                for params in chunk {
                    embedded.transaction_query_sql_request_admitted(
                        SqlQueryRequest::new(sql).with_params(params),
                    )?;
                }
                Ok(())
            },
        )
    }

    /// Publishes every staged statement as one durable commit and closes
    /// the transaction.
    fn commit(&self, py: Python<'_>) -> PyResult<QueryResult> {
        self.check_owner()?;
        self.required()?;
        // A failed commit abandons the transaction like
        // `DatabaseTransaction::commit`; the transaction is over either way.
        self.active.store(false, Ordering::Release);
        let output = self
            .db
            .borrow(py)
            .with_embedded_detached(py, |embedded| embedded.commit_transaction())?
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(QueryResult::from_output(output))
    }

    /// Abandons the transaction without committing. Safe to call once.
    fn rollback(&self, py: Python<'_>) -> PyResult<()> {
        self.abandon(py)
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        slf.borrow(py).check_owner()?;
        Ok(slf)
    }

    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: &Bound<'_, pyo3::types::PyAny>,
        _exc_value: &Bound<'_, pyo3::types::PyAny>,
        _traceback: &Bound<'_, pyo3::types::PyAny>,
    ) -> PyResult<bool> {
        self.check_owner()?;
        if !self.active.load(Ordering::Acquire) {
            return Ok(false);
        }
        if exc_type.is_none() {
            self.commit(py)?;
        } else {
            self.abandon(py)?;
        }
        Ok(false)
    }

    fn __repr__(&self) -> String {
        let state = if self.active.load(Ordering::Acquire) {
            "open"
        } else {
            "closed"
        };
        format!("hawdb.Transaction({state})")
    }
}

impl Drop for Transaction {
    /// A transaction dropped outside its `with` block rolls back so the
    /// parent database does not stay locked out. Skipped when the
    /// interpreter has already finalized.
    fn drop(&mut self) {
        if !self.active.swap(false, Ordering::AcqRel) {
            return;
        }
        let _ = Python::try_attach(|py| {
            if let Ok(db) = self.db.try_borrow(py)
                && let Ok(mut guard) = db.inner.try_lock()
                && let Some(inner) = guard.as_mut()
            {
                let _ = inner.rollback_transaction();
            }
        });
    }
}

/// A stable read-only scope on a [`Database`].
///
/// Obtained from `db.read_transaction()`. Statements run against the
/// committed state pinned at `begin_read_transaction`; write statements
/// raise the engine's read-transaction error. Leaving the `with` block (or
/// `close()`) releases the snapshot.
#[pyclass(module = "hawdb", name = "ReadTransaction")]
pub struct ReadTransaction {
    owner: ThreadId,
    open: AtomicBool,
    inner: Mutex<Option<EmbeddedReadTransaction>>,
}

impl ReadTransaction {
    fn check_owner(&self) -> PyResult<()> {
        check_thread_owner(self.owner, "ReadTransaction")
    }

    fn with_inner_detached<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut EmbeddedReadTransaction) -> R + Send,
    ) -> PyResult<R> {
        with_open_slot_detached(
            py,
            &self.open,
            &self.inner,
            READ_TRANSACTION_CLOSED,
            READ_TRANSACTION_BUSY,
            f,
        )
    }
}

#[pymethods]
impl ReadTransaction {
    /// Runs one Cypher statement against the pinned snapshot. Same
    /// signature and parameter types as `Database.execute`. Admitted like
    /// `Database.execute`; a saturated runtime raises `AdmissionError`.
    #[pyo3(signature = (cypher, params = None))]
    pub(crate) fn execute(
        &self,
        py: Python<'_>,
        cypher: &str,
        params: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<QueryResult> {
        self.check_owner()?;
        let params = match params {
            Some(dict) => py_dict_to_params(dict)?,
            None => Default::default(),
        };
        let output = self
            .with_inner_detached(py, |transaction| {
                transaction.query_with_params_admitted(cypher, &params)
            })?
            .map_err(|error| format_embedded_error(&error))?;
        Ok(QueryResult::from_output(output))
    }

    /// Runs one SQL statement against the pinned snapshot. Same signature
    /// and parameter types as `Database.execute_sql`. Admitted like
    /// `Database.execute_sql`; a saturated runtime raises `AdmissionError`.
    #[pyo3(signature = (sql, params = None))]
    pub(crate) fn execute_sql(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyList>>,
    ) -> PyResult<QueryResult> {
        self.check_owner()?;
        let values = match params {
            Some(list) => py_list_to_params(list)?,
            None => Vec::new(),
        };
        let output = self
            .with_inner_detached(py, |transaction| {
                transaction.query_sql_with_params_admitted(sql, &values)
            })?
            .map_err(|error| format_embedded_error(&error))?;
        Ok(QueryResult::from_output(output))
    }

    /// Releases the pinned snapshot. Safe to call more than once.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.check_owner()?;
        close_slot(py, &self.open, &self.inner, READ_TRANSACTION_BUSY)
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        slf.borrow(py).check_owner()?;
        Ok(slf)
    }

    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: &Bound<'_, pyo3::types::PyAny>,
        _exc_value: &Bound<'_, pyo3::types::PyAny>,
        _traceback: &Bound<'_, pyo3::types::PyAny>,
    ) -> PyResult<bool> {
        self.close(py)?;
        Ok(false)
    }

    fn __repr__(&self) -> String {
        let state = if self.open.load(Ordering::Acquire) {
            "open"
        } else {
            "closed"
        };
        format!("hawdb.ReadTransaction({state})")
    }
}

/// Opens a HawDB database, creating a durable project at `path` if needed.
///
/// Called without `path` it returns an empty in-memory database: no project
/// directory is created and closing the handle discards all data. Unlike
/// sqlite3, `":memory:"` is not an in-memory path and raises ValueError, as does
/// an empty path. Filesystem path errors raise StorageError.
/// `read_only=True` requires a path and opens an existing database read-only.
/// Optional read budgets pass through to the engine; None keeps its defaults
/// (no row ceiling, a 64 MiB payload ceiling). The payload ceiling is also the
/// runtime result budget of admitted statements; None does not remove it.
/// A namespace_durability_anchor is an existing ancestor whose name and ancestry
/// the host guarantees durable and stable for the handle's lifetime. Namespace
/// synchronization includes that boundary. None keeps the engine's mount walk.
#[pyfunction]
#[pyo3(signature = (path = None, read_only = false, *, max_read_result_rows = None, max_read_result_payload_bytes = None, namespace_durability_anchor = None, release_mapped_pages_after_search = false, storage_upgrade_policy = None, upgrade_backup_dir = None))]
#[allow(clippy::too_many_arguments)]
pub fn open(
    py: Python<'_>,
    path: Option<PathBuf>,
    read_only: bool,
    max_read_result_rows: Option<usize>,
    max_read_result_payload_bytes: Option<usize>,
    namespace_durability_anchor: Option<PathBuf>,
    release_mapped_pages_after_search: bool,
    storage_upgrade_policy: Option<String>,
    upgrade_backup_dir: Option<PathBuf>,
) -> PyResult<Database> {
    Database::open_impl(
        py,
        path,
        read_only,
        max_read_result_rows,
        max_read_result_payload_bytes,
        namespace_durability_anchor,
        release_mapped_pages_after_search,
        storage_upgrade_policy,
        upgrade_backup_dir,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::AdmissionError;
    use hawdb::{RuntimePermit, RuntimeWorkKind, RuntimeWorkPriority, RuntimeWorkRequest};

    const CREATE: &str = "CREATE TABLE items (id BIGINT PRIMARY KEY, qty BIGINT)";

    /// Holds every CPU slot of the handle's governor until the permit drops.
    fn saturate(py: Python<'_>, db: &Py<Database>) -> RuntimePermit {
        let database = db.borrow(py);
        let guard = lock_slot(&database.inner);
        let governor = guard.as_ref().unwrap().runtime_governor();
        governor
            .try_admit(
                RuntimeWorkRequest::new(RuntimeWorkPriority::Foreground, RuntimeWorkKind::Control)
                    .with_cpu_slots(governor.snapshot().limits.effective_cpu_slots.get()),
            )
            .unwrap()
    }

    fn assert_retryable_admission(py: Python<'_>, error: &PyErr) {
        assert!(error.is_instance_of::<AdmissionError>(py), "{error}");
        let value = error.value(py);
        assert!(value
            .getattr("retryable")
            .unwrap()
            .extract::<bool>()
            .unwrap());
        assert_eq!(
            value.getattr("code").unwrap().extract::<String>().unwrap(),
            "cpu_saturated"
        );
    }

    fn execute_sql(py: Python<'_>, db: &Py<Database>, sql: &str) -> PyResult<QueryResult> {
        db.borrow(py).execute_sql(py, sql, None)
    }

    fn open(py: Python<'_>) -> Py<Database> {
        let db = Py::new(
            py,
            Database::open_impl(py, None, false, None, None, None, false, None, None).unwrap(),
        )
        .unwrap();
        execute_sql(py, &db, CREATE).unwrap();
        db
    }

    fn tx_active(py: Python<'_>, db: &Py<Database>) -> bool {
        lock_slot(&db.borrow(py).inner)
            .as_ref()
            .unwrap()
            .transaction_active()
    }

    #[test]
    fn autocommit_sql_is_admitted_and_reports_affected_rows() {
        Python::initialize();
        Python::attach(|py| {
            let db = open(py);
            let busy = saturate(py, &db);
            let refused = execute_sql(py, &db, "INSERT INTO items (id, qty) VALUES (1, 1)")
                .err()
                .expect("a saturated governor refuses autocommit SQL");
            assert_retryable_admission(py, &refused);
            drop(busy);
            let inserted =
                execute_sql(py, &db, "INSERT INTO items (id, qty) VALUES (2, 2), (3, 3)").unwrap();
            assert_eq!(inserted.affected_rows, Some(2));
            let selected = execute_sql(py, &db, "SELECT id FROM items").unwrap();
            assert_eq!(selected.affected_rows, None);
            assert_eq!(selected.row_count(), 2);
        });
    }

    #[test]
    fn transaction_sql_is_admitted_and_keeps_the_transaction_open() {
        Python::initialize();
        Python::attach(|py| {
            let db = open(py);
            let transaction = Database::transaction(db.clone_ref(py), py).unwrap();
            let busy = saturate(py, &db);
            let refused = transaction
                .execute_sql(py, "INSERT INTO items (id, qty) VALUES (1, 1)", None)
                .err()
                .expect("a saturated governor refuses transaction SQL");
            assert_retryable_admission(py, &refused);
            drop(busy);
            let inserted = transaction
                .execute_sql(py, "INSERT INTO items (id, qty) VALUES (2, 2)", None)
                .unwrap();
            assert_eq!(inserted.affected_rows, Some(1));
            // Only the admitted INSERT was staged.
            let updated = transaction
                .execute_sql(py, "UPDATE items SET qty = 0 WHERE id >= 0", None)
                .unwrap();
            assert_eq!(updated.affected_rows, Some(1));
            transaction.commit(py).unwrap();
            assert_eq!(
                execute_sql(py, &db, "SELECT id FROM items")
                    .unwrap()
                    .row_count(),
                1
            );
        });
    }

    #[test]
    fn executemany_sql_is_admitted_and_rolls_the_batch_back() {
        Python::initialize();
        Python::attach(|py| {
            let db = open(py);
            let rows = PyList::new(py, [PyList::new(py, [1]).unwrap()]).unwrap();
            let busy = saturate(py, &db);
            let refused = Database::executemany_sql(
                db.clone_ref(py),
                py,
                "INSERT INTO items (id) VALUES ($1)",
                rows.as_any(),
            )
            .expect_err("a saturated governor refuses the batch");
            assert_retryable_admission(py, &refused);
            drop(busy);
            // The batch's transaction is over and staged nothing.
            assert!(!tx_active(py, &db));
            assert_eq!(
                execute_sql(py, &db, "SELECT id FROM items")
                    .unwrap()
                    .row_count(),
                0
            );
        });
    }

    #[test]
    fn transaction_cypher_is_admitted_and_keeps_the_transaction_open() {
        Python::initialize();
        Python::attach(|py| {
            let db = open(py);
            let transaction = Database::transaction(db.clone_ref(py), py).unwrap();
            transaction
                .execute(py, "CREATE (:Item {id: 1})", None)
                .unwrap();
            let busy = saturate(py, &db);
            let refused = transaction
                .execute(py, "CREATE (:Item {id: 2})", None)
                .err()
                .expect("a saturated governor refuses transaction Cypher");
            assert_retryable_admission(py, &refused);
            drop(busy);
            // The earlier staged write is intact and the transaction is still open.
            transaction
                .execute(py, "CREATE (:Item {id: 3})", None)
                .unwrap();
            transaction.commit(py).unwrap();
            let rows = db
                .borrow(py)
                .execute(py, "MATCH (n:Item) RETURN n.id AS id ORDER BY id", None)
                .unwrap();
            assert_eq!(rows.row_count(), 2);
            let ids: Vec<i64> = (0..rows.row_count())
                .map(|i| {
                    rows.dicts(py, i..i + 1).unwrap()[0]
                        .get_item("id")
                        .unwrap()
                        .unwrap()
                        .extract()
                        .unwrap()
                })
                .collect();
            assert_eq!(ids, vec![1, 3]);
        });
    }

    #[test]
    fn executemany_cypher_is_admitted_and_rolls_the_batch_back() {
        Python::initialize();
        Python::attach(|py| {
            let db = open(py);
            let row = PyDict::new(py);
            row.set_item("id", 1).unwrap();
            let rows = PyList::new(py, [row]).unwrap();
            let busy = saturate(py, &db);
            let refused = Database::executemany(
                db.clone_ref(py),
                py,
                "CREATE (:Item {id: $id})",
                rows.as_any(),
            )
            .expect_err("a saturated governor refuses the Cypher batch");
            assert_retryable_admission(py, &refused);
            drop(busy);
            assert!(!tx_active(py, &db));
            assert_eq!(
                db.borrow(py)
                    .execute(py, "MATCH (n:Item) RETURN n.id", None)
                    .unwrap()
                    .row_count(),
                0
            );
            // A saturated tx.executemany also rolls back earlier staged writes.
            let transaction = Database::transaction(db.clone_ref(py), py).unwrap();
            transaction
                .execute(py, "CREATE (:Item {id: 10})", None)
                .unwrap();
            let busy = saturate(py, &db);
            let refused = transaction
                .executemany(py, "CREATE (:Item {id: $id})", rows.as_any())
                .expect_err("a saturated governor refuses tx.executemany");
            assert_retryable_admission(py, &refused);
            drop(busy);
            assert!(!tx_active(py, &db));
            assert_eq!(
                db.borrow(py)
                    .execute(py, "MATCH (n:Item) RETURN n.id", None)
                    .unwrap()
                    .row_count(),
                0
            );
        });
    }

    #[test]
    fn explain_and_read_transaction_are_admitted() {
        Python::initialize();
        Python::attach(|py| {
            let db = open(py);
            execute_sql(py, &db, "INSERT INTO items (id, qty) VALUES (1, 10)").unwrap();
            db.borrow(py)
                .execute(py, "CREATE (:Item {id: 1})", None)
                .unwrap();
            let read_tx = db.borrow(py).read_transaction(py).unwrap();
            let busy = saturate(py, &db);
            let explain_refused = db
                .borrow(py)
                .explain(py, "MATCH (n:Item) RETURN n.id", None)
                .expect_err("a saturated governor refuses explain");
            assert_retryable_admission(py, &explain_refused);
            let cypher_refused = read_tx
                .execute(py, "MATCH (n:Item) RETURN n.id", None)
                .err()
                .expect("a saturated governor refuses read-transaction Cypher");
            assert_retryable_admission(py, &cypher_refused);
            let sql_refused = read_tx
                .execute_sql(py, "SELECT id FROM items", None)
                .err()
                .expect("a saturated governor refuses read-transaction SQL");
            assert_retryable_admission(py, &sql_refused);
            drop(busy);
            assert!(!db
                .borrow(py)
                .explain(py, "MATCH (n:Item) RETURN n.id", None)
                .unwrap()
                .is_empty());
            assert_eq!(
                read_tx
                    .execute(py, "MATCH (n:Item) RETURN n.id", None)
                    .unwrap()
                    .row_count(),
                1
            );
            assert_eq!(
                read_tx
                    .execute_sql(py, "SELECT id FROM items", None)
                    .unwrap()
                    .row_count(),
                1
            );
            read_tx.close(py).unwrap();
        });
    }

    #[test]
    fn result_budget_is_enforced_for_transaction_and_read_transaction() {
        Python::initialize();
        Python::attach(|py| {
            let db = Py::new(
                py,
                Database::open_impl(py, None, false, None, Some(16), None, false, None, None)
                    .unwrap(),
            )
            .unwrap();
            execute_sql(
                py,
                &db,
                "CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)",
            )
            .unwrap();
            execute_sql(
                py,
                &db,
                "INSERT INTO notes (id, body) VALUES (1, 'this payload exceeds sixteen bytes')",
            )
            .unwrap();
            db.borrow(py)
                .execute(
                    py,
                    "CREATE (:Note {body: 'this payload exceeds sixteen bytes'})",
                    None,
                )
                .unwrap();

            let transaction = Database::transaction(db.clone_ref(py), py).unwrap();
            let tx_err = transaction
                .execute(py, "MATCH (n:Note) RETURN n.body", None)
                .err()
                .expect("oversized tx.execute result should fail");
            assert!(
                tx_err.to_string().contains("byte")
                    || tx_err.to_string().contains("budget")
                    || tx_err.to_string().contains("limit")
                    || tx_err.to_string().contains("payload"),
                "unexpected tx.execute error: {tx_err}"
            );
            transaction.rollback(py).unwrap();

            let read_tx = db.borrow(py).read_transaction(py).unwrap();
            let rtx_cypher_err = read_tx
                .execute(py, "MATCH (n:Note) RETURN n.body", None)
                .err()
                .expect("oversized read_tx.execute result should fail");
            assert!(
                rtx_cypher_err.to_string().contains("byte")
                    || rtx_cypher_err.to_string().contains("budget")
                    || rtx_cypher_err.to_string().contains("limit")
                    || rtx_cypher_err.to_string().contains("payload"),
                "unexpected read_tx.execute error: {rtx_cypher_err}"
            );
            let rtx_sql_err = read_tx
                .execute_sql(py, "SELECT body FROM notes", None)
                .err()
                .expect("oversized read_tx.execute_sql result should fail");
            assert!(
                rtx_sql_err.to_string().contains("byte")
                    || rtx_sql_err.to_string().contains("budget")
                    || rtx_sql_err.to_string().contains("limit")
                    || rtx_sql_err.to_string().contains("payload"),
                "unexpected read_tx.execute_sql error: {rtx_sql_err}"
            );
            read_tx.close(py).unwrap();
        });
    }

    fn assert_owner_thread_error<T>(py: Python<'_>, result: PyResult<T>, kind: &str) {
        let err = result
            .err()
            .unwrap_or_else(|| panic!("expected {kind} owner-thread RuntimeError"));
        assert!(err.is_instance_of::<PyRuntimeError>(py), "{err}");
        let expected = format!("{kind} must be used from the thread that created it");
        assert!(
            err.to_string().contains(&expected),
            "expected {expected:?} in {err}"
        );
    }

    #[test]
    fn cross_thread_handle_use_raises_runtime_error_without_panicking() {
        Python::initialize();
        let (db_for_other, tx_for_other, rtx_for_other, owner_db, owner_rtx) =
            Python::attach(|py| {
                let db = open(py);
                let rtx = Py::new(py, db.borrow(py).read_transaction(py).unwrap()).unwrap();
                let tx_db = open(py);
                let tx = Py::new(py, Database::transaction(tx_db, py).unwrap()).unwrap();
                (db.clone_ref(py), tx, rtx.clone_ref(py), db, rtx)
            });

        thread::spawn(move || {
            Python::attach(|py| {
                let none = py.None();
                let none_bound = none.bind(py);
                let rows = PyList::empty(py);
                let db = db_for_other.borrow(py);
                assert_owner_thread_error(py, db.path(), "Database");
                assert_owner_thread_error(py, db.is_open(), "Database");
                assert_owner_thread_error(py, db.execute(py, "RETURN 1", None), "Database");
                assert_owner_thread_error(py, db.explain(py, "RETURN 1", None), "Database");
                assert_owner_thread_error(py, db.execute_sql(py, "SELECT 1", None), "Database");
                assert_owner_thread_error(py, db.read_transaction(py), "Database");
                assert_owner_thread_error(py, db.checkpoint(py), "Database");
                assert_owner_thread_error(py, db.settle_pending_schema_checkpoints(py), "Database");
                assert_owner_thread_error(py, db.retained_snapshot_copy(py), "Database");
                assert_owner_thread_error(py, db.close(py), "Database");
                assert_owner_thread_error(
                    py,
                    db.__exit__(py, none_bound, none_bound, none_bound),
                    "Database",
                );
                assert!(db.__repr__().contains("open"));
                drop(db);
                assert_owner_thread_error(
                    py,
                    Database::transaction(db_for_other.clone_ref(py), py),
                    "Database",
                );
                assert_owner_thread_error(
                    py,
                    Database::executemany(
                        db_for_other.clone_ref(py),
                        py,
                        "RETURN 1",
                        rows.as_any(),
                    ),
                    "Database",
                );
                assert_owner_thread_error(
                    py,
                    Database::executemany_sql(
                        db_for_other.clone_ref(py),
                        py,
                        "SELECT 1",
                        rows.as_any(),
                    ),
                    "Database",
                );
                assert_owner_thread_error(
                    py,
                    Database::__enter__(db_for_other.clone_ref(py), py),
                    "Database",
                );

                let tx = tx_for_other.borrow(py);
                assert_owner_thread_error(py, tx.execute(py, "RETURN 1", None), "Transaction");
                assert_owner_thread_error(py, tx.execute_sql(py, "SELECT 1", None), "Transaction");
                assert_owner_thread_error(
                    py,
                    tx.executemany(py, "RETURN 1", rows.as_any()),
                    "Transaction",
                );
                assert_owner_thread_error(
                    py,
                    tx.executemany_sql(py, "SELECT 1", rows.as_any()),
                    "Transaction",
                );
                assert_owner_thread_error(py, tx.commit(py), "Transaction");
                assert_owner_thread_error(py, tx.rollback(py), "Transaction");
                assert_owner_thread_error(
                    py,
                    tx.__exit__(py, none_bound, none_bound, none_bound),
                    "Transaction",
                );
                assert!(tx.__repr__().contains("open"));
                drop(tx);
                assert_owner_thread_error(
                    py,
                    Transaction::__enter__(tx_for_other.clone_ref(py), py),
                    "Transaction",
                );

                let rtx = rtx_for_other.borrow(py);
                assert_owner_thread_error(py, rtx.execute(py, "RETURN 1", None), "ReadTransaction");
                assert_owner_thread_error(
                    py,
                    rtx.execute_sql(py, "SELECT 1", None),
                    "ReadTransaction",
                );
                assert_owner_thread_error(py, rtx.close(py), "ReadTransaction");
                assert_owner_thread_error(
                    py,
                    rtx.__exit__(py, none_bound, none_bound, none_bound),
                    "ReadTransaction",
                );
                assert!(rtx.__repr__().contains("open"));
                drop(rtx);
                assert_owner_thread_error(
                    py,
                    ReadTransaction::__enter__(rtx_for_other.clone_ref(py), py),
                    "ReadTransaction",
                );
                // Dropping handles on the non-owning thread must not panic.
                drop(tx_for_other);
                drop(rtx_for_other);
                drop(db_for_other);
            });
        })
        .join()
        .expect("cross-thread handle checks must not panic");

        // Owning thread handles remain completely usable.
        Python::attach(|py| {
            assert!(owner_db.borrow(py).is_open().unwrap());
            assert_eq!(
                owner_rtx
                    .borrow(py)
                    .execute(py, "RETURN 1 AS ok", None)
                    .unwrap()
                    .row_count(),
                1
            );
            owner_rtx.borrow(py).close(py).unwrap();
            owner_db.borrow(py).close(py).unwrap();
        });
    }

    #[test]
    fn cross_thread_use_while_detached_and_after_owner_exit_raises_owner_error() {
        Python::initialize();
        // Simulate an owner thread currently detached inside the engine:
        // checking out `inner` leaves `open == true` and `inner == None`.
        let (db, checked_out) = Python::attach(|py| {
            let db = open(py);
            let inner = lock_slot(&db.borrow(py).inner).take().unwrap();
            (db, inner)
        });
        let db_for_other = Python::attach(|py| db.clone_ref(py));
        thread::spawn(move || {
            Python::attach(|py| {
                let handle = db_for_other.borrow(py);
                assert_owner_thread_error(py, handle.is_open(), "Database");
                assert_owner_thread_error(py, handle.execute(py, "RETURN 1", None), "Database");
                assert_owner_thread_error(py, handle.close(py), "Database");
                assert!(handle.__repr__().contains("open"));
            });
        })
        .join()
        .expect("cross-thread access during detached call must not panic");

        Python::attach(|py| {
            *lock_slot(&db.borrow(py).inner) = Some(checked_out);
            db.borrow(py).close(py).unwrap();
        });

        // Create handles on a short-lived thread and drop/use them after it exits.
        let (dead_owner_db, dead_owner_tx) = thread::spawn(|| {
            Python::attach(|py| {
                let db = open(py);
                let tx = Py::new(py, Database::transaction(db.clone_ref(py), py).unwrap()).unwrap();
                (db, tx)
            })
        })
        .join()
        .unwrap();

        Python::attach(|py| {
            assert_owner_thread_error(
                py,
                dead_owner_db.borrow(py).execute(py, "RETURN 1", None),
                "Database",
            );
            assert_owner_thread_error(
                py,
                dead_owner_tx.borrow(py).execute(py, "RETURN 1", None),
                "Transaction",
            );
            drop(dead_owner_tx);
            drop(dead_owner_db);
        });
    }
}
