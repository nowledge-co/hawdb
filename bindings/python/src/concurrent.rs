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

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::thread::{self, ThreadId};
use std::time::Duration;

use hawdb::{
    ConcurrentDatabase as EngineConcurrentDatabase, ConcurrentDatabaseTransaction,
    ConcurrentTransactionMode, ConcurrentTransactionOptions, Database as EngineDatabase,
    DatabaseConfig, DatabaseReadTransaction, RecoveryMode, SqlQueryRequest, StorageUpgradePolicy,
    TransactionIsolation,
};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};

use crate::database::{
    check_thread_owner, close_slot, lock_slot, parse_storage_upgrade_policy, prepare_database_path,
    take_open_slot, with_open_slot_detached, QueryResult, DATABASE_CLOSED, READ_TRANSACTION_BUSY,
    READ_TRANSACTION_CLOSED, TRANSACTION_CLOSED,
};
use crate::errors::format_hawdb_error;
use crate::value::{
    parameter_sequence, py_dict_to_params, py_list_to_params, py_sequence_to_params,
};

const CONCURRENT_TRANSACTION_BUSY: &str = "concurrent transaction is already in use";

fn parse_transaction_options(
    mode: &str,
    lock_timeout_ms: Option<u64>,
    isolation: Option<&str>,
) -> PyResult<ConcurrentTransactionOptions> {
    let mut options = match mode {
        "pessimistic" => ConcurrentTransactionOptions::default(),
        "optimistic" => ConcurrentTransactionOptions::optimistic(),
        other => {
            return Err(PyValueError::new_err(format!(
                "invalid transaction mode {other:?}; expected 'pessimistic' or 'optimistic'"
            )));
        }
    };
    if let Some(ms) = lock_timeout_ms {
        options.lock_timeout = Duration::from_millis(ms);
    }
    if let Some(iso) = isolation {
        options.isolation = match iso {
            "snapshot" | "snapshot_isolation" => TransactionIsolation::SnapshotIsolation,
            "serializable" => TransactionIsolation::Serializable,
            other => {
                return Err(PyValueError::new_err(format!(
                    "invalid isolation level {other:?}; expected 'snapshot_isolation' or 'serializable'"
                )));
            }
        };
    }
    Ok(options)
}

/// A thread-safe HawDB handle supporting concurrent transactions from multiple
/// Python threads on the same instance.
///
/// Backed by `hawdb::ConcurrentDatabase` (pessimistic locks or optimistic
/// first-committer-wins validation). Every blocking engine call releases the
/// GIL via `py.detach`, and the internal `Arc` handle is cloned under a brief
/// mutex so multiple threads run truly in parallel without serializing on a
/// Python-level lock.
///
/// Individual `ConcurrentTransaction` and `ConcurrentReadTransaction` handles
/// stay bound to the thread that opened them; calling one from another thread
/// raises `RuntimeError` instead of panicking.
#[pyclass(module = "hawdb", name = "ConcurrentDatabase")]
pub struct ConcurrentDatabase {
    open: AtomicBool,
    inner: Mutex<Option<EngineConcurrentDatabase>>,
    path: Option<PathBuf>,
}

impl ConcurrentDatabase {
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
            let engine = py
                .detach(|| EngineConcurrentDatabase::new(EngineDatabase::new_with_config(config)));
            return Ok(Self {
                open: AtomicBool::new(true),
                inner: Mutex::new(Some(engine)),
                path: None,
            });
        };
        let path = prepare_database_path(&path, read_only)?;
        let config = if read_only {
            with_open_options(DatabaseConfig {
                read_only: true,
                recovery_mode: RecoveryMode::Strict,
                ..Default::default()
            })
        } else {
            with_open_options(DatabaseConfig::default())
        };
        let open_path = path.clone();
        let engine = py
            .detach(move || EngineConcurrentDatabase::open_with_config(&open_path, config))
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(Self {
            open: AtomicBool::new(true),
            inner: Mutex::new(Some(engine)),
            path: Some(path),
        })
    }

    fn clone_engine(&self) -> PyResult<EngineConcurrentDatabase> {
        let guard = lock_slot(&self.inner);
        if !self.open.load(Ordering::Acquire) {
            return Err(PyRuntimeError::new_err(DATABASE_CLOSED));
        }
        guard
            .as_ref()
            .cloned()
            .ok_or_else(|| PyRuntimeError::new_err(DATABASE_CLOSED))
    }

    fn with_engine_detached<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&EngineConcurrentDatabase) -> R + Send,
    ) -> PyResult<R> {
        let engine = self.clone_engine()?;
        let result = py.detach(move || catch_unwind(AssertUnwindSafe(|| f(&engine))));
        match result {
            Ok(value) => Ok(value),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }
}

#[pymethods]
impl ConcurrentDatabase {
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

    /// Filesystem path of a persistent database, or `None` for in-memory.
    #[getter]
    fn path(&self) -> Option<String> {
        self.path.as_ref().map(|path| path.display().to_string())
    }

    /// Whether the handle is still open.
    #[getter]
    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    /// Current published commit epoch.
    fn commit_epoch(&self, py: Python<'_>) -> PyResult<u64> {
        self.with_engine_detached(py, |engine| engine.commit_epoch())?
            .map_err(|error| format_hawdb_error(&error))
    }

    /// Runs one Cypher statement in autocommit mode, releasing the GIL.
    #[pyo3(signature = (cypher, params = None))]
    fn execute(
        &self,
        py: Python<'_>,
        cypher: &str,
        params: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<QueryResult> {
        let params = match params {
            Some(dict) => py_dict_to_params(dict)?,
            None => Default::default(),
        };
        let output = self
            .with_engine_detached(py, |engine| engine.query_with_params(cypher, &params))?
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(QueryResult::from_output(output))
    }

    /// Runs one SQL statement in autocommit mode, releasing the GIL.
    #[pyo3(signature = (sql, params = None))]
    fn execute_sql(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyList>>,
    ) -> PyResult<QueryResult> {
        let values = match params {
            Some(list) => py_list_to_params(list)?,
            None => Vec::new(),
        };
        let output = self
            .with_engine_detached(py, |engine| engine.query_sql_with_params(sql, &values))?
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(QueryResult::from_output(output))
    }

    /// Begins a multi-statement concurrent transaction bound to the calling
    /// thread. Supports `mode="pessimistic"` (default) or `mode="optimistic"`,
    /// optional `lock_timeout_ms`, and optional `isolation`
    /// (`"snapshot_isolation"` or `"serializable"`).
    #[pyo3(signature = (*, mode = "pessimistic", lock_timeout_ms = None, isolation = None))]
    fn transaction(
        &self,
        py: Python<'_>,
        mode: &str,
        lock_timeout_ms: Option<u64>,
        isolation: Option<&str>,
    ) -> PyResult<ConcurrentTransaction> {
        let options = parse_transaction_options(mode, lock_timeout_ms, isolation)?;
        let tx = self
            .with_engine_detached(py, |engine| engine.begin_transaction(options))?
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(ConcurrentTransaction {
            owner: thread::current().id(),
            active: AtomicBool::new(true),
            inner: Mutex::new(Some(tx)),
        })
    }

    /// Begins a snapshot-pinned read-only transaction bound to the calling
    /// thread. Multiple threads may hold read transactions concurrently.
    fn read_transaction(&self, py: Python<'_>) -> PyResult<ConcurrentReadTransaction> {
        let tx = self
            .with_engine_detached(py, |engine| engine.begin_read_transaction())?
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(ConcurrentReadTransaction {
            owner: thread::current().id(),
            open: AtomicBool::new(true),
            inner: Mutex::new(Some(tx)),
        })
    }

    /// Runs a durable checkpoint on the underlying database, releasing the GIL.
    fn checkpoint(&self, py: Python<'_>) -> PyResult<()> {
        self.with_engine_detached(py, |engine| engine.checkpoint())?
            .map_err(|error| format_hawdb_error(&error))
    }

    /// Closes this handle so subsequent calls raise `RuntimeError`. Already
    /// open `ConcurrentTransaction` and `ConcurrentReadTransaction` instances
    /// keep their own `Arc` reference and finish cleanly. Safe to call twice.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let inner = {
            let mut guard = lock_slot(&self.inner);
            if !self.open.swap(false, Ordering::AcqRel) {
                return Ok(());
            }
            guard.take()
        };
        if let Some(engine) = inner {
            py.detach(move || drop(engine));
        }
        Ok(())
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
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
            Some(path) => format!("hawdb.ConcurrentDatabase({:?}, {state})", path.display()),
            None => format!("hawdb.ConcurrentDatabase(<memory>, {state})"),
        }
    }
}

/// Opens a thread-safe `ConcurrentDatabase` supporting concurrent transactions
/// from multiple Python threads on one handle.
#[pyfunction]
#[pyo3(signature = (path = None, read_only = false, *, max_read_result_rows = None, max_read_result_payload_bytes = None, namespace_durability_anchor = None, release_mapped_pages_after_search = false, storage_upgrade_policy = None, upgrade_backup_dir = None))]
#[allow(clippy::too_many_arguments)]
pub fn open_concurrent(
    py: Python<'_>,
    path: Option<PathBuf>,
    read_only: bool,
    max_read_result_rows: Option<usize>,
    max_read_result_payload_bytes: Option<usize>,
    namespace_durability_anchor: Option<PathBuf>,
    release_mapped_pages_after_search: bool,
    storage_upgrade_policy: Option<String>,
    upgrade_backup_dir: Option<PathBuf>,
) -> PyResult<ConcurrentDatabase> {
    ConcurrentDatabase::open_impl(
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

/// A per-thread multi-statement transaction on a [`ConcurrentDatabase`].
///
/// Bound to the thread that created it; using it from any other thread raises
/// `RuntimeError` instead of panicking. Leaving a `with` block commits on
/// success and rolls back on exception. Dropping an uncommitted transaction
/// rolls it back automatically.
#[pyclass(module = "hawdb", name = "ConcurrentTransaction")]
pub struct ConcurrentTransaction {
    owner: ThreadId,
    active: AtomicBool,
    inner: Mutex<Option<ConcurrentDatabaseTransaction>>,
}

impl ConcurrentTransaction {
    fn check_owner(&self) -> PyResult<()> {
        check_thread_owner(self.owner, "ConcurrentTransaction")
    }

    fn with_tx_detached<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut ConcurrentDatabaseTransaction) -> R + Send,
    ) -> PyResult<R> {
        with_open_slot_detached(
            py,
            &self.active,
            &self.inner,
            TRANSACTION_CLOSED,
            CONCURRENT_TRANSACTION_BUSY,
            f,
        )
    }

    fn abandon(&self, py: Python<'_>) -> PyResult<()> {
        self.check_owner()?;
        let tx = {
            let mut guard = lock_slot(&self.inner);
            if !self.active.swap(false, Ordering::AcqRel) {
                return Ok(());
            }
            guard.take()
        };
        if let Some(tx) = tx {
            py.detach(move || tx.rollback());
        }
        Ok(())
    }

    fn execute_chunked_batch<P: Send + Sync>(
        &self,
        py: Python<'_>,
        rows: &Bound<'_, PyAny>,
        mut convert_row: impl FnMut(&Bound<'_, PyAny>) -> PyResult<P>,
        mut execute_chunk: impl FnMut(&mut ConcurrentDatabaseTransaction, &[P]) -> hawdb::Result<()>
            + Send,
    ) -> PyResult<()> {
        const EXECUTEMANY_CHUNK_ROWS: usize = 256;
        self.check_owner()?;
        if !self.active.load(Ordering::Acquire) {
            return Err(PyRuntimeError::new_err(TRANSACTION_CLOSED));
        }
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
                self.with_tx_detached(py, |tx| execute_chunk(tx, &chunk))?
                    .map_err(|error| format_hawdb_error(&error))?;
            }
            Ok(())
        })();
        if let Err(error) = result {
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
impl ConcurrentTransaction {
    /// Engine-assigned transaction ID.
    #[getter]
    fn transaction_id(&self) -> PyResult<u64> {
        self.check_owner()?;
        let guard = lock_slot(&self.inner);
        guard
            .as_ref()
            .map(ConcurrentDatabaseTransaction::transaction_id)
            .ok_or_else(|| PyRuntimeError::new_err(TRANSACTION_CLOSED))
    }

    /// Commit epoch of the snapshot this transaction reads from.
    #[getter]
    fn base_commit_epoch(&self) -> PyResult<u64> {
        self.check_owner()?;
        let guard = lock_slot(&self.inner);
        guard
            .as_ref()
            .map(ConcurrentDatabaseTransaction::base_commit_epoch)
            .ok_or_else(|| PyRuntimeError::new_err(TRANSACTION_CLOSED))
    }

    /// Concurrency mode (`"optimistic"` or `"pessimistic"`).
    #[getter]
    fn mode(&self) -> PyResult<&'static str> {
        self.check_owner()?;
        let guard = lock_slot(&self.inner);
        let tx = guard
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err(TRANSACTION_CLOSED))?;
        Ok(match tx.mode() {
            ConcurrentTransactionMode::Optimistic => "optimistic",
            ConcurrentTransactionMode::Pessimistic => "pessimistic",
        })
    }

    /// Runs one Cypher statement inside the transaction, releasing the GIL.
    #[pyo3(signature = (cypher, params = None))]
    fn execute(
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
            .with_tx_detached(py, |tx| tx.query_with_params(cypher, &params))?
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(QueryResult::from_output(output))
    }

    /// Runs one SQL statement inside the transaction, releasing the GIL.
    #[pyo3(signature = (sql, params = None))]
    fn execute_sql(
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
        let result = self
            .with_tx_detached(py, |tx| tx.query_sql_with_result_and_params(sql, &values))?
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(QueryResult::from_sql_result(result))
    }

    /// Runs a batch of Cypher bindings without committing. Any failure rolls
    /// back and closes the transaction.
    fn executemany(&self, py: Python<'_>, cypher: &str, rows: &Bound<'_, PyAny>) -> PyResult<()> {
        self.execute_chunked_batch(
            py,
            rows,
            |row| py_dict_to_params(row.cast::<PyDict>()?),
            |tx, chunk| {
                for params in chunk {
                    tx.query_with_params(cypher, params)?;
                }
                Ok(())
            },
        )
    }

    /// Runs a batch of SQL bindings without committing. Any failure rolls
    /// back and closes the transaction.
    fn executemany_sql(&self, py: Python<'_>, sql: &str, rows: &Bound<'_, PyAny>) -> PyResult<()> {
        self.execute_chunked_batch(
            py,
            rows,
            |row| py_sequence_to_params(parameter_sequence(row)?),
            |tx, chunk| {
                for params in chunk {
                    tx.query_sql_request(SqlQueryRequest::new(sql).with_params(params))?;
                }
                Ok(())
            },
        )
    }

    /// Commits staged statements and closes the transaction, releasing the GIL.
    /// Raises retryable `hawdb.exceptions.ConflictError` on optimistic or
    /// pessimistic transaction conflict.
    fn commit(&self, py: Python<'_>) -> PyResult<QueryResult> {
        self.check_owner()?;
        let tx = take_open_slot(
            &self.active,
            &self.inner,
            TRANSACTION_CLOSED,
            CONCURRENT_TRANSACTION_BUSY,
        )?;
        self.active.store(false, Ordering::Release);
        let output = py
            .detach(move || tx.commit())
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(QueryResult::from_output(output))
    }

    /// Rolls back the transaction without committing. Safe to call more than once.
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
        format!("hawdb.ConcurrentTransaction({state})")
    }
}

/// A snapshot-pinned read-only transaction on a [`ConcurrentDatabase`].
///
/// Bound to the thread that created it; using it from any other thread raises
/// `RuntimeError` instead of panicking.
#[pyclass(module = "hawdb", name = "ConcurrentReadTransaction")]
pub struct ConcurrentReadTransaction {
    owner: ThreadId,
    open: AtomicBool,
    inner: Mutex<Option<DatabaseReadTransaction>>,
}

impl ConcurrentReadTransaction {
    fn check_owner(&self) -> PyResult<()> {
        check_thread_owner(self.owner, "ConcurrentReadTransaction")
    }

    fn with_inner_detached<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut DatabaseReadTransaction) -> R + Send,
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
impl ConcurrentReadTransaction {
    /// Runs one Cypher statement against the pinned snapshot, releasing the GIL.
    #[pyo3(signature = (cypher, params = None))]
    fn execute(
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
            .with_inner_detached(py, |tx| tx.query_with_params(cypher, &params))?
            .map_err(|error| format_hawdb_error(&error))?;
        Ok(QueryResult::from_output(output))
    }

    /// Runs one SQL statement against the pinned snapshot, releasing the GIL.
    #[pyo3(signature = (sql, params = None))]
    fn execute_sql(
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
            .with_inner_detached(py, |tx| tx.query_sql_with_params(sql, &values))?
            .map_err(|error| format_hawdb_error(&error))?;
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
        format!("hawdb.ConcurrentReadTransaction({state})")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::ConflictError;
    use std::sync::{Arc, Barrier};

    fn open_memory(py: Python<'_>) -> Py<ConcurrentDatabase> {
        Py::new(
            py,
            ConcurrentDatabase::open_impl(py, None, false, None, None, None, false, None, None)
                .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn concurrent_reads_share_one_handle_across_threads() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory(py);
            db.borrow(py)
                .execute_sql(
                    py,
                    "CREATE TABLE counters (id BIGINT PRIMARY KEY, val BIGINT)",
                    None,
                )
                .unwrap();
            db.borrow(py)
                .execute_sql(py, "INSERT INTO counters (id, val) VALUES (1, 42)", None)
                .unwrap();
            let barrier = Arc::new(Barrier::new(4));
            let db_refs: Vec<_> = (0..4).map(|_| db.clone_ref(py)).collect();
            py.detach(|| {
                std::thread::scope(|scope| {
                    let mut handles = Vec::new();
                    for db_ref in db_refs {
                        let barrier = Arc::clone(&barrier);
                        handles.push(scope.spawn(move || {
                            barrier.wait();
                            Python::attach(|py| {
                                let rtx = db_ref.borrow(py).read_transaction(py).unwrap();
                                let result = rtx
                                    .execute_sql(py, "SELECT val FROM counters WHERE id = 1", None)
                                    .unwrap();
                                assert_eq!(result.row_count(), 1);
                                rtx.close(py).unwrap();
                            });
                        }));
                    }
                    for handle in handles {
                        handle.join().unwrap();
                    }
                });
            });
        });
    }

    #[test]
    fn optimistic_write_conflict_raises_retryable_conflict_error_and_converges() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory(py);
            db.borrow(py)
                .execute(py, "CREATE (:Counter {id: 1, value: 0})", None)
                .unwrap();

            let tx1 = db
                .borrow(py)
                .transaction(py, "optimistic", None, None)
                .unwrap();
            let tx2 = db
                .borrow(py)
                .transaction(py, "optimistic", None, None)
                .unwrap();

            assert_eq!(tx1.mode().unwrap(), "optimistic");
            assert_eq!(tx2.mode().unwrap(), "optimistic");

            tx1.execute(py, "MATCH (c:Counter {id: 1}) SET c.value = 10", None)
                .unwrap();
            tx2.execute(py, "MATCH (c:Counter {id: 1}) SET c.value = 20", None)
                .unwrap();

            tx1.commit(py).unwrap();
            let err = tx2
                .commit(py)
                .err()
                .expect("second optimistic writer must conflict");
            assert!(err.is_instance_of::<ConflictError>(py), "{err}");
            assert!(err
                .value(py)
                .getattr("retryable")
                .unwrap()
                .extract::<bool>()
                .unwrap());

            // Retry after conflict succeeds cleanly.
            let retry = db
                .borrow(py)
                .transaction(py, "optimistic", None, None)
                .unwrap();
            retry
                .execute(py, "MATCH (c:Counter {id: 1}) SET c.value = 30", None)
                .unwrap();
            retry.commit(py).unwrap();

            let mut check = db
                .borrow(py)
                .execute(
                    py,
                    "MATCH (c:Counter {id: 1}) RETURN c.value AS value",
                    None,
                )
                .unwrap();
            assert_eq!(check.row_count(), 1);
            assert_eq!(
                check.fetchall(py).unwrap()[0]
                    .get_item("value")
                    .unwrap()
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                30
            );
        });
    }

    #[test]
    fn concurrent_transaction_and_read_transaction_reject_cross_thread_use() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory(py);
            let tx = Py::new(
                py,
                db.borrow(py)
                    .transaction(py, "optimistic", None, None)
                    .unwrap(),
            )
            .unwrap();
            let rtx = Py::new(py, db.borrow(py).read_transaction(py).unwrap()).unwrap();
            let tx_clone = tx.clone_ref(py);
            let rtx_clone = rtx.clone_ref(py);
            py.detach(|| {
                std::thread::spawn(move || {
                    Python::attach(|py| {
                        let tx_err = tx_clone
                            .borrow(py)
                            .execute(py, "RETURN 1", None)
                            .err()
                            .expect("cross-thread ConcurrentTransaction must raise RuntimeError");
                        assert!(tx_err.is_instance_of::<PyRuntimeError>(py), "{tx_err}");
                        let rtx_err = rtx_clone
                            .borrow(py)
                            .execute(py, "RETURN 1", None)
                            .err()
                            .expect(
                                "cross-thread ConcurrentReadTransaction must raise RuntimeError",
                            );
                        assert!(rtx_err.is_instance_of::<PyRuntimeError>(py), "{rtx_err}");
                    });
                })
                .join()
                .unwrap();
            });
            tx.borrow(py).rollback(py).unwrap();
            rtx.borrow(py).close(py).unwrap();
        });
    }

    #[test]
    fn close_allows_in_flight_transaction_to_finish() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory(py);
            let tx = db
                .borrow(py)
                .transaction(py, "pessimistic", None, None)
                .unwrap();
            tx.execute(py, "CREATE (:Node {id: 1})", None).unwrap();
            db.borrow(py).close(py).unwrap();
            assert!(!db.borrow(py).is_open());
            let closed_err = db
                .borrow(py)
                .execute(py, "RETURN 1", None)
                .err()
                .expect("closed handle must refuse new queries");
            assert!(
                closed_err.is_instance_of::<PyRuntimeError>(py),
                "{closed_err}"
            );
            // In-flight transaction still owns its Arc and commits cleanly.
            tx.commit(py).unwrap();
        });
    }

    #[test]
    fn drop_rolls_back_uncommitted_transaction_without_blocking() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory(py);
            {
                let tx = db
                    .borrow(py)
                    .transaction(py, "pessimistic", Some(200), None)
                    .unwrap();
                tx.execute(py, "CREATE (:Temp {id: 1})", None).unwrap();
            }
            let check = db
                .borrow(py)
                .execute(py, "MATCH (t:Temp) RETURN t.id AS id", None)
                .unwrap();
            assert_eq!(check.row_count(), 0);
            // Lock must have been released on Drop.
            let tx2 = db
                .borrow(py)
                .transaction(py, "pessimistic", Some(200), None)
                .unwrap();
            tx2.execute(py, "CREATE (:Temp {id: 2})", None).unwrap();
            tx2.commit(py).unwrap();
        });
    }

    #[test]
    fn invalid_mode_and_isolation_raise_value_error() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory(py);
            let mode_err = db
                .borrow(py)
                .transaction(py, "invalid", None, None)
                .err()
                .unwrap();
            assert!(mode_err.is_instance_of::<PyValueError>(py));
            let iso_err = db
                .borrow(py)
                .transaction(py, "optimistic", None, Some("read_uncommitted"))
                .err()
                .unwrap();
            assert!(iso_err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn multithreaded_optimistic_increments_converge() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory(py);
            db.borrow(py)
                .execute(py, "CREATE (:Counter {id: 1, value: 0})", None)
                .unwrap();
            let barrier = Arc::new(Barrier::new(4));
            let db_refs: Vec<_> = (0..4).map(|_| db.clone_ref(py)).collect();
            py.detach(|| {
                std::thread::scope(|scope| {
                    let mut handles = Vec::new();
                    for db_ref in db_refs {
                        let barrier = Arc::clone(&barrier);
                        handles.push(scope.spawn(move || {
                            barrier.wait();
                            for _ in 0..5 {
                                loop {
                                    let outcome: PyResult<()> = Python::attach(|py| {
                                        let tx = db_ref.borrow(py).transaction(
                                            py,
                                            "optimistic",
                                            None,
                                            None,
                                        )?;
                                        let mut row = tx.execute(
                                            py,
                                            "MATCH (c:Counter {id: 1}) RETURN c.value AS v",
                                            None,
                                        )?;
                                        let current = row.fetchall(py)?[0]
                                            .get_item("v")?
                                            .unwrap()
                                            .extract::<i64>()?;
                                        let params = PyDict::new(py);
                                        params.set_item("next", current + 1)?;
                                        tx.execute(
                                            py,
                                            "MATCH (c:Counter {id: 1}) SET c.value = $next",
                                            Some(&params),
                                        )?;
                                        tx.commit(py)?;
                                        Ok(())
                                    });
                                    match outcome {
                                        Ok(()) => break,
                                        Err(err) => {
                                            Python::attach(|py| {
                                                assert!(
                                                    err.is_instance_of::<ConflictError>(py),
                                                    "unexpected error: {err}"
                                                );
                                                assert!(err
                                                    .value(py)
                                                    .getattr("retryable")
                                                    .unwrap()
                                                    .extract::<bool>()
                                                    .unwrap());
                                            });
                                        }
                                    }
                                }
                            }
                        }));
                    }
                    for handle in handles {
                        handle.join().unwrap();
                    }
                });
            });
            let mut check = db
                .borrow(py)
                .execute(
                    py,
                    "MATCH (c:Counter {id: 1}) RETURN c.value AS value",
                    None,
                )
                .unwrap();
            assert_eq!(
                check.fetchall(py).unwrap()[0]
                    .get_item("value")
                    .unwrap()
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                20
            );
        });
    }

    #[test]
    fn executemany_sql_rolls_back_on_error() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory(py);
            db.borrow(py)
                .execute_sql(py, "CREATE TABLE t (id BIGINT PRIMARY KEY)", None)
                .unwrap();
            let tx = db
                .borrow(py)
                .transaction(py, "pessimistic", None, None)
                .unwrap();
            let rows = PyList::new(py, [vec![1i64], vec![1i64]]).unwrap();
            assert!(tx
                .executemany_sql(py, "INSERT INTO t (id) VALUES ($1)", rows.as_any())
                .is_err());
            let err = tx.commit(py).err().unwrap();
            assert!(err.is_instance_of::<PyRuntimeError>(py));
            let check = db
                .borrow(py)
                .execute_sql(py, "SELECT id FROM t", None)
                .unwrap();
            assert_eq!(check.row_count(), 0);
        });
    }
}
