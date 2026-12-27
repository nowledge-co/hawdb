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

mod arrow_table;
mod concurrent;
mod database;
mod errors;
mod retained;
mod retrieval;
mod value;

#[cfg(feature = "boundary-profiling")]
#[path = "../../benchmarks/native_profile.rs"]
mod boundary_profile;

use std::path::PathBuf;

use hawdb::{
    Database as EngineDatabase, StorageCompatibility, StorageLayout, StorageProbe,
    StorageUpgradeStatus, UpgradeBackupMetadata,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};

pub use concurrent::{
    open_concurrent, ConcurrentDatabase, ConcurrentReadTransaction, ConcurrentTransaction,
};
pub use database::{open, Database, QueryCounters, QueryResult, ReadTransaction, Transaction};
pub use errors::register_exceptions;
pub use retrieval::{SearchProjection, VectorIndex};

/// Private local-qualification hook, absent from ordinary/default/lite builds.
#[cfg(feature = "boundary-profiling")]
#[pyfunction]
fn _boundary_profile_snapshot(py: Python<'_>) -> PyResult<Bound<'_, PyDict>> {
    let snapshot = boundary_profile::snapshot();
    let result = PyDict::new(py);
    for (key, value) in [
        ("allocation_calls", snapshot.allocation_calls),
        ("allocated_bytes", snapshot.allocated_bytes),
        ("deallocation_calls", snapshot.deallocation_calls),
        ("deallocated_bytes", snapshot.deallocated_bytes),
        ("reallocation_calls", snapshot.reallocation_calls),
        ("live_requested_bytes", snapshot.live_requested_bytes),
        (
            "process_peak_requested_bytes",
            snapshot.process_peak_requested_bytes,
        ),
        ("parameter_conversion_ns", snapshot.parameter_conversion_ns),
        ("engine_call_ns", snapshot.engine_call_ns),
        ("result_conversion_ns", snapshot.result_conversion_ns),
    ] {
        result.set_item(key, value)?;
    }
    Ok(result)
}

/// Report the engine capabilities compiled into this extension.
///
/// Returns a read-only mapping of capability name to availability. Hosts
/// consult it before issuing capability-gated statements; it cannot enable a
/// capability that was not compiled in.
#[pyfunction]
fn capabilities(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    let compiled = hawdb::compiled_runtime_capabilities();
    let flags = PyDict::new(py);
    flags.set_item("access_control", compiled.access_control)?;
    flags.set_item("full_text_search", compiled.full_text_search)?;
    flags.set_item("vector_search", compiled.vector_search)?;
    flags.set_item("graph_analytics", compiled.graph_analytics)?;
    flags.set_item("background_maintenance", compiled.background_maintenance)?;
    py.import("types")?
        .getattr("MappingProxyType")?
        .call1((flags,))
}

fn storage_compatibility_to_py<'py>(
    py: Python<'py>,
    compatibility: StorageCompatibility,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    match compatibility {
        StorageCompatibility::Current => {
            dict.set_item("status", "current")?;
        }
        StorageCompatibility::WouldUpgrade { from, to } => {
            dict.set_item("status", "would_upgrade")?;
            dict.set_item("from", from)?;
            dict.set_item("to", to)?;
        }
        StorageCompatibility::Unsupported { found, supported } => {
            dict.set_item("status", "unsupported")?;
            dict.set_item("found", found)?;
            dict.set_item("supported", supported)?;
        }
    }
    Ok(dict)
}

fn storage_probe_to_py<'py>(py: Python<'py>, probe: &StorageProbe) -> PyResult<Bound<'py, PyDict>> {
    let layout = match probe.layout {
        StorageLayout::Missing => "missing",
        StorageLayout::Legacy => "legacy",
        StorageLayout::BranchProject => "branch_project",
    };
    let branches = PyList::empty(py);
    for branch in &probe.branches {
        let entry = PyDict::new(py);
        entry.set_item("id", branch.id.to_string())?;
        entry.set_item("name", &branch.name)?;
        entry.set_item("is_main", branch.is_main)?;
        entry.set_item("manifest_revision", branch.manifest_revision)?;
        entry.set_item(
            "compatibility",
            storage_compatibility_to_py(py, branch.compatibility)?,
        )?;
        branches.append(entry)?;
    }
    let result = PyDict::new(py);
    result.set_item("layout", layout)?;
    result.set_item("manifest_revision", probe.manifest_revision)?;
    result.set_item(
        "compatibility",
        storage_compatibility_to_py(py, probe.compatibility)?,
    )?;
    result.set_item("branches", branches)?;
    Ok(result)
}

/// Inspect a HawDB storage directory using read-only file access only.
///
/// Never creates directories, opens files for writing, takes branch or catalog
/// leases, replays WAL files, or mutates any file on disk. Safe while another
/// handle or process holds the writer lease on `path`. Retries when concurrent
/// checkpoints or branch updates advance an observed head/catalog, and raises
/// retryable `BranchError` (`code == "branch_busy"`) if a consistent
/// observation cannot be obtained without leases.
#[pyfunction]
#[pyo3(signature = (path))]
fn probe_storage(py: Python<'_>, path: PathBuf) -> PyResult<Bound<'_, PyDict>> {
    if path.as_os_str().is_empty() {
        return Err(PyValueError::new_err("database path must not be empty"));
    }
    let probe = py
        .detach(|| hawdb::probe_storage(&path))
        .map_err(|error| errors::format_hawdb_error(&error))?;
    storage_probe_to_py(py, &probe)
}

fn upgrade_backup_metadata_to_py<'py>(
    py: Python<'py>,
    meta: &UpgradeBackupMetadata,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("backup_path", meta.backup_path.display().to_string())?;
    dict.set_item("from_revision", meta.from_revision)?;
    dict.set_item("to_revision", meta.to_revision)?;
    dict.set_item("created_unix_secs", meta.created_unix_secs)?;
    dict.set_item("file_count", meta.file_count)?;
    dict.set_item("logical_bytes", meta.logical_bytes)?;
    dict.set_item("deduplicated_bytes", meta.deduplicated_bytes)?;
    dict.set_item("manifest_sha256", &meta.manifest_sha256)?;
    Ok(dict)
}

fn upgrade_status_to_py<'py>(
    py: Python<'py>,
    status: &StorageUpgradeStatus,
) -> PyResult<Bound<'py, PyDict>> {
    let layout = match status.layout {
        StorageLayout::Missing => "missing",
        StorageLayout::Legacy => "legacy",
        StorageLayout::BranchProject => "branch_project",
    };
    let branches = PyList::empty(py);
    for branch in &status.branches {
        let entry = PyDict::new(py);
        entry.set_item("id", branch.id.to_string())?;
        entry.set_item("name", &branch.name)?;
        entry.set_item("is_main", branch.is_main)?;
        entry.set_item("manifest_revision", branch.manifest_revision)?;
        entry.set_item(
            "compatibility",
            storage_compatibility_to_py(py, branch.compatibility)?,
        )?;
        branches.append(entry)?;
    }
    let result = PyDict::new(py);
    result.set_item("layout", layout)?;
    result.set_item("manifest_revision", status.manifest_revision)?;
    result.set_item(
        "compatibility",
        storage_compatibility_to_py(py, status.compatibility)?,
    )?;
    result.set_item("requires_upgrade", status.requires_upgrade)?;
    result.set_item("branches", branches)?;
    match &status.latest_backup {
        Some(meta) => result.set_item("latest_backup", upgrade_backup_metadata_to_py(py, meta)?)?,
        None => result.set_item("latest_backup", py.None())?,
    }
    Ok(result)
}

/// Pure read-only pre-upgrade inspection built on `probe_storage` (#2008).
#[pyfunction]
#[pyo3(signature = (path, backup_dir = None))]
fn upgrade_status(
    py: Python<'_>,
    path: PathBuf,
    backup_dir: Option<PathBuf>,
) -> PyResult<Bound<'_, PyDict>> {
    if path.as_os_str().is_empty() {
        return Err(PyValueError::new_err("database path must not be empty"));
    }
    if backup_dir
        .as_ref()
        .is_some_and(|dir| dir.as_os_str().is_empty())
    {
        return Err(PyValueError::new_err("backup_dir must not be empty"));
    }
    let status = py
        .detach(|| EngineDatabase::upgrade_status(&path, backup_dir.as_deref()))
        .map_err(|error| errors::format_hawdb_error(&error))?;
    upgrade_status_to_py(py, &status)
}

/// Restore a verified pre-upgrade backup into `destination` and run a
/// read-only `scrub_storage` integrity verification pass (#2008).
#[pyfunction]
#[pyo3(signature = (backup_path, destination))]
fn restore_upgrade_backup(
    py: Python<'_>,
    backup_path: PathBuf,
    destination: PathBuf,
) -> PyResult<Bound<'_, PyDict>> {
    if backup_path.as_os_str().is_empty() {
        return Err(PyValueError::new_err("backup_path must not be empty"));
    }
    if destination.as_os_str().is_empty() {
        return Err(PyValueError::new_err("destination must not be empty"));
    }
    hawdb_binding_zstd::install();
    let meta = py
        .detach(|| EngineDatabase::restore_upgrade_backup(&backup_path, &destination))
        .map_err(|error| errors::format_hawdb_error(&error))?;
    upgrade_backup_metadata_to_py(py, &meta)
}

// The `hawdb` Python package is a mixed layout: the public package is the
// hand-written `python/hawdb/` directory, and this native module is built as
// the private `hawdb._hawdb` submodule (`module-name` in pyproject.toml).
#[pymodule]
fn _hawdb(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();

    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    module.add_class::<Database>()?;
    module.add_class::<ConcurrentDatabase>()?;
    #[cfg(feature = "boundary-profiling")]
    module.add_function(wrap_pyfunction!(_boundary_profile_snapshot, module)?)?;
    module.add_class::<QueryResult>()?;
    module.add_class::<QueryCounters>()?;
    module.add_class::<Transaction>()?;
    module.add_class::<ReadTransaction>()?;
    module.add_class::<ConcurrentTransaction>()?;
    module.add_class::<ConcurrentReadTransaction>()?;
    module.add_class::<retained::RetainedCursor>()?;
    module.add_class::<retained::RetainedOptions>()?;
    module.add_class::<retained::RetainedBatch>()?;
    module.add_class::<retained::RetainedBuffer>()?;
    module.add_class::<retained::node::RetainedNodeCursor>()?;
    module.add_class::<retained::node::RetainedNodeView>()?;
    module.add_class::<VectorIndex>()?;
    module.add_class::<SearchProjection>()?;
    module.add_function(wrap_pyfunction!(open, module)?)?;
    module.add_function(wrap_pyfunction!(open_concurrent, module)?)?;
    module.add_function(wrap_pyfunction!(capabilities, module)?)?;
    module.add_function(wrap_pyfunction!(probe_storage, module)?)?;
    module.add_function(wrap_pyfunction!(upgrade_status, module)?)?;
    module.add_function(wrap_pyfunction!(restore_upgrade_backup, module)?)?;

    let exceptions = PyModule::new(py, "hawdb.exceptions")?;
    register_exceptions(py, &exceptions)?;
    module.add_submodule(&exceptions)?;
    // Make `hawdb.exceptions` importable as a package-level module.
    py.import("sys")?
        .getattr("modules")?
        .set_item("hawdb.exceptions", &exceptions)?;

    Ok(())
}
