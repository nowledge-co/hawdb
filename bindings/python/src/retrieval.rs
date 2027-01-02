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

//! Python retrieval bindings: vector index lifecycle and search, full-text
//! BM25 projection search, hybrid RRF search, and `retrieve_knowledge`.
//!
//! All handles stay bound to the thread that created them (raising
//! `RuntimeError` from another thread rather than panicking) and release the
//! Python GIL (`py.detach`) across engine calls.
//!
//! Scope notes matching the Rust `hawdb` crate:
//! - `Database::retrieve_knowledge` does not exist in Rust `hawdb`; Python's
//!   `Database.retrieve_knowledge` is a convenience wrapper over
//!   `SearchIndex::try_search_with_options` (BM25 + vector RRF fusion).
//! - `Database::list_vector_indexes` and automatic on-disk `drop_vector_index`
//!   do not exist as single facade methods in Rust `hawdb`; Python exposes
//!   `vector_index_status(name)` and `unregister_vector_index(name)` backed by
//!   `search_projection_consumer_status` and
//!   `unregister_search_projection_consumer`.
//! - Cypher `CREATE FULLTEXT INDEX` / `CALL text_search(...)` and SQL
//!   `CREATE SEARCH INDEX` work directly through `Database.execute` and
//!   `Database.execute_sql`.

use std::collections::BTreeMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::thread::{self, ThreadId};

use hawdb::{
    compiled_runtime_capabilities, HawDBEmbedded, HawDBError, QueryRequest, QueryStreamOptions,
    RuntimeCapability, RuntimeWorkRequest, SearchDocument, SearchFusionWeights, SearchHit,
    SearchIndex, SearchMode, SearchProjectionConsumer, SearchProjectionConsumerError,
    SearchProjectionConsumerId, SearchProjectionConsumerOptions, SearchProjectionConsumerState,
    SearchProjectionConsumerStatus, SearchQueryError, SearchQueryOptions, SearchRebuildOptions,
    SearchResultSet, Value, VectorDistance, VectorIndexBackend, VectorIndexBuildError,
    VectorIndexBuildOptions, VectorIndexDescriptor, VectorIndexField, VectorIndexLanguageBudget,
    VectorIndexReadError, VectorIndexSqlRequest, VectorIndexTarget,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString};

use crate::database::{
    check_thread_owner, close_slot, lock_slot, take_open_slot, with_open_slot_detached, Database,
};
use crate::errors::{format_hawdb_error, AdmissionError, ExecutionError};
use crate::value::{py_dict_to_params, py_list_to_params, value_to_py};

const VECTOR_INDEX_CLOSED: &str = "vector index is closed";
const VECTOR_INDEX_BUSY: &str = "vector index is already in use";
const SEARCH_PROJECTION_CLOSED: &str = "search projection is closed";
const SEARCH_PROJECTION_BUSY: &str = "search projection is already in use";

/// An open persistent vector index handle backed by a registered
/// `SearchProjectionConsumer`.
///
/// The handle stays bound to the thread that created or opened it; using it
/// from another thread raises `RuntimeError`. Engine calls release the GIL.
#[pyclass(module = "hawdb", name = "VectorIndex")]
pub struct VectorIndex {
    owner: ThreadId,
    open: AtomicBool,
    inner: Mutex<Option<SearchProjectionConsumer>>,
    name: String,
    directory: PathBuf,
}

impl VectorIndex {
    pub(crate) fn new(
        consumer: SearchProjectionConsumer,
        name: String,
        directory: PathBuf,
    ) -> Self {
        Self {
            owner: thread::current().id(),
            open: AtomicBool::new(true),
            inner: Mutex::new(Some(consumer)),
            name,
            directory,
        }
    }

    pub(crate) fn check_owner(&self) -> PyResult<()> {
        check_thread_owner(self.owner, "VectorIndex")
    }

    fn with_consumer_detached<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut SearchProjectionConsumer) -> R + Send,
    ) -> PyResult<R> {
        with_open_slot_detached(
            py,
            &self.open,
            &self.inner,
            VECTOR_INDEX_CLOSED,
            VECTOR_INDEX_BUSY,
            f,
        )
    }

    fn descriptor_field<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&VectorIndexDescriptor) -> R + Send,
    ) -> PyResult<Option<R>> {
        self.check_owner()?;
        self.with_consumer_detached(py, |consumer| {
            consumer
                .vector_index_descriptor()
                .map(|descriptor| descriptor.map(f))
        })?
        .map_err(|error| format_hawdb_error(&error))
    }
}

#[pymethods]
impl VectorIndex {
    /// Registered index name.
    #[getter]
    fn name(&self) -> PyResult<String> {
        self.check_owner()?;
        Ok(self.name.clone())
    }

    /// Filesystem directory holding the index projection generations.
    #[getter]
    fn directory(&self) -> PyResult<String> {
        self.check_owner()?;
        Ok(self.directory.display().to_string())
    }

    /// Whether the handle is still open.
    #[getter]
    fn is_open(&self) -> PyResult<bool> {
        self.check_owner()?;
        Ok(self.open.load(Ordering::Acquire))
    }

    /// Number of indexed vector documents in the active generation.
    #[getter]
    fn document_count(&self, py: Python<'_>) -> PyResult<usize> {
        self.check_owner()?;
        self.with_consumer_detached(py, |consumer| consumer.document_count())?
            .map_err(|error| format_hawdb_error(&error))
    }

    /// Canonical source commit epoch captured by the active generation.
    #[getter]
    fn source_epoch(&self, py: Python<'_>) -> PyResult<Option<u64>> {
        self.check_owner()?;
        self.with_consumer_detached(py, |consumer| consumer.canonical_vector_source_epoch())?
            .map_err(|error| format_hawdb_error(&error))
    }

    /// Vector dimensionality derived from the canonical schema.
    #[getter]
    fn dimension(&self, py: Python<'_>) -> PyResult<Option<u32>> {
        self.descriptor_field(py, |descriptor| descriptor.dimension().get())
    }

    /// Distance metric name (`"cosine"` or `"euclidean"`).
    #[getter]
    fn distance(&self, py: Python<'_>) -> PyResult<Option<&'static str>> {
        self.descriptor_field(py, |descriptor| distance_name(descriptor.distance()))
    }

    /// Backend algorithm name (`"diskann"` or `"rabitq"`).
    #[getter]
    fn backend(&self, py: Python<'_>) -> PyResult<Option<&'static str>> {
        self.descriptor_field(py, |descriptor| descriptor.backend().name())
    }

    /// Target source kind (`"sql_column"` or `"node_property"`).
    #[getter]
    fn target_kind(&self, py: Python<'_>) -> PyResult<Option<&'static str>> {
        self.descriptor_field(py, |descriptor| match descriptor.target() {
            VectorIndexTarget::Relational { .. } => "sql_column",
            VectorIndexTarget::NodeProperty { .. } => "node_property",
        })
    }

    /// Target table name.
    #[getter]
    fn target_table(&self, py: Python<'_>) -> PyResult<Option<String>> {
        self.descriptor_field(py, |descriptor| match descriptor.target() {
            VectorIndexTarget::Relational { table, .. }
            | VectorIndexTarget::NodeProperty { table, .. } => table.clone(),
        })
    }

    /// Target SQL column or node property name.
    #[getter]
    fn target_field(&self, py: Python<'_>) -> PyResult<Option<String>> {
        self.descriptor_field(py, |descriptor| match descriptor.target() {
            VectorIndexTarget::Relational { column, .. } => column.clone(),
            VectorIndexTarget::NodeProperty { property, .. } => property.clone(),
        })
    }

    /// Closes the handle. Safe to call more than once.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.check_owner()?;
        close_slot(py, &self.open, &self.inner, VECTOR_INDEX_BUSY)
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        slf.borrow(py).check_owner()?;
        Ok(slf)
    }

    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: &Bound<'_, PyAny>,
        _exc_value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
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
        format!(
            "hawdb.VectorIndex({:?}, {:?}, {})",
            self.name,
            self.directory.display(),
            state
        )
    }
}

/// An in-memory search projection built from a database's canonical nodes
/// (`Memory`, `Message`, `Entity`, `Source`, `SourceChunk`, `Community`) for
/// BM25 full-text, vector, and hybrid RRF retrieval.
///
/// Bound to the thread that built it; engine calls release the GIL.
#[pyclass(module = "hawdb", name = "SearchProjection")]
pub struct SearchProjection {
    owner: ThreadId,
    open: AtomicBool,
    inner: Mutex<Option<SearchIndex>>,
}

impl SearchProjection {
    pub(crate) fn new(index: SearchIndex) -> Self {
        Self {
            owner: thread::current().id(),
            open: AtomicBool::new(true),
            inner: Mutex::new(Some(index)),
        }
    }

    pub(crate) fn check_owner(&self) -> PyResult<()> {
        check_thread_owner(self.owner, "SearchProjection")
    }

    fn with_index_detached<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut SearchIndex) -> R + Send,
    ) -> PyResult<R> {
        with_open_slot_detached(
            py,
            &self.open,
            &self.inner,
            SEARCH_PROJECTION_CLOSED,
            SEARCH_PROJECTION_BUSY,
            f,
        )
    }
}

#[pymethods]
impl SearchProjection {
    /// Creates an empty in-memory search projection.
    #[new]
    fn py_new() -> Self {
        Self::new(SearchIndex::in_memory())
    }

    /// Whether the projection handle is still open.
    #[getter]
    fn is_open(&self) -> PyResult<bool> {
        self.check_owner()?;
        Ok(self.open.load(Ordering::Acquire))
    }

    /// Number of indexed documents in this projection.
    #[getter]
    fn document_count(&self, py: Python<'_>) -> PyResult<usize> {
        self.check_owner()?;
        self.with_index_detached(py, |index| index.document_count())
    }

    /// Inserts or replaces a document in this in-memory search projection.
    ///
    /// Note that `Database.build_search_projection` calls Rust's
    /// `projection_row_from_node`, which sets `embedding: None`; call
    /// `upsert_document` to attach embeddings for hybrid BM25 + vector RRF.
    #[pyo3(signature = (id, title, content, *, embedding = None, metadata = None))]
    fn upsert_document(
        &self,
        py: Python<'_>,
        id: &str,
        title: &str,
        content: &str,
        embedding: Option<Vec<f32>>,
        metadata: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        self.check_owner()?;
        let mut meta_map = BTreeMap::new();
        if let Some(dict) = metadata {
            for (key, value) in dict.iter() {
                let key = key.cast::<PyString>()?.to_str()?.to_owned();
                let value = value.cast::<PyString>()?.to_str()?.to_owned();
                meta_map.insert(key, value);
            }
        }
        let doc = SearchDocument {
            id: id.to_owned(),
            title: title.to_owned(),
            content: content.to_owned(),
            embedding,
            metadata: meta_map,
        };
        self.with_index_detached(py, move |index| index.upsert(doc))?
            .map_err(|error| format_hawdb_error(&error))
    }

    /// Execute a full-text (`"text"`), vector (`"vector"`), or hybrid RRF
    /// (`"hybrid"`) search against this projection.
    #[pyo3(signature = (query_text = "", query_embedding = None, *, mode = "hybrid", limit = 10, offset = 0, rank_window = None, vector_weight = 1.0, text_weight = 1.0, metadata_filters = None))]
    #[allow(clippy::too_many_arguments)]
    fn search<'py>(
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
        self.check_owner()?;
        let parsed_mode = parse_search_mode(mode)?;
        let options = build_search_query_options(
            limit,
            offset,
            rank_window,
            vector_weight,
            text_weight,
            metadata_filters,
        )?;
        let query_text = query_text.to_owned();
        let result = self
            .with_index_detached(py, move |index| {
                index.try_search_with_options(
                    &query_text,
                    query_embedding.as_deref(),
                    parsed_mode,
                    options,
                )
            })?
            .map_err(|error| format_hawdb_error(&error))?;
        search_result_to_py(py, &result)
    }

    /// Closes the projection handle. Safe to call more than once.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.check_owner()?;
        close_slot(py, &self.open, &self.inner, SEARCH_PROJECTION_BUSY)
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        slf.borrow(py).check_owner()?;
        Ok(slf)
    }

    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: &Bound<'_, PyAny>,
        _exc_value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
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
        format!("hawdb.SearchProjection({state})")
    }
}

fn distance_name(distance: VectorDistance) -> &'static str {
    match distance {
        VectorDistance::Cosine => "cosine",
        VectorDistance::Euclidean => "euclidean",
    }
}

fn parse_distance(distance: &str) -> PyResult<VectorDistance> {
    if distance.eq_ignore_ascii_case("cosine") {
        Ok(VectorDistance::Cosine)
    } else if distance.eq_ignore_ascii_case("euclidean") || distance.eq_ignore_ascii_case("l2") {
        Ok(VectorDistance::Euclidean)
    } else {
        Err(PyValueError::new_err(format!(
            "unknown distance {distance:?}; expected 'cosine' or 'euclidean'"
        )))
    }
}

fn parse_backend(
    backend: &str,
    max_degree: u32,
    build_beam: u32,
    alpha_milli: u32,
    bit_width: u8,
    segment_rows: u32,
    transform_seed: u64,
) -> PyResult<VectorIndexBackend> {
    if backend.eq_ignore_ascii_case("diskann") {
        Ok(VectorIndexBackend::DiskAnn {
            max_degree,
            build_beam,
            alpha_milli,
            lsg: None,
        })
    } else if backend.eq_ignore_ascii_case("rabitq") {
        Ok(VectorIndexBackend::RaBitQ {
            bit_width,
            segment_rows,
            transform_seed,
        })
    } else {
        Err(PyValueError::new_err(format!(
            "unknown backend {backend:?}; expected 'diskann' or 'rabitq'"
        )))
    }
}

fn parse_search_mode(mode: &str) -> PyResult<SearchMode> {
    if mode.eq_ignore_ascii_case("hybrid") {
        Ok(SearchMode::Hybrid)
    } else if mode.eq_ignore_ascii_case("vector") {
        Ok(SearchMode::Vector)
    } else if mode.eq_ignore_ascii_case("text") || mode.eq_ignore_ascii_case("fulltext") {
        Ok(SearchMode::Text)
    } else {
        Err(PyValueError::new_err(format!(
            "unknown search mode {mode:?}; expected 'hybrid', 'vector', or 'text'"
        )))
    }
}

fn require_capability(capability: RuntimeCapability) -> PyResult<()> {
    compiled_runtime_capabilities()
        .require(capability)
        .map_err(|error| format_hawdb_error(&error))
}

fn require_any_search_capability() -> PyResult<()> {
    let compiled = compiled_runtime_capabilities();
    if compiled.full_text_search || compiled.vector_search {
        Ok(())
    } else {
        Err(format_hawdb_error(&HawDBError::CapabilityUnavailable {
            capability: RuntimeCapability::FullTextSearch,
        }))
    }
}

fn require_mode_capability(mode: SearchMode) -> PyResult<()> {
    if matches!(mode, SearchMode::Text | SearchMode::Hybrid) {
        require_capability(RuntimeCapability::FullTextSearch)?;
    }
    if matches!(mode, SearchMode::Vector | SearchMode::Hybrid) {
        require_capability(RuntimeCapability::VectorSearch)?;
    }
    Ok(())
}

fn nonzero_usize(value: usize, name: &str) -> PyResult<NonZeroUsize> {
    NonZeroUsize::new(value).ok_or_else(|| PyValueError::new_err(format!("{name} must be > 0")))
}

fn nonzero_u64(value: u64, name: &str) -> PyResult<NonZeroU64> {
    NonZeroU64::new(value).ok_or_else(|| PyValueError::new_err(format!("{name} must be > 0")))
}

fn format_consumer_error(error: &SearchProjectionConsumerError) -> PyErr {
    match error {
        SearchProjectionConsumerError::Database(inner) => format_hawdb_error(inner),
        other => {
            let code = match other {
                SearchProjectionConsumerError::InvalidHandle => "invalid_handle",
                SearchProjectionConsumerError::AlreadyRegistered => "already_registered",
                SearchProjectionConsumerError::RegistryFull => "registry_full",
                SearchProjectionConsumerError::SourceNotDurable => "source_not_durable",
                SearchProjectionConsumerError::RebuildRequired(_) => "rebuild_required",
                SearchProjectionConsumerError::Database(_) => unreachable!(),
            };
            let exception = ExecutionError::new_err(other.to_string());
            Python::attach(|py| {
                let value = exception.value(py);
                let attrs = value
                    .setattr("code", code)
                    .and_then(|()| value.setattr("kind", code))
                    .and_then(|()| value.setattr("retryable", false));
                attrs.err().unwrap_or(exception)
            })
        }
    }
}

fn format_admission_error(error: &hawdb::RuntimeAdmissionError) -> PyErr {
    let exception = AdmissionError::new_err(error.to_string());
    Python::attach(|py| {
        let value = exception.value(py);
        let attrs = value
            .setattr("code", error.code.as_str())
            .and_then(|()| value.setattr("retryable", error.is_retryable()));
        attrs.err().unwrap_or(exception)
    })
}

fn format_vector_build_error(error: &VectorIndexBuildError) -> PyErr {
    match error {
        VectorIndexBuildError::Consumer(inner) => format_consumer_error(inner),
        VectorIndexBuildError::Source(inner) => ExecutionError::new_err(inner.to_string()),
        VectorIndexBuildError::Query(inner) => format_hawdb_error(inner),
        VectorIndexBuildError::Admission(inner) => format_admission_error(inner),
    }
}

fn format_vector_read_error(error: &VectorIndexReadError) -> PyErr {
    match error {
        VectorIndexReadError::Query(inner) => format_hawdb_error(inner),
        VectorIndexReadError::Admission(inner) => format_admission_error(inner),
        VectorIndexReadError::Index(SearchQueryError::Query(inner)) => format_hawdb_error(inner),
        VectorIndexReadError::Index(SearchQueryError::Retention(inner)) => {
            ExecutionError::new_err(inner.to_string())
        }
        other => {
            let code = match other {
                VectorIndexReadError::DatabaseMismatch => "database_mismatch",
                VectorIndexReadError::BranchMismatch => "branch_mismatch",
                VectorIndexReadError::SourceEpochMismatch { .. } => "source_epoch_mismatch",
                VectorIndexReadError::SchemaMismatch => "schema_mismatch",
                VectorIndexReadError::Query(_)
                | VectorIndexReadError::Admission(_)
                | VectorIndexReadError::Index(_) => unreachable!(),
            };
            let exception = ExecutionError::new_err(other.to_string());
            Python::attach(|py| {
                let value = exception.value(py);
                let attrs = value
                    .setattr("code", code)
                    .and_then(|()| value.setattr("kind", code))
                    .and_then(|()| value.setattr("retryable", false));
                attrs.err().unwrap_or(exception)
            })
        }
    }
}

/// Acquires both the `Database` and `VectorIndex` slots before releasing the
/// GIL, guaranteeing both handles are always restored even on busy/closed error
/// or panic.
fn with_db_and_consumer_safe<R: Send>(
    py: Python<'_>,
    database: &Database,
    index: &VectorIndex,
    f: impl FnOnce(&mut HawDBEmbedded, &mut SearchProjectionConsumer) -> R + Send,
) -> PyResult<R> {
    database.check_owner()?;
    index.check_owner()?;
    let mut embedded = database.take_embedded()?;
    let mut consumer = match take_open_slot(
        &index.open,
        &index.inner,
        VECTOR_INDEX_CLOSED,
        VECTOR_INDEX_BUSY,
    ) {
        Ok(consumer) => consumer,
        Err(error) => {
            database.restore_embedded(embedded);
            return Err(error);
        }
    };
    let (outcome, embedded, consumer) = py.detach(move || {
        let outcome = catch_unwind(AssertUnwindSafe(|| f(&mut embedded, &mut consumer)));
        (outcome, embedded, consumer)
    });
    database.restore_embedded(embedded);
    *lock_slot(&index.inner) = Some(consumer);
    match outcome {
        Ok(value) => Ok(value),
        Err(payload) => resume_unwind(payload),
    }
}

fn with_db_and_projection_safe<R: Send>(
    py: Python<'_>,
    database: &Database,
    projection: &SearchProjection,
    f: impl FnOnce(&mut HawDBEmbedded, &mut SearchIndex) -> R + Send,
) -> PyResult<R> {
    database.check_owner()?;
    projection.check_owner()?;
    let mut embedded = database.take_embedded()?;
    let mut index = match take_open_slot(
        &projection.open,
        &projection.inner,
        SEARCH_PROJECTION_CLOSED,
        SEARCH_PROJECTION_BUSY,
    ) {
        Ok(index) => index,
        Err(error) => {
            database.restore_embedded(embedded);
            return Err(error);
        }
    };
    let (outcome, embedded, index) = py.detach(move || {
        let outcome = catch_unwind(AssertUnwindSafe(|| f(&mut embedded, &mut index)));
        (outcome, embedded, index)
    });
    database.restore_embedded(embedded);
    *lock_slot(&projection.inner) = Some(index);
    match outcome {
        Ok(value) => Ok(value),
        Err(payload) => resume_unwind(payload),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_options_from_overrides(
    existing: Option<&VectorIndexDescriptor>,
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
) -> PyResult<VectorIndexBuildOptions> {
    let mut options = VectorIndexBuildOptions::default();
    if let Some(descriptor) = existing {
        options.distance = descriptor.distance();
        options.backend = descriptor.backend();
    }
    if let Some(distance) = distance {
        options.distance = parse_distance(distance)?;
    }
    if let Some(backend) = backend {
        options.backend = parse_backend(
            backend,
            max_degree.unwrap_or(32),
            build_beam.unwrap_or(128),
            alpha_milli.unwrap_or(1200),
            bit_width.unwrap_or(4),
            segment_rows.unwrap_or(1024),
            transform_seed.unwrap_or(0),
        )?;
    } else if max_degree.is_some()
        || build_beam.is_some()
        || alpha_milli.is_some()
        || bit_width.is_some()
        || segment_rows.is_some()
        || transform_seed.is_some()
    {
        options.backend = match options.backend {
            VectorIndexBackend::DiskAnn {
                max_degree: cur_deg,
                build_beam: cur_beam,
                alpha_milli: cur_alpha,
                lsg,
            } => VectorIndexBackend::DiskAnn {
                max_degree: max_degree.unwrap_or(cur_deg),
                build_beam: build_beam.unwrap_or(cur_beam),
                alpha_milli: alpha_milli.unwrap_or(cur_alpha),
                lsg,
            },
            VectorIndexBackend::RaBitQ {
                bit_width: cur_bits,
                segment_rows: cur_rows,
                transform_seed: cur_seed,
            } => VectorIndexBackend::RaBitQ {
                bit_width: bit_width.unwrap_or(cur_bits),
                segment_rows: segment_rows.unwrap_or(cur_rows),
                transform_seed: transform_seed.unwrap_or(cur_seed),
            },
        };
    }
    if let Some(memory_bytes) = memory_bytes {
        options.memory_bytes = nonzero_usize(memory_bytes, "memory_bytes")?;
    }
    if let Some(max_documents) = max_documents {
        options.max_documents = nonzero_usize(max_documents, "max_documents")?;
    }
    if let Some(bytes) = max_generation_bytes {
        options.max_generation_bytes = Some(
            std::num::NonZeroU64::new(bytes)
                .ok_or_else(|| PyValueError::new_err("max_generation_bytes must be positive"))?,
        );
    }
    Ok(options)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_vector_index(
    database: &Database,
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
) -> PyResult<VectorIndex> {
    database.check_owner()?;
    require_capability(RuntimeCapability::VectorSearch)?;
    if directory.as_os_str().is_empty() {
        return Err(PyValueError::new_err("directory must not be empty"));
    }
    let field = match (column, property) {
        (Some(column), None) => VectorIndexField::SqlColumn {
            table: table.to_owned(),
            column,
        },
        (None, Some(property)) => VectorIndexField::NodeProperty {
            table: table.to_owned(),
            property,
        },
        _ => {
            return Err(PyValueError::new_err(
                "specify exactly one of 'column' or 'property'",
            ));
        }
    };
    let options = build_options_from_overrides(
        None,
        Some(distance),
        Some(backend),
        memory_bytes,
        max_documents,
        max_generation_bytes,
        Some(max_degree),
        Some(build_beam),
        Some(alpha_milli),
        Some(bit_width),
        Some(segment_rows),
        Some(transform_seed),
    )?;
    let consumer_options =
        SearchProjectionConsumerOptions::new(nonzero_u64(max_idle_commits, "max_idle_commits")?);
    let owned_name = name.to_owned();
    let owned_dir = directory.clone();
    let consumer = database
        .with_embedded_detached(py, move |embedded| {
            embedded.database_mut().create_vector_index(
                &owned_name,
                &field,
                &owned_dir,
                consumer_options,
                options,
            )
        })?
        .map_err(|error| format_vector_build_error(&error))?;
    Ok(VectorIndex::new(consumer, name.to_owned(), directory))
}

pub(crate) fn open_vector_index(
    database: &Database,
    py: Python<'_>,
    name: &str,
    directory: PathBuf,
    memory_bytes: Option<u64>,
) -> PyResult<VectorIndex> {
    database.check_owner()?;
    require_capability(RuntimeCapability::VectorSearch)?;
    if directory.as_os_str().is_empty() {
        return Err(PyValueError::new_err("directory must not be empty"));
    }
    let id = SearchProjectionConsumerId::new(name).map_err(|error| format_hawdb_error(&error))?;
    let mut task = hawdb::RuntimeTaskContext::default();
    if let Some(bytes) = memory_bytes {
        if bytes == 0 {
            return Err(PyValueError::new_err("memory_bytes must be positive"));
        }
        task = task.with_memory_reservation(hawdb::RuntimeMemoryReservation::new(bytes, bytes));
    }
    let owned_dir = directory.clone();
    let consumer = database
        .with_embedded_detached(py, move |embedded| {
            embedded
                .database_mut()
                .open_search_projection_consumer_with_task(&id, &owned_dir, task)
        })?
        .map_err(|error| format_consumer_error(&error))?;
    Ok(VectorIndex::new(consumer, name.to_owned(), directory))
}

pub(crate) fn vector_index_status<'py>(
    database: &Database,
    py: Python<'py>,
    name: &str,
) -> PyResult<Bound<'py, PyDict>> {
    database.check_owner()?;
    let id = SearchProjectionConsumerId::new(name).map_err(|error| format_hawdb_error(&error))?;
    let status = database
        .with_embedded_detached(py, move |embedded| {
            embedded.database().search_projection_consumer_status(&id)
        })?
        .map_err(|error| format_consumer_error(&error))?;
    consumer_status_to_py(py, &status)
}

fn consumer_status_to_py<'py>(
    py: Python<'py>,
    status: &SearchProjectionConsumerStatus,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("name", status.consumer_id.as_str())?;
    let (state, rebuild_reason) = match &status.state {
        SearchProjectionConsumerState::Unverified => ("unverified", None),
        SearchProjectionConsumerState::Active => ("active", None),
        SearchProjectionConsumerState::RebuildRequired(reason) => {
            ("rebuild_required", Some(format!("{reason:?}")))
        }
    };
    dict.set_item("state", state)?;
    dict.set_item("rebuild_reason", rebuild_reason)?;
    dict.set_item(
        "durable_complete_through_commit_epoch",
        status.durable_complete_through_commit_epoch,
    )?;
    dict.set_item("expires_at_commit_epoch", status.expires_at_commit_epoch)?;
    dict.set_item(
        "reopen_memory_at_least_bytes",
        status.reopen_memory_at_least_bytes,
    )?;
    dict.set_item(
        "minimum_valid_consumer_commit_epoch",
        status.minimum_valid_consumer_commit_epoch,
    )?;
    dict.set_item("source_commit_epoch", status.changefeed.graph_commit_epoch)?;
    Ok(dict)
}

pub(crate) fn unregister_vector_index(
    database: &Database,
    py: Python<'_>,
    name: &str,
) -> PyResult<()> {
    database.check_owner()?;
    let id = SearchProjectionConsumerId::new(name).map_err(|error| format_hawdb_error(&error))?;
    database
        .with_embedded_detached(py, move |embedded| {
            embedded
                .database_mut()
                .unregister_search_projection_consumer(&id)
        })?
        .map_err(|error| format_consumer_error(&error))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn catch_up_vector_index<'py>(
    database: &Database,
    py: Python<'py>,
    index: &VectorIndex,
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
    require_capability(RuntimeCapability::VectorSearch)?;
    let existing = index.descriptor_field(py, Clone::clone)?;
    let options = build_options_from_overrides(
        existing.as_ref(),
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
    )?;
    let report = with_db_and_consumer_safe(py, database, index, move |embedded, consumer| {
        embedded
            .database_mut()
            .catch_up_vector_index(consumer, options)
    })?
    .map_err(|error| format_vector_build_error(&error))?;
    let dict = PyDict::new(py);
    dict.set_item("base_epoch", report.base_epoch)?;
    dict.set_item("source_epoch", report.source_epoch)?;
    dict.set_item("mapped_candidates", report.mapped_candidates)?;
    dict.set_item("upserted_vectors", report.upserted_vectors)?;
    dict.set_item("retraction_candidates", report.retraction_candidates)?;
    dict.set_item("feed_work", report.feed_work)?;
    dict.set_item("feed_items", report.feed_items)?;
    dict.set_item("feed_bytes", report.feed_bytes)?;
    Ok(dict)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn rebuild_vector_index(
    database: &Database,
    py: Python<'_>,
    index: &VectorIndex,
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
    require_capability(RuntimeCapability::VectorSearch)?;
    let existing = index.descriptor_field(py, Clone::clone)?;
    let options = build_options_from_overrides(
        existing.as_ref(),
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
    )?;
    with_db_and_consumer_safe(py, database, index, move |embedded, consumer| {
        embedded
            .database_mut()
            .rebuild_vector_index(consumer, options)
    })?
    .map_err(|error| format_vector_build_error(&error))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn vector_search<'py>(
    database: &Database,
    py: Python<'py>,
    index: &VectorIndex,
    embedding: Vec<f32>,
    top_k: usize,
    candidates: usize,
    permit_memory_bytes: u64,
    permit_result_bytes: u64,
) -> PyResult<Bound<'py, PyList>> {
    require_capability(RuntimeCapability::VectorSearch)?;
    if embedding.is_empty() {
        return Err(PyValueError::new_err("embedding must not be empty"));
    }
    let top_k_nz = nonzero_usize(top_k, "top_k")?;
    let candidates_nz = nonzero_usize(candidates, "candidates")?;
    if top_k > candidates {
        return Err(PyValueError::new_err("top_k must be <= candidates"));
    }
    let hits: Vec<(String, f64)> =
        with_db_and_consumer_safe(py, database, index, move |embedded, consumer| {
            let db = embedded.database_mut();
            let permit = db
                .search_projection_consumer_read_permit(
                    RuntimeWorkRequest::foreground_query(permit_memory_bytes, permit_result_bytes)
                        .with_io_wave_slots(1),
                )
                .map_err(VectorIndexReadError::Query)?;
            let read = db
                .begin_read_transaction()
                .map_err(VectorIndexReadError::Query)?
                .bind_vector_index(consumer, &permit)?;
            let output = read.query_candidates(
                &permit,
                Default::default(),
                &embedding,
                candidates_nz,
                top_k_nz,
            )?;
            Ok::<_, VectorIndexReadError>(
                output
                    .hits()
                    .iter()
                    .map(|hit| (hit.id.clone(), hit.distance))
                    .collect(),
            )
        })?
        .map_err(|error| format_vector_read_error(&error))?;
    let list = PyList::empty(py);
    for (id, distance) in hits {
        let entry = PyDict::new(py);
        entry.set_item("id", id)?;
        entry.set_item("distance", distance)?;
        list.append(entry)?;
    }
    Ok(list)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn query_vector_index<'py>(
    database: &Database,
    py: Python<'py>,
    index: &VectorIndex,
    cypher: &str,
    params: Option<&Bound<'py, PyDict>>,
    permit_memory_bytes: u64,
    permit_result_bytes: u64,
    index_working_bytes: usize,
    index_result_bytes: usize,
) -> PyResult<Bound<'py, PyList>> {
    require_capability(RuntimeCapability::VectorSearch)?;
    let budget = VectorIndexLanguageBudget {
        index_working_bytes: nonzero_usize(index_working_bytes, "index_working_bytes")?,
        index_result_bytes: nonzero_usize(index_result_bytes, "index_result_bytes")?,
    };
    let parameters = match params {
        Some(dict) => py_dict_to_params(dict)?,
        None => BTreeMap::new(),
    };
    let cypher = cypher.to_owned();
    let rows: Vec<BTreeMap<String, Value>> =
        with_db_and_consumer_safe(py, database, index, move |embedded, consumer| {
            let db = embedded.database_mut();
            let permit = db
                .search_projection_consumer_read_permit(
                    RuntimeWorkRequest::foreground_query(permit_memory_bytes, permit_result_bytes)
                        .with_io_wave_slots(1),
                )
                .map_err(VectorIndexReadError::Query)?;
            let mut read = db
                .begin_read_transaction()
                .map_err(VectorIndexReadError::Query)?
                .bind_vector_index(consumer, &permit)?;
            let mut collected = Vec::new();
            read.query_cypher_streaming(
                &permit,
                budget,
                QueryRequest::new(&cypher).with_params(&parameters),
                |row| {
                    collected.push(row);
                    Ok(())
                },
            )?;
            Ok::<_, VectorIndexReadError>(collected)
        })?
        .map_err(|error| format_vector_read_error(&error))?;
    rows_to_py(py, &rows)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn query_vector_index_sql<'py>(
    database: &Database,
    py: Python<'py>,
    index: &VectorIndex,
    sql: &str,
    params: Option<&Bound<'py, PyList>>,
    permit_memory_bytes: u64,
    permit_result_bytes: u64,
    index_working_bytes: usize,
    index_result_bytes: usize,
) -> PyResult<Bound<'py, PyList>> {
    require_capability(RuntimeCapability::VectorSearch)?;
    let budget = VectorIndexLanguageBudget {
        index_working_bytes: nonzero_usize(index_working_bytes, "index_working_bytes")?,
        index_result_bytes: nonzero_usize(index_result_bytes, "index_result_bytes")?,
    };
    let parameters = match params {
        Some(list) => py_list_to_params(list)?,
        None => Vec::new(),
    };
    let sql = sql.to_owned();
    let rows: Vec<BTreeMap<String, Value>> =
        with_db_and_consumer_safe(py, database, index, move |embedded, consumer| {
            let db = embedded.database_mut();
            let permit = db
                .search_projection_consumer_read_permit(
                    RuntimeWorkRequest::foreground_query(permit_memory_bytes, permit_result_bytes)
                        .with_io_wave_slots(1),
                )
                .map_err(VectorIndexReadError::Query)?;
            let read = db
                .begin_read_transaction()
                .map_err(VectorIndexReadError::Query)?
                .bind_vector_index(consumer, &permit)?;
            let mut collected = Vec::new();
            read.query_sql_streaming(
                &permit,
                budget,
                VectorIndexSqlRequest {
                    sql: &sql,
                    parameters: &parameters,
                    output_limits: QueryStreamOptions::default(),
                    task: Default::default(),
                },
                |row| {
                    collected.push(row);
                    Ok(())
                },
            )?;
            Ok::<_, VectorIndexReadError>(collected)
        })?
        .map_err(|error| format_vector_read_error(&error))?;
    rows_to_py(py, &rows)
}

fn rows_to_py<'py>(
    py: Python<'py>,
    rows: &[BTreeMap<String, Value>],
) -> PyResult<Bound<'py, PyList>> {
    let list = PyList::empty(py);
    for row in rows {
        let dict = PyDict::new(py);
        for (key, value) in row {
            dict.set_item(key, value_to_py(py, value)?)?;
        }
        list.append(dict)?;
    }
    Ok(list)
}

fn build_search_query_options(
    limit: usize,
    offset: usize,
    rank_window: Option<usize>,
    vector_weight: f64,
    text_weight: f64,
    metadata_filters: Option<&Bound<'_, PyDict>>,
) -> PyResult<SearchQueryOptions> {
    if !vector_weight.is_finite() || vector_weight < 0.0 {
        return Err(PyValueError::new_err(
            "vector_weight must be a finite non-negative float",
        ));
    }
    if !text_weight.is_finite() || text_weight < 0.0 {
        return Err(PyValueError::new_err(
            "text_weight must be a finite non-negative float",
        ));
    }
    let mut filters = BTreeMap::new();
    if let Some(dict) = metadata_filters {
        for (key, value) in dict.iter() {
            let key = key.cast::<PyString>()?.to_str()?.to_owned();
            let value = value.cast::<PyString>()?.to_str()?.to_owned();
            filters.insert(key, value);
        }
    }
    Ok(SearchQueryOptions {
        limit,
        offset,
        rank_window,
        fusion_weights: SearchFusionWeights {
            vector_weight,
            text_weight,
        },
        metadata_filters: filters,
        policy_epoch: None,
    })
}

fn search_hit_to_py<'py>(py: Python<'py>, hit: &SearchHit) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("id", &hit.id)?;
    dict.set_item("score", hit.score)?;
    dict.set_item("vector_score", hit.vector_score)?;
    dict.set_item("text_score", hit.text_score)?;
    dict.set_item("rrf_score", hit.rrf_score)?;
    dict.set_item("vector_rrf_score", hit.vector_rrf_score)?;
    dict.set_item("text_rrf_score", hit.text_rrf_score)?;
    dict.set_item("vector_rank", hit.vector_rank)?;
    dict.set_item("text_rank", hit.text_rank)?;
    dict.set_item("kind", &hit.kind)?;
    dict.set_item("external_id", &hit.external_id)?;
    dict.set_item("source_id", &hit.source_id)?;
    dict.set_item("matched_terms", &hit.matched_terms)?;
    Ok(dict)
}

fn search_result_to_py<'py>(
    py: Python<'py>,
    result: &SearchResultSet,
) -> PyResult<Bound<'py, PyDict>> {
    let hits = PyList::empty(py);
    for hit in &result.hits {
        hits.append(search_hit_to_py(py, hit)?)?;
    }
    let dict = PyDict::new(py);
    dict.set_item("hits", hits)?;
    dict.set_item("total_hits", result.total_hits)?;
    dict.set_item("limit", result.limit)?;
    dict.set_item("offset", result.offset)?;
    dict.set_item("truncated", result.truncated)?;
    dict.set_item("document_count", result.document_count)?;
    dict.set_item("filtered_document_count", result.filtered_document_count)?;
    dict.set_item("rank_window", result.rank_window)?;
    dict.set_item("fallback_reasons", &result.fallback_reasons)?;
    Ok(dict)
}

pub(crate) fn build_search_projection(
    database: &Database,
    py: Python<'_>,
    max_rows: Option<usize>,
) -> PyResult<SearchProjection> {
    database.check_owner()?;
    require_any_search_capability()?;
    let options = SearchRebuildOptions { max_rows };
    let index = database
        .with_embedded_detached(py, move |embedded| {
            let mut index = SearchIndex::in_memory();
            embedded
                .database()
                .rebuild_search_projection(&mut index, options)?;
            Ok::<_, HawDBError>(index)
        })?
        .map_err(|error| format_hawdb_error(&error))?;
    Ok(SearchProjection::new(index))
}

pub(crate) fn rebuild_search_projection<'py>(
    database: &Database,
    py: Python<'py>,
    projection: &SearchProjection,
    max_rows: Option<usize>,
) -> PyResult<Bound<'py, PyDict>> {
    require_any_search_capability()?;
    let options = SearchRebuildOptions { max_rows };
    let summary = with_db_and_projection_safe(py, database, projection, move |embedded, index| {
        embedded
            .database()
            .rebuild_search_projection(index, options)
    })?
    .map_err(|error| format_hawdb_error(&error))?;
    let dict = PyDict::new(py);
    dict.set_item("scanned_nodes", summary.scanned_nodes)?;
    dict.set_item("indexed_documents", summary.indexed_documents)?;
    Ok(dict)
}

pub(crate) fn fulltext_search<'py>(
    database: &Database,
    py: Python<'py>,
    query_text: &str,
    limit: usize,
    offset: usize,
    metadata_filters: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyList>> {
    database.check_owner()?;
    require_capability(RuntimeCapability::FullTextSearch)?;
    let options = build_search_query_options(limit, offset, None, 1.0, 1.0, metadata_filters)?;
    let query_text = query_text.to_owned();
    let result = database
        .with_embedded_detached(py, move |embedded| {
            let mut index = SearchIndex::in_memory();
            embedded
                .database()
                .rebuild_search_projection(&mut index, SearchRebuildOptions::default())?;
            index.try_search_with_options(&query_text, None, SearchMode::Text, options)
        })?
        .map_err(|error| format_hawdb_error(&error))?;
    let hits = PyList::empty(py);
    for hit in &result.hits {
        hits.append(search_hit_to_py(py, hit)?)?;
    }
    Ok(hits)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn hybrid_search<'py>(
    database: &Database,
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
    database.check_owner()?;
    let parsed_mode = parse_search_mode(mode)?;
    require_mode_capability(parsed_mode)?;
    let options = build_search_query_options(
        limit,
        offset,
        rank_window,
        vector_weight,
        text_weight,
        metadata_filters,
    )?;
    let query_text = query_text.to_owned();
    let result = database
        .with_embedded_detached(py, move |embedded| {
            let mut index = SearchIndex::in_memory();
            embedded
                .database()
                .rebuild_search_projection(&mut index, SearchRebuildOptions::default())?;
            index.try_search_with_options(
                &query_text,
                query_embedding.as_deref(),
                parsed_mode,
                options,
            )
        })?
        .map_err(|error| format_hawdb_error(&error))?;
    search_result_to_py(py, &result)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn retrieve_knowledge<'py>(
    database: &Database,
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
    let mode = match (query_text.trim().is_empty(), query_embedding.is_some()) {
        (false, true) => "hybrid",
        (false, false) => "text",
        (true, true) => "vector",
        (true, false) => "text",
    };
    hybrid_search(
        database,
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

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::exceptions::PyRuntimeError;
    use std::path::Path;
    use std::sync::Arc;
    use std::thread;

    const DEFAULT_PERMIT_MEMORY_BYTES: u64 = 64 << 20;
    const DEFAULT_PERMIT_RESULT_BYTES: u64 = 1 << 20;
    const DEFAULT_INDEX_WORKING_BYTES: usize = 16 << 20;
    const DEFAULT_INDEX_RESULT_BYTES: usize = 256 << 10;

    struct TempDir(PathBuf);

    use std::sync::atomic::AtomicU64;
    use std::time::{SystemTime, UNIX_EPOCH};

    static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir =
                std::env::temp_dir().join(format!("{prefix}-{}-{nanos}-{seq}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn open_file_db(py: Python<'_>, path: &Path) -> Py<Database> {
        let db = crate::open(
            py,
            Some(path.to_path_buf()),
            false,
            None,
            None,
            None,
            false,
            None,
            None,
        )
        .unwrap();
        Py::new(py, db).unwrap()
    }

    fn open_memory_db(py: Python<'_>) -> Py<Database> {
        let db = crate::open(py, None, false, None, None, None, false, None, None).unwrap();
        Py::new(py, db).unwrap()
    }

    #[test]
    fn vector_index_node_property_lifecycle_and_cypher_query() {
        Python::initialize();
        Python::attach(|py| {
            let tmp = TempDir::new("hawdb-py-vec-node");
            let db = open_file_db(py, &tmp.path().join("db"));
            let idx_dir = tmp.path().join("idx_doc");
            let db_ref = db.borrow(py);
            db_ref
                .execute(py, "CREATE NODE TABLE Document", None)
                .unwrap();
            db_ref
                .execute(
                    py,
                    "CREATE PROPERTY ON NODE TABLE Document(embedding) TYPE VECTOR(2)",
                    None,
                )
                .unwrap();
            for (id, coords) in [(1_i64, [1.0_f64, 0.0]), (2, [0.0, 1.0]), (3, [-1.0, 0.0])] {
                let params = PyDict::new(py);
                params.set_item("id", id).unwrap();
                let vec = PyDict::new(py);
                vec.set_item("$vector", coords.to_vec()).unwrap();
                params.set_item("embedding", vec).unwrap();
                db_ref
                    .execute(
                        py,
                        "CREATE (:Document {id: $id, embedding: $embedding})",
                        Some(&params),
                    )
                    .unwrap();
            }

            let index = create_vector_index(
                &db_ref,
                py,
                "doc_emb",
                idx_dir.clone(),
                "Document",
                None,
                Some("embedding".into()),
                "cosine",
                "diskann",
                100,
                None,
                None,
                None,
                32,
                128,
                1200,
                4,
                1024,
                0,
            )
            .unwrap();
            assert_eq!(index.document_count(py).unwrap(), 3);
            assert_eq!(index.dimension(py).unwrap(), Some(2));
            assert_eq!(index.distance(py).unwrap(), Some("cosine"));
            assert_eq!(index.backend(py).unwrap(), Some("diskann"));
            assert_eq!(index.target_kind(py).unwrap(), Some("node_property"));
            assert_eq!(index.target_table(py).unwrap().as_deref(), Some("Document"));
            assert_eq!(
                index.target_field(py).unwrap().as_deref(),
                Some("embedding")
            );

            let status = vector_index_status(&db_ref, py, "doc_emb").unwrap();
            assert_eq!(
                status
                    .get_item("state")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "active"
            );

            let hits = vector_search(
                &db_ref,
                py,
                &index,
                vec![1.0, 0.0],
                2,
                8,
                DEFAULT_PERMIT_MEMORY_BYTES,
                DEFAULT_PERMIT_RESULT_BYTES,
            )
            .unwrap();
            assert_eq!(hits.len(), 2);
            let first = hits.get_item(0).unwrap();
            let first_dist: f64 = first.get_item("distance").unwrap().extract().unwrap();
            assert!(first_dist.abs() < 1e-6);

            // Cypher vector_index_search
            let params = PyDict::new(py);
            let vec = PyDict::new(py);
            vec.set_item("$vector", vec![1.0_f64, 0.0]).unwrap();
            params.set_item("q", vec).unwrap();
            let rows = query_vector_index(
                &db_ref,
                py,
                &index,
                "CALL vector_index_search('doc_emb', $q, candidates := 8, topK := 2) YIELD node AS n, distance RETURN n.id AS id, distance ORDER BY distance, id",
                Some(&params),
                DEFAULT_PERMIT_MEMORY_BYTES,
                DEFAULT_PERMIT_RESULT_BYTES,
                DEFAULT_INDEX_WORKING_BYTES,
                DEFAULT_INDEX_RESULT_BYTES,
            )
            .unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(
                rows.get_item(0)
                    .unwrap()
                    .get_item("id")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                1
            );

            // Catch-up after inserting a new node
            let params_new = PyDict::new(py);
            params_new.set_item("id", 4_i64).unwrap();
            let vec_new = PyDict::new(py);
            vec_new.set_item("$vector", vec![0.99_f64, 0.01]).unwrap();
            params_new.set_item("embedding", vec_new).unwrap();
            db_ref
                .execute(
                    py,
                    "CREATE (:Document {id: $id, embedding: $embedding})",
                    Some(&params_new),
                )
                .unwrap();
            let report = catch_up_vector_index(
                &db_ref, py, &index, None, None, None, None, None, None, None, None, None, None,
                None,
            )
            .unwrap();
            assert_eq!(
                report
                    .get_item("upserted_vectors")
                    .unwrap()
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(index.document_count(py).unwrap(), 4);

            // Rebuild & reopen
            rebuild_vector_index(
                &db_ref, py, &index, None, None, None, None, None, None, None, None, None, None,
                None,
            )
            .unwrap();
            index.close(py).unwrap();
            let reopened = open_vector_index(&db_ref, py, "doc_emb", idx_dir, None).unwrap();
            assert_eq!(reopened.document_count(py).unwrap(), 4);
            reopened.close(py).unwrap();

            // Unregister
            unregister_vector_index(&db_ref, py, "doc_emb").unwrap();
            assert!(vector_index_status(&db_ref, py, "doc_emb").is_err());
        });
    }

    #[test]
    fn vector_index_sql_column_and_sql_query() {
        Python::initialize();
        Python::attach(|py| {
            let tmp = TempDir::new("hawdb-py-vec-sql");
            let db = open_file_db(py, &tmp.path().join("db"));
            let idx_dir = tmp.path().join("idx_sql");
            let db_ref = db.borrow(py);
            db_ref
                .execute_sql(
                    py,
                    "CREATE TABLE items (id BIGINT PRIMARY KEY, embedding VECTOR(2))",
                    None,
                )
                .unwrap();
            for (id, coords) in [(1_i64, [1.0_f64, 0.0]), (2, [0.0, 1.0])] {
                let params = PyList::new(py, [id.into_pyobject(py).unwrap().into_any()]).unwrap();
                let vec = PyDict::new(py);
                vec.set_item("$vector", coords.to_vec()).unwrap();
                params.append(vec).unwrap();
                db_ref
                    .execute_sql(
                        py,
                        "INSERT INTO items (id, embedding) VALUES ($1, $2)",
                        Some(&params),
                    )
                    .unwrap();
            }

            let index = create_vector_index(
                &db_ref,
                py,
                "items_emb",
                idx_dir,
                "items",
                Some("embedding".into()),
                None,
                "euclidean",
                "rabitq",
                100,
                None,
                None,
                None,
                32,
                128,
                1200,
                4,
                1024,
                42,
            )
            .unwrap();
            assert_eq!(index.target_kind(py).unwrap(), Some("sql_column"));
            assert_eq!(index.backend(py).unwrap(), Some("rabitq"));
            assert_eq!(index.distance(py).unwrap(), Some("euclidean"));

            let params = PyList::empty(py);
            let vec = PyDict::new(py);
            vec.set_item("$vector", vec![1.0_f64, 0.0]).unwrap();
            params.append(vec).unwrap();
            let rows = query_vector_index_sql(
                &db_ref,
                py,
                &index,
                "SELECT id, distance FROM vector_index_search('items_emb', $1, candidates => 2, top_k => 2) ORDER BY distance, id",
                Some(&params),
                DEFAULT_PERMIT_MEMORY_BYTES,
                DEFAULT_PERMIT_RESULT_BYTES,
                DEFAULT_INDEX_WORKING_BYTES,
                DEFAULT_INDEX_RESULT_BYTES,
            )
            .unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(
                rows.get_item(0)
                    .unwrap()
                    .get_item("id")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                1
            );
            index.close(py).unwrap();
        });
    }

    #[test]
    fn fulltext_hybrid_and_retrieve_knowledge_search() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory_db(py);
            let db_ref = db.borrow(py);
            db_ref
                .execute(
                    py,
                    "CREATE (:Memory {id: 'm1', title: 'Graph storage', content: 'Native adjacency lists in HawDB'})",
                    None,
                )
                .unwrap();
            db_ref
                .execute(
                    py,
                    "CREATE (:Memory {id: 'm2', title: 'Vector indexing', content: 'DiskANN and RaBitQ approximate search'})",
                    None,
                )
                .unwrap();

            let projection = build_search_projection(&db_ref, py, None).unwrap();
            assert_eq!(projection.document_count(py).unwrap(), 2);

            let text_res = projection
                .search(py, "adjacency", None, "text", 5, 0, None, 1.0, 1.0, None)
                .unwrap();
            let hits = text_res.get_item("hits").unwrap().unwrap();
            let hits_list = hits.cast::<PyList>().unwrap();
            assert_eq!(hits_list.len(), 1);
            assert_eq!(
                hits_list
                    .get_item(0)
                    .unwrap()
                    .get_item("external_id")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "m1"
            );

            // Rebuild picks up new Memory node
            db_ref
                .execute(
                    py,
                    "CREATE (:Memory {id: 'm3', title: 'Hybrid retrieval', content: 'RRF fusion combines BM25 and vectors'})",
                    None,
                )
                .unwrap();
            let summary = rebuild_search_projection(&db_ref, py, &projection, None).unwrap();
            assert_eq!(
                summary
                    .get_item("indexed_documents")
                    .unwrap()
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                3
            );
            projection.close(py).unwrap();

            let ft_hits = fulltext_search(&db_ref, py, "fusion", 5, 0, None).unwrap();
            assert_eq!(ft_hits.len(), 1);
            assert_eq!(
                ft_hits
                    .get_item(0)
                    .unwrap()
                    .get_item("external_id")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "m3"
            );

            let rk = retrieve_knowledge(&db_ref, py, "DiskANN", None, 5, 0, None, 1.0, 1.0, None)
                .unwrap();
            let rk_hits = rk.get_item("hits").unwrap().unwrap();
            let rk_list = rk_hits.cast::<PyList>().unwrap();
            assert_eq!(rk_list.len(), 1);
            assert_eq!(
                rk_list
                    .get_item(0)
                    .unwrap()
                    .get_item("external_id")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "m2"
            );

            // Real BM25 + vector hybrid RRF search via SearchProjection.upsert_document
            let hybrid = SearchProjection::new(SearchIndex::in_memory());
            hybrid
                .upsert_document(
                    py,
                    "both",
                    "Graph retrieval",
                    "Hybrid ranking evidence",
                    Some(vec![1.0, 0.0]),
                    None,
                )
                .unwrap();
            hybrid
                .upsert_document(
                    py,
                    "vec_only",
                    "Embedding",
                    "Vector candidate",
                    Some(vec![0.9, 0.1]),
                    None,
                )
                .unwrap();
            hybrid
                .upsert_document(
                    py,
                    "txt_only",
                    "Graph retrieval",
                    "Graph graph",
                    Some(vec![0.0, 1.0]),
                    None,
                )
                .unwrap();
            let hy_res = hybrid
                .search(
                    py,
                    "graph",
                    Some(vec![1.0, 0.0]),
                    "hybrid",
                    10,
                    0,
                    None,
                    1.0,
                    1.0,
                    None,
                )
                .unwrap();
            let hy_hits = hy_res.get_item("hits").unwrap().unwrap();
            let hy_list = hy_hits.cast::<PyList>().unwrap();
            let first = hy_list.get_item(0).unwrap();
            assert_eq!(
                first.get_item("id").unwrap().extract::<String>().unwrap(),
                "both"
            );
            assert_eq!(
                first
                    .get_item("vector_rank")
                    .unwrap()
                    .extract::<Option<usize>>()
                    .unwrap(),
                Some(1)
            );
            assert!(
                first
                    .get_item("rrf_score")
                    .unwrap()
                    .extract::<f64>()
                    .unwrap()
                    > 0.0
            );
            assert!(
                first
                    .get_item("vector_score")
                    .unwrap()
                    .extract::<f64>()
                    .unwrap()
                    > 0.99
            );
            assert!(
                first
                    .get_item("text_score")
                    .unwrap()
                    .extract::<f64>()
                    .unwrap()
                    > 0.0
            );
            hybrid.close(py).unwrap();
        });
    }

    #[test]
    fn retrieval_handles_reject_cross_thread_use_without_panicking() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory_db(py);
            let projection = Py::new(
                py,
                build_search_projection(&db.borrow(py), py, None).unwrap(),
            )
            .unwrap();
            let proj_ref = projection.clone_ref(py);
            let err_msg = py.detach(move || {
                thread::spawn(move || {
                    Python::attach(|py| {
                        let err = proj_ref.borrow(py).document_count(py).unwrap_err();
                        assert!(err.is_instance_of::<PyRuntimeError>(py));
                        err.to_string()
                    })
                })
                .join()
                .unwrap()
            });
            assert!(err_msg.contains("thread"));
            projection.borrow(py).close(py).unwrap();
        });
    }

    #[test]
    fn invalid_arguments_raise_value_error() {
        Python::initialize();
        Python::attach(|py| {
            let db = open_memory_db(py);
            let db_ref = db.borrow(py);
            let tmp = TempDir::new("hawdb-py-vec-err");
            let err = create_vector_index(
                &db_ref,
                py,
                "bad",
                tmp.path().join("idx"),
                "Document",
                Some("col".into()),
                Some("prop".into()),
                "cosine",
                "diskann",
                100,
                None,
                None,
                None,
                32,
                128,
                1200,
                4,
                1024,
                0,
            )
            .err()
            .unwrap();
            assert!(err.is_instance_of::<PyValueError>(py));

            let err = parse_distance("manhattan").unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));

            let err = parse_backend("hnsw", 32, 128, 1200, 4, 1024, 0).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));

            let err = parse_search_mode("bm99").unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));

            let proj = Arc::new(build_search_projection(&db_ref, py, None).unwrap());
            let err = proj
                .search(py, "test", None, "text", 10, 0, None, -1.0, 1.0, None)
                .unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
            proj.close(py).unwrap();
        });
    }
}
