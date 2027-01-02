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

//! C ABI bindings for the HawDB embedded database.
//!
//! The surface is deliberately small: open a database, run one Cypher or SQL
//! statement per call, close. All strings cross the boundary as UTF-8
//! pointer-plus-length pairs; there is no NUL-termination contract, though
//! returned buffers are NUL-terminated as a courtesy for C callers.
//! Statement parameters and results are exchanged as JSON, so hosts never
//! need to know HawDB's internal value representation.
//!
//! Output convention: results and errors are delivered through caller-owned
//! [`HawdbBuffer`] out parameters, never a thread-local — callers such as Go
//! may hop OS threads between calls. Every buffer the library writes is
//! heap-allocated and must be released exactly once with
//! [`hawdb_buffer_free`]. On failure a query fills `err_out` with a JSON
//! object `{"kind": "<engine error code>", "message": "<text>"}`. `kind` is
//! the engine's stable `HawDBError::code()` (or a contract kind such as
//! `invalid_argument`). Retryable errors (`HawDBError::is_retryable()`: busy,
//! a retryable admission refusal, a transaction conflict; nothing was
//! applied) also carry `"retryable": true`; the key is absent otherwise.
//! A busy or admission refusal may repeat the same call; a transaction
//! conflict must roll back and rerun the whole transaction.
//! A `runtime_admission_refused` error carries the refused resource's reason
//! code as `"reason"`. A `storage_permission_denied` error also carries `"reason"`
//! (`permission_denied` or `read_only_filesystem`) and `"path"` when the
//! engine knew which file or directory was refused; a Windows file held by
//! another process reports `storage_file_in_use` with reason `file_in_use`
//! and, like the other refusals, `"path"` (#2220) (not retryable; back off
//! and repeat the call, unless later writes report `storage_writes_fenced`,
//! which requires a reopen).
//! A `storage_writes_fenced` error (the handle refuses further writes after a
//! storage failure left its on-disk state uncertain; reads continue; not
//! retryable on this handle: close it and open the database again) carries
//! `"reason"` (`publish_outcome_unknown` or `sidecar_publish_failed`) and no
//! `"path"`.
//! A `search_projection_rebuild_required` error (an out-of-core search
//! projection that must be rebuilt from the graph, for example because its
//! active manifest reached the manifest limit; not storage corruption and
//! not retryable) carries `"reason"` (`manifest_limit_exceeded`) and
//! `"path"`, the projection directory, when the engine knew it.
//! A `live_overlay_limit_exceeded` error (a commit the bounded relational
//! live overlay could not hold; nothing was written) also carries a
//! `"live_overlay_limit"` object: `overlay` (`row` or `index`),
//! `single_commit` (`true`: the commit alone exceeds the limits, split it;
//! `false`: a checkpoint that drains the overlay makes room), `commit_entries`
//! and `commit_bytes` (what the commit adds, `null` when unknown),
//! `commit_is_lower_bound` (`true` when capture stopped at the limit, so the
//! commit is at least that large), `retained_entries` and
//! `retained_bytes` (what the overlay already holds; `null` for a single
//! commit), and `max_entries` and `max_bytes`.
//! An `out_of_core_delta_limit_exceeded` error (an out-of-core graph
//! mutation the bounded delta could not admit; nothing was written) also
//! carries an `"out_of_core_delta_limit"` object, and a `wal_limit_exceeded`
//! error (a write refused because the WAL reached `max_wal_bytes`; nothing
//! was appended) a `"wal_limit"` object. Both hold `cause` (`over_limit` or
//! `storage_pressure`), `current_bytes`, `projected_bytes` and `limit_bytes`,
//! plus what the write adds: `mutation_bytes` for the delta, `append_bytes`
//! for the WAL. They are retryable (checkpoint, then retry the same write)
//! exactly when the write is admitted after a checkpoint, i.e. stays below
//! the storage-pressure deferral threshold (90% of `limit_bytes`) on an empty
//! delta or a fresh WAL; otherwise split the write or raise the limit.
//! Hosts must ignore keys they do not know. A failed statement leaves the
//! database handle usable. Passing NULL for an out parameter discards that
//! output.

#[cfg(feature = "boundary-profiling")]
#[path = "../../benchmarks/native_profile.rs"]
mod boundary_profile;
#[cfg(feature = "boundary-profiling")]
pub use boundary_profile::BoundaryProfileSnapshot;

use std::collections::BTreeMap;
use std::ffi::{c_char, CString};
use std::io::Write as _;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::ptr;
use std::sync::{RwLock, RwLockReadGuard};

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use hawdb::{
    EmbeddedQueryError, HawDBConcurrentEmbedded, HawDBEmbedded, HawDBEmbeddedOpenOptions,
    HawDBError, QueryOutput, Uuid, Value,
};
use serde_json::json;

mod dump;
mod maintenance;
mod open_options;
mod retained;
mod transaction;
pub use dump::*;
pub use maintenance::*;
pub use retained::*;
pub use transaction::*;

#[cfg(test)]
mod concurrency_tests;
#[cfg(test)]
mod counters_tests;
#[cfg(test)]
mod dump_tests;
#[cfg(test)]
mod error_tests;
#[cfg(test)]
mod maintenance_tests;
#[cfg(test)]
mod open_options_tests;
#[cfg(test)]
mod temporal_tests;
#[cfg(test)]
mod transaction_tests;
#[cfg(test)]
mod vector_tests;

#[cfg(test)]
mod decimal_tests;

/// Developer profiling build only. This observation is not an admission ledger
/// or an allocator-capacity bound. NULL output is a no-op; no buffer is allocated.
///
/// # Safety
/// `out` must be NULL or point to writable `BoundaryProfileSnapshot` storage.
#[cfg(feature = "boundary-profiling")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_boundary_profile_snapshot(out: *mut BoundaryProfileSnapshot) {
    if !out.is_null() {
        unsafe { out.write(boundary_profile::snapshot()) };
    }
}

/// An open HawDB database handle. Opaque to C callers.
pub struct HawdbDatabase {
    inner: HawDBConcurrentEmbedded,
    // Queries share this gate; only explicit transaction transitions and
    // administrative operations take its exclusive side.
    transaction_active: RwLock<bool>,
}

impl HawdbDatabase {
    fn new(embedded: HawDBEmbedded) -> Self {
        Self {
            transaction_active: RwLock::new(embedded.transaction_active()),
            inner: HawDBConcurrentEmbedded::new(embedded),
        }
    }

    fn autocommit(&self) -> Result<RwLockReadGuard<'_, bool>, FfiError> {
        let state = self
            .transaction_active
            .read()
            .map_err(|_| FfiError::invalid("hawdb: database administration poisoned"))?;
        if *state {
            return Err(FfiError::transaction_open(
                "hawdb: a transaction is open on this database; commit or roll back first",
            ));
        }
        Ok(state)
    }

    fn with_embedded_mut<T>(
        &self,
        action: impl FnOnce(&mut HawDBEmbedded) -> Result<T, FfiError>,
    ) -> Result<T, FfiError> {
        let mut state = self
            .transaction_active
            .write()
            .map_err(|_| FfiError::invalid("hawdb: database administration poisoned"))?;
        self.inner.with_embedded_mut(|embedded| {
            let result = action(embedded);
            *state = embedded.transaction_active();
            result
        })
    }
}

/// A byte buffer the library hands to the caller.
///
/// `ptr` is `len` bytes of UTF-8 text; it is NUL-terminated as a courtesy
/// but `len` is authoritative and the content may not contain NUL bytes
/// anyway (JSON escapes them). The caller owns every non-NULL `ptr` and
/// releases it with [`hawdb_buffer_free`]. The library never retains or
/// reuses a buffer it has returned.
#[repr(C)]
pub struct HawdbBuffer {
    pub ptr: *mut c_char,
    pub len: usize,
}

/// An error reported by this crate: an engine or contract `kind` plus a
/// human-readable `message`.
#[derive(Debug)]
struct FfiError {
    kind: String,
    message: String,
    /// Whether retrying the whole call (or transaction) can succeed
    /// unchanged; see `HawDBError::is_retryable`.
    retryable: bool,
    resource_budget: Option<serde_json::Value>,
    /// `reason` (and, when known, `path`) of an error that has one: a
    /// `storage_permission_denied` or `storage_writes_fenced` refusal or a
    /// `runtime_admission_refused` one. Boxed to keep the error small.
    reason_fields: Option<Box<ReasonFields>>,
    /// The typed limit of a `live_overlay_limit_exceeded` refusal. Boxed to
    /// keep the error small.
    live_overlay_limit: Option<Box<hawdb::LiveOverlayLimitError>>,
    /// The typed limit of an `out_of_core_delta_limit_exceeded` or
    /// `wal_limit_exceeded` refusal: its JSON key and object. Boxed to keep
    /// the error small.
    storage_limit: Option<Box<(&'static str, serde_json::Value)>>,
    /// The typed metadata of a `disk_capacity` refusal or I/O failure. Boxed
    /// to keep the error small.
    disk_capacity: Option<Box<hawdb::DiskCapacityError>>,
}

impl FfiError {
    /// A caller-side contract violation: NULL pointer, non-UTF-8 bytes,
    /// malformed JSON, wrong parameter container.
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            kind: "invalid_argument".to_string(),
            message: message.into(),
            retryable: false,
            resource_budget: None,
            reason_fields: None,
            live_overlay_limit: None,
            storage_limit: None,
            disk_capacity: None,
        }
    }

    /// A call that needs an open transaction on a handle that has none.
    fn no_transaction(message: impl Into<String>) -> Self {
        Self {
            kind: "no_transaction".to_string(),
            message: message.into(),
            retryable: false,
            resource_budget: None,
            reason_fields: None,
            live_overlay_limit: None,
            storage_limit: None,
            disk_capacity: None,
        }
    }

    /// A call that is refused because a transaction is open on the handle.
    fn transaction_open(message: impl Into<String>) -> Self {
        Self {
            kind: "transaction_open".to_string(),
            message: message.into(),
            retryable: false,
            resource_budget: None,
            reason_fields: None,
            live_overlay_limit: None,
            storage_limit: None,
            disk_capacity: None,
        }
    }

    fn panic() -> Self {
        Self {
            kind: "panic".to_string(),
            message: "hawdb: panic while executing statement".to_string(),
            retryable: false,
            resource_budget: None,
            reason_fields: None,
            live_overlay_limit: None,
            storage_limit: None,
            disk_capacity: None,
        }
    }

    /// A query error carrying the engine's own kind: the `HawDBError`
    /// variant for database failures, `admission` or `stopped` otherwise.
    fn query(error: &EmbeddedQueryError) -> Self {
        let (kind, retryable) = match error {
            EmbeddedQueryError::Database(inner) => (inner.code().to_string(), inner.is_retryable()),
            EmbeddedQueryError::Admission(admission) => {
                ("admission".to_string(), admission.is_retryable())
            }
            EmbeddedQueryError::Stopped(_) => ("stopped".to_string(), false),
        };
        Self {
            kind,
            message: error.to_string(),
            retryable,
            resource_budget: match error {
                EmbeddedQueryError::Database(inner) => resource_budget_json(inner),
                _ => None,
            },
            reason_fields: match error {
                EmbeddedQueryError::Database(inner) => reason_fields(inner),
                _ => None,
            },
            live_overlay_limit: match error {
                EmbeddedQueryError::Database(inner) => live_overlay_limit(inner),
                _ => None,
            },
            storage_limit: match error {
                EmbeddedQueryError::Database(inner) => storage_limit(inner),
                _ => None,
            },
            disk_capacity: match error {
                EmbeddedQueryError::Database(inner) => disk_capacity_error(inner),
                _ => None,
            },
        }
    }

    fn open(error: &HawDBError) -> Self {
        Self {
            kind: error.code().to_string(),
            message: error.to_string(),
            retryable: error.is_retryable(),
            resource_budget: resource_budget_json(error),
            reason_fields: reason_fields(error),
            live_overlay_limit: live_overlay_limit(error),
            storage_limit: storage_limit(error),
            disk_capacity: disk_capacity_error(error),
        }
    }
}

#[derive(Debug)]
struct ReasonFields {
    reason: &'static str,
    path: Option<String>,
}

fn reason_fields(error: &HawDBError) -> Option<Box<ReasonFields>> {
    match error {
        HawDBError::StoragePermissionDenied { reason, path, .. } => Some(Box::new(ReasonFields {
            reason: reason.as_str(),
            path: path.as_ref().map(|path| path.display().to_string()),
        })),
        HawDBError::StorageWritesFenced { reason, .. } => Some(Box::new(ReasonFields {
            reason: reason.as_str(),
            path: None,
        })),
        HawDBError::SearchProjectionRebuildRequired {
            reason, projection, ..
        } => Some(Box::new(ReasonFields {
            reason: reason.as_str(),
            path: projection
                .as_ref()
                .map(|projection| projection.display().to_string()),
        })),
        HawDBError::RuntimeAdmissionRefused(refusal) => Some(Box::new(ReasonFields {
            reason: refusal.code,
            path: None,
        })),
        _ => None,
    }
}

fn live_overlay_limit(error: &HawDBError) -> Option<Box<hawdb::LiveOverlayLimitError>> {
    match error {
        HawDBError::LiveOverlayLimitExceeded { limit, .. } => Some(limit.clone()),
        _ => None,
    }
}

fn disk_capacity_error(error: &HawDBError) -> Option<Box<hawdb::DiskCapacityError>> {
    match error {
        HawDBError::DiskCapacity(capacity) => Some(Box::new(capacity.clone())),
        _ => None,
    }
}

fn storage_limit(error: &HawDBError) -> Option<Box<(&'static str, serde_json::Value)>> {
    match error {
        HawDBError::OutOfCoreDeltaLimitExceeded { limit, .. } => Some(Box::new((
            "out_of_core_delta_limit",
            json!({
                "cause": limit.cause.as_str(),
                "current_bytes": limit.current_bytes,
                "mutation_bytes": limit.mutation_bytes,
                "projected_bytes": limit.projected_bytes,
                "limit_bytes": limit.limit_bytes,
            }),
        ))),
        HawDBError::WalLimitExceeded { limit, .. } => Some(Box::new((
            "wal_limit",
            json!({
                "cause": limit.cause.as_str(),
                "current_bytes": limit.current_bytes,
                "append_bytes": limit.append_bytes,
                "projected_bytes": limit.projected_bytes,
                "limit_bytes": limit.limit_bytes,
            }),
        ))),
        _ => None,
    }
}

fn resource_budget_json(error: &HawDBError) -> Option<serde_json::Value> {
    let HawDBError::ResourceBudgetExceeded(budget) = error else {
        return None;
    };
    Some(json!({
        "resource": budget.resource.as_str(),
        "scope": budget.scope.as_str(),
        "owner": budget.owner,
        "memory_class": budget.memory_class.map(hawdb::MemoryClass::as_str),
        "requested": budget.requested,
        "used": budget.used,
        "budget": budget.budget,
        "budget_option": budget.budget_option.as_str(),
    }))
}

/// Write `text` into `*out` as a heap-allocated buffer. A NULL `out`
/// discards the output. Interior NUL bytes are replaced so the buffer is
/// always NUL-terminated; `len` stays authoritative.
///
/// # Safety
/// `out` must be NULL or point to writable [`HawdbBuffer`] storage.
unsafe fn set_buffer(out: *mut HawdbBuffer, text: impl std::fmt::Display) {
    if out.is_null() {
        return;
    }
    let mut bytes = text.to_string().into_bytes();
    for byte in &mut bytes {
        if *byte == 0 {
            *byte = b' ';
        }
    }
    let len = bytes.len();
    bytes.push(0);
    // SAFETY: every interior NUL byte was replaced with a space above and one
    // terminating NUL byte was appended.
    let text = unsafe { CString::from_vec_with_nul_unchecked(bytes) };
    let buffer = unsafe { &mut *out };
    buffer.ptr = text.into_raw();
    buffer.len = len;
}

/// Write pre-serialized JSON `bytes` (guaranteed free of interior NUL bytes)
/// into `*out` without an intermediate `String` or NUL rescan.
///
/// # Safety
/// `out` must be NULL or point to writable [`HawdbBuffer`] storage.
pub(crate) unsafe fn set_json_bytes_buffer(out: *mut HawdbBuffer, mut bytes: Vec<u8>) {
    if out.is_null() {
        return;
    }
    debug_assert!(
        !bytes.contains(&0),
        "serialized JSON output must not contain raw NUL bytes"
    );
    let len = bytes.len();
    bytes.push(0);
    // SAFETY: RFC 8259 JSON escapes control bytes (< 0x20) including 0x00, and
    // a single terminating NUL byte was pushed above.
    let text = unsafe { CString::from_vec_with_nul_unchecked(bytes) };
    let buffer = unsafe { &mut *out };
    buffer.ptr = text.into_raw();
    buffer.len = len;
}

/// Zero an out buffer so callers that read it unconditionally see {NULL, 0}.
///
/// # Safety
/// `out` must be NULL or point to writable [`HawdbBuffer`] storage.
unsafe fn clear_buffer(out: *mut HawdbBuffer) {
    if !out.is_null() {
        unsafe {
            (*out).ptr = ptr::null_mut();
            (*out).len = 0;
        }
    }
}

/// Deliver `error` through `err_out` as `{"kind", "message"}` JSON.
/// A NULL `err_out` discards it.
///
fn error_to_json(error: FfiError) -> serde_json::Value {
    let mut payload = json!({ "kind": error.kind, "message": error.message });
    // Additive: only retryable errors carry the key, so every other error
    // keeps its existing shape. Absent means not retryable.
    if error.retryable {
        payload["retryable"] = json!(true);
    }
    if let Some(budget) = error.resource_budget {
        payload["resource_budget"] = budget;
    }
    if let Some(fields) = error.reason_fields {
        payload["reason"] = json!(fields.reason);
        if let Some(path) = fields.path {
            payload["path"] = json!(path);
        }
    }
    if let Some(limit) = error.live_overlay_limit {
        payload["live_overlay_limit"] = json!({
            "overlay": limit.overlay.as_str(),
            "single_commit": limit.single_commit,
            "commit_entries": limit.commit_entries,
            "commit_bytes": limit.commit_bytes,
            "commit_is_lower_bound": limit.commit_is_lower_bound,
            "retained_entries": limit.retained_entries,
            "retained_bytes": limit.retained_bytes,
            "max_entries": limit.max_entries,
            "max_bytes": limit.max_bytes,
        });
    }
    if let Some(limit) = error.storage_limit {
        let (key, value) = *limit;
        payload[key] = value;
    }
    if let Some(capacity) = error.disk_capacity {
        payload["disk_capacity"] = json!({
            "kind": match capacity.kind {
                hawdb::DiskCapacityErrorKind::Admission => "admission",
                hawdb::DiskCapacityErrorKind::StorageFull => "storage_full",
                hawdb::DiskCapacityErrorKind::QuotaExceeded => "quota_exceeded",
                hawdb::DiskCapacityErrorKind::ProbeUnavailable => "probe_unavailable",
            },
            "recovery": match capacity.recovery {
                hawdb::DiskCapacityRecovery::RetryAfterSpaceAvailable => "retry_after_space_available",
                hawdb::DiskCapacityRecovery::ReopenRequired => "reopen_required",
            },
            "operation": capacity.operation,
            "sqlstate": capacity.sqlstate(),
            "os_code": capacity.os_code,
        });
    }
    payload
}

/// # Safety
/// `err_out` must be NULL or point to writable [`HawdbBuffer`] storage.
unsafe fn set_error(err_out: *mut HawdbBuffer, error: FfiError) {
    unsafe { set_buffer(err_out, error_to_json(error)) };
}

/// A borrowed `(ptr, len)` string argument at the FFI boundary.
/// A NULL `ptr` is only meaningful where the callee treats it as absent.
#[derive(Clone, Copy)]
struct FfiStr {
    ptr: *const c_char,
    len: usize,
}

/// Read a required UTF-8 string argument.
///
/// # Safety
/// `text.ptr` must be readable for `text.len` bytes, or NULL.
unsafe fn read_str<'a>(text: FfiStr, name: &str) -> Result<&'a str, FfiError> {
    if text.ptr.is_null() {
        return Err(FfiError::invalid(format!("hawdb: {name} must not be NULL")));
    }
    let bytes = unsafe { std::slice::from_raw_parts(text.ptr.cast::<u8>(), text.len) };
    std::str::from_utf8(bytes)
        .map_err(|_| FfiError::invalid(format!("hawdb: {name} is not valid UTF-8")))
}

/// Read an optional UTF-8 argument: a NULL pointer means absent.
///
/// # Safety
/// `text.ptr` must be readable for `text.len` bytes, or NULL.
unsafe fn read_opt_str<'a>(text: FfiStr, name: &str) -> Result<Option<&'a str>, FfiError> {
    if text.ptr.is_null() {
        return Ok(None);
    }
    unsafe { read_str(text, name) }.map(Some)
}

fn write_json_str(buf: &mut Vec<u8>, text: &str) {
    let bytes = text.as_bytes();
    if bytes.iter().all(|&b| b >= 0x20 && b != b'"' && b != b'\\') {
        buf.push(b'"');
        buf.extend_from_slice(bytes);
        buf.push(b'"');
    } else {
        serde_json::to_writer(buf, text).expect("writing JSON string into Vec<u8> cannot fail");
    }
}

fn write_value_json(buf: &mut Vec<u8>, value: &Value, base64_scratch: &mut String) {
    match value {
        Value::Null => buf.extend_from_slice(b"null"),
        Value::Bool(true) => buf.extend_from_slice(b"true"),
        Value::Bool(false) => buf.extend_from_slice(b"false"),
        Value::Int(item) => {
            let _ = write!(buf, "{item}");
        }
        Value::Float(item) if item.is_finite() => {
            serde_json::to_writer(buf, item).expect("writing JSON float into Vec<u8> cannot fail");
        }
        Value::Float(_) => buf.extend_from_slice(b"null"),
        Value::String(item) => write_json_str(buf, item),
        Value::Binary(item) => {
            buf.extend_from_slice(b"{\"$binary\":\"");
            base64_scratch.clear();
            BASE64.encode_string(item, base64_scratch);
            buf.extend_from_slice(base64_scratch.as_bytes());
            buf.extend_from_slice(b"\"}");
        }
        Value::Uuid(item) => {
            let _ = write!(buf, "{{\"$uuid\":\"{item}\"}}");
        }
        Value::Decimal(item) => {
            let _ = write!(buf, "{{\"$decimal\":\"{item}\"}}");
        }
        Value::Vector(item) => {
            buf.extend_from_slice(b"{\"$vector\":[");
            for (index, coord) in item.as_ref().coordinates().enumerate() {
                if index > 0 {
                    buf.push(b',');
                }
                serde_json::to_writer(&mut *buf, &coord)
                    .expect("writing JSON f32 into Vec<u8> cannot fail");
            }
            buf.extend_from_slice(b"]}");
        }
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => {
            let tag = hawdb::temporal::json_tag(value).expect("temporal value");
            let _ = write!(buf, "{{\"{tag}\":\"{value}\"}}");
        }
        Value::List(items) => {
            buf.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    buf.push(b',');
                }
                write_value_json(buf, item, base64_scratch);
            }
            buf.push(b']');
        }
        Value::Map(items) => {
            buf.push(b'{');
            for (index, (key, item)) in items.iter().enumerate() {
                if index > 0 {
                    buf.push(b',');
                }
                write_json_str(buf, key);
                buf.push(b':');
                write_value_json(buf, item, base64_scratch);
            }
            buf.push(b'}');
        }
    }
}

fn write_counters_json(buf: &mut Vec<u8>, counters: &hawdb::QueryCounters) {
    let hawdb::QueryCounters {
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
    } = *counters;
    let _ = write!(
        buf,
        "{{\"constraints_added\":{constraints_added},\"constraints_removed\":{constraints_removed},\
         \"indexes_added\":{indexes_added},\"indexes_removed\":{indexes_removed},\
         \"labels_added\":{labels_added},\"labels_removed\":{labels_removed},\
         \"nodes_created\":{nodes_created},\"nodes_deleted\":{nodes_deleted},\
         \"properties_set\":{properties_set},\
         \"relationships_created\":{relationships_created},\"relationships_deleted\":{relationships_deleted}}}"
    );
}

/// Stream a [`QueryOutput`] directly into compact UTF-8 JSON bytes without
/// constructing an intermediate `serde_json::Value` DOM.
pub(crate) fn output_to_json_bytes(output: &QueryOutput) -> Vec<u8> {
    let columns = output.schema().columns();
    let row_count = output.rows.len();
    let estimated = 256usize
        .saturating_add(columns.len().saturating_mul(16))
        .saturating_add(
            row_count
                .saturating_mul(columns.len().max(1))
                .saturating_mul(16),
        );
    let mut buf = Vec::with_capacity(estimated);
    let mut base64_scratch = String::new();
    buf.extend_from_slice(b"{\"columns\":[");
    for (index, column) in columns.iter().enumerate() {
        if index > 0 {
            buf.push(b',');
        }
        write_json_str(&mut buf, column);
    }
    buf.extend_from_slice(b"],\"counters\":");
    write_counters_json(&mut buf, &output.counters);
    buf.extend_from_slice(b",\"rows\":[");
    for (row_index, row) in output.value_rows().enumerate() {
        if row_index > 0 {
            buf.push(b',');
        }
        buf.push(b'[');
        for (col_index, cell) in row.iter().enumerate() {
            if col_index > 0 {
                buf.push(b',');
            }
            write_value_json(&mut buf, cell, &mut base64_scratch);
        }
        buf.push(b']');
    }
    buf.extend_from_slice(b"]}");
    buf
}

/// Consume an owned `serde_json::Value` into a HawDB [`Value`] without cloning
/// strings or map keys.
fn json_into_value(value: serde_json::Value) -> Result<Value, String> {
    Ok(match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(item) => Value::Bool(item),
        serde_json::Value::Number(item) => {
            if let Some(item) = item.as_i64() {
                Value::Int(item)
            } else if let Some(item) = item.as_f64() {
                Value::Float(item)
            } else {
                return Err("number is out of range".to_string());
            }
        }
        serde_json::Value::String(item) => Value::String(item),
        serde_json::Value::Array(items) => Value::List(
            items
                .into_iter()
                .map(json_into_value)
                .collect::<Result<_, _>>()?,
        ),
        serde_json::Value::Object(items) => {
            if items.len() == 1 {
                if let Some(encoded) = items.get("$decimal") {
                    return encoded
                        .as_str()
                        .ok_or("$decimal must be a decimal string")?
                        .parse::<hawdb::Decimal>()
                        .map(Value::Decimal)
                        .map_err(|error| format!("invalid $decimal parameter: {error}"));
                }
                if let Some(encoded) = items.get("$vector") {
                    let coordinates = encoded
                        .as_array()
                        .ok_or("$vector must be a numeric array")?
                        .iter()
                        .map(|value| {
                            value
                                .as_f64()
                                .map(|value| value as f32)
                                .ok_or_else(|| "$vector must contain numbers".to_owned())
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    return hawdb::Vector::new(&coordinates)
                        .map(Value::Vector)
                        .map_err(|error| error.to_string());
                }
                if let Some(encoded) = items.get("$binary").and_then(|v| v.as_str()) {
                    return BASE64
                        .decode(encoded)
                        .map(Value::Binary)
                        .map_err(|error| format!("invalid $binary parameter: {error}"));
                }
                if let Some(encoded) = items.get("$uuid").and_then(|v| v.as_str()) {
                    return encoded
                        .parse::<Uuid>()
                        .map(Value::Uuid)
                        .map_err(|error| format!("invalid $uuid parameter: {error}"));
                }
                if let Some((tag, encoded)) = items.iter().next()
                    && hawdb::temporal::JSON_TAGS.contains(&tag.as_str())
                {
                    let encoded = encoded
                        .as_str()
                        .ok_or_else(|| format!("{tag} must be an ISO 8601 string"))?;
                    return hawdb::temporal::from_json_tag(tag, encoded)
                        .expect("checked temporal tag")
                        .map_err(|error| format!("invalid {tag} parameter: {error}"));
                }
            }
            let mut map = BTreeMap::new();
            for (key, item) in items {
                map.insert(key, json_into_value(item)?);
            }
            Value::Map(map)
        }
    })
}

/// Convert a HawDB [`Value`] into `serde_json::Value`.
#[cfg(test)]
fn value_to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Bool(item) => json!(item),
        Value::Int(item) => json!(item),
        Value::Float(item) if item.is_finite() => json!(item),
        Value::Float(_) => serde_json::Value::Null,
        Value::String(item) => json!(item),
        Value::Binary(item) => json!({ "$binary": BASE64.encode(item) }),
        Value::Uuid(item) => json!({ "$uuid": item.to_string() }),
        Value::Decimal(item) => json!({ "$decimal": item.to_string() }),
        Value::Vector(item) => {
            json!({ "$vector": item.as_ref().coordinates().collect::<Vec<_>>() })
        }
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => {
            json!({ hawdb::temporal::json_tag(value).expect("temporal value"): value.to_string() })
        }
        Value::List(items) => serde_json::Value::Array(items.iter().map(value_to_json).collect()),
        Value::Map(items) => serde_json::Value::Object(
            items
                .iter()
                .map(|(key, item)| (key.clone(), value_to_json(item)))
                .collect(),
        ),
    }
}

/// Convert a `serde_json::Value` into a HawDB [`Value`] for parameters.
#[cfg(test)]
fn json_to_value(value: &serde_json::Value) -> Result<Value, String> {
    json_into_value(value.clone())
}

/// Materialize a [`QueryOutput`] into the result envelope:
/// `{"columns": [...], "rows": [[...], ...], "counters": {...}}`.
#[cfg(test)]
fn output_to_json(output: &QueryOutput) -> serde_json::Value {
    let columns = output.schema().columns();
    let rows: Vec<serde_json::Value> = output
        .value_rows()
        .map(|row| serde_json::Value::Array(row.iter().map(value_to_json).collect()))
        .collect();
    json!({
        "columns": columns,
        "rows": rows,
        "counters": counters_to_json(&output.counters),
    })
}

/// The envelope's `"counters"` object: every [`hawdb::QueryCounters`] field
/// under its Rust name, always present, so hosts never test for absent keys.
#[cfg(test)]
fn counters_to_json(counters: &hawdb::QueryCounters) -> serde_json::Value {
    let hawdb::QueryCounters {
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
    } = *counters;
    json!({
        "nodes_created": nodes_created,
        "nodes_deleted": nodes_deleted,
        "relationships_created": relationships_created,
        "relationships_deleted": relationships_deleted,
        "properties_set": properties_set,
        "labels_added": labels_added,
        "labels_removed": labels_removed,
        "indexes_added": indexes_added,
        "indexes_removed": indexes_removed,
        "constraints_added": constraints_added,
        "constraints_removed": constraints_removed,
    })
}

/// Open a HawDB database at `path`, creating it if needed.
///
/// `path` is `path_len` UTF-8 bytes and must not be NULL. `options_json`
/// may be NULL or a JSON object. Every key is optional and names the typed
/// Rust configuration field it sets; an absent key keeps the embedded
/// default. Unknown keys and ill-typed values fail with `invalid_argument`.
///
/// - `"deployment_profile": "shared_host" | "mobile_embedded"` (default
///   `"shared_host"`). Selects the embedded resource profile defaults; explicit
///   sibling options override the profile defaults regardless of key order.
/// - `"namespace_durability_anchor": string | null` (default null). Existing
///   ancestor directory where namespace durability synchronization stops. Use
///   the app sandbox directory (for example Android `noBackupFilesDir`) when
///   parent directories cannot be opened.
/// - `"read_only": bool` (default false). A read-only open uses strict
///   recovery and never repairs a torn WAL tail.
/// - `"durability": "sync_on_every_write" | "sync_on_checkpoint"` (default
///   `"sync_on_every_write"`, power-loss safe). `"sync_on_checkpoint"`
///   flushes each committed transaction's WAL to the OS before acknowledging
///   it but synchronizes storage only at checkpoint boundaries, so a power
///   failure may lose recently acknowledged transactions (never part of one).
///   Branch creation, deletion and head publication stay power-loss safe.
/// - `"max_read_result_rows": integer >= 0 | null` (default null). Host-wide
///   read row ceiling; 0 and null mean no row ceiling.
/// - `"max_read_intermediate_rows": integer >= 0 | null` (default null).
///   Host-wide ceiling on the rows one relational SQL statement may scan,
///   join or aggregate, independent of the rows it returns. null inherits
///   `max_read_result_rows`; 0 means no intermediate row ceiling.
/// - `"max_read_result_payload_bytes": integer > 0` (default 67108864).
///   Host-wide read result payload budget; it can be tuned but not removed.
/// - `"relational_index_mode": "materialized" | "shadow" | "demand_paged" | "authoritative"`
///   (default "materialized"). Writable authoritative recovery can upgrade
///   unindexed checkpoints. Read-only recovery can use resident indexes.
/// - `"storage_residency_mode": "auto" | "materialized" | "out_of_core"` (default "auto").
/// - `"relational_monotonic_append_fast_path": bool` (default false). Opt-in
///   metadata-only INSERT path for RowPage tables whose primary keys arrive
///   in increasing order; other inserts fall back to the ordinary path.
/// - `"release_mapped_pages_after_search": bool` (default false). Opt-in
///   advisory release (`MADV_DONTNEED` on Unix) of clean resident pages mapped
///   from immutable read-only vector artifacts after each vector search.
/// - `"disk_capacity_policy": {"stop_percent", "warning_percent", "recovery_percent", "max_bytes"?} | null`
///   (default null). Opt-in volume free-space admission thresholds (`0 < stop <
///   warning < recovery <= 100` and optional nonzero `max_bytes` cap).
///
/// A read that exceeds a budget fails (`read_budget_exceeded`, or
/// `resource_budget_exceeded` with a `resource_budget` object) rather than
/// returning a partial result. Calls on one handle are serialized, so the
/// handle has no group commit to configure.
///
/// Returns a handle to pass to the other functions, or NULL on failure
/// with `err_out` filled. Close the handle with [`hawdb_close`].
///
/// # Safety
/// `path` and `options_json` must be readable for `path_len` /
/// `options_len` bytes or NULL; `err_out` must be NULL or writable
/// [`HawdbBuffer`] storage. The returned handle is safe to use from
/// multiple threads; calls are serialized internally.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_open(
    path: *const c_char,
    path_len: usize,
    options_json: *const c_char,
    options_len: usize,
    err_out: *mut HawdbBuffer,
) -> *mut HawdbDatabase {
    unsafe { clear_buffer(err_out) };
    let result = catch_unwind(AssertUnwindSafe(|| unsafe {
        hawdb_open_inner(
            FfiStr {
                ptr: path,
                len: path_len,
            },
            FfiStr {
                ptr: options_json,
                len: options_len,
            },
        )
    }));
    match result {
        Ok(Ok(db)) => db,
        Ok(Err(error)) => {
            unsafe { set_error(err_out, error) };
            ptr::null_mut()
        }
        Err(_) => {
            unsafe { set_error(err_out, FfiError::panic()) };
            ptr::null_mut()
        }
    }
}

unsafe fn hawdb_open_inner(
    path: FfiStr,
    options_json: FfiStr,
) -> Result<*mut HawdbDatabase, FfiError> {
    let path = unsafe { read_str(path, "path") }?;
    let mut options = HawDBEmbeddedOpenOptions::new(PathBuf::from(path));
    if let Some(options_text) = unsafe { read_opt_str(options_json, "options_json") }? {
        let parsed: serde_json::Value = serde_json::from_str(options_text).map_err(|error| {
            FfiError::invalid(format!("hawdb: options_json is not valid JSON: {error}"))
        })?;
        let object = parsed
            .as_object()
            .ok_or_else(|| FfiError::invalid("hawdb: options_json must be a JSON object"))?;
        open_options::apply_open_options(&mut options, object)?;
    }
    hawdb_binding_zstd::install();
    let database =
        HawDBEmbedded::open_with_options(options).map_err(|error| FfiError::open(&error))?;
    Ok(Box::into_raw(Box::new(HawdbDatabase::new(database))))
}

/// Open an independent in-memory database using the embedded facade defaults.
/// Close the returned handle with [`hawdb_close`]. Errors use the same output
/// convention as [`hawdb_open`]; this does not create a temporary on-disk store.
///
/// # Safety
/// `err_out` must be NULL or point to writable [`HawdbBuffer`] storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_open_in_memory(err_out: *mut HawdbBuffer) -> *mut HawdbDatabase {
    unsafe { clear_buffer(err_out) };
    match catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        HawDBEmbedded::open_in_memory()
    })) {
        Ok(database) => Box::into_raw(Box::new(HawdbDatabase::new(database))),
        Err(_) => {
            unsafe { set_error(err_out, FfiError::panic()) };
            ptr::null_mut()
        }
    }
}

/// Close a database handle and release its resources.
///
/// A transaction still open on the handle (see
/// [`hawdb_begin_transaction`]) is rolled back: none of its statements are
/// committed or visible after a reopen.
///
/// # Safety
/// `db` must be a handle returned by [`hawdb_open`] and not already
/// closed. Passing NULL is a no-op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_close(db: *mut HawdbDatabase) {
    if db.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| drop(unsafe { Box::from_raw(db) })));
}

/// Run one Cypher statement.
///
/// `cypher` is `cypher_len` UTF-8 bytes and must not be NULL.
/// `params_json` may be NULL or a JSON object mapping `$name` parameter
/// names to values (`null`, bool, number, string, array, object, or the
/// tagged forms `{"$binary": "<base64>"}` and `{"$uuid": "<text>"}`).
///
/// On success returns true and `result_out` receives the result envelope
/// `{"columns": [...], "rows": [[...], ...], "counters": {...}}`; on
/// failure returns false and `err_out` receives `{"kind", "message"}`.
///
/// `"counters"` holds the write operations the statement executed, as
/// non-negative integers under every key: `nodes_created`, `nodes_deleted`,
/// `relationships_created`, `relationships_deleted`, `properties_set`,
/// `labels_added`, `labels_removed`, `indexes_added`, `indexes_removed`,
/// `constraints_added` and `constraints_removed`. They count writes
/// executed, not data changed (`SET n.p = v` counts 1 even when `n.p`
/// already equals `v`). A read, a pattern that matches nothing, every SQL
/// statement and a transaction commit report all zeros, but
/// `properties_set == 0` does not imply that nothing matched.
/// `labels_removed`, `indexes_removed` and `constraints_removed` stay 0
/// until the Cypher dialect parses `REMOVE` and `DROP`. Hosts must ignore
/// envelope keys they do not know.
///
/// # Safety
/// `db` must be a live [`hawdb_open`] handle; `cypher` and `params_json`
/// must be readable for `cypher_len` / `params_len` bytes or NULL;
/// `result_out` and `err_out` must be NULL or writable [`HawdbBuffer`]
/// storage. A false return leaves the handle usable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_query(
    db: *mut HawdbDatabase,
    cypher: *const c_char,
    cypher_len: usize,
    params_json: *const c_char,
    params_len: usize,
    result_out: *mut HawdbBuffer,
    err_out: *mut HawdbBuffer,
) -> bool {
    unsafe {
        query_impl(
            db,
            FfiStr {
                ptr: cypher,
                len: cypher_len,
            },
            FfiStr {
                ptr: params_json,
                len: params_len,
            },
            false,
            false,
            result_out,
            err_out,
        )
    }
}

/// Run one SQL statement.
///
/// `params_json` may be NULL or a JSON array of positional `$1`
/// parameters with the same value encoding as [`hawdb_query`]. Result
/// and error conventions match [`hawdb_query`].
///
/// # Safety
/// Same contract as [`hawdb_query`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_query_sql(
    db: *mut HawdbDatabase,
    sql: *const c_char,
    sql_len: usize,
    params_json: *const c_char,
    params_len: usize,
    result_out: *mut HawdbBuffer,
    err_out: *mut HawdbBuffer,
) -> bool {
    unsafe {
        query_impl(
            db,
            FfiStr {
                ptr: sql,
                len: sql_len,
            },
            FfiStr {
                ptr: params_json,
                len: params_len,
            },
            true,
            false,
            result_out,
            err_out,
        )
    }
}

/// Run one statement: autocommit when `transaction` is false, otherwise
/// inside the handle's open transaction. Each mode refuses the other's
/// state so a statement never silently runs outside the caller's intent.
unsafe fn query_impl(
    db: *mut HawdbDatabase,
    text: FfiStr,
    params_json: FfiStr,
    sql: bool,
    transaction: bool,
    result_out: *mut HawdbBuffer,
    err_out: *mut HawdbBuffer,
) -> bool {
    unsafe {
        clear_buffer(result_out);
        clear_buffer(err_out);
    }
    if db.is_null() {
        unsafe { set_error(err_out, FfiError::invalid("hawdb: database handle is NULL")) };
        return false;
    }
    let database = unsafe { &*db };
    let result = catch_unwind(AssertUnwindSafe(|| unsafe {
        let text = read_str(text, "statement")?;
        if sql {
            let params = parse_sql_params(params_json)?;
            #[cfg(feature = "boundary-profiling")]
            let _engine = boundary_profile::PhaseTimer::start(boundary_profile::Phase::Engine);
            if transaction {
                database.with_embedded_mut(|inner| {
                    transaction::ensure_open(inner)?;
                    inner
                        .transaction_query_sql_with_params(text, &params)
                        .map_err(|error| FfiError::open(&error))
                })
            } else {
                let _autocommit = database.autocommit()?;
                database
                    .inner
                    .query_sql_request_admitted(
                        hawdb::SqlQueryRequest::new(text).with_params(&params),
                    )
                    .map_err(|error| FfiError::query(&error))
            }
        } else {
            let params = parse_cypher_params(params_json)?;
            #[cfg(feature = "boundary-profiling")]
            let _engine = boundary_profile::PhaseTimer::start(boundary_profile::Phase::Engine);
            if transaction {
                database.with_embedded_mut(|inner| {
                    transaction::ensure_open(inner)?;
                    inner
                        .transaction_query_with_params(text, &params)
                        .map_err(|error| FfiError::open(&error))
                })
            } else {
                let _autocommit = database.autocommit()?;
                database
                    .inner
                    .query_request_admitted(hawdb::QueryRequest::new(text).with_params(&params))
                    .map_err(|error| FfiError::query(&error))
            }
        }
    }));
    match result {
        Ok(Ok(output)) => {
            #[cfg(feature = "boundary-profiling")]
            let _conversion = boundary_profile::PhaseTimer::start(boundary_profile::Phase::Results);
            unsafe { set_json_bytes_buffer(result_out, output_to_json_bytes(&output)) };
            true
        }
        Ok(Err(error)) => {
            unsafe { set_error(err_out, error) };
            false
        }
        Err(_) => {
            unsafe { set_error(err_out, FfiError::panic()) };
            false
        }
    }
}

unsafe fn parse_cypher_params(params_json: FfiStr) -> Result<BTreeMap<String, Value>, FfiError> {
    #[cfg(feature = "boundary-profiling")]
    let _conversion = boundary_profile::PhaseTimer::start(boundary_profile::Phase::Parameters);
    let Some(text) = unsafe { read_opt_str(params_json, "params_json") }? else {
        return Ok(BTreeMap::new());
    };
    if text.trim() == "{}" {
        return Ok(BTreeMap::new());
    }
    let serde_json::Value::Object(items) =
        parsed_params(text, "cypher params must be a JSON object")?
    else {
        unreachable!("parsed_params validated JSON object")
    };
    let mut map = BTreeMap::new();
    for (key, item) in items {
        map.insert(key, json_into_value(item).map_err(FfiError::invalid)?);
    }
    Ok(map)
}

unsafe fn parse_sql_params(params_json: FfiStr) -> Result<Vec<Value>, FfiError> {
    #[cfg(feature = "boundary-profiling")]
    let _conversion = boundary_profile::PhaseTimer::start(boundary_profile::Phase::Parameters);
    let Some(text) = unsafe { read_opt_str(params_json, "params_json") }? else {
        return Ok(Vec::new());
    };
    if text.trim() == "[]" {
        return Ok(Vec::new());
    }
    let serde_json::Value::Array(items) = parsed_params(text, "sql params must be a JSON array")?
    else {
        unreachable!("parsed_params validated JSON array")
    };
    items
        .into_iter()
        .map(|item| json_into_value(item).map_err(FfiError::invalid))
        .collect()
}

fn parsed_params(text: &str, requirement: &str) -> Result<serde_json::Value, FfiError> {
    let parsed: serde_json::Value = serde_json::from_str(text).map_err(|error| {
        FfiError::invalid(format!("hawdb: params_json is not valid JSON: {error}"))
    })?;
    let matches = if requirement.contains("object") {
        parsed.is_object()
    } else {
        parsed.is_array()
    };
    if !matches {
        return Err(FfiError::invalid(format!("hawdb: {requirement}")));
    }
    Ok(parsed)
}

/// Free a buffer returned by this library and zero the caller's
/// [`HawdbBuffer`] so a second call is a safe no-op. Passing NULL for
/// `buffer`, or a buffer whose `ptr` is NULL, is a no-op.
///
/// # Safety
/// `buffer` must be NULL or point to a [`HawdbBuffer`] whose `ptr` was
/// allocated by this library and not already freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_buffer_free(buffer: *mut HawdbBuffer) {
    if buffer.is_null() {
        return;
    }
    let buffer = unsafe { &mut *buffer };
    if buffer.ptr.is_null() {
        return;
    }
    drop(unsafe { CString::from_raw(buffer.ptr) });
    buffer.ptr = ptr::null_mut();
    buffer.len = 0;
}

/// Copy the HawDB version string into `out`. The buffer is caller-owned
/// like every other [`HawdbBuffer`]: release it with
/// [`hawdb_buffer_free`].
///
/// # Safety
/// `out` must be NULL or point to writable [`HawdbBuffer`] storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_version(out: *mut HawdbBuffer) {
    unsafe { set_buffer(out, concat!("hawdb ", env!("CARGO_PKG_VERSION"))) };
}

fn error_to_json_string(error: FfiError) -> String {
    error_to_json(error).to_string()
}

/// Rust-only direct bridge for native bindings (such as `hawdb-node`) that
/// link `hawdb-ffi` as an `rlib` and want typed `Value` / `QueryOutput`
/// exchange without JSON round-trips while preserving exact C ABI panic and
/// error envelope semantics.
///
/// cbindgen:ignore
#[doc(hidden)]
pub mod direct_bridge {
    use super::{
        catch_unwind, error_to_json_string, transaction, AssertUnwindSafe, BTreeMap, FfiError,
        HawdbDatabase, QueryOutput, Value, BASE64,
    };
    use base64::Engine as _;

    pub use hawdb::{
        temporal, Decimal, QueryCounters, QueryOutput as DirectQueryOutput, Uuid,
        Value as DirectValue, Vector,
    };

    pub enum DirectParams {
        Cypher(BTreeMap<String, Value>),
        Sql(Vec<Value>),
    }

    pub fn decode_base64(encoded: &str) -> Result<Vec<u8>, String> {
        BASE64
            .decode(encoded)
            .map_err(|error| format!("invalid $binary parameter: {error}"))
    }

    /// Execute a query directly against a live [`HawdbDatabase`] handle without
    /// JSON parameter parsing or JSON result serialization.
    ///
    /// # Safety
    /// `db` must be NULL or a live handle returned by `hawdb_open` /
    /// `hawdb_open_in_memory` and not concurrently closed.
    pub unsafe fn query_direct(
        db: *mut HawdbDatabase,
        statement: &str,
        params: DirectParams,
        transaction: bool,
    ) -> Result<QueryOutput, String> {
        if db.is_null() {
            return Err(error_to_json_string(FfiError::invalid(
                "hawdb: database handle is NULL",
            )));
        }
        let database = unsafe { &*db };
        let result = catch_unwind(AssertUnwindSafe(|| match params {
            DirectParams::Sql(params) => {
                if transaction {
                    database.with_embedded_mut(|inner| {
                        transaction::ensure_open(inner)?;
                        inner
                            .transaction_query_sql_with_params(statement, &params)
                            .map_err(|error| FfiError::open(&error))
                    })
                } else {
                    let _autocommit = database.autocommit()?;
                    database
                        .inner
                        .query_sql_request_admitted(
                            hawdb::SqlQueryRequest::new(statement).with_params(&params),
                        )
                        .map_err(|error| FfiError::query(&error))
                }
            }
            DirectParams::Cypher(params) => {
                if transaction {
                    database.with_embedded_mut(|inner| {
                        transaction::ensure_open(inner)?;
                        inner
                            .transaction_query_with_params(statement, &params)
                            .map_err(|error| FfiError::open(&error))
                    })
                } else {
                    let _autocommit = database.autocommit()?;
                    database
                        .inner
                        .query_request_admitted(
                            hawdb::QueryRequest::new(statement).with_params(&params),
                        )
                        .map_err(|error| FfiError::query(&error))
                }
            }
        }));
        match result {
            Ok(Ok(output)) => Ok(output),
            Ok(Err(error)) => Err(error_to_json_string(error)),
            Err(_) => Err(error_to_json_string(FfiError::panic())),
        }
    }
}

#[cfg(test)]
mod streaming_json_tests {
    use super::*;

    #[test]
    fn streamed_output_json_matches_dom_serialization_for_all_value_types() {
        let mut map = BTreeMap::new();
        map.insert(
            "a\"b\\c\0\n".to_string(),
            Value::String("x\"y\0\t\n".to_string()),
        );
        map.insert("plain".to_string(), Value::Int(-9_223_372_036_854_775_808));
        let row = vec![
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Int(42),
            Value::Float(3.5),
            Value::Float(f64::NAN),
            Value::String("hello \"world\"\0\n\\".to_string()),
            Value::Binary(vec![0, 128, 255]),
            Value::Uuid(Uuid::parse_str("00000000-0000-0000-0000-000000000017").unwrap()),
            Value::Decimal("12.34".parse().unwrap()),
            Value::Vector(hawdb::Vector::new(&[1.0, -0.5, 0.25]).unwrap()),
            hawdb::temporal::from_json_tag("$date", "2026-10-30")
                .unwrap()
                .unwrap(),
            Value::List(vec![Value::Int(1), Value::String("ok".to_string())]),
            Value::Map(map),
        ];
        let row_map: BTreeMap<String, Value> = row
            .into_iter()
            .enumerate()
            .map(|(i, val)| (format!("c{i:02}"), val))
            .collect();
        let mut output = QueryOutput::from_rows(vec![row_map]);
        output.counters = hawdb::QueryCounters {
            nodes_created: 3,
            properties_set: 7,
            ..hawdb::QueryCounters::default()
        };
        let streamed_bytes = output_to_json_bytes(&output);
        assert!(
            !streamed_bytes.contains(&0),
            "streamed JSON must escape interior NULs"
        );
        let streamed_str = String::from_utf8(streamed_bytes).unwrap();
        let expected_str = output_to_json(&output).to_string();
        assert_eq!(streamed_str, expected_str);
    }
}
