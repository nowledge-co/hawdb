// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

// First-class MoonBit native adapter. Exports the C calling convention
// directly from Rust and installs the binding-owned compression adapter.
// MoonBit allocations use the native runtime contract in moonbit.h.

mod mainline;
mod maintenance;
mod schema;
mod wire;

use std::collections::BTreeMap;
use std::ffi::{c_int, c_void};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::ptr;
use std::slice;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

use hawdb::{
    DatabaseReadTransaction, EmbeddedQueryError, HawDBEmbedded, HawDBEmbeddedOpenOptions,
    HawDBError, QueryOutput, RecoveryMode, SqlQueryRequest, Value,
};
use serde_json::{json, Map as JsonMap, Value as Json};

use crate::wire::{
    decode_bin_named_batches, decode_bin_named_params, decode_bin_sql_batches,
    decode_bin_sql_params, decode_json_named_params, decode_json_sql_params, encode_bin_result,
    encode_empty_bin_result, encode_json_result,
};

unsafe extern "C" {
    fn moonbit_make_bytes(length: i32, init: c_int) -> *mut u8;
    fn moonbit_make_bytes_raw(length: i32) -> *mut u8;
    fn moonbit_decref(obj: *mut c_void);
    fn moonbit_make_external_object(
        finalize: Option<extern "C" fn(*mut c_void)>,
        payload_size: u32,
    ) -> *mut c_void;
}

// The Rust mutex protects each externally owned MoonBit handle's state.
// A borrowed FFI parameter pins the payload through the native call.
pub(crate) struct SharedDatabase {
    // `None` once closed. Read snapshots live beside the engine, so closing
    // releases every engine resource at once instead of waiting for MoonBit
    // to finalize outstanding transaction handles. MoonBit handles are not
    // shared across threads, so serializing snapshot reads costs nothing.
    engine: Mutex<Option<OpenEngine>>,
    closed: AtomicBool,
}

pub(crate) struct OpenEngine {
    pub(crate) db: HawDBEmbedded,
    readers: BTreeMap<u64, DatabaseReadTransaction>,
    next_reader: u64,
}

impl SharedDatabase {
    pub(crate) fn with_engine<T>(
        &self,
        run: impl FnOnce(&mut OpenEngine) -> Result<T, Failure>,
    ) -> Result<T, Failure> {
        let mut engine = self
            .engine
            .lock()
            .map_err(|_| fail("execution", "database mutex poisoned"))?;
        run(engine
            .as_mut()
            .ok_or_else(|| fail("closed", "database is closed"))?)
    }

    /// Rolls back an open write transaction, drops every read snapshot and
    /// the engine, and so releases the database for a later open. Waits for
    /// in-flight engine work first.
    fn close(&self) {
        let mut engine = self
            .engine
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(mut engine) = engine.take() {
            engine.readers.clear();
            if engine.db.transaction_active() {
                // Dropping the engine discards the transaction regardless.
                let _ = engine.db.rollback_transaction();
            }
        }
        self.closed.store(true, Ordering::Release);
    }
}

struct HandleState {
    db: Option<Arc<SharedDatabase>>,
    error: String,
    error_retryable: bool,
}

struct HandleInner {
    // Lock-free fast path for `moonbit_hawdb_is_open`.
    open: AtomicBool,
    state: Mutex<HandleState>,
}

#[repr(C)]
pub struct Handle {
    // Keep alignment-sensitive Mutex off the MoonBit GC payload.
    inner: *mut HandleInner,
}

pub(crate) fn owned_database(db: HawDBEmbedded) -> Arc<SharedDatabase> {
    Arc::new(SharedDatabase {
        engine: Mutex::new(Some(OpenEngine {
            db,
            readers: BTreeMap::new(),
            next_reader: 0,
        })),
        closed: AtomicBool::new(false),
    })
}

pub(crate) fn set_handle_db(handle: *mut Handle, shared: Arc<SharedDatabase>) {
    if handle.is_null() {
        return;
    }
    let inner = unsafe { &*(*handle).inner };
    let mut state = inner
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.db = Some(shared);
    state.error.clear();
    state.error_retryable = false;
    inner.open.store(true, Ordering::Release);
}

fn clone_database(handle: *mut Handle) -> Option<Arc<SharedDatabase>> {
    if handle.is_null() {
        return None;
    }
    let inner = unsafe { &*(*handle).inner };
    if !inner.open.load(Ordering::Acquire) {
        return None;
    }
    let state = inner
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.db.clone()
}

/// Lock `HandleState` once to clone the shared engine and reset the cached
/// error before running a statement or maintenance call.
pub(crate) fn take_database_for_call(handle: *mut Handle) -> Option<Arc<SharedDatabase>> {
    if handle.is_null() {
        return None;
    }
    let inner = unsafe { &*(*handle).inner };
    if !inner.open.load(Ordering::Acquire) {
        return None;
    }
    let mut state = inner
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !state.error.is_empty() {
        state.error.clear();
    }
    state.error_retryable = false;
    state.db.clone()
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Failure {
    pub(crate) kind: String,
    pub(crate) message: String,
    pub(crate) retryable: bool,
    pub(crate) extra: Option<Box<JsonMap<String, Json>>>,
}

pub(crate) fn fail(kind: &str, message: impl Into<String>) -> Failure {
    Failure {
        kind: kind.to_owned(),
        message: message.into(),
        retryable: false,
        extra: None,
    }
}

fn extra_fields_for_hawdb_error(error: &HawDBError) -> Option<Box<JsonMap<String, Json>>> {
    let mut map = JsonMap::new();
    match error {
        HawDBError::ResourceBudgetExceeded(budget) => {
            map.insert(
                "resource_budget".to_owned(),
                json!({
                    "resource": budget.resource.as_str(),
                    "scope": budget.scope.as_str(),
                    "owner": budget.owner,
                    "memory_class": budget.memory_class.map(hawdb::MemoryClass::as_str),
                    "requested": budget.requested,
                    "used": budget.used,
                    "budget": budget.budget,
                    "budget_option": budget.budget_option.as_str(),
                }),
            );
        }
        HawDBError::StoragePermissionDenied { reason, path, .. } => {
            map.insert("reason".to_owned(), json!(reason.as_str()));
            if let Some(path) = path {
                map.insert("path".to_owned(), json!(path.display().to_string()));
            }
        }
        HawDBError::StorageWritesFenced { reason, .. } => {
            map.insert("reason".to_owned(), json!(reason.as_str()));
        }
        HawDBError::SearchProjectionRebuildRequired {
            reason, projection, ..
        } => {
            map.insert("reason".to_owned(), json!(reason.as_str()));
            if let Some(projection) = projection {
                map.insert("path".to_owned(), json!(projection.display().to_string()));
            }
        }
        HawDBError::RuntimeAdmissionRefused(refusal) => {
            map.insert("reason".to_owned(), json!(refusal.code));
        }
        HawDBError::LiveOverlayLimitExceeded { limit, .. } => {
            map.insert(
                "live_overlay_limit".to_owned(),
                json!({
                    "overlay": limit.overlay.as_str(),
                    "single_commit": limit.single_commit,
                    "commit_entries": limit.commit_entries,
                    "commit_bytes": limit.commit_bytes,
                    "commit_is_lower_bound": limit.commit_is_lower_bound,
                    "retained_entries": limit.retained_entries,
                    "retained_bytes": limit.retained_bytes,
                    "max_entries": limit.max_entries,
                    "max_bytes": limit.max_bytes,
                }),
            );
        }
        HawDBError::OutOfCoreDeltaLimitExceeded { limit, .. } => {
            map.insert(
                "out_of_core_delta_limit".to_owned(),
                json!({
                    "cause": limit.cause.as_str(),
                    "current_bytes": limit.current_bytes,
                    "mutation_bytes": limit.mutation_bytes,
                    "projected_bytes": limit.projected_bytes,
                    "limit_bytes": limit.limit_bytes,
                }),
            );
        }
        HawDBError::WalLimitExceeded { limit, .. } => {
            map.insert(
                "wal_limit".to_owned(),
                json!({
                    "cause": limit.cause.as_str(),
                    "current_bytes": limit.current_bytes,
                    "append_bytes": limit.append_bytes,
                    "projected_bytes": limit.projected_bytes,
                    "limit_bytes": limit.limit_bytes,
                }),
            );
        }
        HawDBError::DiskCapacity(capacity) => {
            map.insert(
                "disk_capacity".to_owned(),
                json!({
                    "kind": match capacity.kind {
                        hawdb::DiskCapacityErrorKind::Admission => "admission",
                        hawdb::DiskCapacityErrorKind::StorageFull => "storage_full",
                        hawdb::DiskCapacityErrorKind::QuotaExceeded => "quota_exceeded",
                        hawdb::DiskCapacityErrorKind::ProbeUnavailable => "probe_unavailable",
                    },
                    "recovery": match capacity.recovery {
                        hawdb::DiskCapacityRecovery::RetryAfterSpaceAvailable => {
                            "retry_after_space_available"
                        }
                        hawdb::DiskCapacityRecovery::ReopenRequired => "reopen_required",
                    },
                    "operation": capacity.operation,
                    "sqlstate": capacity.sqlstate(),
                    "os_code": capacity.os_code,
                }),
            );
        }
        _ => return None,
    }
    Some(Box::new(map))
}

/// `kind` is the engine's stable `HawDBError::code()`, as in the C ABI and
/// Python, never derived from the Rust variant name (renames keep codes).
pub(crate) fn engine_error(e: &HawDBError) -> Failure {
    Failure {
        kind: e.code().to_owned(),
        message: e.to_string(),
        retryable: e.is_retryable(),
        extra: extra_fields_for_hawdb_error(e),
    }
}

pub(crate) fn query_error(e: &EmbeddedQueryError) -> Failure {
    match e {
        EmbeddedQueryError::Database(inner) => Failure {
            kind: inner.code().to_owned(),
            message: e.to_string(),
            retryable: inner.is_retryable(),
            extra: extra_fields_for_hawdb_error(inner),
        },
        EmbeddedQueryError::Admission(admission) => Failure {
            kind: "admission".to_owned(),
            message: e.to_string(),
            retryable: admission.is_retryable(),
            extra: None,
        },
        EmbeddedQueryError::Stopped(_) => Failure {
            kind: "stopped".to_owned(),
            message: e.to_string(),
            retryable: false,
            extra: None,
        },
    }
}

pub(crate) fn error_json(error: Failure) -> String {
    let mut map = JsonMap::new();
    map.insert("kind".to_owned(), Json::String(error.kind));
    map.insert("message".to_owned(), Json::String(error.message));
    if error.retryable {
        map.insert("retryable".to_owned(), Json::Bool(true));
    }
    if let Some(extra) = error.extra {
        for (k, v) in *extra {
            map.insert(k, v);
        }
    }
    Json::Object(map).to_string()
}

pub(crate) fn save_error(handle: *mut Handle, failure: Failure) {
    if !handle.is_null() {
        let retryable = failure.retryable;
        let encoded = error_json(failure);
        let mut state = unsafe { &*(*handle).inner }
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.error = encoded;
        state.error_retryable = retryable;
    }
}

fn close_db(handle: *mut Handle) {
    if handle.is_null() {
        return;
    }
    let inner = unsafe { &*(*handle).inner };
    inner.open.store(false, Ordering::Release);
    let mut state = inner
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(shared) = state.db.take() {
        shared.close();
    }
}

extern "C" fn finalize(payload: *mut c_void) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let handle = payload.cast::<Handle>();
        close_db(handle);
        // External payload memory belongs to MoonBit; Rust must drop fields.
        unsafe {
            let inner = (*handle).inner;
            (*handle).inner = ptr::null_mut();
            if !inner.is_null() {
                drop(Box::from_raw(inner));
            }
        }
    }));
}

pub(crate) fn allocate_handle() -> *mut Handle {
    let ptr = unsafe {
        moonbit_make_external_object(Some(finalize), std::mem::size_of::<Handle>() as u32)
    }
    .cast::<Handle>();
    if !ptr.is_null() {
        unsafe {
            ptr::write(
                ptr,
                Handle {
                    inner: Box::into_raw(Box::new(HandleInner {
                        open: AtomicBool::new(false),
                        state: Mutex::new(HandleState {
                            db: None,
                            error: String::new(),
                            error_retryable: false,
                        }),
                    })),
                },
            );
        };
    }
    ptr
}

pub(crate) fn to_moonbit_bytes(data: &[u8]) -> *mut u8 {
    if data.is_empty() {
        return unsafe { moonbit_make_bytes(0, 0) };
    }
    let Ok(len) = i32::try_from(data.len()) else {
        return unsafe { moonbit_make_bytes(0, 0) };
    };
    let out = unsafe { moonbit_make_bytes_raw(len) };
    if !out.is_null() {
        unsafe { ptr::copy_nonoverlapping(data.as_ptr(), out, data.len()) };
    }
    out
}

pub(crate) fn to_tagged_moonbit_bytes(tag: u8, payload: &[u8]) -> *mut u8 {
    let Some(total) = payload.len().checked_add(1) else {
        return unsafe { moonbit_make_bytes(0, 0) };
    };
    let Ok(len) = i32::try_from(total) else {
        return unsafe { moonbit_make_bytes(0, 0) };
    };
    let out = unsafe { moonbit_make_bytes_raw(len) };
    if !out.is_null() {
        unsafe {
            *out = tag;
            if !payload.is_empty() {
                ptr::copy_nonoverlapping(payload.as_ptr(), out.add(1), payload.len());
            }
        }
    }
    out
}

/// Replace a `#borrow` `Ref[Bytes]` slot with freshly allocated `Bytes`,
/// releasing the placeholder reference owned by MoonBit.
///
/// # Safety
///
/// `slot` must be null or point to a valid, initialized `Ref[Bytes]`.
pub(crate) unsafe fn write_moonbit_bytes_ref(slot: *mut *mut u8, data: &[u8]) {
    if slot.is_null() {
        return;
    }
    let next = to_moonbit_bytes(data);
    let prev = unsafe { *slot };
    unsafe {
        *slot = next;
        if !prev.is_null() {
            moonbit_decref(prev.cast::<c_void>());
        }
    }
}

pub(crate) unsafe fn input_bytes<'a>(
    p: *const u8,
    len: i32,
    what: &str,
) -> Result<&'a [u8], Failure> {
    if len < 0 || (len > 0 && p.is_null()) {
        return Err(fail(
            "invalid_argument",
            format!("{what} has an invalid pointer or length"),
        ));
    }
    if len == 0 {
        return Ok(&[]);
    }
    Ok(unsafe { slice::from_raw_parts(p, len as usize) })
}

pub(crate) unsafe fn input<'a>(p: *const u8, len: i32, what: &str) -> Result<&'a str, Failure> {
    let bytes = unsafe { input_bytes(p, len, what) }?;
    std::str::from_utf8(bytes)
        .map_err(|_| fail("invalid_argument", format!("{what} must be valid UTF-8")))
}

// Opening read-only must select strict WAL replay. HawDB explicitly
// rejects AutoRepairTornTail for read-only open, even on a healthy database.
fn open_options(path: PathBuf, read_only: bool) -> HawDBEmbeddedOpenOptions {
    let mut options = HawDBEmbeddedOpenOptions::new(path);
    options.config.read_only = read_only;
    if read_only {
        options.config.recovery_mode = RecoveryMode::Strict;
    }
    options
}

/// # Safety
///
/// `path` must be readable for `len` bytes. MoonBit borrows it for the
/// duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_open(
    path: *const u8,
    len: i32,
    read_only: i32,
) -> *mut Handle {
    let handle = allocate_handle();
    if handle.is_null() {
        return handle;
    }
    let opened = catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        let path = unsafe { input(path, len, "path") }?;
        let options = open_options(PathBuf::from(path), read_only != 0);
        HawDBEmbedded::open_with_options(options).map_err(|e| engine_error(&e))
    }));
    match opened {
        Ok(Ok(db)) => set_handle_db(handle, owned_database(db)),
        Ok(Err(e)) => save_error(handle, e),
        Err(_) => save_error(handle, fail("panic", "panic during open")),
    }
    handle
}

#[unsafe(no_mangle)]
pub extern "C" fn moonbit_hawdb_open_in_memory() -> *mut Handle {
    let handle = allocate_handle();
    if handle.is_null() {
        return handle;
    }
    match catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        HawDBEmbedded::open_in_memory()
    })) {
        Ok(db) => set_handle_db(handle, owned_database(db)),
        Err(_) => save_error(handle, fail("panic", "panic during open_in_memory")),
    }
    handle
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
/// MoonBit borrows it for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_is_open(handle: *mut Handle) -> i32 {
    if handle.is_null() {
        return 0;
    }
    i32::from(unsafe { &*(*handle).inner }.open.load(Ordering::Acquire))
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
/// MoonBit borrows it for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_close(handle: *mut Handle) {
    let _ = catch_unwind(AssertUnwindSafe(|| close_db(handle)));
}

/// Runs one autocommit statement through the admitted facade. Both languages
/// refuse to run beside an open user transaction; the raw database's SQL
/// entry point would instead autocommit outside it.
fn execute_statement_json(
    engine: &mut HawDBEmbedded,
    statement: &str,
    params: &str,
    sql: bool,
) -> Result<Vec<u8>, Failure> {
    if sql {
        let args = decode_json_sql_params(params)?;
        let res = engine
            .query_sql_request_admitted_with_result(
                SqlQueryRequest::new(statement).with_params(&args),
            )
            .map_err(|e| query_error(&e))?;
        let affected = res.mutation.map(|m| m.affected_rows);
        Ok(encode_json_result(&res.output, affected))
    } else {
        let named = decode_json_named_params(params)?;
        let answer = engine
            .query_with_params_admitted(statement, &named)
            .map_err(|e| query_error(&e))?;
        Ok(encode_json_result(&answer, None))
    }
}

fn execute_statement_bin(
    engine: &mut HawDBEmbedded,
    statement: &str,
    params: &[u8],
    sql: bool,
) -> Result<Vec<u8>, Failure> {
    if sql {
        let args = decode_bin_sql_params(params)?;
        let res = engine
            .query_sql_request_admitted_with_result(
                SqlQueryRequest::new(statement).with_params(&args),
            )
            .map_err(|e| query_error(&e))?;
        let affected = res.mutation.map(|m| m.affected_rows);
        encode_bin_result(&res.output, affected)
    } else {
        let named = decode_bin_named_params(params)?;
        let answer = engine
            .query_with_params_admitted(statement, &named)
            .map_err(|e| query_error(&e))?;
        encode_bin_result(&answer, None)
    }
}

fn execute_many_in_tx(
    engine: &mut HawDBEmbedded,
    statement: &str,
    params: &[u8],
    sql: bool,
) -> Result<(), Failure> {
    if sql {
        let batches = decode_bin_sql_batches(params)?;
        for args in &batches {
            engine
                .transaction_query_sql_request_admitted_with_result(
                    SqlQueryRequest::new(statement).with_params(args),
                )
                .map_err(|e| query_error(&e))?;
        }
    } else {
        let batches = decode_bin_named_batches(params)?;
        for named in &batches {
            engine
                .transaction_query_with_params(statement, named)
                .map_err(|e| engine_error(&e))?;
        }
    }
    Ok(())
}

fn execute_many_autocommit(
    engine: &mut HawDBEmbedded,
    statement: &str,
    params: &[u8],
    sql: bool,
) -> Result<(), Failure> {
    if engine.transaction_active() {
        return Err(fail(
            "transaction_open",
            "a user transaction is open on this database",
        ));
    }
    if sql {
        let batches = decode_bin_sql_batches(params)?;
        if batches.is_empty() {
            return Ok(());
        }
        engine.begin_transaction().map_err(|e| engine_error(&e))?;
        for args in &batches {
            if let Err(err) = engine
                .transaction_query_sql_request_admitted_with_result(
                    SqlQueryRequest::new(statement).with_params(args),
                )
                .map_err(|e| query_error(&e))
            {
                let _ = engine.rollback_transaction();
                return Err(err);
            }
        }
        engine.commit_transaction().map_err(|e| engine_error(&e))?;
    } else {
        let batches = decode_bin_named_batches(params)?;
        if batches.is_empty() {
            return Ok(());
        }
        engine.begin_transaction().map_err(|e| engine_error(&e))?;
        for named in &batches {
            if let Err(err) = engine
                .transaction_query_with_params(statement, named)
                .map_err(|e| engine_error(&e))
            {
                let _ = engine.rollback_transaction();
                return Err(err);
            }
        }
        engine.commit_transaction().map_err(|e| engine_error(&e))?;
    }
    Ok(())
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter, and
/// each byte pointer must be readable for its length. MoonBit borrows all
/// arguments for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_execute(
    handle: *mut Handle,
    text: *const u8,
    text_len: i32,
    params: *const u8,
    params_len: i32,
    sql: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return to_moonbit_bytes(&[]);
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let statement = unsafe { input(text, text_len, "statement") }?;
        let params = unsafe { input(params, params_len, "params") }?;
        db.with_engine(|engine| execute_statement_json(&mut engine.db, statement, params, sql != 0))
    }));
    match result {
        Ok(Ok(bytes)) => to_moonbit_bytes(&bytes),
        Ok(Err(e)) => {
            save_error(handle, e);
            to_moonbit_bytes(&[])
        }
        Err(_) => {
            save_error(handle, fail("panic", "panic during execute"));
            to_moonbit_bytes(&[])
        }
    }
}

/// Binary-wire typed query fast path (zero JSON parsing or Base64 overhead).
///
/// # Safety
///
/// `handle` must be null or a live database handle from this adapter, and
/// each byte pointer must be readable for its length.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_execute_bin(
    handle: *mut Handle,
    text: *const u8,
    text_len: i32,
    params: *const u8,
    params_len: i32,
    sql: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return to_moonbit_bytes(&[]);
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let statement = unsafe { input(text, text_len, "statement") }?;
        let params = unsafe { input_bytes(params, params_len, "params") }?;
        db.with_engine(|engine| execute_statement_bin(&mut engine.db, statement, params, sql != 0))
    }));
    match result {
        Ok(Ok(bytes)) => to_moonbit_bytes(&bytes),
        Ok(Err(e)) => {
            save_error(handle, e);
            to_moonbit_bytes(&[])
        }
        Err(_) => {
            save_error(handle, fail("panic", "panic during execute"));
            to_moonbit_bytes(&[])
        }
    }
}

/// Run one statement over a binary-encoded batch of parameter sets in a single
/// autocommit transaction. Returns 1 on success, 0 on failure (inspect
/// `moonbit_hawdb_error`).
///
/// # Safety
///
/// `handle` must be null or a live database handle from this adapter, and
/// each byte pointer must be readable for its length.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_execute_many_bin(
    handle: *mut Handle,
    text: *const u8,
    text_len: i32,
    batches: *const u8,
    batches_len: i32,
    sql: i32,
) -> i32 {
    let Some(db) = take_database_for_call(handle) else {
        return 0;
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let statement = unsafe { input(text, text_len, "statement") }?;
        let raw_batches = unsafe { input_bytes(batches, batches_len, "batches") }?;
        db.with_engine(|engine| {
            execute_many_autocommit(&mut engine.db, statement, raw_batches, sql != 0)
        })
    }));
    match result {
        Ok(Ok(())) => 1,
        Ok(Err(e)) => {
            save_error(handle, e);
            0
        }
        Err(_) => {
            save_error(handle, fail("panic", "panic during execute_many"));
            0
        }
    }
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
/// MoonBit borrows it for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_error(handle: *mut Handle) -> *mut u8 {
    let message = if handle.is_null() {
        error_json(fail("closed", "HawDB handle is closed"))
    } else {
        let state = unsafe { &*(*handle).inner }
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.error.is_empty() {
            error_json(fail("closed", "HawDB handle is closed"))
        } else {
            state.error.clone()
        }
    };
    to_moonbit_bytes(message.as_bytes())
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_last_error_retryable(handle: *mut Handle) -> i32 {
    if handle.is_null() {
        return 0;
    }
    let state = unsafe { &*(*handle).inner }
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    i32::from(state.error_retryable)
}

/// The adapter is versioned in lockstep with the workspace (Cargo.toml and
/// the Bazel `version` attribute), so this is also the engine's version.
#[unsafe(no_mangle)]
pub extern "C" fn moonbit_hawdb_version() -> *mut u8 {
    to_moonbit_bytes(concat!("hawdb ", env!("CARGO_PKG_VERSION")).as_bytes())
}

// Per-transaction mutex serializes mutations and finalization.
struct TransactionState {
    db: Option<Arc<SharedDatabase>>,
    // The read snapshot's key in `OpenEngine::readers`.
    reader: Option<u64>,
    active: bool,
    read_only: bool,
    error: String,
    error_retryable: bool,
}

impl TransactionState {
    fn new(read_only: bool) -> Self {
        Self {
            db: None,
            reader: None,
            active: false,
            read_only,
            error: String::new(),
            error_retryable: false,
        }
    }
}

fn tx_begin_state(
    state: &mut TransactionState,
    shared: Arc<SharedDatabase>,
) -> Result<(), Failure> {
    let read_only = state.read_only;
    let reader = shared.with_engine(|engine| {
        if read_only {
            let snapshot = engine
                .db
                .begin_read_transaction()
                .map_err(|e| engine_error(&e))?;
            let id = engine.next_reader;
            engine.next_reader += 1;
            engine.readers.insert(id, snapshot);
            Ok(Some(id))
        } else {
            engine
                .db
                .begin_transaction()
                .map_err(|e| engine_error(&e))?;
            Ok(None)
        }
    })?;
    state.db = Some(shared);
    state.reader = reader;
    state.active = true;
    Ok(())
}

fn tx_query_output(
    state: &TransactionState,
    statement: &str,
    positional: &[Value],
    named: &BTreeMap<String, Value>,
    sql: bool,
) -> Result<(QueryOutput, Option<usize>), Failure> {
    if !state.active {
        return Err(fail("closed", "transaction is closed"));
    }
    let shared = state
        .db
        .as_ref()
        .ok_or_else(|| fail("closed", "transaction is closed"))?;
    shared.with_engine(|engine| match state.reader {
        Some(id) => {
            let read = engine
                .readers
                .get_mut(&id)
                .ok_or_else(|| fail("closed", "read transaction is closed"))?;
            let output = if sql {
                read.query_sql_with_params(statement, positional)
            } else {
                read.query_with_params(statement, named)
            }
            .map_err(|e| engine_error(&e))?;
            Ok((output, None))
        }
        None if sql => {
            let res = engine
                .db
                .transaction_query_sql_request_admitted_with_result(
                    SqlQueryRequest::new(statement).with_params(positional),
                )
                .map_err(|e| query_error(&e))?;
            Ok((res.output, res.mutation.map(|m| m.affected_rows)))
        }
        None => {
            let output = engine
                .db
                .transaction_query_with_params(statement, named)
                .map_err(|e| engine_error(&e))?;
            Ok((output, None))
        }
    })
}

fn tx_query_state(
    state: &TransactionState,
    statement: &str,
    params: &str,
    sql: bool,
) -> Result<Vec<u8>, Failure> {
    if !state.active {
        return Err(fail("closed", "transaction is closed"));
    }
    let (positional, named) = if sql {
        (decode_json_sql_params(params)?, BTreeMap::new())
    } else {
        (Vec::new(), decode_json_named_params(params)?)
    };
    let (output, affected) = tx_query_output(state, statement, &positional, &named, sql)?;
    Ok(encode_json_result(&output, affected))
}

fn tx_query_state_bin(
    state: &TransactionState,
    statement: &str,
    params: &[u8],
    sql: bool,
) -> Result<Vec<u8>, Failure> {
    if !state.active {
        return Err(fail("closed", "transaction is closed"));
    }
    let (positional, named) = if sql {
        (decode_bin_sql_params(params)?, BTreeMap::new())
    } else {
        (Vec::new(), decode_bin_named_params(params)?)
    };
    let (output, affected) = tx_query_output(state, statement, &positional, &named, sql)?;
    encode_bin_result(&output, affected)
}

fn tx_execute_many_state_bin(
    state: &TransactionState,
    statement: &str,
    batches: &[u8],
    sql: bool,
) -> Result<(), Failure> {
    if !state.active {
        return Err(fail("closed", "transaction is closed"));
    }
    if state.read_only {
        return Err(fail(
            "read_only",
            "execute_many is not allowed on a read-only transaction",
        ));
    }
    let shared = state
        .db
        .as_ref()
        .ok_or_else(|| fail("closed", "transaction is closed"))?;
    shared.with_engine(|engine| execute_many_in_tx(&mut engine.db, statement, batches, sql))
}

fn tx_finish_output(
    state: &mut TransactionState,
    commit: bool,
) -> Result<Option<QueryOutput>, Failure> {
    if !state.active {
        return Err(fail("closed", "transaction is closed"));
    }
    let shared = state
        .db
        .clone()
        .ok_or_else(|| fail("closed", "transaction is closed"))?;
    if shared.closed.load(Ordering::Acquire) {
        tx_abandon_state(state)?;
        return Err(fail("closed", "database is closed"));
    }
    if state.read_only || !commit {
        tx_abandon_state(state)?;
        return Ok(None);
    }
    state.active = false;
    state.db = None;
    let output = shared
        .with_engine(|engine| engine.db.commit_transaction().map_err(|e| engine_error(&e)))?;
    Ok(Some(output))
}

fn tx_finish_state(state: &mut TransactionState, commit: bool) -> Result<Vec<u8>, Failure> {
    match tx_finish_output(state, commit)? {
        Some(output) => Ok(encode_json_result(&output, None)),
        None => Ok(br#"{"columns":[],"rows":[]}"#.to_vec()),
    }
}

fn tx_finish_state_bin(state: &mut TransactionState, commit: bool) -> Result<Vec<u8>, Failure> {
    match tx_finish_output(state, commit)? {
        Some(output) => encode_bin_result(&output, None),
        None => Ok(encode_empty_bin_result()),
    }
}

#[repr(C)]
pub struct TransactionHandle {
    state: *mut Mutex<TransactionState>,
}

fn tx_set_error(tx: *mut TransactionHandle, value: Failure) {
    if !tx.is_null() {
        let retryable = value.retryable;
        let encoded = error_json(value);
        let mut state = unsafe { &*(*tx).state }
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.error = encoded;
        state.error_retryable = retryable;
    }
}

fn tx_abandon_state(state: &mut TransactionState) -> Result<(), Failure> {
    let active = std::mem::take(&mut state.active);
    let reader = state.reader.take();
    let Some(shared) = state.db.take() else {
        return Ok(());
    };
    let mut engine = shared
        .engine
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // A closed database already released the snapshot and the transaction.
    let Some(engine) = engine.as_mut() else {
        return Ok(());
    };
    if let Some(id) = reader {
        engine.readers.remove(&id);
    }
    if active && !state.read_only && engine.db.transaction_active() {
        engine
            .db
            .rollback_transaction()
            .map_err(|e| engine_error(&e))?;
    }
    Ok(())
}

fn tx_abandon(tx: *mut TransactionHandle) -> Result<(), Failure> {
    if tx.is_null() {
        return Ok(());
    }
    let mut state = unsafe { &*(*tx).state }
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    tx_abandon_state(&mut state)
}

extern "C" fn tx_finalize(payload: *mut c_void) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let tx = payload.cast::<TransactionHandle>();
        let _ = tx_abandon(tx);
        unsafe {
            let state = (*tx).state;
            (*tx).state = ptr::null_mut();
            if !state.is_null() {
                drop(Box::from_raw(state));
            }
        }
    }));
}

fn tx_alloc(read_only: bool) -> *mut TransactionHandle {
    let tx = unsafe {
        moonbit_make_external_object(
            Some(tx_finalize),
            std::mem::size_of::<TransactionHandle>() as u32,
        )
    }
    .cast::<TransactionHandle>();
    if !tx.is_null() {
        unsafe {
            ptr::write(
                tx,
                TransactionHandle {
                    state: Box::into_raw(Box::new(Mutex::new(TransactionState::new(read_only)))),
                },
            );
        }
    }
    tx
}

/// # Safety
///
/// `parent` must be null or a live database handle from this adapter.
/// MoonBit borrows it for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_tx_begin(
    parent: *mut Handle,
    read_only: i32,
) -> *mut TransactionHandle {
    let tx = tx_alloc(read_only != 0);
    if tx.is_null() {
        return tx;
    }
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        let shared = clone_database(parent).ok_or_else(|| fail("closed", "database is closed"))?;
        let mut state = unsafe { &*(*tx).state }
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        tx_begin_state(&mut state, shared)
    }));
    match outcome {
        Ok(Ok(())) => (),
        Ok(Err(err)) => tx_set_error(tx, err),
        Err(_) => tx_set_error(tx, fail("panic", "panic during transaction begin")),
    }
    tx
}

/// # Safety
///
/// `tx` must be null or a live transaction handle from this adapter.
/// MoonBit borrows it for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_tx_is_open(tx: *mut TransactionHandle) -> i32 {
    if tx.is_null() {
        return 0;
    }
    let state = unsafe { &*(*tx).state }
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    i32::from(
        state.active
            && state
                .db
                .as_ref()
                .is_some_and(|db| !db.closed.load(Ordering::Acquire)),
    )
}

/// # Safety
///
/// `tx` must be null or a live transaction handle from this adapter.
/// MoonBit borrows it for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_tx_error(tx: *mut TransactionHandle) -> *mut u8 {
    let message = if tx.is_null() {
        error_json(fail("closed", "transaction is closed"))
    } else {
        let state = unsafe { &*(*tx).state }
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.error.is_empty() {
            error_json(fail("closed", "transaction is closed"))
        } else {
            state.error.clone()
        }
    };
    to_moonbit_bytes(message.as_bytes())
}

/// # Safety
///
/// `tx` must be null or a live transaction handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_tx_last_error_retryable(tx: *mut TransactionHandle) -> i32 {
    if tx.is_null() {
        return 0;
    }
    let state = unsafe { &*(*tx).state }
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    i32::from(state.error_retryable)
}

/// # Safety
///
/// `tx` must be null or a live transaction handle from this adapter, and
/// each byte pointer must be readable for its length. MoonBit borrows all
/// arguments for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_tx_query(
    tx: *mut TransactionHandle,
    statement: *const u8,
    statement_len: i32,
    params: *const u8,
    params_len: i32,
    is_sql: i32,
) -> *mut u8 {
    if tx.is_null() {
        return to_moonbit_bytes(&[]);
    }
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        let stmt = unsafe { input(statement, statement_len, "statement") }?;
        let args = unsafe { input(params, params_len, "params") }?;
        let mut state = unsafe { &*(*tx).state }
            .lock()
            .map_err(|_| fail("execution", "transaction mutex poisoned"))?;
        state.error.clear();
        state.error_retryable = false;
        tx_query_state(&state, stmt, args, is_sql != 0)
    }));
    match outcome {
        Ok(Ok(bytes)) => to_moonbit_bytes(&bytes),
        Ok(Err(err)) => {
            tx_set_error(tx, err);
            to_moonbit_bytes(&[])
        }
        Err(_) => {
            tx_set_error(tx, fail("panic", "panic during transaction query"));
            to_moonbit_bytes(&[])
        }
    }
}

/// Binary-wire transaction query fast path.
///
/// # Safety
///
/// `tx` must be null or a live transaction handle from this adapter, and
/// each byte pointer must be readable for its length.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_tx_query_bin(
    tx: *mut TransactionHandle,
    statement: *const u8,
    statement_len: i32,
    params: *const u8,
    params_len: i32,
    is_sql: i32,
) -> *mut u8 {
    if tx.is_null() {
        return to_moonbit_bytes(&[]);
    }
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        let stmt = unsafe { input(statement, statement_len, "statement") }?;
        let args = unsafe { input_bytes(params, params_len, "params") }?;
        let mut state = unsafe { &*(*tx).state }
            .lock()
            .map_err(|_| fail("execution", "transaction mutex poisoned"))?;
        state.error.clear();
        state.error_retryable = false;
        tx_query_state_bin(&state, stmt, args, is_sql != 0)
    }));
    match outcome {
        Ok(Ok(bytes)) => to_moonbit_bytes(&bytes),
        Ok(Err(err)) => {
            tx_set_error(tx, err);
            to_moonbit_bytes(&[])
        }
        Err(_) => {
            tx_set_error(tx, fail("panic", "panic during transaction query"));
            to_moonbit_bytes(&[])
        }
    }
}

/// Run one statement over a binary-encoded batch inside an open write
/// transaction. Returns 1 on success, 0 on failure.
///
/// # Safety
///
/// `tx` must be null or a live transaction handle from this adapter, and
/// each byte pointer must be readable for its length.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_tx_execute_many_bin(
    tx: *mut TransactionHandle,
    statement: *const u8,
    statement_len: i32,
    batches: *const u8,
    batches_len: i32,
    is_sql: i32,
) -> i32 {
    if tx.is_null() {
        return 0;
    }
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        let stmt = unsafe { input(statement, statement_len, "statement") }?;
        let raw_batches = unsafe { input_bytes(batches, batches_len, "batches") }?;
        let mut state = unsafe { &*(*tx).state }
            .lock()
            .map_err(|_| fail("execution", "transaction mutex poisoned"))?;
        state.error.clear();
        state.error_retryable = false;
        tx_execute_many_state_bin(&state, stmt, raw_batches, is_sql != 0)
    }));
    match outcome {
        Ok(Ok(())) => 1,
        Ok(Err(err)) => {
            tx_set_error(tx, err);
            0
        }
        Err(_) => {
            tx_set_error(tx, fail("panic", "panic during transaction execute_many"));
            0
        }
    }
}

/// # Safety
///
/// `tx` must be null or a live transaction handle from this adapter.
/// MoonBit borrows it for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_tx_finish(
    tx: *mut TransactionHandle,
    commit: i32,
) -> *mut u8 {
    if tx.is_null() {
        return to_moonbit_bytes(&[]);
    }
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        let mut state = unsafe { &*(*tx).state }
            .lock()
            .map_err(|_| fail("execution", "transaction mutex poisoned"))?;
        state.error.clear();
        state.error_retryable = false;
        tx_finish_state(&mut state, commit != 0)
    }));
    match outcome {
        Ok(Ok(bytes)) => to_moonbit_bytes(&bytes),
        Ok(Err(err)) => {
            tx_set_error(tx, err);
            to_moonbit_bytes(&[])
        }
        Err(_) => {
            let _ = tx_abandon(tx);
            tx_set_error(tx, fail("panic", "panic during transaction finish"));
            to_moonbit_bytes(&[])
        }
    }
}

/// Binary-wire transaction finish fast path.
///
/// # Safety
///
/// `tx` must be null or a live transaction handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_tx_finish_bin(
    tx: *mut TransactionHandle,
    commit: i32,
) -> *mut u8 {
    if tx.is_null() {
        return to_moonbit_bytes(&[]);
    }
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        let mut state = unsafe { &*(*tx).state }
            .lock()
            .map_err(|_| fail("execution", "transaction mutex poisoned"))?;
        state.error.clear();
        state.error_retryable = false;
        tx_finish_state_bin(&mut state, commit != 0)
    }));
    match outcome {
        Ok(Ok(bytes)) => to_moonbit_bytes(&bytes),
        Ok(Err(err)) => {
            tx_set_error(tx, err);
            to_moonbit_bytes(&[])
        }
        Err(_) => {
            let _ = tx_abandon(tx);
            tx_set_error(tx, fail("panic", "panic during transaction finish"));
            to_moonbit_bytes(&[])
        }
    }
}

/// # Safety
///
/// `tx` must be null or a live transaction handle from this adapter.
/// MoonBit borrows it for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_tx_close(tx: *mut TransactionHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if let Err(err) = tx_abandon(tx) {
            tx_set_error(tx, err);
        }
    }));
}

// The following tests exercise the Rust-side locking, codecs, and maintenance
// helpers without calling any MoonBit allocation function.
#[cfg(test)]
mod lifecycle_tests {
    // The unit-test executable does not link the MoonBit runtime. These
    // deliberate test-only stubs satisfy native references which are never
    // invoked by the pure-Rust lifecycle tests.
    #[unsafe(no_mangle)]
    extern "C" fn moonbit_make_bytes(_: i32, _: std::ffi::c_int) -> *mut u8 {
        panic!("MoonBit allocation is unavailable in a Rust-only test")
    }

    #[unsafe(no_mangle)]
    extern "C" fn moonbit_make_bytes_raw(_: i32) -> *mut u8 {
        panic!("MoonBit allocation is unavailable in a Rust-only test")
    }

    #[unsafe(no_mangle)]
    extern "C" fn moonbit_decref(_: *mut std::ffi::c_void) {
        panic!("MoonBit decref is unavailable in a Rust-only test")
    }

    #[unsafe(no_mangle)]
    extern "C" fn moonbit_make_external_object(
        _: Option<extern "C" fn(*mut std::ffi::c_void)>,
        _: u32,
    ) -> *mut std::ffi::c_void {
        panic!("MoonBit external objects are unavailable in a Rust-only test")
    }

    use super::*;
    use crate::maintenance::{
        build_in_memory_open_options_from_json, build_open_options, build_open_options_from_json,
        runtime_governor_config_for_profile, RawOpenOptions,
    };
    use crate::wire::{decode_json_into_value, write_value_json};

    fn encoded(value: &Value) -> Json {
        let mut buf = Vec::new();
        let mut scratch = String::new();
        write_value_json(&mut buf, value, &mut scratch);
        serde_json::from_slice(&buf).unwrap()
    }

    fn rows(bytes: Vec<u8>) -> Json {
        serde_json::from_slice(&bytes).unwrap()
    }

    #[test]
    fn engine_errors_report_the_stable_code_not_the_variant_name() {
        // Every variant (#2056), including ones renamed with their code kept
        // (#2051), reports `code()` and `is_retryable()` on both error paths.
        for error in hawdb::error::every_variant_sample() {
            let code = error.code();
            let retryable = error.is_retryable();
            let direct = engine_error(&error);
            assert_eq!(direct.kind, code, "{error:?}");
            assert_eq!(direct.retryable, retryable, "{error:?}");
            let embedded = query_error(&EmbeddedQueryError::Database(error.clone()));
            assert_eq!(embedded.kind, code, "{error:?}");
            assert_eq!(embedded.retryable, retryable, "{error:?}");
        }
    }

    #[test]
    fn readonly_open_requests_strict_wal_recovery() {
        let options = open_options(PathBuf::from("readonly-fixture"), true);
        assert!(options.config.read_only);
        assert_eq!(options.config.recovery_mode, RecoveryMode::Strict);

        let writable = open_options(PathBuf::from("writable-fixture"), false);
        assert!(!writable.config.read_only);
        assert_eq!(
            writable.config.recovery_mode,
            RecoveryMode::AutoRepairTornTail
        );
    }

    #[test]
    fn scalar_open_options_apply_all_fields_and_reject_invalid_combinations() {
        let options = build_open_options(
            PathBuf::from("fixture"),
            RawOpenOptions {
                flags: 0b1_1111,
                max_read_result_rows: 500,
                max_read_intermediate_rows: 2000,
                max_read_result_payload_bytes: 1_048_576,
            },
        )
        .unwrap();
        assert!(options.config.read_only);
        assert_eq!(options.config.recovery_mode, RecoveryMode::Strict);
        assert_eq!(
            options.durability,
            hawdb::DurabilityPolicy::SyncOnCheckpoint
        );
        assert_eq!(options.config.max_read_result_rows, Some(500));
        assert_eq!(options.config.max_read_intermediate_rows, Some(2000));
        assert_eq!(options.config.max_read_result_payload_bytes, Some(1048576));
        assert!(options.config.relational_monotonic_append_fast_path);
        assert!(options.config.relational_only_v9_recovery);
        assert!(options.config.release_mapped_pages_after_search);

        // v9 recovery without read_only must fail closed.
        let err = build_open_options(
            PathBuf::from("fixture"),
            RawOpenOptions {
                flags: 1 << 3,
                max_read_result_rows: i64::MIN,
                max_read_intermediate_rows: i64::MIN,
                max_read_result_payload_bytes: i64::MIN,
            },
        )
        .unwrap_err();
        assert_eq!(err.kind, "invalid_argument");

        // Unknown flag bits must fail closed.
        let err = build_open_options(
            PathBuf::from("fixture"),
            RawOpenOptions {
                flags: 1 << 10,
                max_read_result_rows: i64::MIN,
                max_read_intermediate_rows: i64::MIN,
                max_read_result_payload_bytes: i64::MIN,
            },
        )
        .unwrap_err();
        assert_eq!(err.kind, "invalid_argument");

        // Negative row ceiling or zero payload budget must fail closed.
        let err = build_open_options(
            PathBuf::from("fixture"),
            RawOpenOptions {
                flags: 0,
                max_read_result_rows: -1,
                max_read_intermediate_rows: i64::MIN,
                max_read_result_payload_bytes: i64::MIN,
            },
        )
        .unwrap_err();
        assert_eq!(err.kind, "invalid_argument");

        let err = build_open_options(
            PathBuf::from("fixture"),
            RawOpenOptions {
                flags: 0,
                max_read_result_rows: i64::MIN,
                max_read_intermediate_rows: i64::MIN,
                max_read_result_payload_bytes: 0,
            },
        )
        .unwrap_err();
        assert_eq!(err.kind, "invalid_argument");
    }

    #[test]
    fn json_open_options_align_with_other_bindings_and_reject_invalid() {
        let options = build_open_options_from_json(
            PathBuf::from("fixture"),
            r#"{
                "read_only": true,
                "durability": "sync_on_checkpoint",
                "max_read_result_rows": 500,
                "max_read_intermediate_rows": 2000,
                "max_read_result_payload_bytes": 1048576,
                "relational_monotonic_append_fast_path": true,
                "relational_only_v9_recovery": true,
                "release_mapped_pages_after_search": true,
                "deployment_profile": "mobile_embedded",
                "namespace_durability_anchor": "/sandbox/root",
                "disk_capacity_policy": {
                    "stop_percent": 5,
                    "warning_percent": 15,
                    "recovery_percent": 25,
                    "max_bytes": 1073741824
                }
            }"#,
        )
        .unwrap();
        assert_eq!(
            options.deployment_profile,
            hawdb::EmbeddedDeploymentProfile::MobileEmbedded
        );
        assert_eq!(
            options.config.namespace_durability_anchor,
            Some(PathBuf::from("/sandbox/root"))
        );
        assert!(options.config.read_only);
        assert_eq!(options.config.recovery_mode, RecoveryMode::Strict);
        assert_eq!(
            options.durability,
            hawdb::DurabilityPolicy::SyncOnCheckpoint
        );
        assert_eq!(options.config.max_read_result_rows, Some(500));
        assert_eq!(options.config.max_read_intermediate_rows, Some(2000));
        assert_eq!(options.config.max_read_result_payload_bytes, Some(1048576));
        assert!(options.config.relational_monotonic_append_fast_path);
        assert!(options.config.relational_only_v9_recovery);
        assert!(options.config.release_mapped_pages_after_search);
        let policy = options.config.disk_capacity_policy.expect("policy");
        assert_eq!(policy.stop_percent(), 5);
        assert_eq!(policy.warning_percent(), 15);
        assert_eq!(policy.recovery_percent(), 25);
        assert_eq!(policy.max_bytes(), Some(1_073_741_824));
        assert_eq!(
            options
                .runtime_governor_config
                .expect("explicit payload budget adjusts governor")
                .result_budget_bytes,
            1_048_576
        );

        // When payload budget is omitted, keep default detected governor.
        let mobile_defaults = build_open_options_from_json(
            PathBuf::from("fixture"),
            r#"{"deployment_profile": "mobile_embedded"}"#,
        )
        .unwrap();
        assert_eq!(
            mobile_defaults.deployment_profile,
            hawdb::EmbeddedDeploymentProfile::MobileEmbedded
        );
        assert!(mobile_defaults.runtime_governor_config.is_none());

        // Unknown keys fail closed.
        let err =
            build_open_options_from_json(PathBuf::from("fixture"), r#"{"unknown_option": true}"#)
                .unwrap_err();
        assert_eq!(err.kind, "invalid_argument");

        // Empty anchor fails closed.
        let err = build_open_options_from_json(
            PathBuf::from("fixture"),
            r#"{"namespace_durability_anchor": ""}"#,
        )
        .unwrap_err();
        assert_eq!(err.kind, "invalid_argument");

        // Invalid disk_capacity_policy thresholds fail closed.
        let err = build_open_options_from_json(
            PathBuf::from("fixture"),
            r#"{"disk_capacity_policy": {"stop_percent": 20, "warning_percent": 10, "recovery_percent": 30}}"#,
        )
        .unwrap_err();
        assert_eq!(err.kind, "invalid_argument");

        // v9 recovery without read_only fails closed.
        let err = build_open_options_from_json(
            PathBuf::from("fixture"),
            r#"{"relational_only_v9_recovery": true}"#,
        )
        .unwrap_err();
        assert_eq!(err.kind, "invalid_argument");

        // In-memory open rejects non-SharedHost deployment profiles, read_only, and anchors.
        let err =
            build_in_memory_open_options_from_json(r#"{"deployment_profile": "mobile_embedded"}"#)
                .unwrap_err();
        assert_eq!(err.kind, "invalid_argument");
        let err = build_in_memory_open_options_from_json(
            r#"{"namespace_durability_anchor": "/sandbox/root"}"#,
        )
        .unwrap_err();
        assert_eq!(err.kind, "invalid_argument");
        let err = build_in_memory_open_options_from_json(r#"{"read_only": true}"#).unwrap_err();
        assert_eq!(err.kind, "invalid_argument");
        let mem_opts = build_in_memory_open_options_from_json(
            r#"{"deployment_profile": "shared_host", "max_read_result_rows": 16}"#,
        )
        .unwrap();
        assert_eq!(
            mem_opts.deployment_profile,
            hawdb::EmbeddedDeploymentProfile::SharedHost
        );
        assert_eq!(mem_opts.config.max_read_result_rows, Some(16));
    }

    #[test]
    fn disk_capacity_errors_carry_structured_metadata() {
        let cases = [
            (
                hawdb::DiskCapacityErrorKind::Admission,
                "admission",
                hawdb::DiskCapacityRecovery::RetryAfterSpaceAvailable,
                "retry_after_space_available",
                None,
            ),
            (
                hawdb::DiskCapacityErrorKind::StorageFull,
                "storage_full",
                hawdb::DiskCapacityRecovery::ReopenRequired,
                "reopen_required",
                Some(28),
            ),
            (
                hawdb::DiskCapacityErrorKind::QuotaExceeded,
                "quota_exceeded",
                hawdb::DiskCapacityRecovery::ReopenRequired,
                "reopen_required",
                Some(69),
            ),
            (
                hawdb::DiskCapacityErrorKind::ProbeUnavailable,
                "probe_unavailable",
                hawdb::DiskCapacityRecovery::RetryAfterSpaceAvailable,
                "retry_after_space_available",
                Some(13),
            ),
        ];
        for (kind, expected_kind, recovery, expected_recovery, os_code) in cases {
            let err = HawDBError::DiskCapacity(hawdb::DiskCapacityError {
                kind,
                recovery,
                operation: "wal_commit".to_owned(),
                message: "volume below stop threshold".to_owned(),
                os_code,
            });
            let encoded: Json = serde_json::from_str(&error_json(engine_error(&err))).unwrap();
            assert_eq!(encoded["kind"], "disk_capacity");
            assert_eq!(encoded["disk_capacity"]["kind"], expected_kind);
            assert_eq!(encoded["disk_capacity"]["recovery"], expected_recovery);
            assert_eq!(encoded["disk_capacity"]["operation"], "wal_commit");
            assert_eq!(encoded["disk_capacity"]["os_code"], json!(os_code));
            assert!(encoded["disk_capacity"]["sqlstate"].is_string());
        }
        let _ = runtime_governor_config_for_profile(
            hawdb::EmbeddedDeploymentProfile::MobileEmbedded,
            Some(1_048_576),
        );
    }

    #[test]
    fn concurrent_close_and_clone_keep_owned_engine_alive() {
        let handle = Box::new(Handle {
            inner: Box::into_raw(Box::new(HandleInner {
                open: AtomicBool::new(true),
                state: Mutex::new(HandleState {
                    db: Some(owned_database(HawDBEmbedded::open_in_memory())),
                    error: String::new(),
                    error_retryable: false,
                }),
            })),
        });
        let address = Box::into_raw(handle) as usize;
        std::thread::scope(|scope| {
            for worker in 0..12 {
                scope.spawn(move || {
                    let handle = address as *mut Handle;
                    for iteration in 0..100 {
                        if worker == 0 && iteration == 50 {
                            close_db(handle);
                        } else if let Some(shared) = clone_database(handle) {
                            let _guard = shared
                                .engine
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            let _ = shared.closed.load(Ordering::Acquire);
                        }
                    }
                });
            }
        });
        let handle = unsafe { Box::from_raw(address as *mut Handle) };
        let inner = unsafe { &*handle.inner };
        assert!(!inner.open.load(Ordering::Acquire));
        assert!(inner.state.lock().unwrap().db.is_none());
        unsafe { drop(Box::from_raw(handle.inner)) };
    }

    #[test]
    fn dropped_write_scope_rolls_back_once() {
        let shared = owned_database(HawDBEmbedded::open_in_memory());
        let mut state = TransactionState::new(false);
        tx_begin_state(&mut state, Arc::clone(&shared)).unwrap();
        tx_abandon_state(&mut state).unwrap();
        tx_abandon_state(&mut state).unwrap();
        assert!(!state.active);
        assert!(state.db.is_none());
        assert!(!shared
            .with_engine(|engine| Ok(engine.db.transaction_active()))
            .unwrap());
    }

    #[test]
    fn autocommit_statements_refuse_to_run_beside_an_open_transaction() {
        let mut engine = HawDBEmbedded::open_in_memory();
        execute_statement_json(
            &mut engine,
            "CREATE TABLE items (id BIGINT PRIMARY KEY)",
            "[]",
            true,
        )
        .unwrap();
        engine.begin_transaction().unwrap();
        for (statement, params, sql) in [
            ("INSERT INTO items VALUES ($1)", "[1]", true),
            ("CREATE (:Item {id: $id})", r#"{"id":1}"#, false),
        ] {
            let err = execute_statement_json(&mut engine, statement, params, sql).unwrap_err();
            assert!(
                err.message.contains("transaction is open"),
                "{}",
                err.message
            );
        }
        engine.rollback_transaction().unwrap();
        let output =
            execute_statement_json(&mut engine, "SELECT id FROM items", "[]", true).unwrap();
        let parsed = rows(output);
        assert_eq!(parsed["columns"], json!(["id"]));
        assert_eq!(parsed["rows"], json!([]));
    }

    #[test]
    fn close_releases_the_database_and_its_open_transactions() {
        hawdb_binding_zstd::install();
        let path = std::env::temp_dir().join(format!(
            "hawdb-moonbit-close-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let open = || HawDBEmbedded::open_with_options(open_options(path.clone(), false));
        let shared = owned_database(open().unwrap());
        shared
            .with_engine(|engine| {
                execute_statement_json(
                    &mut engine.db,
                    "CREATE TABLE items (id BIGINT PRIMARY KEY)",
                    "[]",
                    true,
                )
            })
            .unwrap();
        let mut reader = TransactionState::new(true);
        tx_begin_state(&mut reader, Arc::clone(&shared)).unwrap();
        let mut writer = TransactionState::new(false);
        tx_begin_state(&mut writer, Arc::clone(&shared)).unwrap();
        tx_query_state(&writer, "INSERT INTO items (id) VALUES ($1)", "[1]", true).unwrap();

        shared.close();
        for state in [&reader, &writer] {
            let err = tx_query_state(state, "SELECT id FROM items", "[]", true).unwrap_err();
            assert_eq!(err.kind, "closed");
        }
        let reopened = owned_database(open().unwrap());
        let output = reopened
            .with_engine(|engine| {
                execute_statement_json(&mut engine.db, "SELECT id FROM items", "[]", true)
            })
            .unwrap();
        let parsed = rows(output);
        assert_eq!(parsed["columns"], json!(["id"]));
        assert_eq!(parsed["rows"], json!([]));

        let err = tx_finish_state(&mut writer, true).unwrap_err();
        assert_eq!(err.kind, "closed");
        tx_abandon_state(&mut reader).unwrap();
        assert!(!writer.active && !reader.active);
        reopened.close();
        std::fs::remove_dir_all(&path).unwrap();
    }

    #[test]
    fn read_snapshots_are_released_when_their_transaction_finishes() {
        let shared = owned_database(HawDBEmbedded::open_in_memory());
        let mut reader = TransactionState::new(true);
        tx_begin_state(&mut reader, Arc::clone(&shared)).unwrap();
        let output = tx_query_state(&reader, "UNWIND [1] AS one RETURN one", "{}", false).unwrap();
        let parsed = rows(output);
        assert_eq!(parsed["columns"], json!(["one"]));
        assert_eq!(parsed["rows"], json!([[1]]));
        tx_finish_state(&mut reader, false).unwrap();
        let readers = shared
            .with_engine(|engine| Ok(engine.readers.len()))
            .unwrap();
        assert_eq!(readers, 0);
    }

    #[test]
    fn cypher_counters_and_sql_affected_rows_are_encoded() {
        let mut engine = HawDBEmbedded::open_in_memory();
        let created =
            execute_statement_json(&mut engine, "CREATE (:CounterProbe {n: 1})", "{}", false)
                .unwrap();
        let created_json = rows(created);
        assert_eq!(created_json["counters"]["nodes_created"], json!(1));
        assert_eq!(created_json["counters"]["properties_set"], json!(1));

        execute_statement_json(
            &mut engine,
            "CREATE TABLE affected_probe (id BIGINT PRIMARY KEY, name TEXT)",
            "[]",
            true,
        )
        .unwrap();
        let inserted = execute_statement_json(
            &mut engine,
            "INSERT INTO affected_probe (id, name) VALUES ($1, $2)",
            r#"[1, "a"]"#,
            true,
        )
        .unwrap();
        assert_eq!(rows(inserted)["affected_rows"], json!(1));
    }

    #[test]
    fn non_finite_floats_are_tagged_instead_of_null() {
        for (value, text) in [
            (f64::NAN, "NaN"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
        ] {
            let json = encoded(&Value::Float(value));
            assert_eq!(json, json!({ "$float": text }));
            let Value::Float(decoded) = decode_json_into_value(json).unwrap() else {
                panic!("{text} did not decode as a float");
            };
            assert_eq!(decoded.to_bits(), value.to_bits(), "{text}");
        }
        assert_eq!(encoded(&Value::Float(1.5)), json!(1.5));
        let map = Value::Map(BTreeMap::from([(
            "$float".to_owned(),
            Value::String("NaN".to_owned()),
        )]));
        assert_eq!(decode_json_into_value(encoded(&map)).unwrap(), map);
        let err = decode_json_into_value(json!({"$float": "1.5"})).unwrap_err();
        assert_eq!(err.kind, "invalid_argument");
    }

    #[test]
    fn search_projection_mismatch_reports_its_kind() {
        let error = HawDBError::SearchProjectionMismatch {
            projection: None,
            message: "resident search snapshot does not match".to_owned(),
        };
        let direct = engine_error(&error);
        let embedded = query_error(&EmbeddedQueryError::Database(error));
        assert_eq!(direct.kind, "search_projection_mismatch");
        assert_eq!(
            direct.message,
            "storage error: resident search snapshot does not match"
        );
        assert_eq!(embedded.kind, direct.kind);
        assert_eq!(embedded.message, direct.message);
    }

    #[test]
    fn search_projection_rebuild_refusal_reports_its_kind() {
        let error = HawDBError::SearchProjectionRebuildRefused {
            reason: hawdb::SearchProjectionRebuildRefusal::TargetExists,
            target: "/data/search-rebuilt".into(),
            message: "target already exists".to_owned(),
        };
        let direct = engine_error(&error);
        let embedded = query_error(&EmbeddedQueryError::Database(error));
        assert_eq!(direct.kind, "search_projection_rebuild_refused");
        assert_eq!(
            direct.message,
            "search projection rebuild refused (target_exists): target already exists"
        );
        assert_eq!(embedded.kind, direct.kind);
        assert_eq!(embedded.message, direct.message);
    }

    #[test]
    fn search_projection_epoch_advance_refusal_reports_its_kind() {
        let error = HawDBError::SearchProjectionEpochAdvanceRefused {
            reason: hawdb::SearchProjectionEpochAdvanceRefusal::ChangeLogGap,
            source_graph_commit_epoch: Some(3),
            target_graph_commit_epoch: 8,
            message: "change log starts at 5".to_owned(),
        };
        let direct = engine_error(&error);
        let embedded = query_error(&EmbeddedQueryError::Database(error));
        assert_eq!(direct.kind, "search_projection_epoch_advance_refused");
        assert_eq!(
            direct.message,
            "search projection epoch advance refused (change_log_gap): change log starts at 5"
        );
        assert_eq!(embedded.kind, direct.kind);
        assert_eq!(embedded.message, direct.message);
    }

    #[test]
    fn search_projection_catch_up_refusals_report_their_kinds() {
        let error = HawDBError::SearchProjectionPrefixBehindSource {
            complete_through_commit_epoch: 3,
            source_commit_epoch: 7,
        };
        let direct = engine_error(&error);
        let embedded = query_error(&EmbeddedQueryError::Database(error));
        assert_eq!(direct.kind, "search_projection_prefix_behind_source");
        assert_eq!(embedded.kind, direct.kind);

        let error = HawDBError::SearchProjectionBatchBudgetExceeded {
            budget: hawdb::SearchProjectionBatchBudget::GraphDelta,
            commit_epoch: None,
            required_operations: 9,
            limit: 4,
        };
        let direct = engine_error(&error);
        let embedded = query_error(&EmbeddedQueryError::Database(error));
        assert_eq!(direct.kind, "search_projection_batch_budget_exceeded");
        assert_eq!(embedded.kind, direct.kind);
    }

    #[test]
    fn search_production_qualification_refusals_report_their_kinds() {
        let error = HawDBError::SearchProductionQualificationGraphEpochMismatch {
            expected_canonical_graph_commit_epoch: 3,
            opened_graph_commit_epoch: 4,
        };
        let direct = engine_error(&error);
        let embedded = query_error(&EmbeddedQueryError::Database(error));
        assert_eq!(
            direct.kind,
            "search_production_qualification_graph_epoch_mismatch"
        );
        assert_eq!(embedded.kind, direct.kind);

        let error = HawDBError::SearchProductionQualificationRefused {
            blocker_codes: vec!["projection_identity_mismatch".to_owned()],
        };
        let direct = engine_error(&error);
        let embedded = query_error(&EmbeddedQueryError::Database(error));
        assert_eq!(direct.kind, "search_production_qualification_refused");
        assert_eq!(embedded.kind, direct.kind);
    }

    #[test]
    fn system_schema_upgrade_required_reports_its_kind() {
        let error = HawDBError::SchemaMigrationRequired {
            owner: "host.documents".to_owned(),
            installed_version: 1,
            expected_version: 2,
        };
        let direct = engine_error(&error);
        assert_eq!(direct.kind, "system_schema_upgrade_required");
        assert_eq!(
            direct.message,
            "execution error: system schema host.documents requires upgrade from version 1 to 2 but the database is read-only"
        );
    }

    #[test]
    fn streamed_results_keep_the_tagged_transport() {
        let mut engine = HawDBEmbedded::open_in_memory();
        let output = execute_statement_json(
            &mut engine,
            "UNWIND [1] AS row RETURN $binary AS binary, $uuid AS uuid, $vector AS vector, $nested AS nested",
            r#"{
                "binary": {"$binary": "AP8="},
                "uuid": {"$uuid": "550e8400-e29b-41d4-a716-446655440000"},
                "vector": {"$vector": [1.5, -0.25]},
                "nested": {"$map": [["$uuid", [1, "x", null, true]]]}
            }"#,
            false,
        )
        .unwrap();
        let parsed = rows(output);
        assert_eq!(
            parsed["columns"],
            json!(["binary", "uuid", "vector", "nested"])
        );
        assert_eq!(
            parsed["rows"],
            json!([[
                {"$binary": "AP8="},
                {"$uuid": "550e8400-e29b-41d4-a716-446655440000"},
                {"$vector": [1.5, -0.25]},
                {"$map": [["$uuid", [1, "x", null, true]]]}
            ]])
        );
    }

    #[test]
    fn decimal_values_preserve_precision_scale_and_literal_marker_maps() {
        let value = Value::Decimal("9007199254740993.0100".parse().unwrap());
        let json = encoded(&value);
        assert_eq!(json, json!({"$decimal": "9007199254740993.0100"}));
        let Value::Decimal(decoded) = decode_json_into_value(json.clone()).unwrap() else {
            panic!("Decimal did not decode as Decimal");
        };
        assert_eq!(decoded.to_string(), "9007199254740993.0100");
        let map = Value::Map(BTreeMap::from([(
            "$decimal".into(),
            Value::String("ordinary".into()),
        )]));
        assert_eq!(decode_json_into_value(encoded(&map)).unwrap(), map);
        for invalid in [
            json!({"$decimal": 1.5}),
            json!({"$decimal": null}),
            json!({"$decimal": "NaN"}),
            json!({"$decimal": "1e1000"}),
        ] {
            assert_eq!(
                decode_json_into_value(invalid).unwrap_err().kind,
                "invalid_argument"
            );
        }
        let mut engine = HawDBEmbedded::open_in_memory();
        let output = execute_statement_json(
            &mut engine,
            "SELECT $1 AS amount",
            r#"[{"$decimal":"9007199254740993.0100"}]"#,
            true,
        )
        .unwrap();
        let parsed = rows(output);
        assert_eq!(parsed["columns"], json!(["amount"]));
        assert_eq!(parsed["rows"], json!([[json]]));
    }

    #[test]
    fn temporal_values_use_the_shared_tagged_json() {
        for (tagged, text) in [
            ("$date", "2026-10-30"),
            ("$localtime", "12:30:00.500"),
            ("$localdatetime", "2026-10-30T12:30:00"),
            ("$datetime", "2026-10-30T12:00:00+02:00"),
            ("$duration", "P1M2DT3.5S"),
        ] {
            let json = json!({ tagged: text });
            let value = decode_json_into_value(json.clone()).unwrap();
            assert_eq!(hawdb::temporal::json_tag(&value), Some(tagged));
            assert_eq!(encoded(&value), json);
            let map = Value::Map(BTreeMap::from([(
                tagged.to_owned(),
                Value::String(text.to_owned()),
            )]));
            assert_eq!(decode_json_into_value(encoded(&map)).unwrap(), map);
        }
        for invalid in [
            json!({"$date": "2026-02-30"}),
            json!({"$datetime": 7}),
            json!({"$duration": "P"}),
        ] {
            let err = decode_json_into_value(invalid.clone()).unwrap_err();
            assert_eq!(err.kind, "invalid_argument", "{invalid}");
        }
    }

    #[test]
    fn binary_wire_executes_typed_queries_and_batches() {
        let mut engine = HawDBEmbedded::open_in_memory();
        execute_statement_bin(
            &mut engine,
            "CREATE TABLE wire_items (id BIGINT PRIMARY KEY, body TEXT)",
            &[],
            true,
        )
        .unwrap();

        // Build 2-row binary SQL batch: count=2, then [1, "a"] and [2, "b"].
        let mut batches = Vec::new();
        batches.extend_from_slice(&2u32.to_le_bytes());
        for (id, body) in [(1i64, "a"), (2i64, "b")] {
            batches.extend_from_slice(&2u32.to_le_bytes());
            batches.push(3); // TAG_INT
            batches.extend_from_slice(&id.to_le_bytes());
            batches.push(5); // TAG_TEXT
            batches.extend_from_slice(&(body.len() as u32).to_le_bytes());
            batches.extend_from_slice(body.as_bytes());
        }
        execute_many_autocommit(
            &mut engine,
            "INSERT INTO wire_items (id, body) VALUES ($1, $2)",
            &batches,
            true,
        )
        .unwrap();

        let out = execute_statement_json(
            &mut engine,
            "SELECT id, body FROM wire_items ORDER BY id",
            "[]",
            true,
        )
        .unwrap();
        assert_eq!(rows(out)["rows"], json!([[1, "a"], [2, "b"]]));
    }
}
