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

///|
/// Native HawDB handle backed by a MoonBit external object. The Rust finalizer closes the embedded engine; explicit close is idempotent.
type NativeHandle

///|
#borrow(path)
extern "C" fn ffi_open(
  path : Bytes,
  length : Int32,
  read_only : Int32,
) -> NativeHandle = "moonbit_hawdb_open"

///|
#borrow(path)
extern "C" fn ffi_open_with_options(
  path : Bytes,
  path_len : Int32,
  flags : UInt32,
  max_read_result_rows : Int64,
  max_read_intermediate_rows : Int64,
  max_read_result_payload_bytes : Int64,
) -> NativeHandle = "moonbit_hawdb_open_with_options"

///|
extern "C" fn ffi_open_in_memory() -> NativeHandle = "moonbit_hawdb_open_in_memory"

///|
extern "C" fn ffi_open_in_memory_with_options(
  flags : UInt32,
  max_read_result_rows : Int64,
  max_read_intermediate_rows : Int64,
  max_read_result_payload_bytes : Int64,
) -> NativeHandle = "moonbit_hawdb_open_in_memory_with_options"

///|
#borrow(handle)
extern "C" fn ffi_is_open(handle : NativeHandle) -> Int32 = "moonbit_hawdb_is_open"

///|
#borrow(handle)
extern "C" fn ffi_close(handle : NativeHandle) -> Unit = "moonbit_hawdb_close"

///|
#borrow(handle, statement, params)
extern "C" fn ffi_execute(
  handle : NativeHandle,
  statement : Bytes,
  statement_length : Int32,
  params : Bytes,
  params_length : Int32,
  sql : Int32,
) -> Bytes = "moonbit_hawdb_execute"

///|
#borrow(handle, statement, params)
extern "C" fn ffi_execute_bin(
  handle : NativeHandle,
  statement : Bytes,
  statement_length : Int32,
  params : Bytes,
  params_length : Int32,
  sql : Int32,
) -> Bytes = "moonbit_hawdb_execute_bin"

///|
#borrow(handle, statement, batches)
extern "C" fn ffi_execute_many_bin(
  handle : NativeHandle,
  statement : Bytes,
  statement_length : Int32,
  batches : Bytes,
  batches_length : Int32,
  sql : Int32,
) -> Int32 = "moonbit_hawdb_execute_many_bin"

///|
#borrow(handle)
extern "C" fn ffi_error(handle : NativeHandle) -> Bytes = "moonbit_hawdb_error"

///|
#borrow(handle)
extern "C" fn ffi_last_error_retryable(handle : NativeHandle) -> Int32 = "moonbit_hawdb_last_error_retryable"

///|
extern "C" fn ffi_version() -> Bytes = "moonbit_hawdb_version"

///|
extern "C" fn ffi_format_version() -> UInt32 = "moonbit_hawdb_format_version"

///|
extern "C" fn ffi_dump_format_version() -> UInt32 = "moonbit_hawdb_dump_format_version"

///|
/// Persistence durability policy for committed writes.
#derive(Debug, Eq)
pub(all) enum DurabilityPolicy {
  SyncOnEveryWrite
  SyncOnCheckpoint
}

///|
/// Typed configuration for opening a HawDB database.
/// Defaults preserve power-loss-safe `SyncOnEveryWrite` commits and the
/// embedded read budgets.
#derive(Debug, Eq)
pub(all) struct OpenOptions {
  read_only : Bool
  durability : DurabilityPolicy
  max_read_result_rows : Int32?
  max_read_intermediate_rows : Int32?
  max_read_result_payload_bytes : Int32?
  relational_monotonic_append_fast_path : Bool
  relational_only_v9_recovery : Bool
  release_mapped_pages_after_search : Bool
}

///|
pub fn OpenOptions::default() -> OpenOptions {
  {
    read_only: false,
    durability: DurabilityPolicy::SyncOnEveryWrite,
    max_read_result_rows: None,
    max_read_intermediate_rows: None,
    max_read_result_payload_bytes: None,
    relational_monotonic_append_fast_path: false,
    relational_only_v9_recovery: false,
    release_mapped_pages_after_search: false,
  }
}

///|
pub fn OpenOptions::read_only() -> OpenOptions {
  { ..OpenOptions::default(), read_only: true, }
}

///|
/// Strictly read-only recovery mode that skips pre-v10 (v9/v8) graph
/// checkpoints so relational tables and uncheckpointed relational WAL commits
/// can be migrated into a fresh v10 database without mutating the source
/// directory.
pub fn OpenOptions::relational_only_v9_recovery() -> OpenOptions {
  {
    ..OpenOptions::default(),
    read_only: true,
    relational_only_v9_recovery: true,
  }
}

///|
const OPT_NONE_I64 : Int64 = -9223372036854775807L - 1L

///|
fn open_option_flags(options : OpenOptions) -> UInt32 {
  let mut flags = 0U
  if options.read_only {
    flags = flags | 1U
  }
  match options.durability {
    DurabilityPolicy::SyncOnEveryWrite => ()
    DurabilityPolicy::SyncOnCheckpoint => flags = flags | 2U
  }
  if options.relational_monotonic_append_fast_path {
    flags = flags | 4U
  }
  if options.relational_only_v9_recovery {
    flags = flags | 8U
  }
  if options.release_mapped_pages_after_search {
    flags = flags | 16U
  }
  flags
}

///|
fn opt_int32_to_i64(value : Int32?) -> Int64 {
  match value {
    Some(n) => n.to_int64()
    None => OPT_NONE_I64
  }
}

///|
/// One in-process HawDB database. There is no server and no HTTP connection.
/// The GC finalizer is a backstop, not a substitute for explicit close.
pub struct Database {
  handle : NativeHandle
}

///|
/// Open an isolated in-memory HawDB engine.
pub fn open_in_memory() -> Result[Database, HawdbError] {
  let handle = ffi_open_in_memory()
  if ffi_is_open(handle) == 1 {
    Ok({ handle, })
  } else {
    Err(native_error(@utf8.decode_lossy(ffi_error(handle))))
  }
}

///|
/// Open an isolated in-memory HawDB engine with explicit options.
pub fn open_in_memory_with_options(
  options : OpenOptions,
) -> Result[Database, HawdbError] {
  let handle = ffi_open_in_memory_with_options(
    open_option_flags(options),
    opt_int32_to_i64(options.max_read_result_rows),
    opt_int32_to_i64(options.max_read_intermediate_rows),
    opt_int32_to_i64(options.max_read_result_payload_bytes),
  )
  if ffi_is_open(handle) == 1 {
    Ok({ handle, })
  } else {
    Err(native_error(@utf8.decode_lossy(ffi_error(handle))))
  }
}

///|
/// Open a persisted HawDB project without write permission.
pub fn open_read_only(path : String) -> Result[Database, HawdbError] {
  open_with_mode(path, 1)
}

///|
/// Create or reopen a durable HawDB project directory.
pub fn open(path : String) -> Result[Database, HawdbError] {
  open_with_mode(path, 0)
}

///|
/// Open a durable HawDB project directory with explicit options.
pub fn open_with_options(
  path : String,
  options : OpenOptions,
) -> Result[Database, HawdbError] {
  let path_bytes = @utf8.encode(path)
  let handle = ffi_open_with_options(
    path_bytes,
    path_bytes.length(),
    open_option_flags(options),
    opt_int32_to_i64(options.max_read_result_rows),
    opt_int32_to_i64(options.max_read_intermediate_rows),
    opt_int32_to_i64(options.max_read_result_payload_bytes),
  )
  if ffi_is_open(handle) == 1 {
    Ok({ handle, })
  } else {
    Err(native_error(@utf8.decode_lossy(ffi_error(handle))))
  }
}

///|
fn open_with_mode(
  path : String,
  read_only : Int32,
) -> Result[Database, HawdbError] {
  let encoded = @utf8.encode(path)
  let handle = ffi_open(encoded, encoded.length(), read_only)
  if ffi_is_open(handle) == 1 {
    Ok({ handle, })
  } else {
    Err(native_error(@utf8.decode_lossy(ffi_error(handle))))
  }
}

///|
pub fn Database::is_open(self : Database) -> Bool {
  ffi_is_open(self.handle) == 1
}

///|
/// Whether the most recent error reported on this database handle was marked
/// retryable by the engine (`HawDBError::is_retryable()`).
pub fn Database::last_error_retryable(self : Database) -> Bool {
  ffi_last_error_retryable(self.handle) == 1
}

///|
/// Advanced raw JSON Cypher transport; prefer typed query() for business code.
pub fn Database::query_raw(
  self : Database,
  cypher : String,
  params_json : String,
) -> Result[String, String] {
  self.run(cypher, params_json, 0)
}

///|
/// Advanced raw JSON SQL transport; prefer typed query_sql().
pub fn Database::query_sql_raw(
  self : Database,
  sql : String,
  params_json : String,
) -> Result[String, String] {
  self.run(sql, params_json, 1)
}

///|
fn Database::run(
  self : Database,
  statement : String,
  params_json : String,
  sql : Int32,
) -> Result[String, String] {
  let statement_bytes = @utf8.encode(statement)
  let params_bytes = @utf8.encode(params_json)
  let result = ffi_execute(
    self.handle,
    statement_bytes,
    statement_bytes.length(),
    params_bytes,
    params_bytes.length(),
    sql,
  )
  if result.length() == 0 {
    Err(@utf8.decode_lossy(ffi_error(self.handle)))
  } else {
    Ok(@utf8.decode_lossy(result))
  }
}

///|
fn Database::run_bin(
  self : Database,
  statement : String,
  params_bytes : Bytes,
  sql : Int32,
) -> Result[QueryExecution, HawdbError] {
  let statement_bytes = @utf8.encode(statement)
  let result = ffi_execute_bin(
    self.handle,
    statement_bytes,
    statement_bytes.length(),
    params_bytes,
    params_bytes.length(),
    sql,
  )
  if result.length() == 0 {
    Err(native_error(@utf8.decode_lossy(ffi_error(self.handle))))
  } else {
    execution_from_binary(result)
  }
}

///|
fn Database::run_many_bin(
  self : Database,
  statement : String,
  batches_bytes : Bytes,
  sql : Int32,
) -> Result[Unit, HawdbError] {
  let statement_bytes = @utf8.encode(statement)
  let ok = ffi_execute_many_bin(
    self.handle,
    statement_bytes,
    statement_bytes.length(),
    batches_bytes,
    batches_bytes.length(),
    sql,
  )
  if ok == 1 {
    Ok(())
  } else {
    Err(native_error(@utf8.decode_lossy(ffi_error(self.handle))))
  }
}

///|
/// Idempotent at the MoonBit boundary; the Rust adapter invalidates the
/// native pointer before dropping the embedded engine. A subsequent execute reports a closed-handle error.
pub fn Database::close(self : Database) -> Unit {
  ffi_close(self.handle)
}

///|
pub fn version() -> String {
  @utf8.decode_lossy(ffi_version())
}

///|
/// Engine-wide persistent storage format version of this HawDB library.
pub fn format_version() -> UInt32 {
  ffi_format_version()
}

///|
/// Logical dump format version written and read by this HawDB library.
pub fn dump_format_version() -> UInt32 {
  ffi_dump_format_version()
}
