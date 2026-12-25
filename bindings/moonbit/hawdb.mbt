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
#borrow(path, options_json)
extern "C" fn ffi_open_with_options_json(
  path : Bytes,
  path_len : Int32,
  options_json : Bytes,
  options_len : Int32,
) -> NativeHandle = "moonbit_hawdb_open_with_options_json"

///|
extern "C" fn ffi_open_in_memory() -> NativeHandle = "moonbit_hawdb_open_in_memory"

///|
#borrow(options_json)
extern "C" fn ffi_open_in_memory_with_options_json(
  options_json : Bytes,
  options_len : Int32,
) -> NativeHandle = "moonbit_hawdb_open_in_memory_with_options_json"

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
/// Embedded resource deployment profile matching Rust
/// `hawdb::EmbeddedDeploymentProfile`.
#derive(Debug, Eq)
pub(all) enum DeploymentProfile {
  SharedHost
  MobileEmbedded
}

///|
/// Opt-in volume free-space admission policy matching Rust
/// `hawdb::DiskCapacityPolicy`. Requires `0 < stop_percent < warning_percent <
/// recovery_percent <= 100` and a nonzero `max_bytes` when set.
#derive(Debug, Eq)
pub(all) struct DiskCapacityPolicy {
  stop_percent : Int32
  warning_percent : Int32
  recovery_percent : Int32
  max_bytes : UInt64?
}

///|
/// Construct and validate a `DiskCapacityPolicy`.
pub fn DiskCapacityPolicy::new(
  stop_percent : Int32,
  warning_percent : Int32,
  recovery_percent : Int32,
  max_bytes~ : UInt64? = None,
) -> Result[DiskCapacityPolicy, HawdbError] {
  if stop_percent <= 0 ||
    stop_percent >= warning_percent ||
    warning_percent >= recovery_percent ||
    recovery_percent > 100 {
    return Err(
      HawdbError::Engine(
        "invalid_argument", "disk capacity requires 0 < stop < warning < recovery <= 100 and a nonzero byte cap",
      ),
    )
  }
  match max_bytes {
    Some(0UL) =>
      return Err(
        HawdbError::Engine(
          "invalid_argument", "disk capacity requires 0 < stop < warning < recovery <= 100 and a nonzero byte cap",
        ),
      )
    _ => ()
  }
  Ok({ stop_percent, warning_percent, recovery_percent, max_bytes, })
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
  deployment_profile : DeploymentProfile
  namespace_durability_anchor : String?
  disk_capacity_policy : DiskCapacityPolicy?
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
    deployment_profile: DeploymentProfile::SharedHost,
    namespace_durability_anchor: None,
    disk_capacity_policy: None,
  }
}

///|
/// Preset targeting mobile or tightly constrained embedded hosts
/// (`EmbeddedDeploymentProfile::MobileEmbedded`).
pub fn OpenOptions::mobile() -> OpenOptions {
  {
    ..OpenOptions::default(),
    deployment_profile: DeploymentProfile::MobileEmbedded,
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
fn disk_capacity_policy_to_json(policy : DiskCapacityPolicy) -> Json {
  let fields : Map[String, Json] = Map::from_array([
    ("stop_percent", Json::number(policy.stop_percent.to_double())),
    ("warning_percent", Json::number(policy.warning_percent.to_double())),
    ("recovery_percent", Json::number(policy.recovery_percent.to_double())),
  ])
  match policy.max_bytes {
    Some(bytes) => fields["max_bytes"] = Json::string(bytes.to_string())
    None => ()
  }
  Json::object(fields)
}

///|
fn encode_open_options_json(options : OpenOptions) -> Bytes {
  let fields : Map[String, Json] = Map::new()
  match options.deployment_profile {
    DeploymentProfile::SharedHost =>
      fields["deployment_profile"] = Json::string("shared_host")
    DeploymentProfile::MobileEmbedded =>
      fields["deployment_profile"] = Json::string("mobile_embedded")
  }
  match options.namespace_durability_anchor {
    Some(anchor) => fields["namespace_durability_anchor"] = Json::string(anchor)
    None => ()
  }
  if options.read_only {
    fields["read_only"] = Json::boolean(true)
  }
  match options.durability {
    DurabilityPolicy::SyncOnEveryWrite =>
      fields["durability"] = Json::string("sync_on_every_write")
    DurabilityPolicy::SyncOnCheckpoint =>
      fields["durability"] = Json::string("sync_on_checkpoint")
  }
  match options.max_read_result_rows {
    Some(rows) =>
      fields["max_read_result_rows"] = Json::number(rows.to_double())
    None => ()
  }
  match options.max_read_intermediate_rows {
    Some(rows) =>
      fields["max_read_intermediate_rows"] = Json::number(rows.to_double())
    None => ()
  }
  match options.max_read_result_payload_bytes {
    Some(bytes) =>
      fields["max_read_result_payload_bytes"] = Json::number(bytes.to_double())
    None => ()
  }
  if options.relational_monotonic_append_fast_path {
    fields["relational_monotonic_append_fast_path"] = Json::boolean(true)
  }
  if options.relational_only_v9_recovery {
    fields["relational_only_v9_recovery"] = Json::boolean(true)
  }
  if options.release_mapped_pages_after_search {
    fields["release_mapped_pages_after_search"] = Json::boolean(true)
  }
  match options.disk_capacity_policy {
    Some(policy) =>
      fields["disk_capacity_policy"] = disk_capacity_policy_to_json(policy)
    None => ()
  }
  @utf8.encode(Json::object(fields).stringify())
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
  let options_bytes = encode_open_options_json(options)
  let handle = ffi_open_in_memory_with_options_json(
    options_bytes,
    options_bytes.length(),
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
  let options_bytes = encode_open_options_json(options)
  let handle = ffi_open_with_options_json(
    path_bytes,
    path_bytes.length(),
    options_bytes,
    options_bytes.length(),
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
/// Structured JSON envelope of the most recent error reported on this database
/// handle (including additive engine metadata such as `retryable`, `reason`,
/// `path`, `resource_budget`, `live_overlay_limit`, `out_of_core_delta_limit`,
/// `wal_limit`, and `disk_capacity`), or `""` when no error is recorded.
pub fn Database::last_error_json(self : Database) -> String {
  @utf8.decode_lossy(ffi_error(self.handle))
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
