// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

///|
/// Mainline Rust API bindings directly on `HawDBEmbedded` / `Database`:
/// runtime disk-capacity governance, runtime introspection & diagnostics,
/// branch lifecycle management, Cypher `EXPLAIN ANALYZE`, logical dump
/// archives (`HWDUMP01`), and migration-verified logical dump import.

///|
#borrow(handle)
extern "C" fn ffi_disk_capacity_policy(handle : NativeHandle) -> Bytes = "moonbit_hawdb_disk_capacity_policy"

///|
#borrow(handle, policy_json)
extern "C" fn ffi_set_disk_capacity_policy(
  handle : NativeHandle,
  policy_json : Bytes,
  policy_len : Int32,
) -> Bytes = "moonbit_hawdb_set_disk_capacity_policy"

///|
#borrow(handle)
extern "C" fn ffi_disk_capacity_snapshot(handle : NativeHandle) -> Bytes = "moonbit_hawdb_disk_capacity_snapshot"

///|
#borrow(handle)
extern "C" fn ffi_runtime_status(handle : NativeHandle) -> Bytes = "moonbit_hawdb_runtime_status"

///|
#borrow(handle)
extern "C" fn ffi_refresh_runtime_resources(handle : NativeHandle) -> Bytes = "moonbit_hawdb_refresh_runtime_resources"

///|
#borrow(handle, path)
extern "C" fn ffi_write_slow_query_log_jsonl(
  handle : NativeHandle,
  path : Bytes,
  path_len : Int32,
) -> Bytes = "moonbit_hawdb_write_slow_query_log_jsonl"

///|
#borrow(handle, statement, params)
extern "C" fn ffi_explain_analyze(
  handle : NativeHandle,
  statement : Bytes,
  statement_len : Int32,
  params : Bytes,
  params_len : Int32,
) -> Bytes = "moonbit_hawdb_explain_analyze"

///|
#borrow(handle)
extern "C" fn ffi_list_branches(handle : NativeHandle) -> Bytes = "moonbit_hawdb_list_branches"

///|
#borrow(handle, selector_json)
extern "C" fn ffi_describe_branch(
  handle : NativeHandle,
  selector_json : Bytes,
  selector_len : Int32,
) -> Bytes = "moonbit_hawdb_describe_branch"

///|
#borrow(handle, request_json)
extern "C" fn ffi_create_branch(
  handle : NativeHandle,
  request_json : Bytes,
  request_len : Int32,
) -> Bytes = "moonbit_hawdb_create_branch"

///|
#borrow(handle, selector_json)
extern "C" fn ffi_delete_branch(
  handle : NativeHandle,
  selector_json : Bytes,
  selector_len : Int32,
) -> Bytes = "moonbit_hawdb_delete_branch"

///|
#borrow(handle)
extern "C" fn ffi_export_dump_archive(handle : NativeHandle) -> Bytes = "moonbit_hawdb_export_dump_archive"

///|
#borrow(archive)
extern "C" fn ffi_verify_dump_archive(
  archive : Bytes,
  archive_len : Int32,
) -> Bytes = "moonbit_hawdb_verify_dump_archive"

///|
#borrow(src_path, dest_path, registries_json)
extern "C" fn ffi_import_dump_with_schema_migrations(
  src_path : Bytes,
  src_len : Int32,
  dest_path : Bytes,
  dest_len : Int32,
  registries_json : Bytes,
  registries_len : Int32,
) -> Bytes = "moonbit_hawdb_import_dump_with_schema_migrations"

///|
/// Volume free-space admission state matching Rust `hawdb::DiskCapacityState`.
#derive(Debug, Eq)
pub(all) enum DiskCapacityState {
  Unknown
  Healthy
  Low
  Stopped
}

///|
/// Resolved byte thresholds derived from a `DiskCapacityPolicy` against the
/// observed volume capacity.
#derive(Debug, Eq)
pub(all) struct DiskCapacityThresholds {
  stop_bytes : UInt64
  warning_bytes : UInt64
  recovery_bytes : UInt64
}

///|
/// Observed disk-capacity admission snapshot matching Rust
/// `hawdb::DiskCapacitySnapshot`.
#derive(Debug, Eq)
pub(all) struct DiskCapacitySnapshot {
  state : DiskCapacityState
  observation_known : Bool
  available_bytes : UInt64?
  total_bytes : UInt64?
  thresholds : DiskCapacityThresholds
}

///|
/// Whether the observed snapshot authorizes a new mutation (`observation_known`
/// is true and `state` is `Healthy` or `Low`).
pub fn DiskCapacitySnapshot::admits_mutation(
  self : DiskCapacitySnapshot,
) -> Bool {
  if !self.observation_known {
    return false
  }
  match self.state {
    DiskCapacityState::Healthy | DiskCapacityState::Low => true
    DiskCapacityState::Unknown | DiskCapacityState::Stopped => false
  }
}

///|
/// Durable lifecycle state of a branch matching Rust
/// `hawdb::BranchLifecycleState`.
#derive(Debug, Eq)
pub(all) enum BranchLifecycleState {
  Creating
  Ready
  Deleting
  Deleted
}

///|
/// Selector identifying a branch by canonical UUID string or branch name.
#derive(Debug, Eq)
pub(all) enum BranchSelector {
  Id(String)
  Name(String)
}

///|
/// Durable branch catalog record matching Rust `hawdb::BranchInfo`.
#derive(Debug, Eq)
pub(all) struct BranchInfo {
  id : String
  name : String
  parent_id : String?
  source_commit_epoch : UInt64
  metadata_revision : UInt64
  state : BranchLifecycleState
  owner : String?
}

///|
fn json_opt_u64(
  fields : Map[String, Json],
  key : String,
) -> Result[UInt64?, HawdbError] {
  match fields.get(key) {
    None | Some(Json::Null) => Ok(None)
    Some(Json::Number(_, repr=Some(token))) => {
      let n = @string.parse_uint64(token[:]) catch {
        _ =>
          return Err(
            HawdbError::Codec("invalid u64 field " + key + ": " + token),
          )
      }
      Ok(Some(n))
    }
    Some(Json::Number(v, repr=None)) => Ok(Some(v.to_uint64()))
    _ => Err(HawdbError::Codec("invalid optional u64 field: " + key))
  }
}

///|
fn json_opt_str(
  fields : Map[String, Json],
  key : String,
) -> Result[String?, HawdbError] {
  match fields.get(key) {
    None | Some(Json::Null) => Ok(None)
    Some(Json::String(s)) => Ok(Some(s))
    _ => Err(HawdbError::Codec("invalid optional string field: " + key))
  }
}

///|
fn decode_disk_capacity_policy_json(
  value : Json,
) -> Result[DiskCapacityPolicy, HawdbError] {
  let fields = match value {
    Json::Object(f) => f
    _ => return Err(HawdbError::Codec("disk_capacity_policy must be an object"))
  }
  let stop_percent = match json_i32(fields, "stop_percent") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let warning_percent = match json_i32(fields, "warning_percent") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let recovery_percent = match json_i32(fields, "recovery_percent") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let max_bytes = match json_opt_u64(fields, "max_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  Ok({ stop_percent, warning_percent, recovery_percent, max_bytes, })
}

///|
fn decode_disk_capacity_snapshot_json(
  value : Json,
) -> Result[DiskCapacitySnapshot, HawdbError] {
  let fields = match value {
    Json::Object(f) => f
    _ =>
      return Err(HawdbError::Codec("disk_capacity_snapshot must be an object"))
  }
  let state = match json_str(fields, "state") {
    Ok("unknown") => DiskCapacityState::Unknown
    Ok("healthy") => DiskCapacityState::Healthy
    Ok("low") => DiskCapacityState::Low
    Ok("stopped") => DiskCapacityState::Stopped
    Ok(other) =>
      return Err(HawdbError::Codec("unknown disk capacity state: " + other))
    Err(err) => return Err(err)
  }
  let observation_known = match json_bool(fields, "observation_known") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let available_bytes = match json_opt_u64(fields, "available_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let total_bytes = match json_opt_u64(fields, "total_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let tf = match fields.get("thresholds") {
    Some(Json::Object(f)) => f
    _ => return Err(HawdbError::Codec("missing thresholds object"))
  }
  let stop_bytes = match json_u64(tf, "stop_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let warning_bytes = match json_u64(tf, "warning_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let recovery_bytes = match json_u64(tf, "recovery_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  Ok({
    state,
    observation_known,
    available_bytes,
    total_bytes,
    thresholds: { stop_bytes, warning_bytes, recovery_bytes, },
  })
}

///|
fn encode_branch_selector_json(selector : BranchSelector) -> Json {
  match selector {
    BranchSelector::Id(id) =>
      Json::object(
        Map::from_array([
          ("kind", Json::string("id")),
          ("value", Json::string(id)),
        ]),
      )
    BranchSelector::Name(name) =>
      Json::object(
        Map::from_array([
          ("kind", Json::string("name")),
          ("value", Json::string(name)),
        ]),
      )
  }
}

///|
fn decode_branch_info_json(value : Json) -> Result[BranchInfo, HawdbError] {
  let fields = match value {
    Json::Object(f) => f
    _ => return Err(HawdbError::Codec("branch info must be an object"))
  }
  let id = match json_str(fields, "id") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let name = match json_str(fields, "name") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let parent_id = match json_opt_str(fields, "parent_id") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let source_commit_epoch = match json_u64(fields, "source_commit_epoch") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let metadata_revision = match json_u64(fields, "metadata_revision") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let state = match json_str(fields, "state") {
    Ok("creating") => BranchLifecycleState::Creating
    Ok("ready") => BranchLifecycleState::Ready
    Ok("deleting") => BranchLifecycleState::Deleting
    Ok("deleted") => BranchLifecycleState::Deleted
    Ok(other) =>
      return Err(HawdbError::Codec("unknown branch lifecycle state: " + other))
    Err(err) => return Err(err)
  }
  let owner = match json_opt_str(fields, "owner") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  Ok({
    id,
    name,
    parent_id,
    source_commit_epoch,
    metadata_revision,
    state,
    owner,
  })
}

///|
/// Return the currently configured disk-capacity admission policy, or `None`
/// when disabled.
pub fn Database::disk_capacity_policy(
  self : Database,
) -> Result[DiskCapacityPolicy?, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let fields = match
    parse_report_object(ffi_disk_capacity_policy(self.handle)) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  match fields.get("policy") {
    None | Some(Json::Null) => Ok(None)
    Some(v) =>
      match decode_disk_capacity_policy_json(v) {
        Ok(p) => Ok(Some(p))
        Err(err) => Err(err)
      }
  }
}

///|
/// Configure, update, or disable (`None`) the runtime disk-capacity admission
/// policy on an open database handle.
pub fn Database::set_disk_capacity_policy(
  self : Database,
  policy : DiskCapacityPolicy?,
) -> Result[Unit, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let encoded = match policy {
    Some(p) => @utf8.encode(disk_capacity_policy_to_json(p).stringify())
    None => @utf8.encode("null")
  }
  match
    unwrap_tagged_bytes(
      ffi_set_disk_capacity_policy(self.handle, encoded, encoded.length()),
    ) {
    Ok(_) => Ok(())
    Err(err) => Err(err)
  }
}

///|
/// Return the latest observed disk-capacity snapshot for this database's
/// volume, or `None` when no policy is active or the database is in-memory.
pub fn Database::disk_capacity_snapshot(
  self : Database,
) -> Result[DiskCapacitySnapshot?, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let fields = match
    parse_report_object(ffi_disk_capacity_snapshot(self.handle)) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  match fields.get("snapshot") {
    None | Some(Json::Null) => Ok(None)
    Some(v) =>
      match decode_disk_capacity_snapshot_json(v) {
        Ok(snap) => Ok(Some(snap))
        Err(err) => Err(err)
      }
  }
}

///|
fn Database::runtime_status_fields(
  self : Database,
) -> Result[Map[String, Json], HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  parse_report_object(ffi_runtime_status(self.handle))
}

///|
/// Whether this handle backs an in-memory database rather than a durable path.
pub fn Database::is_in_memory(self : Database) -> Result[Bool, HawdbError] {
  let fields = match self.runtime_status_fields() {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  json_bool(fields, "is_in_memory")
}

///|
/// Return the active `DeploymentProfile` of this embedded handle.
pub fn Database::deployment_profile(
  self : Database,
) -> Result[DeploymentProfile, HawdbError] {
  let fields = match self.runtime_status_fields() {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  match json_str(fields, "deployment_profile") {
    Ok("shared_host") => Ok(DeploymentProfile::SharedHost)
    Ok("mobile_embedded") => Ok(DeploymentProfile::MobileEmbedded)
    Ok(other) => Err(HawdbError::Codec("unknown deployment profile: " + other))
    Err(err) => Err(err)
  }
}

///|
/// Return the database's current durable commit epoch.
pub fn Database::commit_epoch(self : Database) -> Result[UInt64, HawdbError] {
  let fields = match self.runtime_status_fields() {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  json_u64(fields, "commit_epoch")
}

///|
/// Return the commit epoch of the most recent graph mutation.
pub fn Database::graph_change_commit_epoch(
  self : Database,
) -> Result[UInt64, HawdbError] {
  let fields = match self.runtime_status_fields() {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  json_u64(fields, "graph_change_commit_epoch")
}

///|
/// Refresh host runtime resource detection on the embedded governor; returns
/// `true` when the detected snapshot changed.
pub fn Database::refresh_runtime_resources(
  self : Database,
) -> Result[Bool, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  match unwrap_tagged_bytes(ffi_refresh_runtime_resources(self.handle)) {
    Ok(payload) =>
      if payload.length() == 1 {
        Ok(payload[0] == b'\x01')
      } else {
        Err(HawdbError::Codec("invalid boolean response"))
      }
    Err(err) => Err(err)
  }
}

///|
/// Write the handle's recorded slow-query log entries as JSON Lines to `path`.
pub fn Database::write_slow_query_log_jsonl(
  self : Database,
  path : String,
) -> Result[Unit, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let path_bytes = @utf8.encode(path)
  match
    unwrap_tagged_bytes(
      ffi_write_slow_query_log_jsonl(
        self.handle,
        path_bytes,
        path_bytes.length(),
      ),
    ) {
    Ok(_) => Ok(())
    Err(err) => Err(err)
  }
}

///|
/// Execute a read-only Cypher query with profiling and return the formatted
/// `EXPLAIN ANALYZE` plan and operator execution statistics.
pub fn Database::explain_analyze(
  self : Database,
  cypher : String,
  params : Map[String, Value],
) -> Result[String, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let encoded_params = match encode_bin_named_params(params) {
    Ok(bytes) => bytes
    Err(err) => return Err(err)
  }
  let statement_bytes = @utf8.encode(cypher)
  match
    unwrap_tagged_bytes(
      ffi_explain_analyze(
        self.handle,
        statement_bytes,
        statement_bytes.length(),
        encoded_params,
        encoded_params.length(),
      ),
    ) {
    Ok(payload) => Ok(@utf8.decode_lossy(payload))
    Err(err) => Err(err)
  }
}

///|
/// List every branch recorded in this database's branch catalog.
pub fn Database::list_branches(
  self : Database,
) -> Result[Array[BranchInfo], HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let items = match parse_report_array(ffi_list_branches(self.handle)) {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let out : Array[BranchInfo] = Array(capacity=items.length())
  for item in items {
    match decode_branch_info_json(item) {
      Ok(info) => out.push(info)
      Err(err) => return Err(err)
    }
  }
  Ok(out)
}

///|
/// Describe one branch selected by UUID or name.
pub fn Database::describe_branch(
  self : Database,
  selector : BranchSelector,
) -> Result[BranchInfo, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let selector_bytes = @utf8.encode(
    encode_branch_selector_json(selector).stringify(),
  )
  let fields = match
    parse_report_object(
      ffi_describe_branch(self.handle, selector_bytes, selector_bytes.length()),
    ) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  decode_branch_info_json(Json::object(fields))
}

///|
/// Create an isolated child branch from an exact committed source epoch.
/// Retrying with the same `idempotency_key` and parameters returns the
/// existing branch record.
pub fn Database::create_branch(
  self : Database,
  parent : BranchSelector,
  expected_source_commit_epoch : UInt64,
  idempotency_key : String,
  name~ : String? = None,
  owner~ : String? = None,
) -> Result[BranchInfo, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let req_fields : Map[String, Json] = Map::from_array([
    ("parent", encode_branch_selector_json(parent)),
    (
      "expected_source_commit_epoch",
      Json::string(expected_source_commit_epoch.to_string()),
    ),
    ("idempotency_key", Json::string(idempotency_key)),
  ])
  match name {
    Some(n) => req_fields["name"] = Json::string(n)
    None => ()
  }
  match owner {
    Some(o) => req_fields["owner"] = Json::string(o)
    None => ()
  }
  let req_bytes = @utf8.encode(Json::object(req_fields).stringify())
  let fields = match
    parse_report_object(
      ffi_create_branch(self.handle, req_bytes, req_bytes.length()),
    ) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  decode_branch_info_json(Json::object(fields))
}

///|
/// Publish a durable deletion for the selected non-root branch.
pub fn Database::delete_branch(
  self : Database,
  selector : BranchSelector,
) -> Result[BranchInfo, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let selector_bytes = @utf8.encode(
    encode_branch_selector_json(selector).stringify(),
  )
  let fields = match
    parse_report_object(
      ffi_delete_branch(self.handle, selector_bytes, selector_bytes.length()),
    ) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  decode_branch_info_json(Json::object(fields))
}

///|
fn decode_export_report_fields(
  fields : Map[String, Json],
) -> Result[LogicalDumpExportReport, HawdbError] {
  let dump_format_version = match json_u32(fields, "dump_format_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let persistent_format_version = match
    json_u32(fields, "persistent_format_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let hawdb_version = match json_str(fields, "hawdb_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let branch = match json_opt_str(fields, "branch") {
    Ok(Some(v)) => v
    Ok(None) => ""
    Err(err) => return Err(err)
  }
  let commit_epoch = match json_u64(fields, "commit_epoch") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let table_count = match json_u64(fields, "table_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let table_row_count = match json_u64(fields, "table_row_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let node_count = match json_u64(fields, "node_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let relationship_count = match json_u64(fields, "relationship_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let file_count = match json_u64(fields, "file_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let total_bytes = match json_u64(fields, "total_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let manifest_sha256 = match json_str(fields, "manifest_sha256") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  Ok({
    dump_format_version,
    persistent_format_version,
    hawdb_version,
    branch,
    commit_epoch,
    table_count,
    table_row_count,
    node_count,
    relationship_count,
    file_count,
    total_bytes,
    manifest_sha256,
  })
}

///|
fn decode_verify_report_fields(
  fields : Map[String, Json],
) -> Result[LogicalDumpVerifyReport, HawdbError] {
  let dump_format_version = match json_u32(fields, "dump_format_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let source_hawdb_version = match json_str(fields, "source_hawdb_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let source_persistent_format_version = match
    json_u32(fields, "source_persistent_format_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let branch = match json_opt_str(fields, "branch") {
    Ok(Some(v)) => v
    Ok(None) => ""
    Err(err) => return Err(err)
  }
  let commit_epoch = match json_u64(fields, "commit_epoch") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let table_count = match json_u64(fields, "table_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let table_row_count = match json_u64(fields, "table_row_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let node_count = match json_u64(fields, "node_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let relationship_count = match json_u64(fields, "relationship_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let file_count = match json_u64(fields, "file_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let total_bytes = match json_u64(fields, "total_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let manifest_sha256 = match json_str(fields, "manifest_sha256") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  Ok({
    dump_format_version,
    source_hawdb_version,
    source_persistent_format_version,
    branch,
    commit_epoch,
    table_count,
    table_row_count,
    node_count,
    relationship_count,
    file_count,
    total_bytes,
    manifest_sha256,
  })
}

///|
fn decode_import_report_fields(
  fields : Map[String, Json],
) -> Result[LogicalDumpImportReport, HawdbError] {
  let dump_format_version = match json_u32(fields, "dump_format_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let source_hawdb_version = match json_str(fields, "source_hawdb_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let source_persistent_format_version = match
    json_u32(fields, "source_persistent_format_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let persistent_format_version = match
    json_u32(fields, "persistent_format_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let table_count = match json_u64(fields, "table_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let table_row_count = match json_u64(fields, "table_row_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let node_count = match json_u64(fields, "node_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let relationship_count = match json_u64(fields, "relationship_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let file_count = match json_u64(fields, "file_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let total_bytes = match json_u64(fields, "total_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let manifest_sha256 = match json_str(fields, "manifest_sha256") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  Ok({
    dump_format_version,
    source_hawdb_version,
    source_persistent_format_version,
    persistent_format_version,
    table_count,
    table_row_count,
    node_count,
    relationship_count,
    file_count,
    total_bytes,
    manifest_sha256,
  })
}

///|
/// Export the database's current snapshot as a self-contained checksummed
/// logical dump archive (`HWDUMP01`) without touching the filesystem.
pub fn Database::export_logical_dump_archive(
  self : Database,
) -> Result[(Bytes, LogicalDumpExportReport), HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let payload = match
    unwrap_tagged_bytes(ffi_export_dump_archive(self.handle)) {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  if payload.length() < 4 {
    return Err(HawdbError::Codec("truncated archive export envelope"))
  }
  let report_len = payload[0].to_int() |
    (payload[1].to_int() << 8) |
    (payload[2].to_int() << 16) |
    (payload[3].to_int() << 24)
  if report_len < 0 || 4 + report_len > payload.length() {
    return Err(HawdbError::Codec("invalid archive export report length"))
  }
  let report_text = @utf8.decode_lossy(payload[4:4 + report_len])
  let parsed = @json.parse(report_text, preserve_number_repr=true) catch {
    _ =>
      return Err(
        HawdbError::Codec(
          "malformed archive export report JSON: " + report_text,
        ),
      )
  }
  let fields = match parsed {
    Json::Object(f) => f
    _ =>
      return Err(HawdbError::Codec("archive export report must be an object"))
  }
  let report = match decode_export_report_fields(fields) {
    Ok(r) => r
    Err(err) => return Err(err)
  }
  let archive_view = payload[4 + report_len:payload.length()]
  let archive = Bytes::from_iter(archive_view.iter())
  Ok((archive, report))
}

///|
/// Verify a portable single-buffer logical dump archive (`HWDUMP01`) without
/// touching the filesystem.
pub fn verify_logical_dump_archive(
  archive : Bytes,
) -> Result[LogicalDumpVerifyReport, HawdbError] {
  let fields = match
    parse_report_object(ffi_verify_dump_archive(archive, archive.length())) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  decode_verify_report_fields(fields)
}

///|
/// Build a new database at `dest_path` from the logical dump at `src_path`,
/// verifying every application schema migration record in the dump against
/// `registries` before writing anything.
pub fn import_logical_dump_with_schema_migrations(
  src_path : String,
  dest_path : String,
  registries : Array[SchemaMigrationRegistry],
) -> Result[LogicalDumpImportReport, HawdbError] {
  let src_bytes = @utf8.encode(src_path)
  let dest_bytes = @utf8.encode(dest_path)
  let reg_bytes = encode_registries_json(registries)
  let fields = match
    parse_report_object(
      ffi_import_dump_with_schema_migrations(
        src_bytes,
        src_bytes.length(),
        dest_bytes,
        dest_bytes.length(),
        reg_bytes,
        reg_bytes.length(),
      ),
    ) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  decode_import_report_fields(fields)
}
