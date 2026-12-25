// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

///|
/// Mainline Rust API bindings directly on `HawDBEmbedded` / `Database`:
/// runtime disk-capacity governance, runtime introspection & diagnostics,
/// branch lifecycle management, Cypher `EXPLAIN ANALYZE`, logical dump
/// archives (`HWDUMP01`), and migration-verified logical dump import.

///|
#borrow(handle)
extern "C" fn ffi_is_in_memory(handle : NativeHandle) -> Int32 = "moonbit_hawdb_is_in_memory"

///|
#borrow(handle)
extern "C" fn ffi_deployment_profile(handle : NativeHandle) -> Int32 = "moonbit_hawdb_deployment_profile"

///|
#borrow(handle)
extern "C" fn ffi_refresh_runtime_resources(handle : NativeHandle) -> Int32 = "moonbit_hawdb_refresh_runtime_resources"

///|
#borrow(handle, out_epoch)
extern "C" fn ffi_commit_epoch(
  handle : NativeHandle,
  out_epoch : Ref[UInt64],
) -> Int32 = "moonbit_hawdb_commit_epoch"

///|
#borrow(handle, out_epoch)
extern "C" fn ffi_graph_change_commit_epoch(
  handle : NativeHandle,
  out_epoch : Ref[UInt64],
) -> Int32 = "moonbit_hawdb_graph_change_commit_epoch"

///|
#borrow(handle, out_slots)
extern "C" fn ffi_disk_capacity_policy(
  handle : NativeHandle,
  out_slots : FixedArray[UInt64],
) -> Int32 = "moonbit_hawdb_disk_capacity_policy"

///|
#borrow(handle)
extern "C" fn ffi_set_disk_capacity_policy(
  handle : NativeHandle,
  has_policy : Int32,
  stop_percent : Int32,
  warning_percent : Int32,
  recovery_percent : Int32,
  has_max_bytes : Int32,
  max_bytes : UInt64,
) -> Int32 = "moonbit_hawdb_set_disk_capacity_policy"

///|
#borrow(handle, out_slots)
extern "C" fn ffi_disk_capacity_snapshot(
  handle : NativeHandle,
  out_slots : FixedArray[UInt64],
) -> Int32 = "moonbit_hawdb_disk_capacity_snapshot"

///|
#borrow(handle, path)
extern "C" fn ffi_write_slow_query_log_jsonl(
  handle : NativeHandle,
  path : Bytes,
  path_len : Int32,
) -> Int32 = "moonbit_hawdb_write_slow_query_log_jsonl"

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
#borrow(handle, selector_value)
extern "C" fn ffi_describe_branch(
  handle : NativeHandle,
  selector_kind : Int32,
  selector_value : Bytes,
  selector_len : Int32,
) -> Bytes = "moonbit_hawdb_describe_branch"

///|
#borrow(handle, parent_value, idempotency_key, name, owner)
extern "C" fn ffi_create_branch(
  handle : NativeHandle,
  parent_kind : Int32,
  parent_value : Bytes,
  parent_len : Int32,
  expected_source_commit_epoch : UInt64,
  idempotency_key : Bytes,
  idempotency_len : Int32,
  has_name : Int32,
  name : Bytes,
  name_len : Int32,
  has_owner : Int32,
  owner : Bytes,
  owner_len : Int32,
) -> Bytes = "moonbit_hawdb_create_branch"

///|
#borrow(handle, selector_value)
extern "C" fn ffi_delete_branch(
  handle : NativeHandle,
  selector_kind : Int32,
  selector_value : Bytes,
  selector_len : Int32,
) -> Bytes = "moonbit_hawdb_delete_branch"

///|
#borrow(handle, report_out)
extern "C" fn ffi_export_dump_archive(
  handle : NativeHandle,
  report_out : Ref[Bytes],
) -> Bytes = "moonbit_hawdb_export_dump_archive"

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
  self.observation_known &&
  self.state is (DiskCapacityState::Healthy | DiskCapacityState::Low)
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
fn field_u64(
  fields : Map[String, Json],
  key : String,
) -> UInt64 raise HawdbError {
  match json_u64(fields, key) {
    Ok(v) => v
    Err(err) => raise err
  }
}

///|
fn field_u32(
  fields : Map[String, Json],
  key : String,
) -> UInt32 raise HawdbError {
  match json_u32(fields, key) {
    Ok(v) => v
    Err(err) => raise err
  }
}

///|
fn field_str(
  fields : Map[String, Json],
  key : String,
) -> String raise HawdbError {
  match json_str(fields, key) {
    Ok(v) => v
    Err(err) => raise err
  }
}

///|
fn field_opt_str(
  fields : Map[String, Json],
  key : String,
) -> String? raise HawdbError {
  match json_opt_str(fields, key) {
    Ok(v) => v
    Err(err) => raise err
  }
}

///|
fn encode_branch_selector_parts(selector : BranchSelector) -> (Int32, Bytes) {
  match selector {
    BranchSelector::Name(name) => (0, @utf8.encode(name))
    BranchSelector::Id(id) => (1, @utf8.encode(id))
  }
}

///|
fn decode_branch_info_json(value : Json) -> BranchInfo raise HawdbError {
  guard value is Json::Object(fields) else {
    raise HawdbError::Codec("branch info must be an object")
  }
  let state : BranchLifecycleState = match field_str(fields, "state") {
    "creating" => Creating
    "ready" => Ready
    "deleting" => Deleting
    "deleted" => Deleted
    other => raise HawdbError::Codec("unknown branch lifecycle state: " + other)
  }
  {
    id: field_str(fields, "id"),
    name: field_str(fields, "name"),
    parent_id: field_opt_str(fields, "parent_id"),
    source_commit_epoch: field_u64(fields, "source_commit_epoch"),
    metadata_revision: field_u64(fields, "metadata_revision"),
    state,
    owner: field_opt_str(fields, "owner"),
  }
}

///|
fn decode_export_report_fields(
  fields : Map[String, Json],
) -> LogicalDumpExportReport raise HawdbError {
  {
    dump_format_version: field_u32(fields, "dump_format_version"),
    persistent_format_version: field_u32(fields, "persistent_format_version"),
    hawdb_version: field_str(fields, "hawdb_version"),
    branch: field_opt_str(fields, "branch").unwrap_or(""),
    commit_epoch: field_u64(fields, "commit_epoch"),
    table_count: field_u64(fields, "table_count"),
    table_row_count: field_u64(fields, "table_row_count"),
    node_count: field_u64(fields, "node_count"),
    relationship_count: field_u64(fields, "relationship_count"),
    file_count: field_u64(fields, "file_count"),
    total_bytes: field_u64(fields, "total_bytes"),
    manifest_sha256: field_str(fields, "manifest_sha256"),
  }
}

///|
fn decode_verify_report_fields(
  fields : Map[String, Json],
) -> LogicalDumpVerifyReport raise HawdbError {
  {
    dump_format_version: field_u32(fields, "dump_format_version"),
    source_hawdb_version: field_str(fields, "source_hawdb_version"),
    source_persistent_format_version: field_u32(
      fields, "source_persistent_format_version",
    ),
    branch: field_opt_str(fields, "branch").unwrap_or(""),
    commit_epoch: field_u64(fields, "commit_epoch"),
    table_count: field_u64(fields, "table_count"),
    table_row_count: field_u64(fields, "table_row_count"),
    node_count: field_u64(fields, "node_count"),
    relationship_count: field_u64(fields, "relationship_count"),
    file_count: field_u64(fields, "file_count"),
    total_bytes: field_u64(fields, "total_bytes"),
    manifest_sha256: field_str(fields, "manifest_sha256"),
  }
}

///|
fn decode_import_report_fields(
  fields : Map[String, Json],
) -> LogicalDumpImportReport raise HawdbError {
  {
    dump_format_version: field_u32(fields, "dump_format_version"),
    source_hawdb_version: field_str(fields, "source_hawdb_version"),
    source_persistent_format_version: field_u32(
      fields, "source_persistent_format_version",
    ),
    persistent_format_version: field_u32(fields, "persistent_format_version"),
    table_count: field_u64(fields, "table_count"),
    table_row_count: field_u64(fields, "table_row_count"),
    node_count: field_u64(fields, "node_count"),
    relationship_count: field_u64(fields, "relationship_count"),
    file_count: field_u64(fields, "file_count"),
    total_bytes: field_u64(fields, "total_bytes"),
    manifest_sha256: field_str(fields, "manifest_sha256"),
  }
}

///|
fn Database::handle_error(self : Database) -> HawdbError {
  native_error(@utf8.decode_lossy(ffi_error(self.handle)))
}

///|
/// Return the currently configured disk-capacity admission policy, or `None`
/// when disabled.
pub fn Database::disk_capacity_policy(
  self : Database,
) -> Result[DiskCapacityPolicy?, HawdbError] {
  let slots : FixedArray[UInt64] = FixedArray::make(6, 0UL)
  if ffi_disk_capacity_policy(self.handle, slots) == 0 {
    return Err(self.handle_error())
  }
  if slots[0] == 0UL {
    return Ok(None)
  }
  let max_bytes : UInt64? = if slots[4] != 0UL { Some(slots[5]) } else { None }
  Ok(
    Some({
      stop_percent: slots[1].to_int(),
      warning_percent: slots[2].to_int(),
      recovery_percent: slots[3].to_int(),
      max_bytes,
    }),
  )
}

///|
/// Configure, update, or disable (`None`) the runtime disk-capacity admission
/// policy on an open database handle.
pub fn Database::set_disk_capacity_policy(
  self : Database,
  policy : DiskCapacityPolicy?,
) -> Result[Unit, HawdbError] {
  let ok = match policy {
    None => ffi_set_disk_capacity_policy(self.handle, 0, 0, 0, 0, 0, 0UL)
    Some(p) => {
      let (has_max, max_bytes) = match p.max_bytes {
        Some(v) => (1, v)
        None => (0, 0UL)
      }
      ffi_set_disk_capacity_policy(
        self.handle,
        1,
        p.stop_percent,
        p.warning_percent,
        p.recovery_percent,
        has_max,
        max_bytes,
      )
    }
  }
  if ok == 1 {
    Ok(())
  } else {
    Err(self.handle_error())
  }
}

///|
/// Return the latest observed disk-capacity snapshot for this database's
/// volume, or `None` when no policy is active or the database is in-memory.
pub fn Database::disk_capacity_snapshot(
  self : Database,
) -> Result[DiskCapacitySnapshot?, HawdbError] {
  let slots : FixedArray[UInt64] = FixedArray::make(10, 0UL)
  if ffi_disk_capacity_snapshot(self.handle, slots) == 0 {
    return Err(self.handle_error())
  }
  if slots[0] == 0UL {
    return Ok(None)
  }
  let state : DiskCapacityState = match slots[1] {
    0UL => Unknown
    1UL => Healthy
    2UL => Low
    3UL => Stopped
    other =>
      return Err(
        HawdbError::Codec(
          "unknown disk capacity state code: " + other.to_string(),
        ),
      )
  }
  Ok(
    Some({
      state,
      observation_known: slots[2] != 0UL,
      available_bytes: if slots[3] != 0UL {
        Some(slots[4])
      } else {
        None
      },
      total_bytes: if slots[5] != 0UL {
        Some(slots[6])
      } else {
        None
      },
      thresholds: {
        stop_bytes: slots[7],
        warning_bytes: slots[8],
        recovery_bytes: slots[9],
      },
    }),
  )
}

///|
/// Whether this handle backs an in-memory database rather than a durable path.
pub fn Database::is_in_memory(self : Database) -> Result[Bool, HawdbError] {
  match ffi_is_in_memory(self.handle) {
    0 => Ok(false)
    1 => Ok(true)
    _ => Err(self.handle_error())
  }
}

///|
/// Return the active `DeploymentProfile` of this embedded handle.
pub fn Database::deployment_profile(
  self : Database,
) -> Result[DeploymentProfile, HawdbError] {
  match ffi_deployment_profile(self.handle) {
    0 => Ok(DeploymentProfile::SharedHost)
    1 => Ok(DeploymentProfile::MobileEmbedded)
    _ => Err(self.handle_error())
  }
}

///|
/// Return the database's current durable commit epoch.
pub fn Database::commit_epoch(self : Database) -> Result[UInt64, HawdbError] {
  let out : Ref[UInt64] = Ref(0UL)
  if ffi_commit_epoch(self.handle, out) == 1 {
    Ok(out.val)
  } else {
    Err(self.handle_error())
  }
}

///|
/// Return the commit epoch of the most recent graph mutation.
pub fn Database::graph_change_commit_epoch(
  self : Database,
) -> Result[UInt64, HawdbError] {
  let out : Ref[UInt64] = Ref(0UL)
  if ffi_graph_change_commit_epoch(self.handle, out) == 1 {
    Ok(out.val)
  } else {
    Err(self.handle_error())
  }
}

///|
/// Refresh host runtime resource detection on the embedded governor; returns
/// `true` when the detected snapshot changed.
pub fn Database::refresh_runtime_resources(
  self : Database,
) -> Result[Bool, HawdbError] {
  match ffi_refresh_runtime_resources(self.handle) {
    0 => Ok(false)
    1 => Ok(true)
    _ => Err(self.handle_error())
  }
}

///|
/// Write the handle's recorded slow-query log entries as JSON Lines to `path`.
pub fn Database::write_slow_query_log_jsonl(
  self : Database,
  path : String,
) -> Result[Unit, HawdbError] {
  let path_bytes = @utf8.encode(path)
  if ffi_write_slow_query_log_jsonl(
      self.handle,
      path_bytes,
      path_bytes.length(),
    ) ==
    1 {
    Ok(())
  } else {
    Err(self.handle_error())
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
  let items = match parse_report_array(ffi_list_branches(self.handle)) {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  try {
    let out : Array[BranchInfo] = Array(capacity=items.length())
    for item in items {
      out.push(decode_branch_info_json(item))
    }
    Ok(out)
  } catch {
    err => Err(err)
  }
}

///|
/// Describe one branch selected by UUID or name.
pub fn Database::describe_branch(
  self : Database,
  selector : BranchSelector,
) -> Result[BranchInfo, HawdbError] {
  let (kind, value) = encode_branch_selector_parts(selector)
  let fields = match
    parse_report_object(
      ffi_describe_branch(self.handle, kind, value, value.length()),
    ) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  Ok(decode_branch_info_json(Json::object(fields))) catch {
    err => Err(err)
  }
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
  let (parent_kind, parent_bytes) = encode_branch_selector_parts(parent)
  let key_bytes = @utf8.encode(idempotency_key)
  let (has_name, name_bytes) = match name {
    Some(n) => (1, @utf8.encode(n))
    None => (0, EMPTY_BYTES)
  }
  let (has_owner, owner_bytes) = match owner {
    Some(o) => (1, @utf8.encode(o))
    None => (0, EMPTY_BYTES)
  }
  let fields = match
    parse_report_object(
      ffi_create_branch(
        self.handle,
        parent_kind,
        parent_bytes,
        parent_bytes.length(),
        expected_source_commit_epoch,
        key_bytes,
        key_bytes.length(),
        has_name,
        name_bytes,
        name_bytes.length(),
        has_owner,
        owner_bytes,
        owner_bytes.length(),
      ),
    ) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  Ok(decode_branch_info_json(Json::object(fields))) catch {
    err => Err(err)
  }
}

///|
/// Publish a durable deletion for the selected non-root branch.
pub fn Database::delete_branch(
  self : Database,
  selector : BranchSelector,
) -> Result[BranchInfo, HawdbError] {
  let (kind, value) = encode_branch_selector_parts(selector)
  let fields = match
    parse_report_object(
      ffi_delete_branch(self.handle, kind, value, value.length()),
    ) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  Ok(decode_branch_info_json(Json::object(fields))) catch {
    err => Err(err)
  }
}

///|
/// Export the database's current snapshot as a self-contained checksummed
/// logical dump archive (`HWDUMP01`) without touching the filesystem.
pub fn Database::export_logical_dump_archive(
  self : Database,
) -> Result[(Bytes, LogicalDumpExportReport), HawdbError] {
  let report_out : Ref[Bytes] = Ref(EMPTY_BYTES)
  let archive = ffi_export_dump_archive(self.handle, report_out)
  if report_out.val.is_empty() {
    return Err(self.handle_error())
  }
  let report_text = @utf8.decode_lossy(report_out.val[:])
  let parsed = @json.parse(report_text, preserve_number_repr=true) catch {
    _ =>
      return Err(
        HawdbError::Codec(
          "malformed archive export report JSON: " + report_text,
        ),
      )
  }
  guard parsed is Json::Object(fields) else {
    return Err(HawdbError::Codec("archive export report must be an object"))
  }
  Ok((archive, decode_export_report_fields(fields))) catch {
    err => Err(err)
  }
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
  Ok(decode_verify_report_fields(fields)) catch {
    err => Err(err)
  }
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
  Ok(decode_import_report_fields(fields)) catch {
    err => Err(err)
  }
}
