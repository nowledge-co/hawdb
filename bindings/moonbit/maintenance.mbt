// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

///|
/// Storage probing, checkpoints, backup/restore, scrub, logical dump
/// export/import/verify, and Cypher EXPLAIN.

///|
#borrow(path)
extern "C" fn ffi_probe_storage(path : Bytes, path_len : Int32) -> Bytes = "moonbit_hawdb_probe_storage"

///|
#borrow(handle)
extern "C" fn ffi_checkpoint(handle : NativeHandle) -> Bytes = "moonbit_hawdb_checkpoint"

///|
#borrow(handle)
extern "C" fn ffi_settle_pending_schema_checkpoints(
  handle : NativeHandle,
) -> Bytes = "moonbit_hawdb_settle_pending_schema_checkpoints"

///|
#borrow(handle, dest_path)
extern "C" fn ffi_backup(
  handle : NativeHandle,
  dest_path : Bytes,
  dest_len : Int32,
) -> Bytes = "moonbit_hawdb_backup"

///|
#borrow(src_path, dest_path)
extern "C" fn ffi_restore(
  src_path : Bytes,
  src_len : Int32,
  dest_path : Bytes,
  dest_len : Int32,
) -> Bytes = "moonbit_hawdb_restore"

///|
#borrow(handle)
extern "C" fn ffi_scrub(handle : NativeHandle) -> Bytes = "moonbit_hawdb_scrub"

///|
#borrow(handle, dest_path)
extern "C" fn ffi_export_dump(
  handle : NativeHandle,
  dest_path : Bytes,
  dest_len : Int32,
) -> Bytes = "moonbit_hawdb_export_dump"

///|
#borrow(src_path, dest_path)
extern "C" fn ffi_import_dump(
  src_path : Bytes,
  src_len : Int32,
  dest_path : Bytes,
  dest_len : Int32,
) -> Bytes = "moonbit_hawdb_import_dump"

///|
#borrow(path)
extern "C" fn ffi_verify_dump(path : Bytes, path_len : Int32) -> Bytes = "moonbit_hawdb_verify_dump"

///|
#borrow(dest_path)
extern "C" fn ffi_confirm_dump_publication(
  dest_path : Bytes,
  dest_len : Int32,
) -> Bytes = "moonbit_hawdb_confirm_dump_publication"

///|
#borrow(handle, statement, params)
extern "C" fn ffi_explain(
  handle : NativeHandle,
  statement : Bytes,
  statement_len : Int32,
  params : Bytes,
  params_len : Int32,
) -> Bytes = "moonbit_hawdb_explain"

///|
#derive(Debug, Eq)
pub(all) enum StorageLayout {
  Missing
  Legacy
  BranchProject
}

///|
#derive(Debug, Eq)
pub(all) enum StorageCompatibility {
  Current
  WouldUpgrade(Int32, Int32)
  Unsupported(Int32, Int32)
}

///|
#derive(Debug, Eq)
pub(all) struct BranchStorageProbe {
  id : String
  name : String
  is_main : Bool
  manifest_revision : Int32?
  compatibility : StorageCompatibility
}

///|
#derive(Debug, Eq)
pub(all) struct StorageProbe {
  layout : StorageLayout
  manifest_revision : Int32?
  compatibility : StorageCompatibility
  branches : Array[BranchStorageProbe]
}

///|
#derive(Debug, Eq)
pub(all) struct BackupReport {
  generation : UInt64
  checkpoint_commit_epoch : UInt64
  file_count : UInt64
  total_bytes : UInt64
  manifest_checksum : UInt64
}

///|
#derive(Debug, Eq)
pub(all) struct ScrubReport {
  generation : UInt64
  checked_file_count : UInt64
  checked_bytes : UInt64
  sha256_verified_file_count : UInt64
  wal_record_count : UInt64
  wal_bytes : UInt64
}

///|
#derive(Debug, Eq)
pub(all) struct LogicalDumpExportReport {
  dump_format_version : UInt32
  persistent_format_version : UInt32
  hawdb_version : String
  branch : String
  commit_epoch : UInt64
  table_count : UInt64
  table_row_count : UInt64
  node_count : UInt64
  relationship_count : UInt64
  file_count : UInt64
  total_bytes : UInt64
  manifest_sha256 : String
}

///|
#derive(Debug, Eq)
pub(all) struct LogicalDumpImportReport {
  dump_format_version : UInt32
  source_hawdb_version : String
  source_persistent_format_version : UInt32
  persistent_format_version : UInt32
  table_count : UInt64
  table_row_count : UInt64
  node_count : UInt64
  relationship_count : UInt64
  file_count : UInt64
  total_bytes : UInt64
  manifest_sha256 : String
}

///|
#derive(Debug, Eq)
pub(all) struct LogicalDumpVerifyReport {
  dump_format_version : UInt32
  source_hawdb_version : String
  source_persistent_format_version : UInt32
  branch : String
  commit_epoch : UInt64
  table_count : UInt64
  table_row_count : UInt64
  node_count : UInt64
  relationship_count : UInt64
  file_count : UInt64
  total_bytes : UInt64
  manifest_sha256 : String
}

///|
fn unwrap_tagged_bytes(raw : Bytes) -> Result[BytesView, HawdbError] {
  if raw.length() == 0 {
    return Err(HawdbError::Codec("empty native response envelope"))
  }
  let tag = raw[0]
  let payload = raw[1:raw.length()]
  if tag == b'\x01' {
    Ok(payload)
  } else if tag == b'\x00' {
    Err(native_error(@utf8.decode_lossy(payload)))
  } else {
    Err(HawdbError::Codec("invalid native response tag"))
  }
}

///|
fn parse_report_object(raw : Bytes) -> Result[Map[String, Json], HawdbError] {
  let payload = match unwrap_tagged_bytes(raw) {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let text = @utf8.decode_lossy(payload)
  let parsed = @json.parse(text, preserve_number_repr=true) catch {
    _ => return Err(HawdbError::Codec("malformed report JSON: " + text))
  }
  match parsed {
    Json::Object(fields) => Ok(fields)
    _ => Err(HawdbError::Codec("report must be a JSON object"))
  }
}

///|
fn json_u64(
  fields : Map[String, Json],
  key : String,
) -> Result[UInt64, HawdbError] {
  match fields.get(key) {
    Some(Json::Number(_, repr=Some(token))) => {
      let n = @string.parse_uint64(token[:]) catch {
        _ =>
          return Err(
            HawdbError::Codec("invalid u64 field " + key + ": " + token),
          )
      }
      Ok(n)
    }
    Some(Json::Number(v, repr=None)) => Ok(v.to_uint64())
    _ => Err(HawdbError::Codec("missing numeric field: " + key))
  }
}

///|
fn json_u32(
  fields : Map[String, Json],
  key : String,
) -> Result[UInt32, HawdbError] {
  match json_u64(fields, key) {
    Ok(n) => Ok(n.to_uint())
    Err(err) => Err(err)
  }
}

///|
fn json_i32(
  fields : Map[String, Json],
  key : String,
) -> Result[Int32, HawdbError] {
  match json_u64(fields, key) {
    Ok(n) => Ok(n.to_int())
    Err(err) => Err(err)
  }
}

///|
fn json_opt_i32(
  fields : Map[String, Json],
  key : String,
) -> Result[Int32?, HawdbError] {
  match fields.get(key) {
    Some(Json::Null) | None => Ok(None)
    Some(Json::Number(_, repr=Some(token))) => {
      let n = @string.parse_int(token[:]) catch {
        _ =>
          return Err(
            HawdbError::Codec("invalid int field " + key + ": " + token),
          )
      }
      Ok(Some(n))
    }
    Some(Json::Number(v, repr=None)) => Ok(Some(v.to_int()))
    _ => Err(HawdbError::Codec("invalid optional int field: " + key))
  }
}

///|
fn json_str(
  fields : Map[String, Json],
  key : String,
) -> Result[String, HawdbError] {
  match fields.get(key) {
    Some(Json::String(s)) => Ok(s)
    _ => Err(HawdbError::Codec("missing string field: " + key))
  }
}

///|
fn json_bool(
  fields : Map[String, Json],
  key : String,
) -> Result[Bool, HawdbError] {
  match fields.get(key) {
    Some(Json::True) => Ok(true)
    Some(Json::False) => Ok(false)
    _ => Err(HawdbError::Codec("missing bool field: " + key))
  }
}

///|
fn decode_compatibility(
  json : Json,
) -> Result[StorageCompatibility, HawdbError] {
  let fields = match json {
    Json::Object(f) => f
    _ => return Err(HawdbError::Codec("compatibility must be an object"))
  }
  let status = match json_str(fields, "status") {
    Ok(s) => s
    Err(err) => return Err(err)
  }
  match status {
    "current" => Ok(StorageCompatibility::Current)
    "would_upgrade" => {
      let from = match json_i32(fields, "from") {
        Ok(v) => v
        Err(err) => return Err(err)
      }
      let to = match json_i32(fields, "to") {
        Ok(v) => v
        Err(err) => return Err(err)
      }
      Ok(StorageCompatibility::WouldUpgrade(from, to))
    }
    "unsupported" => {
      let found = match json_i32(fields, "found") {
        Ok(v) => v
        Err(err) => return Err(err)
      }
      let supported = match json_i32(fields, "supported") {
        Ok(v) => v
        Err(err) => return Err(err)
      }
      Ok(StorageCompatibility::Unsupported(found, supported))
    }
    other =>
      Err(HawdbError::Codec("unknown storage compatibility status: " + other))
  }
}

///|
fn decode_backup_report(raw : Bytes) -> Result[BackupReport, HawdbError] {
  let fields = match parse_report_object(raw) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  let generation = match json_u64(fields, "generation") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let checkpoint_commit_epoch = match
    json_u64(fields, "checkpoint_commit_epoch") {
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
  let manifest_checksum = match json_u64(fields, "manifest_checksum") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  Ok({
    generation,
    checkpoint_commit_epoch,
    file_count,
    total_bytes,
    manifest_checksum,
  })
}

///|
/// Inspect an on-disk HawDB directory's layout and durable-manifest revision
/// using read-only file access only (no directory creation, locks, WAL replay,
/// or file mutations).
pub fn probe_storage(path : String) -> Result[StorageProbe, HawdbError] {
  let path_bytes = @utf8.encode(path)
  let raw = ffi_probe_storage(path_bytes, path_bytes.length())
  let fields = match parse_report_object(raw) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  let layout = match json_str(fields, "layout") {
    Ok("missing") => StorageLayout::Missing
    Ok("legacy") => StorageLayout::Legacy
    Ok("branch_project") => StorageLayout::BranchProject
    Ok(other) =>
      return Err(HawdbError::Codec("unknown storage layout: " + other))
    Err(err) => return Err(err)
  }
  let manifest_revision = match json_opt_i32(fields, "manifest_revision") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let compatibility = match fields.get("compatibility") {
    Some(v) =>
      match decode_compatibility(v) {
        Ok(c) => c
        Err(err) => return Err(err)
      }
    None => return Err(HawdbError::Codec("missing compatibility field"))
  }
  let branches : Array[BranchStorageProbe] = []
  match fields.get("branches") {
    Some(Json::Array(items)) =>
      for item in items {
        let bf = match item {
          Json::Object(f) => f
          _ => return Err(HawdbError::Codec("branch probe must be an object"))
        }
        let id = match json_str(bf, "id") {
          Ok(v) => v
          Err(err) => return Err(err)
        }
        let name = match json_str(bf, "name") {
          Ok(v) => v
          Err(err) => return Err(err)
        }
        let is_main = match json_bool(bf, "is_main") {
          Ok(v) => v
          Err(err) => return Err(err)
        }
        let b_rev = match json_opt_i32(bf, "manifest_revision") {
          Ok(v) => v
          Err(err) => return Err(err)
        }
        let b_compat = match bf.get("compatibility") {
          Some(v) =>
            match decode_compatibility(v) {
              Ok(c) => c
              Err(err) => return Err(err)
            }
          None =>
            return Err(HawdbError::Codec("missing branch compatibility field"))
        }
        branches.push({
          id,
          name,
          is_main,
          manifest_revision: b_rev,
          compatibility: b_compat,
        })
      }
    _ => return Err(HawdbError::Codec("missing branches array"))
  }
  Ok({ layout, manifest_revision, compatibility, branches, })
}

///|
/// Publish a durable checkpoint of the committed database state.
pub fn Database::checkpoint(self : Database) -> Result[Unit, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  match unwrap_tagged_bytes(ffi_checkpoint(self.handle)) {
    Ok(_) => Ok(())
    Err(err) => Err(err)
  }
}

///|
/// Publish any pending relational schema checkpoint now; returns `true` when
/// one ran and `false` when nothing was pending.
pub fn Database::settle_pending_schema_checkpoints(
  self : Database,
) -> Result[Bool, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  match
    unwrap_tagged_bytes(ffi_settle_pending_schema_checkpoints(self.handle)) {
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
/// Write a consistent, self-verifying backup directory to `dest_path`.
pub fn Database::backup_to(
  self : Database,
  dest_path : String,
) -> Result[BackupReport, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let dest_bytes = @utf8.encode(dest_path)
  decode_backup_report(ffi_backup(self.handle, dest_bytes, dest_bytes.length()))
}

///|
/// Verify and restore a backup directory at `src_path` into a fresh `dest_path`.
pub fn restore_backup(
  src_path : String,
  dest_path : String,
) -> Result[BackupReport, HawdbError] {
  let src_bytes = @utf8.encode(src_path)
  let dest_bytes = @utf8.encode(dest_path)
  decode_backup_report(
    ffi_restore(src_bytes, src_bytes.length(), dest_bytes, dest_bytes.length()),
  )
}

///|
/// Stream-verify every durable file of the published generation and WAL
/// against recorded checksums.
pub fn Database::scrub_storage(
  self : Database,
) -> Result[ScrubReport, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let fields = match parse_report_object(ffi_scrub(self.handle)) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
  let generation = match json_u64(fields, "generation") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let checked_file_count = match json_u64(fields, "checked_file_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let checked_bytes = match json_u64(fields, "checked_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let sha256_verified_file_count = match
    json_u64(fields, "sha256_verified_file_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let wal_record_count = match json_u64(fields, "wal_record_count") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let wal_bytes = match json_u64(fields, "wal_bytes") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  Ok({
    generation,
    checked_file_count,
    checked_bytes,
    sha256_verified_file_count,
    wal_record_count,
    wal_bytes,
  })
}

///|
/// Export a consistent logical dump snapshot to a new directory `dest_path`.
pub fn Database::export_logical_dump(
  self : Database,
  dest_path : String,
) -> Result[LogicalDumpExportReport, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let dest_bytes = @utf8.encode(dest_path)
  let fields = match
    parse_report_object(
      ffi_export_dump(self.handle, dest_bytes, dest_bytes.length()),
    ) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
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
/// Build a new database at `dest_path` from the logical dump at `src_path`.
pub fn import_logical_dump(
  src_path : String,
  dest_path : String,
) -> Result[LogicalDumpImportReport, HawdbError] {
  let src_bytes = @utf8.encode(src_path)
  let dest_bytes = @utf8.encode(dest_path)
  let fields = match
    parse_report_object(
      ffi_import_dump(
        src_bytes,
        src_bytes.length(),
        dest_bytes,
        dest_bytes.length(),
      ),
    ) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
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
/// Verify a logical dump directory without writing anything.
pub fn verify_logical_dump(
  path : String,
) -> Result[LogicalDumpVerifyReport, HawdbError] {
  let path_bytes = @utf8.encode(path)
  let fields = match
    parse_report_object(ffi_verify_dump(path_bytes, path_bytes.length())) {
    Ok(f) => f
    Err(err) => return Err(err)
  }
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
/// Reconcile an export or import that returned `publish_outcome_unknown`.
pub fn confirm_logical_dump_publication(
  dest_path : String,
) -> Result[Unit, HawdbError] {
  let dest_bytes = @utf8.encode(dest_path)
  match
    unwrap_tagged_bytes(
      ffi_confirm_dump_publication(dest_bytes, dest_bytes.length()),
    ) {
    Ok(_) => Ok(())
    Err(err) => Err(err)
  }
}

///|
/// Return the physical Cypher execution plan without running the statement.
pub fn Database::explain(
  self : Database,
  statement : String,
  params : Map[String, Value],
) -> Result[String, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let encoded_params = match encode_bin_named_params(params) {
    Ok(b) => b
    Err(err) => return Err(err)
  }
  let stmt_bytes = @utf8.encode(statement)
  match
    unwrap_tagged_bytes(
      ffi_explain(
        self.handle,
        stmt_bytes,
        stmt_bytes.length(),
        encoded_params,
        encoded_params.length(),
      ),
    ) {
    Ok(payload) => Ok(@utf8.decode_lossy(payload))
    Err(err) => Err(err)
  }
}
