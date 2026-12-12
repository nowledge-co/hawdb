// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

///|
/// Versioned system schema migration registries (`hawdb_schema_migrations`),
/// aligned directly with Rust `hawdb::SchemaMigration`,
/// `hawdb::SchemaMigrationRegistry`, `Database::schema_migration_status`, and
/// `Database::apply_schema_migration_registries`.

///|
extern "C" fn ffi_engine_schema_expected_version() -> UInt64 = "moonbit_hawdb_engine_schema_expected_version"

///|
#borrow(handle, req)
extern "C" fn ffi_schema_migration_status(
  handle : NativeHandle,
  req : Bytes,
  req_len : Int32,
) -> Bytes = "moonbit_hawdb_schema_migration_status"

///|
#borrow(handle, req)
extern "C" fn ffi_apply_schema_migration_registries(
  handle : NativeHandle,
  req : Bytes,
  req_len : Int32,
) -> Bytes = "moonbit_hawdb_apply_schema_migration_registries"

///|
/// One versioned forward-only schema migration for a single owner.
/// Versions within a `SchemaMigrationRegistry` must be contiguous starting at 1.
#derive(Debug, Eq)
pub(all) struct SchemaMigration {
  version : UInt64
  name : String
  statements : Array[String]
  cypher_statements : Array[String]
}

///|
/// Construct a SQL-only or mixed SQL + Cypher-DDL schema migration.
pub fn SchemaMigration::new(
  version : UInt64,
  name : String,
  statements : Array[String],
  cypher_statements~ : Array[String] = [],
) -> SchemaMigration {
  { version, name, statements, cypher_statements, }
}

///|
/// Append Cypher graph schema DDL (index / constraint creation only) to a
/// migration. Applied after its SQL statements in the same transaction.
pub fn SchemaMigration::with_cypher(
  self : SchemaMigration,
  cypher_statements : Array[String],
) -> SchemaMigration {
  let combined : Array[String] = Array(
    capacity=self.cypher_statements.length() + cypher_statements.length(),
  )
  for s in self.cypher_statements {
    combined.push(s)
  }
  for s in cypher_statements {
    combined.push(s)
  }
  { ..self, cypher_statements: combined, }
}

///|
/// Ordered, append-only schema migration registry owned by one application
/// subsystem (for example `"myapp.sessions"`). The `"hawdb.engine"` owner is
/// reserved by HawDB.
#derive(Debug, Eq)
pub(all) struct SchemaMigrationRegistry {
  owner : String
  migrations : Array[SchemaMigration]
}

///|
pub fn SchemaMigrationRegistry::new(
  owner : String,
  migrations : Array[SchemaMigration],
) -> SchemaMigrationRegistry {
  { owner, migrations, }
}

///|
/// Installed and expected schema versions for one owner.
#derive(Debug, Eq)
pub(all) struct SchemaMigrationStatus {
  owner : String
  installed_version : UInt64
  expected_version : UInt64
  pending : Bool
}

///|
/// Summary returned for one owner after applying a migration registry.
#derive(Debug, Eq)
pub(all) struct SchemaMigrationReport {
  owner : String
  previous_version : UInt64
  current_version : UInt64
  applied_versions : Array[UInt64]
  commit_epoch_before : UInt64
  commit_epoch_after : UInt64
}

///|
/// Return the version that HawDB's own engine schema registry ends at in this
/// build.
pub fn engine_system_schema_expected_version() -> UInt64 {
  ffi_engine_schema_expected_version()
}

///|
fn encode_registries_json(registries : Array[SchemaMigrationRegistry]) -> Bytes {
  let encoded_registries : Array[Json] = Array(capacity=registries.length())
  for reg in registries {
    let encoded_migs : Array[Json] = Array(capacity=reg.migrations.length())
    for m in reg.migrations {
      let sql_arr : Array[Json] = Array(capacity=m.statements.length())
      for s in m.statements {
        sql_arr.push(Json::string(s))
      }
      let fields : Map[String, Json] = Map::from_array([
        ("version", Json::string(m.version.to_string())),
        ("name", Json::string(m.name)),
        ("statements", Json::array(sql_arr)),
      ])
      if !m.cypher_statements.is_empty() {
        let cypher_arr : Array[Json] = Array(
          capacity=m.cypher_statements.length(),
        )
        for c in m.cypher_statements {
          cypher_arr.push(Json::string(c))
        }
        fields["cypher_statements"] = Json::array(cypher_arr)
      }
      encoded_migs.push(Json::object(fields))
    }
    encoded_registries.push(
      Json::object(
        Map::from_array([
          ("owner", Json::string(reg.owner)),
          ("migrations", Json::array(encoded_migs)),
        ]),
      ),
    )
  }
  @utf8.encode(Json::array(encoded_registries).stringify())
}

///|
fn parse_report_array(raw : Bytes) -> Result[Array[Json], HawdbError] {
  let payload = match unwrap_tagged_bytes(raw) {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let text = @utf8.decode_lossy(payload)
  let parsed = @json.parse(text, preserve_number_repr=true) catch {
    _ => return Err(HawdbError::Codec("malformed report JSON: " + text))
  }
  match parsed {
    Json::Array(items) => Ok(items)
    _ => Err(HawdbError::Codec("report must be a JSON array"))
  }
}

///|
fn parse_schema_migration_status(
  item : Json,
) -> Result[SchemaMigrationStatus, HawdbError] {
  let fields = match item {
    Json::Object(f) => f
    _ => return Err(HawdbError::Codec("schema status entry must be an object"))
  }
  let owner = match json_str(fields, "owner") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let installed_version = match json_u64(fields, "installed_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let expected_version = match json_u64(fields, "expected_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let pending = match json_bool(fields, "pending") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  Ok({ owner, installed_version, expected_version, pending, })
}

///|
fn parse_u64_array(
  fields : Map[String, Json],
  key : String,
) -> Result[Array[UInt64], HawdbError] {
  let items = match fields.get(key) {
    Some(Json::Array(a)) => a
    _ => return Err(HawdbError::Codec("missing array field: " + key))
  }
  let out : Array[UInt64] = Array(capacity=items.length())
  for item in items {
    match item {
      Json::Number(_, repr=Some(token)) => {
        let n = @string.parse_uint64(token[:]) catch {
          _ =>
            return Err(
              HawdbError::Codec("invalid u64 entry in " + key + ": " + token),
            )
        }
        out.push(n)
      }
      Json::Number(v, repr=None) => out.push(v.to_uint64())
      _ =>
        return Err(
          HawdbError::Codec("non-numeric entry in array field: " + key),
        )
    }
  }
  Ok(out)
}

///|
fn parse_schema_migration_report(
  item : Json,
) -> Result[SchemaMigrationReport, HawdbError] {
  let fields = match item {
    Json::Object(f) => f
    _ => return Err(HawdbError::Codec("schema report entry must be an object"))
  }
  let owner = match json_str(fields, "owner") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let previous_version = match json_u64(fields, "previous_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let current_version = match json_u64(fields, "current_version") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let applied_versions = match parse_u64_array(fields, "applied_versions") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let commit_epoch_before = match json_u64(fields, "commit_epoch_before") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let commit_epoch_after = match json_u64(fields, "commit_epoch_after") {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  Ok({
    owner,
    previous_version,
    current_version,
    applied_versions,
    commit_epoch_before,
    commit_epoch_after,
  })
}

///|
/// Inspect installed and expected schema versions for the engine and every
/// supplied registry without writing. Fails closed on checksum drift or a
/// database newer than the supplied registries.
pub fn Database::schema_migration_status(
  self : Database,
  registries : Array[SchemaMigrationRegistry],
) -> Result[Array[SchemaMigrationStatus], HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let req = encode_registries_json(registries)
  let items = match
    parse_report_array(
      ffi_schema_migration_status(self.handle, req, req.length()),
    ) {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let out : Array[SchemaMigrationStatus] = Array(capacity=items.length())
  for item in items {
    match parse_schema_migration_status(item) {
      Ok(status) => out.push(status)
      Err(err) => return Err(err)
    }
  }
  Ok(out)
}

///|
/// Apply several application schema registries atomically in a single WAL
/// transaction after validating every owner's existing migration checksums.
/// Reports are returned in the same order as `registries`.
pub fn Database::apply_schema_migration_registries(
  self : Database,
  registries : Array[SchemaMigrationRegistry],
) -> Result[Array[SchemaMigrationReport], HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let req = encode_registries_json(registries)
  let items = match
    parse_report_array(
      ffi_apply_schema_migration_registries(self.handle, req, req.length()),
    ) {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let out : Array[SchemaMigrationReport] = Array(capacity=items.length())
  for item in items {
    match parse_schema_migration_report(item) {
      Ok(report) => out.push(report)
      Err(err) => return Err(err)
    }
  }
  Ok(out)
}

///|
/// Apply a single owner's schema migration registry atomically.
pub fn Database::apply_schema_migration_registry(
  self : Database,
  registry : SchemaMigrationRegistry,
) -> Result[SchemaMigrationReport, HawdbError] {
  match self.apply_schema_migration_registries([registry]) {
    Ok(reports) =>
      if reports.length() == 1 {
        Ok(reports[0])
      } else {
        Err(
          HawdbError::Codec(
            "expected 1 schema migration report, got " +
            reports.length().to_string(),
          ),
        )
      }
    Err(err) => Err(err)
  }
}
