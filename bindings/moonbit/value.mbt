// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

///|
/// The MoonBit-native representation of a HawDB database value.
/// Null, absent columns, binary and typed vector values remain distinct.
#derive(Debug)
pub(all) enum Value {
  Null
  Bool(Bool)
  Int(Int64)
  // Exact coefficient/scale text, validated by the embedded Rust engine.
  Decimal(String)
  Float(Double)
  Text(String)
  Binary(Bytes)
  Uuid(String)
  // A native temporal value: the kind (`date`, `localtime`, `localdatetime`,
  // `datetime`, `duration`) and its ISO 8601 text.
  Temporal(String, String)
  Vector(Array[Double])
  List(Array[Value])
  Map(Map[String, Value])
}

///|
/// Structured engine failures and transport/decoding failures.
/// The engine category remains an open string for future HawDB versions.
#derive(Debug)
pub(all) suberror HawdbError {
  Engine(String, String)
  Codec(String)
  Closed
}

///|
/// Stable human-readable diagnostic, independent of debug formatting.
pub fn HawdbError::describe(self : HawdbError) -> String {
  match self {
    HawdbError::Engine(kind, message) => kind + ": " + message
    HawdbError::Codec(message) => "codec: " + message
    HawdbError::Closed => "HawDB database is closed"
  }
}

///|
/// Stable snake_case error code (`HawDBError::code()` for engine errors,
/// `"codec"` for codec failures, `"closed"` for closed handles).
pub fn HawdbError::code(self : HawdbError) -> String {
  match self {
    HawdbError::Engine(kind, _) => kind
    HawdbError::Codec(_) => "codec"
    HawdbError::Closed => "closed"
  }
}

///|
/// Whether the engine refused an intact database whose on-disk format version
/// does not match this library (`unsupported_storage_format`).
pub fn HawdbError::is_unsupported_storage_format(self : HawdbError) -> Bool {
  match self {
    HawdbError::Engine("unsupported_storage_format", _) => true
    _ => false
  }
}

///|
/// Whether the engine refused an operation because a registered system schema
/// requires an upgrade (`system_schema_upgrade_required`).
pub fn HawdbError::is_schema_migration_required(self : HawdbError) -> Bool {
  match self {
    HawdbError::Engine("system_schema_upgrade_required", _) => true
    _ => false
  }
}

///|
/// Whether the engine refused a write or maintenance mutation because the
/// database handle was opened read-only (`read_only`).
pub fn HawdbError::is_read_only(self : HawdbError) -> Bool {
  match self {
    HawdbError::Engine("read_only", _) => true
    _ => false
  }
}

///|
/// Whether the engine refused or failed an operation due to volume disk
/// capacity admission or storage-full pressure (`disk_capacity`).
pub fn HawdbError::is_disk_capacity(self : HawdbError) -> Bool {
  match self {
    HawdbError::Engine("disk_capacity", _) => true
    _ => false
  }
}

///|
/// Per-statement Cypher write counters (all zero for reads, SQL statements,
/// and transaction commits).
#derive(Debug, Eq)
pub(all) struct QueryCounters {
  nodes_created : UInt64
  nodes_deleted : UInt64
  relationships_created : UInt64
  relationships_deleted : UInt64
  properties_set : UInt64
  labels_added : UInt64
  labels_removed : UInt64
  indexes_added : UInt64
  indexes_removed : UInt64
  constraints_added : UInt64
  constraints_removed : UInt64
}

///|
pub fn QueryCounters::zero() -> QueryCounters {
  {
    nodes_created: 0UL,
    nodes_deleted: 0UL,
    relationships_created: 0UL,
    relationships_deleted: 0UL,
    properties_set: 0UL,
    labels_added: 0UL,
    labels_removed: 0UL,
    indexes_added: 0UL,
    indexes_removed: 0UL,
    constraints_added: 0UL,
    constraints_removed: 0UL,
  }
}

///|
/// Whether the statement executed any write counted here.
pub fn QueryCounters::contains_updates(self : QueryCounters) -> Bool {
  self.nodes_created != 0UL ||
  self.nodes_deleted != 0UL ||
  self.relationships_created != 0UL ||
  self.relationships_deleted != 0UL ||
  self.properties_set != 0UL ||
  self.labels_added != 0UL ||
  self.labels_removed != 0UL ||
  self.indexes_added != 0UL ||
  self.indexes_removed != 0UL ||
  self.constraints_added != 0UL ||
  self.constraints_removed != 0UL
}

///|
/// One materialized, owned result. For named column access use get() or
/// look up column_index() once when iterating over many rows.
pub(all) struct QueryResult {
  columns : Array[String]
  rows : Array[Array[Value]]
}

///|
/// One materialized query result paired with per-statement execution metadata
/// (`counters` for Cypher writes and `affected_rows` for SQL DML).
pub struct QueryExecution {
  result : QueryResult
  counters : QueryCounters
  affected_rows : Int64?
}

///|
pub fn QueryExecution::row_count(self : QueryExecution) -> Int32 {
  self.result.row_count()
}

///|
pub fn QueryExecution::is_empty(self : QueryExecution) -> Bool {
  self.result.is_empty()
}

///|
/// Resolve a column name to its positional index once for repeated row loops.
pub fn QueryExecution::column_index(
  self : QueryExecution,
  column : String,
) -> Int32? {
  self.result.column_index(column)
}

///|
pub fn QueryExecution::get(
  self : QueryExecution,
  row : Int32,
  column : String,
) -> Value? {
  self.result.get(row, column)
}

///|
pub fn QueryResult::row_count(self : QueryResult) -> Int32 {
  self.rows.length()
}

///|
pub fn QueryResult::is_empty(self : QueryResult) -> Bool {
  self.rows.length() == 0
}

///|
/// Resolve a column name to its positional index once for repeated row loops.
pub fn QueryResult::column_index(self : QueryResult, column : String) -> Int32? {
  for i = 0; i < self.columns.length(); i = i + 1 {
    if self.columns[i] == column {
      return Some(i)
    }
  }
  None
}

///|
pub fn QueryResult::get(
  self : QueryResult,
  row : Int32,
  column : String,
) -> Value? {
  if row < 0 || row >= self.rows.length() {
    return None
  }
  for i = 0; i < self.columns.length(); i = i + 1 {
    if self.columns[i] == column {
      return Some(self.rows[row][i])
    }
  }
  None
}

///|
fn native_error(response : String) -> HawdbError {
  let parsed = @json.parse(response) catch {
    _ =>
      return HawdbError::Codec("malformed native error envelope: " + response)
  }
  match parsed {
    Json::Object(fields) =>
      match (fields.get("kind"), fields.get("message")) {
        (Some(Json::String("closed")), _) => HawdbError::Closed
        (Some(Json::String(kind)), Some(Json::String(message))) =>
          HawdbError::Engine(kind, message)
        _ => HawdbError::Codec("malformed native error envelope: " + response)
      }
    _ => HawdbError::Codec("malformed native error envelope: " + response)
  }
}

///|
/// Cypher with typed, named parameters, returning owned typed rows and
/// per-statement execution metadata (`counters` and `affected_rows`).
pub fn Database::execute(
  self : Database,
  statement : String,
  params : Map[String, Value],
) -> Result[QueryExecution, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let encoded = match encode_bin_named_params(params) {
    Ok(bytes) => bytes
    Err(error) => return Err(error)
  }
  self.run_bin(statement, encoded, 0)
}

///|
/// SQL with typed, positional parameters, returning owned typed rows and
/// per-statement execution metadata (`counters` and `affected_rows`).
pub fn Database::execute_sql(
  self : Database,
  statement : String,
  params : Array[Value],
) -> Result[QueryExecution, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  let encoded = match encode_bin_sql_params(params) {
    Ok(bytes) => bytes
    Err(error) => return Err(error)
  }
  self.run_bin(statement, encoded, 1)
}

///|
/// Native MoonBit error propagation for callers preferring try/catch with
/// execution metadata.
pub fn Database::execute_or_raise(
  self : Database,
  statement : String,
  params : Map[String, Value],
) -> QueryExecution raise HawdbError {
  match self.execute(statement, params) {
    Ok(value) => value
    Err(error) => raise error
  }
}

///|
pub fn Database::execute_sql_or_raise(
  self : Database,
  statement : String,
  params : Array[Value],
) -> QueryExecution raise HawdbError {
  match self.execute_sql(statement, params) {
    Ok(value) => value
    Err(error) => raise error
  }
}

///|
/// Cypher with typed, named parameters, returning owned typed rows.
pub fn Database::query(
  self : Database,
  statement : String,
  params : Map[String, Value],
) -> Result[QueryResult, HawdbError] {
  match self.execute(statement, params) {
    Ok(exec) => Ok(exec.result)
    Err(error) => Err(error)
  }
}

///|
/// SQL with typed, positional parameters, returning owned typed rows.
pub fn Database::query_sql(
  self : Database,
  statement : String,
  params : Array[Value],
) -> Result[QueryResult, HawdbError] {
  match self.execute_sql(statement, params) {
    Ok(exec) => Ok(exec.result)
    Err(error) => Err(error)
  }
}

///|
/// Run one Cypher statement for each named parameter map in a single
/// transaction. An empty batch opens no transaction.
pub fn Database::execute_many(
  self : Database,
  statement : String,
  batches : Array[Map[String, Value]],
) -> Result[Unit, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  if batches.length() == 0 {
    return Ok(())
  }
  let encoded = match encode_bin_named_batches(batches) {
    Ok(bytes) => bytes
    Err(error) => return Err(error)
  }
  self.run_many_bin(statement, encoded, 0)
}

///|
/// Run one SQL statement for each positional parameter array in a single
/// transaction. An empty batch opens no transaction.
pub fn Database::execute_many_sql(
  self : Database,
  statement : String,
  batches : Array[Array[Value]],
) -> Result[Unit, HawdbError] {
  if !self.is_open() {
    return Err(HawdbError::Closed)
  }
  if batches.length() == 0 {
    return Ok(())
  }
  let encoded = match encode_bin_sql_batches(batches) {
    Ok(bytes) => bytes
    Err(error) => return Err(error)
  }
  self.run_many_bin(statement, encoded, 1)
}

///|
/// Native MoonBit error propagation for callers preferring try/catch.
pub fn Database::query_or_raise(
  self : Database,
  statement : String,
  params : Map[String, Value],
) -> QueryResult raise HawdbError {
  match self.query(statement, params) {
    Ok(value) => value
    Err(error) => raise error
  }
}

///|
pub fn Database::query_sql_or_raise(
  self : Database,
  statement : String,
  params : Array[Value],
) -> QueryResult raise HawdbError {
  match self.query_sql(statement, params) {
    Ok(value) => value
    Err(error) => raise error
  }
}
