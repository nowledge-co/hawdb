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
/// A native transaction keeps the parent database reachable in MoonBit.
/// Rust rolls back uncommitted writes when the transaction is finalized.
type NativeTransaction

///|
#borrow(handle)
extern "C" fn ffi_tx_begin(
  handle : NativeHandle,
  read_only : Int32,
) -> NativeTransaction = "moonbit_hawdb_tx_begin"

///|
#borrow(tx)
extern "C" fn ffi_tx_is_open(tx : NativeTransaction) -> Int32 = "moonbit_hawdb_tx_is_open"

///|
#borrow(tx)
extern "C" fn ffi_tx_error(tx : NativeTransaction) -> Bytes = "moonbit_hawdb_tx_error"

///|
#borrow(tx)
extern "C" fn ffi_tx_last_error_retryable(tx : NativeTransaction) -> Int32 = "moonbit_hawdb_tx_last_error_retryable"

///|
#borrow(tx, statement, params)
extern "C" fn ffi_tx_query_bin(
  tx : NativeTransaction,
  statement : Bytes,
  statement_len : Int32,
  params : Bytes,
  params_len : Int32,
  sql : Int32,
) -> Bytes = "moonbit_hawdb_tx_query_bin"

///|
#borrow(tx, statement, batches)
extern "C" fn ffi_tx_execute_many_bin(
  tx : NativeTransaction,
  statement : Bytes,
  statement_len : Int32,
  batches : Bytes,
  batches_len : Int32,
  sql : Int32,
) -> Int32 = "moonbit_hawdb_tx_execute_many_bin"

///|
#borrow(tx)
extern "C" fn ffi_tx_finish_bin(
  tx : NativeTransaction,
  commit : Int32,
) -> Bytes = "moonbit_hawdb_tx_finish_bin"

///|
#borrow(tx)
extern "C" fn ffi_tx_close(tx : NativeTransaction) -> Unit = "moonbit_hawdb_tx_close"

///|
/// One explicit scope. Do not copy or use after finish. close() rolls back a
/// pending write scope or releases a read snapshot; it is idempotent.
pub struct Transaction {
  native : NativeTransaction
  owner : Database
  read_only : Bool
}

///|
pub fn Database::begin(self : Database) -> Result[Transaction, HawdbError] {
  self.begin_tx(false)
}

///|
pub fn Database::begin_read(self : Database) -> Result[Transaction, HawdbError] {
  self.begin_tx(true)
}

///|
fn Database::begin_tx(
  self : Database,
  read_only : Bool,
) -> Result[Transaction, HawdbError] {
  let native = ffi_tx_begin(self.handle, if read_only { 1 } else { 0 })
  if ffi_tx_is_open(native) == 1 {
    Ok({ native, owner: self, read_only, })
  } else {
    Err(native_error(@utf8.decode_lossy(ffi_tx_error(native))))
  }
}

///|
pub fn Transaction::is_open(self : Transaction) -> Bool {
  ffi_tx_is_open(self.native) == 1
}

///|
/// Whether the most recent error reported on this transaction handle was
/// marked retryable by the engine.
pub fn Transaction::last_error_retryable(self : Transaction) -> Bool {
  ffi_tx_last_error_retryable(self.native) == 1
}

///|
/// Structured JSON envelope of the most recent error reported on this
/// transaction handle (including additive engine metadata), or `""` when no
/// error is recorded.
pub fn Transaction::last_error_json(self : Transaction) -> String {
  @utf8.decode_lossy(ffi_tx_error(self.native))
}

///|
/// Cypher with typed, named parameters inside this transaction, returning
/// owned typed rows and per-statement execution metadata.
pub fn Transaction::execute(
  self : Transaction,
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
/// SQL with typed, positional parameters inside this transaction, returning
/// owned typed rows and per-statement execution metadata.
pub fn Transaction::execute_sql(
  self : Transaction,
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
pub fn Transaction::execute_or_raise(
  self : Transaction,
  statement : String,
  params : Map[String, Value],
) -> QueryExecution raise HawdbError {
  match self.execute(statement, params) {
    Ok(value) => value
    Err(error) => raise error
  }
}

///|
pub fn Transaction::execute_sql_or_raise(
  self : Transaction,
  statement : String,
  params : Array[Value],
) -> QueryExecution raise HawdbError {
  match self.execute_sql(statement, params) {
    Ok(value) => value
    Err(error) => raise error
  }
}

///|
pub fn Transaction::query(
  self : Transaction,
  statement : String,
  params : Map[String, Value],
) -> Result[QueryResult, HawdbError] {
  match self.execute(statement, params) {
    Ok(exec) => Ok(exec.result)
    Err(error) => Err(error)
  }
}

///|
pub fn Transaction::query_sql(
  self : Transaction,
  statement : String,
  params : Array[Value],
) -> Result[QueryResult, HawdbError] {
  match self.execute_sql(statement, params) {
    Ok(exec) => Ok(exec.result)
    Err(error) => Err(error)
  }
}

///|
pub fn Transaction::query_or_raise(
  self : Transaction,
  statement : String,
  params : Map[String, Value],
) -> QueryResult raise HawdbError {
  match self.query(statement, params) {
    Ok(value) => value
    Err(error) => raise error
  }
}

///|
pub fn Transaction::query_sql_or_raise(
  self : Transaction,
  statement : String,
  params : Array[Value],
) -> QueryResult raise HawdbError {
  match self.query_sql(statement, params) {
    Ok(value) => value
    Err(error) => raise error
  }
}

///|
/// Run one Cypher statement for each named parameter map inside this open
/// write transaction.
pub fn Transaction::execute_many(
  self : Transaction,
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
/// Run one SQL statement for each positional parameter array inside this open
/// write transaction.
pub fn Transaction::execute_many_sql(
  self : Transaction,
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
fn Transaction::run_bin(
  self : Transaction,
  statement : String,
  params_bytes : Bytes,
  sql : Int32,
) -> Result[QueryExecution, HawdbError] {
  let query_bytes = @utf8.encode(statement)
  let bytes = ffi_tx_query_bin(
    self.native,
    query_bytes,
    query_bytes.length(),
    params_bytes,
    params_bytes.length(),
    sql,
  )
  if bytes.length() == 0 {
    Err(native_error(@utf8.decode_lossy(ffi_tx_error(self.native))))
  } else {
    execution_from_binary(bytes)
  }
}

///|
fn Transaction::run_many_bin(
  self : Transaction,
  statement : String,
  batches_bytes : Bytes,
  sql : Int32,
) -> Result[Unit, HawdbError] {
  let query_bytes = @utf8.encode(statement)
  let ok = ffi_tx_execute_many_bin(
    self.native,
    query_bytes,
    query_bytes.length(),
    batches_bytes,
    batches_bytes.length(),
    sql,
  )
  if ok == 1 {
    Ok(())
  } else {
    Err(native_error(@utf8.decode_lossy(ffi_tx_error(self.native))))
  }
}

///|
/// Commit staged writes as one engine transaction; read scopes simply release
/// their pinned snapshots.
pub fn Transaction::commit(
  self : Transaction,
) -> Result[QueryResult, HawdbError] {
  match self.commit_execution() {
    Ok(exec) => Ok(exec.result)
    Err(err) => Err(err)
  }
}

///|
/// Commit staged writes as one engine transaction and return execution
/// metadata alongside any materialized commit result.
pub fn Transaction::commit_execution(
  self : Transaction,
) -> Result[QueryExecution, HawdbError] {
  self.finish(1)
}

///|
/// Rollback and close (or release a read-only snapshot).
pub fn Transaction::rollback(self : Transaction) -> Result[Unit, HawdbError] {
  match self.finish(0) {
    Ok(_) => Ok(())
    Err(err) => Err(err)
  }
}

///|
fn Transaction::finish(
  self : Transaction,
  commit : Int32,
) -> Result[QueryExecution, HawdbError] {
  let result = ffi_tx_finish_bin(self.native, commit)
  if result.length() == 0 {
    Err(native_error(@utf8.decode_lossy(ffi_tx_error(self.native))))
  } else {
    execution_from_binary(result)
  }
}

///|
pub fn Transaction::close(self : Transaction) -> Unit {
  ffi_tx_close(self.native)
}

///|
/// A MoonBit-first transaction scope. Commit on Ok, rollback on Err.
/// For imperative callers manual begin/commit/rollback remains available.
/// Returning a failure never publishes a prefix of writes.
pub fn[T] Database::with_transaction(
  self : Database,
  body : (Transaction) -> Result[T, HawdbError],
) -> Result[T, HawdbError] {
  let tx = match self.begin() {
    Ok(tx) => tx
    Err(err) => return Err(err)
  }
  // Deterministic rollback on any non-local exit; harmless after commit/rollback.
  defer tx.close()
  match body(tx) {
    Ok(value) =>
      match tx.commit() {
        Ok(_) => Ok(value)
        Err(err) => Err(err)
      }
    Err(err) =>
      match tx.rollback() {
        Ok(_) => Err(err)
        Err(rollback_error) => Err(rollback_error)
      }
  }
}

///|
/// A pinned read scope with deterministic release even if the callback
/// returns an error. Snapshot reads are not mutually exclusive with writer
/// transactions on another connection.
pub fn[T] Database::with_read_transaction(
  self : Database,
  body : (Transaction) -> Result[T, HawdbError],
) -> Result[T, HawdbError] {
  let tx = match self.begin_read() {
    Ok(tx) => tx
    Err(err) => return Err(err)
  }
  defer tx.close()
  body(tx)
}
