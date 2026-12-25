// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

///|
/// Real end-to-end MoonBit -> HawDB business contract checks.
/// An error suppresses the final success marker.

///|
fn failed(label : String, detail : String) -> Bool {
  println("CASE_FAIL " + label + ": " + detail)
  false
}

///|
fn cypher(
  db : @hawdb.Database,
  label : String,
  statement : String,
  params : String,
) -> Bool {
  match db.query_raw(statement, params) {
    Ok(_) => true
    Err(err) => failed(label, err)
  }
}

///|
fn sql(
  db : @hawdb.Database,
  label : String,
  statement : String,
  params : String,
) -> Bool {
  match db.query_sql_raw(statement, params) {
    Ok(_) => true
    Err(err) => failed(label, err)
  }
}

///|
/// Compare structured rows instead of searching an output string.
fn expect_rows(
  label : String,
  response : Result[String, String],
  expected : String,
) -> Bool {
  let data = match response {
    Ok(data) => data
    Err(err) => return failed(label, err)
  }
  let parsed : Json = @json.parse(data) catch {
    _ => return failed(label, "invalid result JSON")
  }
  let expected_json : Json = @json.parse(expected) catch {
    _ => return failed(label, "invalid expected JSON fixture")
  }
  match parsed {
    Json::Object(fields) =>
      match fields.get("rows") {
        Some(Json::Array(rows)) => {
          let got = Json::array(rows).stringify()
          let want = expected_json.stringify()
          if got != want {
            return failed(label, "rows=" + got + " expected=" + want)
          }
          println("CASE_PASS " + label)
          true
        }
        _ => failed(label, "missing rows array")
      }
    _ => failed(label, "missing result object")
  }
}

///|
/// Match the actual C ABI column names to each positional row value.
/// Go Result.Dicts() and Python fetchall() expose the same name/value
/// contract. We must not assume the engine returns columns in a particular
/// order or change the expected values to mask a row mismatch.
fn expect_named_rows(
  label : String,
  response : Result[String, String],
  expected_columns : Array[String],
  expected : String,
) -> Bool {
  let data = match response {
    Ok(data) => data
    Err(err) => return failed(label, err)
  }
  let parsed : Json = @json.parse(data) catch {
    _ => return failed(label, "invalid result JSON")
  }
  let expected_json : Json = @json.parse(expected) catch {
    _ => return failed(label, "invalid expected JSON fixture")
  }
  match parsed {
    Json::Object(fields) =>
      match (fields.get("columns"), fields.get("rows")) {
        (Some(Json::Array(columns)), Some(Json::Array(rows))) => {
          if columns.length() != expected_columns.length() {
            return failed(label, "column count mismatch: " + data)
          }
          let indices : Array[Int32] = []
          for expected_name in expected_columns {
            let mut index = -1
            let mut count = 0
            for i = 0; i < columns.length(); i = i + 1 {
              match columns[i] {
                Json::String(actual_name) =>
                  if actual_name == expected_name {
                    index = i
                    count = count + 1
                  }
                _ =>
                  return failed(label, "column name must be a string: " + data)
              }
            }
            if count != 1 {
              return failed(
                label,
                "expected exactly one column named " +
                expected_name +
                ": " +
                data,
              )
            }
            indices.push(index)
          }
          let projected : Array[Json] = []
          for row in rows {
            match row {
              Json::Array(values) => {
                if values.length() != columns.length() {
                  return failed(
                    label,
                    "row width does not match columns: " + data,
                  )
                }
                let ordered : Array[Json] = []
                for index in indices {
                  ordered.push(values[index])
                }
                projected.push(Json::array(ordered))
              }
              _ => return failed(label, "row must be an array: " + data)
            }
          }
          let got = Json::array(projected).stringify()
          let want = expected_json.stringify()
          if got != want {
            return failed(
              label,
              "columns=" +
              Json::array(columns).stringify() +
              " projected rows=" +
              got +
              " expected=" +
              want,
            )
          }
          println("CASE_PASS " + label)
          true
        }
        _ => failed(label, "result missing columns or rows: " + data)
      }
    _ => failed(label, "result must be a JSON object")
  }
}

///|
/// Equivalent to the Go two-hop friend-of-friend test.
fn graph_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(db) => db
    Err(err) => return failed("graph.open", err.describe())
  }
  for
    statement in [
      "CREATE (:Person {name: 'alice'})", "CREATE (:Person {name: 'bob'})", "CREATE (:Person {name: 'carol'})",
      "MATCH (a:Person {name: 'alice'}), (b:Person {name: 'bob'}) CREATE (a)-[:KNOWS]->(b)",
      "MATCH (b:Person {name: 'bob'}), (c:Person {name: 'carol'}) CREATE (b)-[:KNOWS]->(c)",
    ] {
    if !cypher(db, "graph.setup", statement, "{}") {
      db.close()
      return false
    }
  }
  let ok = expect_rows(
    "graph.social_two_hops",
    db.query_raw(
      "MATCH (:Person {name: 'alice'})-[:KNOWS]->()-[:KNOWS]->(fof) RETURN fof.name AS name",
      "{}",
    ),
    "[[\"carol\"]]",
  )
  db.close()
  ok
}

///|
/// Small TPC-C-shaped order record; SQL DDL, inserts and deterministic reads.
fn sql_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(db) => db
    Err(err) => return failed("sql.open", err.describe())
  }
  if !sql(
      db, "sql.schema", "CREATE TABLE business_orders (id BIGINT PRIMARY KEY, amount BIGINT)",
      "[]",
    ) ||
    !sql(
      db, "sql.insert1", "INSERT INTO business_orders (id, amount) VALUES ($1, $2)",
      "[1,12]",
    ) ||
    !sql(
      db, "sql.insert2", "INSERT INTO business_orders (id, amount) VALUES ($1, $2)",
      "[2,34]",
    ) {
    db.close()
    return false
  }
  let ok = expect_named_rows(
    "sql.orders",
    db.query_sql_raw("SELECT id, amount FROM business_orders ORDER BY id", "[]"),
    ["id", "amount"],
    "[[1,12],[2,34]]",
  )
  db.close()
  ok
}

///|
/// Exactly computed L2 distance, not ANN index/search recall.
fn vector_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(db) => db
    Err(err) => return failed("vector.open", err.describe())
  }
  if !sql(
      db, "vector.schema", "CREATE TABLE business_vectors (id BIGINT PRIMARY KEY, embedding VECTOR(2))",
      "[]",
    ) ||
    !sql(
      db, "vector.insert", "INSERT INTO business_vectors (id, embedding) VALUES ($1, $2)",
      "[1,{\"$vector\":[1.0,-0.0]}]",
    ) {
    db.close()
    return false
  }
  let ok = expect_rows(
    "vector.exact_l2",
    db.query_sql_raw(
      "SELECT l2_distance(embedding, $1) AS distance FROM business_vectors", "[{\"$vector\":[1.0,-0.0]}]",
    ),
    "[[0.0]]",
  )
  db.close()
  ok
}

///|
/// Minimal persisted Posoco-shaped session: metadata and ordered messages.
/// Does not claim to implement the full SessionStore trait.
fn session_case() -> Bool {
  let path = "./tests/conformance-db"
  let db = match @hawdb.open(path) {
    Ok(db) => db
    Err(err) => return failed("session.open", err.describe())
  }
  // HawDB's bound mutation planner requires two independent MATCH
  // endpoints and undecorated CREATE references. Creating a message node
  // and attaching it are separate statements until we expose transactions;
  // this fixture checks persistence/order, not multi-statement atomicity.
  if !cypher(
      db, "session.create", "CREATE (:SuiteSession {id: $id, title: $title})", "{\"id\":\"s1\",\"title\":\"MoonBit Session\"}",
    ) ||
    !cypher(
      db, "session.user.create", "CREATE (:SuiteMessage {sid: $sid, idx: $idx, role: $role, body: $body})",
      "{\"sid\":\"s1\",\"idx\":0,\"role\":\"user\",\"body\":\"你好，MoonBit\"}",
    ) ||
    !cypher(
      db, "session.user.attach", "MATCH (s:SuiteSession {id: $sid}), (m:SuiteMessage {sid: $sid, idx: $idx}) CREATE (s)-[:HAS_MESSAGE]->(m)",
      "{\"sid\":\"s1\",\"idx\":0}",
    ) ||
    !cypher(
      db, "session.assistant.create", "CREATE (:SuiteMessage {sid: $sid, idx: $idx, role: $role, body: $body})",
      "{\"sid\":\"s1\",\"idx\":1,\"role\":\"assistant\",\"body\":\"HawDB 已保存\"}",
    ) ||
    !cypher(
      db, "session.assistant.attach", "MATCH (s:SuiteSession {id: $sid}), (m:SuiteMessage {sid: $sid, idx: $idx}) CREATE (s)-[:HAS_MESSAGE]->(m)",
      "{\"sid\":\"s1\",\"idx\":1}",
    ) {
    db.close()
    return false
  }
  db.close()
  let reopened = match @hawdb.open(path) {
    Ok(db) => db
    Err(err) => return failed("session.reopen", err.describe())
  }
  let ok = expect_named_rows(
    "session.ordered_messages_after_reopen",
    reopened.query_raw(
      "MATCH (s:SuiteSession {id: $sid})-[:HAS_MESSAGE]->(m:SuiteMessage) RETURN m.idx AS idx, m.role AS role, m.body AS body ORDER BY m.idx",
      "{\"sid\":\"s1\"}",
    ),
    ["idx", "role", "body"],
    "[[0,\"user\",\"你好，MoonBit\"],[1,\"assistant\",\"HawDB 已保存\"]]",
  )
  reopened.close()
  ok
}

///|
/// Malformed query must not poison handle, close must be idempotent.
fn error_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(db) => db
    Err(err) => return failed("error.open", err.describe())
  }
  if !cypher(db, "errors.setup", "CREATE (:RecoveryProbe {n: 1})", "{}") {
    db.close()
    return false
  }
  let typed = match db.query_raw("NOT VALID CYPHER AT ALL", "{}") {
    Err(err) => err.contains("kind") && err.contains("message")
    Ok(_) => false
  }
  if !typed {
    db.close()
    return failed("errors.typed_envelope", "invalid error reporting")
  }
  let ok = expect_named_rows(
    "errors.recover",
    db.query_raw("MATCH (n:RecoveryProbe) RETURN n.n AS answer", "{}"),
    ["answer"],
    "[[1]]",
  )
  db.close()
  db.close()
  let closed = match
    db.query_raw("MATCH (n:RecoveryProbe) RETURN n.n AS answer", "{}") {
    Err(_) => true
    Ok(_) => false
  }
  if !closed {
    return failed("errors.closed", "query after close succeeded")
  }
  ok
}

///|
/// A typed, real-engine contract. This uses ADT values, not handwritten JSON.
fn typed_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(db) => db
    Err(err) => return failed("typed.open", err.describe())
  }
  let max = 9223372036854775807L
  let min = -9223372036854775807L - 1L
  let p : Map[String, @hawdb.Value] = {
    "id": @hawdb.Value::Text("typed-one"),
    "hi": @hawdb.Value::Int(max),
    "lo": @hawdb.Value::Int(min),
    "body": @hawdb.Value::Text("MoonBit 中文 🤣"),
    "nested": @hawdb.Value::List([
      @hawdb.Value::Bool(true),
      @hawdb.Value::Null,
      @hawdb.Value::Map({ "k": @hawdb.Value::Text("v") }),
    ]),
  }
  let created = db.query(
    "CREATE (:TypedRecord {id: $id, hi: $hi, lo: $lo, body: $body, nested: $nested})",
    p,
  )
  match created {
    Err(err) => {
      db.close()
      return failed("typed.create", err.describe())
    }
    Ok(_) => ()
  }
  let selected = db.query(
    "MATCH (n:TypedRecord {id: $id}) RETURN n.hi AS hi, n.lo AS lo, n.body AS body, n.nested AS nested",
    { "id": @hawdb.Value::Text("typed-one") },
  )
  let ok = match selected {
    Err(err) => failed("typed.read", err.describe())
    Ok(result) =>
      if result.rows.length() != 1 {
        failed("typed.read", "row count mismatch")
      } else {
        match
          (
            result.get(0, "hi"),
            result.get(0, "lo"),
            result.get(0, "body"),
            result.get(0, "nested"),
          ) {
          (
            Some(@hawdb.Value::Int(hi)),
            Some(@hawdb.Value::Int(lo)),
            Some(@hawdb.Value::Text(body)),
            Some(@hawdb.Value::List(nested)),
          ) =>
            if hi != max ||
              lo != min ||
              body != "MoonBit 中文 🤣" ||
              nested.length() != 3 {
              failed("typed.read", "typed value mismatch")
            } else {
              println("CASE_PASS typed.cypher_int64_nested")
              true
            }
          _ => failed("typed.read", "incorrect ADT variants")
        }
      }
  }
  if !ok {
    db.close()
    return false
  }

  let sql_ok = match db.query_sql("SELECT 1", []) {
    Ok(result) =>
      if result.rows.length() == 1 {
        println("CASE_PASS typed.sql")
        true
      } else {
        failed("typed.sql", "expected one row")
      }
    Err(err) => failed("typed.sql", err.describe())
  }
  if !sql_ok {
    db.close()
    return false
  }

  let failed_query = match db.query("NOT A VALID CYPHER QUERY", {}) {
    Err(@hawdb.HawdbError::Engine(kind, _)) =>
      if kind == "parse" {
        println("CASE_PASS typed.error_kind")
        true
      } else {
        failed("typed.error_kind", "unexpected engine error category: " + kind)
      }
    Err(err) => failed("typed.error_kind", err.describe())
    Ok(_) => failed("typed.error_kind", "invalid query accepted")
  }
  db.close()
  failed_query
}

///|
/// Typed values must survive native traversal and result ownership,
/// including JSON-tagged binary, UUID and VECTOR values.
fn typed_value_roundtrip() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(db) => db
    Err(err) => return failed("typed.values.open", err.describe())
  }
  let p : Map[String, @hawdb.Value] = {
    "id": @hawdb.Value::Text("value-roundtrip"),
    "binary": @hawdb.Value::Binary(b"\x00\xff\x01\x7f"),
    "empty_binary": @hawdb.Value::Binary(b""),
    "uuid": @hawdb.Value::Uuid("550e8400-e29b-41d4-a716-446655440000"),
    "nested": @hawdb.Value::Map({
      "empty": @hawdb.Value::List([]),
      "nullable": @hawdb.Value::Null,
      "flag": @hawdb.Value::Bool(true),
      "child": @hawdb.Value::List([
        @hawdb.Value::Int(-42L),
        @hawdb.Value::Text("💾数据库"),
      ]),
    }),
  }
  let created = db.query(
    "CREATE (:ValueRoundtrip {id: $id, binary: $binary, empty_binary: $empty_binary, uuid: $uuid, nested: $nested})",
    p,
  )
  match created {
    Err(err) => {
      db.close()
      return failed("typed.values.create", err.describe())
    }
    Ok(_) => ()
  }
  let retrieved = db.query(
    "MATCH (n:ValueRoundtrip {id: $id}) RETURN n.binary AS binary, n.empty_binary AS empty_binary, n.uuid AS uuid, n.nested AS nested",
    { "id": @hawdb.Value::Text("value-roundtrip") },
  )
  let passed = match retrieved {
    Err(err) => failed("typed.values.read", err.describe())
    Ok(result) =>
      match
        (
          result.get(0, "binary"),
          result.get(0, "empty_binary"),
          result.get(0, "uuid"),
          result.get(0, "nested"),
        ) {
        (
          Some(@hawdb.Value::Binary(binary)),
          Some(@hawdb.Value::Binary(empty)),
          Some(@hawdb.Value::Uuid(uuid)),
          Some(@hawdb.Value::Map(nested)),
        ) =>
          if binary.length() == 4 &&
            binary[0] == 0x00 &&
            binary[1] == 0xff &&
            binary[2] == 0x01 &&
            binary[3] == 0x7f &&
            empty.length() == 0 &&
            uuid == "550e8400-e29b-41d4-a716-446655440000" {
            match
              (
                nested.get("nullable"),
                nested.get("flag"),
                nested.get("child"),
                nested.get("empty"),
              ) {
              (
                Some(@hawdb.Value::Null),
                Some(@hawdb.Value::Bool(true)),
                Some(@hawdb.Value::List(child)),
                Some(@hawdb.Value::List(empty_list)),
              ) =>
                if child.length() == 2 && empty_list.length() == 0 {
                  println("CASE_PASS typed.binary_uuid_nested")
                  true
                } else {
                  failed(
                    "typed.binary_uuid_nested", "incorrect nested value lengths",
                  )
                }
              _ =>
                failed("typed.binary_uuid_nested", "incorrect nested ADT shape")
            }
          } else {
            failed("typed.binary_uuid_nested", "wrong binary bytes or UUID")
          }
        _ => failed("typed.binary_uuid_nested", "incorrect result variants")
      }
  }
  // Materialized rows must remain readable after closing the connection.
  db.close()
  passed
}

///|
/// Typed SQL vector parameter -> engine -> numeric distance -> typed result.
fn typed_vector_roundtrip() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(db) => db
    Err(err) => return failed("typed.vector.open", err.describe())
  }
  match
    db.query_sql(
      "CREATE TABLE typed_vectors (id BIGINT PRIMARY KEY, embedding VECTOR(2))",
      [],
    ) {
    Err(err) => {
      db.close()
      return failed("typed.vector.schema", err.describe())
    }
    Ok(_) => ()
  }
  match
    db.query_sql("INSERT INTO typed_vectors (id, embedding) VALUES ($1, $2)", [
      @hawdb.Value::Int(1L),
      @hawdb.Value::Vector([1.0, -0.0]),
    ]) {
    Err(err) => {
      db.close()
      return failed("typed.vector.insert", err.describe())
    }
    Ok(_) => ()
  }
  let data = db.query_sql(
    "SELECT embedding, l2_distance(embedding, $1) AS distance FROM typed_vectors",
    [@hawdb.Value::Vector([1.0, -0.0])],
  )
  let ok = match data {
    Err(err) => failed("typed.vector.read", err.describe())
    Ok(result) =>
      match (result.get(0, "embedding"), result.get(0, "distance")) {
        (Some(@hawdb.Value::Vector(coords)), Some(@hawdb.Value::Float(distance))
        ) =>
          if coords.length() == 2 &&
            coords[0] == 1.0 &&
            coords[1] == 0.0 &&
            distance == 0.0 {
            println("CASE_PASS typed.vector_roundtrip")
            true
          } else {
            failed(
              "typed.vector_roundtrip", "vector coordinates or distance differ",
            )
          }
        _ => failed("typed.vector_roundtrip", "wrong result ADT")
      }
  }
  db.close()
  ok
}

///|
/// NaN and infinities survive the transport instead of becoming NULL.
fn typed_non_finite_roundtrip() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(db) => db
    Err(err) => return failed("typed.non_finite.open", err.describe())
  }
  let data = db.query(
    "UNWIND [1] AS row RETURN $nan AS nan, $inf AS inf, $neg AS neg",
    {
      "nan": @hawdb.Value::Float(@double.not_a_number),
      "inf": @hawdb.Value::Float(@double.infinity),
      "neg": @hawdb.Value::Float(-@double.infinity),
    },
  )
  let ok = match data {
    Err(err) => failed("typed.non_finite.read", err.describe())
    Ok(result) =>
      match (result.get(0, "nan"), result.get(0, "inf"), result.get(0, "neg")) {
        (
          Some(@hawdb.Value::Float(nan)),
          Some(@hawdb.Value::Float(inf)),
          Some(@hawdb.Value::Float(neg)),
        ) =>
          if nan != nan && inf == @double.infinity && neg == -@double.infinity {
            println("CASE_PASS typed.non_finite_roundtrip")
            true
          } else {
            failed("typed.non_finite_roundtrip", "non-finite floats differ")
          }
        _ => failed("typed.non_finite_roundtrip", "wrong result ADT")
      }
  }
  db.close()
  ok
}

///|
/// Native temporal values keep their kind and ISO 8601 text, and a plain
/// map whose only key is a temporal tag stays a map.
fn typed_temporal_roundtrip() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(db) => db
    Err(err) => return failed("typed.temporal.open", err.describe())
  }
  let p : Map[String, @hawdb.Value] = {
    "id": @hawdb.Value::Text("temporal-roundtrip"),
    "day": @hawdb.Value::Temporal("date", "2026-10-30"),
    "span": @hawdb.Value::Temporal("duration", "P1M2DT3.5S"),
    "plain": @hawdb.Value::Map({ "$date": @hawdb.Value::Text("not-a-date") }),
  }
  match
    db.query("CREATE (:TemporalRoundtrip {id: $id, day: $day, span: $span})", p) {
    Err(err) => {
      db.close()
      return failed("typed.temporal.create", err.describe())
    }
    Ok(_) => ()
  }
  let data = db.query(
    "MATCH (n:TemporalRoundtrip {id: $id}) RETURN n.day AS day, n.span AS span, $plain AS plain",
    p,
  )
  let ok = match data {
    Err(err) => failed("typed.temporal.read", err.describe())
    Ok(result) =>
      match
        (result.get(0, "day"), result.get(0, "span"), result.get(0, "plain")) {
        (
          Some(@hawdb.Value::Temporal(day_kind, day)),
          Some(@hawdb.Value::Temporal(span_kind, span)),
          Some(@hawdb.Value::Map(plain)),
        ) =>
          if day_kind == "date" &&
            day == "2026-10-30" &&
            span_kind == "duration" &&
            span == "P1M2DT3.5S" &&
            plain.length() == 1 {
            println("CASE_PASS typed.temporal_roundtrip")
            true
          } else {
            failed("typed.temporal_roundtrip", "temporal kind or text differs")
          }
        _ => failed("typed.temporal_roundtrip", "wrong result ADT")
      }
  }
  db.close()
  ok
}

///|
/// Invalid typed vector and closed-handle diagnostics are explicit.
fn typed_rejections() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(db) => db
    Err(err) => return failed("typed.reject.open", err.describe())
  }
  let rejected = match
    db.query("CREATE (:Reject {embedding: $v})", {
      "v": @hawdb.Value::Vector([]),
    }) {
    Err(@hawdb.HawdbError::Codec(_)) => true
    Err(err) =>
      return failed("typed.invalid_vector", "wrong error: " + err.describe())
    Ok(_) => return failed("typed.invalid_vector", "empty vector accepted")
  }
  if rejected {
    println("CASE_PASS typed.invalid_vector")
  }
  db.close()
  let closed = match db.query("MATCH (n:Reject) RETURN n.embedding AS v", {}) {
    Err(@hawdb.HawdbError::Closed) => true
    Err(err) => return failed("typed.closed", "wrong error: " + err.describe())
    Ok(_) => return failed("typed.closed", "query after close was accepted")
  }
  if closed {
    println("CASE_PASS typed.closed")
  }
  rejected && closed
}

///|
fn transaction_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(err) => return failed("transaction.open", err.describe())
  }
  let tx = match db.begin() {
    Ok(v) => v
    Err(err) => return failed("transaction.begin", err.describe())
  }
  for id in [1L, 2L] {
    match
      tx.query("CREATE (:TxItem {id: $id})", { "id": @hawdb.Value::Int(id) }) {
      Ok(_) => ()
      Err(err) => return failed("transaction.write", err.describe())
    }
  }
  // Parent autocommit must be blocked during a write transaction.
  let blocked = match db.query("MATCH (n:TxItem) RETURN n.id AS id", {}) {
    Err(_) => true
    Ok(_) => false
  }
  if !blocked {
    return failed("transaction.autocommit", "parent query was allowed")
  }
  match tx.commit() {
    Ok(_) => ()
    Err(err) => return failed("transaction.commit", err.describe())
  }
  let values = match
    db.query("MATCH (n:TxItem) RETURN n.id AS id ORDER BY n.id", {}) {
    Ok(v) => v
    Err(err) => return failed("transaction.select", err.describe())
  }
  if values.rows.length() != 2 {
    return failed("transaction.commit", "both writes not visible")
  }
  let rollback = match db.begin() {
    Ok(v) => v
    Err(err) => return failed("transaction.rollback.begin", err.describe())
  }
  match rollback.query("CREATE (:TxItem {id: 3})", {}) {
    Ok(_) => ()
    Err(err) => return failed("transaction.rollback.write", err.describe())
  }
  match rollback.rollback() {
    Ok(_) => ()
    Err(err) => return failed("transaction.rollback", err.describe())
  }
  let remaining = match db.query("MATCH (n:TxItem) RETURN n.id AS id", {}) {
    Ok(v) => v
    Err(err) => return failed("transaction.rollback.query", err.describe())
  }
  if remaining.rows.length() != 2 {
    return failed("transaction.rollback", "rolled-back node still present")
  }
  println("CASE_PASS transaction.commit_rollback")
  let snapshot = match db.begin_read() {
    Ok(v) => v
    Err(err) => return failed("read_snapshot.begin", err.describe())
  }
  match db.query("CREATE (:TxItem {id: 4})", {}) {
    Ok(_) => ()
    Err(err) => return failed("read_snapshot.external_write", err.describe())
  }
  let old = match snapshot.query("MATCH (n:TxItem) RETURN n.id AS id", {}) {
    Ok(v) => v
    Err(err) => return failed("read_snapshot.query", err.describe())
  }
  if old.rows.length() != 2 {
    return failed("read_snapshot.stability", "read snapshot saw later write")
  }
  let denied = match snapshot.query("CREATE (:TxItem {id: 5})", {}) {
    Err(_) => true
    Ok(_) => false
  }
  if !denied {
    return failed("read_snapshot.write", "read scope permitted write")
  }
  snapshot.close()
  snapshot.close()
  db.close()
  println("CASE_PASS transaction.snapshot_read_only")
  true
}

///|
/// A read-only file-backed connection must reject mutations while retaining
/// the real persisted session data, not just an in-memory mock.
fn readonly_case() -> Bool {
  // A read-only open must use strict replay without mutating WAL or
  // requiring a prior writable repair/checkpoint operation.
  let db = match @hawdb.open_read_only("./tests/conformance-db") {
    Ok(v) => v
    Err(e) => return failed("readonly.open", e.describe())
  }
  let result = match
    db.query("MATCH (s:SuiteSession {id: $id}) RETURN s.title AS title", {
      "id": @hawdb.Value::Text("s1"),
    }) {
    Ok(v) => v
    Err(e) => return failed("readonly.query", e.describe())
  }
  let found = match result.get(0, "title") {
    Some(@hawdb.Value::Text(title)) => title == "MoonBit Session"
    _ => false
  }
  if !found {
    db.close()
    return failed("readonly.data", "read-only connection lost stored session")
  }
  let blocked = match db.query("CREATE (:ReadonlyViolation {id: 1})", {}) {
    Ok(_) => false
    Err(e) => e.is_read_only()
  }
  let err_json = db.last_error_json()
  db.close()
  if blocked && err_json.contains("\"kind\":\"read_only\"") {
    println("CASE_PASS readonly.reopen_write_refusal")
    true
  } else {
    failed(
      "readonly.refusal",
      "read-only database did not return typed read_only error: " + err_json,
    )
  }
}

///|
/// A second write transaction must be rejected, and abandoning an open
/// transaction must release the parent without committing its writes.
fn transaction_boundary_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("transaction.boundary.open", e.describe())
  }
  let tx = match db.begin() {
    Ok(v) => v
    Err(e) => return failed("transaction.boundary.begin", e.describe())
  }
  let nested = match db.begin() {
    Ok(other) => {
      other.close()
      false
    }
    Err(_) => true
  }
  if !nested {
    tx.close()
    db.close()
    return failed("transaction.nested", "nested transaction was allowed")
  }
  match tx.query("CREATE (:Abandoned {id: 77})", {}) {
    Ok(_) => ()
    Err(e) => return failed("transaction.abandoned.write", e.describe())
  }
  tx.close()
  tx.close()
  let result = match db.query("MATCH (n:Abandoned) RETURN n.id AS id", {}) {
    Ok(v) => v
    Err(e) => return failed("transaction.abandoned.query", e.describe())
  }
  if result.rows.length() != 0 {
    db.close()
    return failed("transaction.abandoned", "an uncommitted write was published")
  }
  db.close()
  println("CASE_PASS transaction.nested_and_abandoned")
  true
}

///|
/// A callback-scoped transaction is part of MoonBit's idiomatic API: Ok
/// commits, Err rolls back, without requiring the caller to remember close.
fn scoped_transaction_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("scoped.open", e.describe())
  }
  let committed : Result[String, @hawdb.HawdbError] = db.with_transaction(fn(
    tx,
  ) {
    match tx.query("CREATE (:Scoped {id: 1})", {}) {
      Ok(_) => Ok("done")
      Err(e) => Err(e)
    }
  })
  match committed {
    Ok("done") => ()
    Ok(_) => return failed("scoped.commit", "unexpected return value")
    Err(e) => return failed("scoped.commit", e.describe())
  }
  let aborted : Result[String, @hawdb.HawdbError] = db.with_transaction(fn(tx) {
    match tx.query("CREATE (:Scoped {id: 2})", {}) {
      Ok(_) => Err(@hawdb.HawdbError::Codec("intentional callback failure"))
      Err(e) => Err(e)
    }
  })
  match aborted {
    Err(@hawdb.HawdbError::Codec("intentional callback failure")) => ()
    _ => return failed("scoped.rollback", "callback error did not propagate")
  }
  let count : Result[Int32, @hawdb.HawdbError] = db.with_read_transaction(fn(
    read,
  ) {
    match read.query("MATCH (n:Scoped) RETURN n.id AS id", {}) {
      Ok(output) => Ok(output.rows.length())
      Err(e) => Err(e)
    }
  })
  let success = match count {
    Ok(1) => true
    Ok(_) => failed("scoped.atomicity", "callback failure published a write")
    Err(e) => failed("scoped.read", e.describe())
  }
  db.close()
  if success {
    println("CASE_PASS transaction.scoped_callbacks")
  }
  success
}

///|
/// SQL operations must share the same engine transaction as Cypher.
fn transaction_sql_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("transaction.sql.open", e.describe())
  }
  match db.query_sql("CREATE TABLE tx_sql (id BIGINT PRIMARY KEY)", []) {
    Err(e) => return failed("transaction.sql.schema", e.describe())
    Ok(_) => ()
  }
  let tx = match db.begin() {
    Ok(v) => v
    Err(e) => return failed("transaction.sql.begin", e.describe())
  }
  for id in [1L, 2L] {
    match
      tx.query_sql("INSERT INTO tx_sql (id) VALUES ($1)", [
        @hawdb.Value::Int(id),
      ]) {
      Err(e) => return failed("transaction.sql.insert", e.describe())
      Ok(_) => ()
    }
  }
  match tx.commit() {
    Err(e) => return failed("transaction.sql.commit", e.describe())
    Ok(_) => ()
  }
  let result = match db.query_sql("SELECT id FROM tx_sql ORDER BY id", []) {
    Ok(v) => v
    Err(e) => return failed("transaction.sql.read", e.describe())
  }
  db.close()
  if result.rows.length() == 2 {
    println("CASE_PASS transaction.sql_batch_commit")
    true
  } else {
    failed("transaction.sql_batch_commit", "committed rows missing")
  }
}

///|
/// Match Python's strict nested parameter rejection (64 levels), rejecting
/// excess depth in MoonBit before touching the embedded engine.
fn nested_depth_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("typed.depth.open", e.describe())
  }
  let mut deep = @hawdb.Value::Null
  for i = 0; i < 70; i = i + 1 {
    deep = @hawdb.Value::List([deep])
  }
  let answer = db.query("CREATE (:Deep {nested: $v})", { "v": deep })
  let rejected = match answer {
    Err(@hawdb.HawdbError::Codec(message)) => message.contains("64")
    _ => false
  }
  // A nested Map must consume the same depth budget as a nested List.
  // Previously Map entries restarted depth at zero, bypassing the limit.
  let mut map_deep = @hawdb.Value::Null
  for i = 0; i < 70; i = i + 1 {
    map_deep = @hawdb.Value::Map({ "child": map_deep })
  }
  let map_answer = db.query("CREATE (:DeepMap {nested: $v})", { "v": map_deep })
  let map_rejected = match map_answer {
    Err(@hawdb.HawdbError::Codec(message)) => message.contains("64")
    _ => false
  }
  if !map_rejected {
    db.close()
    return failed(
      "typed.map_max_nesting", "over-deep maps bypassed codec depth limit",
    )
  }
  db.close()
  println("CASE_PASS typed.map_max_nesting")
  if rejected {
    println("CASE_PASS typed.max_nesting")
    true
  } else {
    failed(
      "typed.max_nesting", "over-deep parameters were not rejected by codec",
    )
  }
}

///|
/// A singleton map with a reserved ABI tag must survive a roundtrip as a
/// Map, not turn into Uuid/Binary/Vector (nor lose a literal "$map" key).
fn typed_marker_map_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("typed.marker_map.open", e.describe())
  }
  let params : Map[String, @hawdb.Value] = {
    "id": @hawdb.Value::Text("marker-map"),
    "uuid_map": @hawdb.Value::Map({
      "$uuid": @hawdb.Value::Text("ordinary-text"),
    }),
    "binary_map": @hawdb.Value::Map({
      "$binary": @hawdb.Value::Text("not-base64"),
    }),
    "vector_map": @hawdb.Value::Map({
      "$vector": @hawdb.Value::Text("not-a-vector"),
    }),
    "escape_map": @hawdb.Value::Map({
      "$map": @hawdb.Value::Text("literal-key"),
    }),
  }
  match
    db.query(
      "CREATE (:MarkerMap {id: $id, uuid_map: $uuid_map, binary_map: $binary_map, vector_map: $vector_map, escape_map: $escape_map})",
      params,
    ) {
    Err(e) => {
      db.close()
      return failed("typed.marker_map.create", e.describe())
    }
    Ok(_) => ()
  }
  let rows = db.query(
    "MATCH (n:MarkerMap {id: $id}) RETURN n.uuid_map AS a, n.binary_map AS b, n.vector_map AS c, n.escape_map AS d",
    { "id": @hawdb.Value::Text("marker-map") },
  )
  let ok = match rows {
    Err(e) => failed("typed.marker_map.read", e.describe())
    Ok(result) =>
      match
        (
          result.get(0, "a"),
          result.get(0, "b"),
          result.get(0, "c"),
          result.get(0, "d"),
        ) {
        (
          Some(@hawdb.Value::Map(a)),
          Some(@hawdb.Value::Map(b)),
          Some(@hawdb.Value::Map(c)),
          Some(@hawdb.Value::Map(d)),
        ) =>
          match
            (a.get("$uuid"), b.get("$binary"), c.get("$vector"), d.get("$map")) {
            (
              Some(@hawdb.Value::Text("ordinary-text")),
              Some(@hawdb.Value::Text("not-base64")),
              Some(@hawdb.Value::Text("not-a-vector")),
              Some(@hawdb.Value::Text("literal-key")),
            ) => true
            _ => failed("typed.marker_map", "escaped map value changed")
          }
        _ => failed("typed.marker_map", "singleton map decoded as tagged value")
      }
  }
  db.close()
  if ok {
    println("CASE_PASS typed.marker_map")
  }
  ok
}

///|
/// Finite Double coordinates can still overflow HawDB's f32 vector storage.
fn typed_vector_range_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("typed.vector_range.open", e.describe())
  }
  let invalid = db.query_sql("SELECT 1", [@hawdb.Value::Vector([1.0e100])])
  let rejected = match invalid {
    Err(@hawdb.HawdbError::Engine(kind, _)) => kind == "invalid_argument"
    _ => false
  }
  db.close()
  if rejected {
    println("CASE_PASS typed.vector_range")
    true
  } else {
    failed("typed.vector_range", "f32-overflow coordinate was accepted")
  }
}

///|
/// A parent close invalidates a transaction without freeing its engine
/// before rollback or read snapshot cleanup.
fn parent_close_transaction_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("transaction.parent_close.open", e.describe())
  }
  let tx = match db.begin() {
    Ok(v) => v
    Err(e) => {
      db.close()
      return failed("transaction.parent_close.begin", e.describe())
    }
  }
  match tx.query("CREATE (:ParentClose {id: 1})", {}) {
    Ok(_) => ()
    Err(e) => {
      tx.close()
      db.close()
      return failed("transaction.parent_close.write", e.describe())
    }
  }
  db.close()
  if tx.is_open() {
    tx.close()
    return failed(
      "transaction.parent_close.write", "write transaction remained open",
    )
  }
  match tx.query("CREATE (:ParentClose {id: 2})", {}) {
    Err(@hawdb.HawdbError::Closed) => ()
    _ => {
      tx.close()
      return failed(
        "transaction.parent_close.write", "query after parent close was not Closed",
      )
    }
  }
  match tx.commit() {
    Err(@hawdb.HawdbError::Closed) => ()
    _ => {
      tx.close()
      return failed(
        "transaction.parent_close.write", "commit after parent close was not Closed",
      )
    }
  }
  tx.close()
  tx.close()
  println("CASE_PASS transaction.parent_close_write")

  let reader_db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("transaction.parent_close.read_open", e.describe())
  }
  let read = match reader_db.begin_read() {
    Ok(v) => v
    Err(e) => {
      reader_db.close()
      return failed("transaction.parent_close.read_begin", e.describe())
    }
  }
  reader_db.close()
  if read.is_open() {
    read.close()
    return failed("transaction.parent_close.read", "read scope remained open")
  }
  match read.query_sql("SELECT 1", []) {
    Err(@hawdb.HawdbError::Closed) => ()
    _ => {
      read.close()
      return failed(
        "transaction.parent_close.read", "read after parent close was not Closed",
      )
    }
  }
  read.close()
  read.close()
  println("CASE_PASS transaction.parent_close_read")
  true
}

///|
/// Public typed API: missing columns must not be confused with database NULL,
/// and the raise adapters must report the same structured error variants.
fn api_error_contract_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("api.error.open", e.describe())
  }
  let null_case = match db.query_sql("SELECT NULL AS present", []) {
    Ok(result) =>
      match
        (
          result.get(0, "present"),
          result.get(0, "missing"),
          result.get(10, "present"),
        ) {
        (Some(@hawdb.Value::Null), None, None) => true
        _ => false
      }
    Err(_) => false
  }
  if !null_case {
    db.close()
    return failed(
      "api.null_absent", "NULL, missing column, or missing row semantics changed",
    )
  }
  println("CASE_PASS api.null_absent")

  let cypher_error : Result[@hawdb.QueryResult, @hawdb.HawdbError] = Ok(
    db.query_or_raise("NOT A VALID CYPHER QUERY", {}),
  ) catch {
    error => Err(error)
  }
  match cypher_error {
    Err(@hawdb.HawdbError::Engine("parse", _)) => ()
    _ => {
      db.close()
      return failed("api.raise_cypher", "raise adapter changed engine error")
    }
  }
  let sql_error : Result[@hawdb.QueryResult, @hawdb.HawdbError] = Ok(
    db.query_sql_or_raise("NOT A VALID SQL QUERY", []),
  ) catch {
    error => Err(error)
  }
  match sql_error {
    Err(@hawdb.HawdbError::Engine(_, _)) => ()
    _ => {
      db.close()
      return failed(
        "api.raise_sql", "SQL raise adapter lost structured engine error",
      )
    }
  }
  println("CASE_PASS api.raise_bridge")

  db.close()
  let deep = @hawdb.Value::Vector([])
  match db.query("CREATE (:Never {v: $v})", { "v": deep }) {
    Err(@hawdb.HawdbError::Closed) => ()
    _ =>
      return failed(
        "api.closed_precedence", "closed database must be checked before encoding",
      )
  }
  println("CASE_PASS api.closed_precedence")
  true
}

///|
/// Calling code may finish a scope manually; the deferred cleanup must be
/// idempotent and a later transaction on the same database must still work.
fn scoped_cleanup_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("transaction.cleanup.open", e.describe())
  }
  let first : Result[String, @hawdb.HawdbError] = db.with_transaction(fn(tx) {
    match tx.query("CREATE (:ScopedCleanup {id: 1})", {}) {
      Err(e) => Err(e)
      Ok(_) => {
        tx.close()
        Ok("closed")
      }
    }
  })
  match first {
    Err(@hawdb.HawdbError::Closed) => ()
    _ => {
      db.close()
      return failed(
        "transaction.cleanup.closed_scope", "commit after scope close was allowed",
      )
    }
  }
  let after = match db.query("MATCH (n:ScopedCleanup) RETURN n.id AS id", {}) {
    Ok(rows) => rows.rows.length() == 0
    Err(_) => false
  }
  if !after {
    db.close()
    return failed(
      "transaction.cleanup.rollback", "abandoned writes escaped cleanup",
    )
  }
  let committed : Result[String, @hawdb.HawdbError] = db.with_transaction(fn(
    tx,
  ) {
    match tx.query("CREATE (:ScopedCleanup {id: 2})", {}) {
      Ok(_) => Ok("ok")
      Err(e) => Err(e)
    }
  })
  match committed {
    Ok("ok") => ()
    _ => {
      db.close()
      return failed(
        "transaction.cleanup.reuse", "subsequent transaction failed",
      )
    }
  }
  let read : Result[Int32, @hawdb.HawdbError] = db.with_read_transaction(fn(
    tx,
  ) {
    match tx.query("MATCH (n:ScopedCleanup) RETURN n.id AS id", {}) {
      Ok(result) => {
        tx.close()
        Ok(result.rows.length())
      }
      Err(e) => Err(e)
    }
  })
  db.close()
  match read {
    Ok(1) => {
      println("CASE_PASS transaction.scoped_cleanup")
      true
    }
    _ =>
      failed(
        "transaction.scoped_cleanup", "read-scope cleanup was not idempotent",
      )
  }
}

///|
/// Repeated open/close and abandoned transactions must release engine state
/// without leaking visible writes or breaking the next open.
fn lifecycle_stress_case() -> Bool {
  for i = 0; i < 80; i = i + 1 {
    let db = match @hawdb.open_in_memory() {
      Ok(db) => db
      Err(e) => return failed("lifecycle.stress.open", e.describe())
    }
    let tx = match db.begin() {
      Ok(v) => v
      Err(e) => return failed("lifecycle.stress.begin", e.describe())
    }
    match tx.query("CREATE (:Transient {id: 1})", {}) {
      Ok(_) => ()
      Err(e) => return failed("lifecycle.stress.write", e.describe())
    }
    if i % 2 == 0 {
      db.close()
      tx.close()
    } else {
      tx.close()
      db.close()
    }
    tx.close()
    db.close()
  }
  println("CASE_PASS lifecycle.repeated_open_close")
  true
}

///|
fn typed_decimal_roundtrip() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("typed.decimal.open", e.describe())
  }
  let text = "9007199254740993.0100"
  let exact = match
    db.query_sql("SELECT $1 AS amount", [@hawdb.Value::Decimal(text)]) {
    Ok(result) =>
      match result.get(0, "amount") {
        Some(@hawdb.Value::Decimal(value)) => value == text
        _ => false
      }
    Err(_) => false
  }
  let escaped = match
    db.query("UNWIND [1] AS row RETURN $plain AS plain", {
      "plain": @hawdb.Value::Map({ "$decimal": @hawdb.Value::Text("ordinary") }),
    }) {
    Ok(result) =>
      match result.get(0, "plain") {
        Some(@hawdb.Value::Map(values)) =>
          match values.get("$decimal") {
            Some(@hawdb.Value::Text("ordinary")) => true
            _ => false
          }
        _ => false
      }
    Err(_) => false
  }
  let refused = match
    db.query_sql("SELECT $1 AS amount", [@hawdb.Value::Decimal("NaN")]) {
    Err(_) => true
    Ok(_) => false
  }
  db.close()
  if exact && escaped && refused {
    println("CASE_PASS typed.decimal")
    true
  } else {
    failed(
      "typed.decimal", "precision, scale, marker-map identity or invalid value refusal changed",
    )
  }
}

///|
fn format_and_probe_case() -> Bool {
  let fmt = @hawdb.format_version()
  let dump_fmt = @hawdb.dump_format_version()
  if fmt < 10U || dump_fmt < 1U {
    return failed(
      "meta.format_versions",
      "unexpected versions: format=" +
      fmt.to_string() +
      " dump=" +
      dump_fmt.to_string(),
    )
  }
  match @hawdb.probe_storage("./tests/conformance-missing-dir") {
    Ok(probe) =>
      if probe.layout != @hawdb.StorageLayout::Missing ||
        probe.compatibility != @hawdb.StorageCompatibility::Current {
        return failed("probe.missing", "unexpected probe for missing path")
      }
    Err(err) => return failed("probe.missing", err.describe())
  }
  match @hawdb.probe_storage("./tests/conformance-db") {
    Ok(probe) =>
      if probe.layout != @hawdb.StorageLayout::BranchProject ||
        probe.compatibility != @hawdb.StorageCompatibility::Current ||
        probe.branches.length() == 0 {
        return failed("probe.existing", "unexpected probe for conformance-db")
      }
    Err(err) => return failed("probe.existing", err.describe())
  }
  println("CASE_PASS meta.format_and_probe")
  true
}

///|
fn counters_and_affected_rows_case() -> Bool {
  // Downstream callers constructing or destructuring QueryResult with the
  // legacy `{ columns, rows }` shape must continue to compile unchanged.
  let legacy : @hawdb.QueryResult = {
    columns: ["k"],
    rows: [[@hawdb.Value::Text("v")]],
  }
  let { columns: legacy_cols, rows: legacy_rows, } = legacy
  let legacy_ok = if legacy_cols.length() == 1 && legacy_rows.length() == 1 {
    match legacy.get(0, "k") {
      Some(@hawdb.Value::Text("v")) => true
      _ => false
    }
  } else {
    false
  }
  if !legacy_ok {
    return failed("counters.legacy_query_result", "legacy QueryResult mismatch")
  }
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("counters.open", e.describe())
  }
  let created = match
    db.execute("CREATE (:CounterNode {name: $name})", {
      "name": @hawdb.Value::Text("alpha"),
    }) {
    Ok(v) => v
    Err(e) => {
      db.close()
      return failed("counters.cypher", e.describe())
    }
  }
  if created.counters.nodes_created != 1UL ||
    created.counters.properties_set != 1UL ||
    !created.counters.contains_updates() {
    db.close()
    return failed(
      "counters.cypher", "expected nodes_created=1 properties_set=1",
    )
  }
  let read = match
    db.execute("MATCH (n:CounterNode) RETURN n.name AS name", {}) {
    Ok(v) => v
    Err(e) => {
      db.close()
      return failed("counters.read", e.describe())
    }
  }
  let read_val_ok = match read.get(0, "name") {
    Some(@hawdb.Value::Text("alpha")) => true
    _ => false
  }
  if read.counters.contains_updates() ||
    read.row_count() != 1 ||
    read.is_empty() ||
    read.column_index("name") != Some(0) ||
    read.column_index("missing") != None ||
    read.result.row_count() != 1 ||
    !read_val_ok {
    db.close()
    return failed("counters.read", "read counters or result helpers mismatch")
  }
  match
    db.query_sql("CREATE TABLE aff_items (id BIGINT PRIMARY KEY, val TEXT)", []) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("affected.schema", e.describe())
    }
  }
  let ins = match
    db.execute_sql("INSERT INTO aff_items (id, val) VALUES ($1, $2)", [
      @hawdb.Value::Int(1L),
      @hawdb.Value::Text("one"),
    ]) {
    Ok(v) => v
    Err(e) => {
      db.close()
      return failed("affected.insert", e.describe())
    }
  }
  if ins.affected_rows != Some(1L) {
    db.close()
    return failed("affected.insert", "expected affected_rows=Some(1)")
  }
  let upd = match
    db.execute_sql("UPDATE aff_items SET val = $1 WHERE id = $2", [
      @hawdb.Value::Text("updated"),
      @hawdb.Value::Int(1L),
    ]) {
    Ok(v) => v
    Err(e) => {
      db.close()
      return failed("affected.update", e.describe())
    }
  }
  if upd.affected_rows != Some(1L) {
    db.close()
    return failed("affected.update", "expected affected_rows=Some(1)")
  }
  let tx_ok = match
    db.with_transaction(fn(tx) {
      let r = tx.execute_sql_or_raise(
        "INSERT INTO aff_items (id, val) VALUES ($1, $2)",
        [@hawdb.Value::Int(2L), @hawdb.Value::Text("two")],
      ) catch {
        err => return Err(err)
      }
      Ok(r.affected_rows)
    }) {
    Ok(Some(1L)) => true
    _ => false
  }
  if !tx_ok {
    db.close()
    return failed(
      "affected.tx", "expected affected_rows=Some(1) inside transaction",
    )
  }
  let tx = match db.begin() {
    Ok(v) => v
    Err(e) => {
      db.close()
      return failed("counters.tx.begin", e.describe())
    }
  }
  let tx_created = match
    tx.execute("CREATE (:CounterNode {name: $name})", {
      "name": @hawdb.Value::Text("beta"),
    }) {
    Ok(v) => v
    Err(e) => {
      tx.close()
      db.close()
      return failed("counters.tx.write", e.describe())
    }
  }
  if !tx_created.counters.contains_updates() ||
    tx_created.counters.nodes_created != 1UL ||
    tx_created.counters.properties_set != 1UL {
    tx.close()
    db.close()
    return failed(
      "counters.tx.write", "expected tx nodes_created=1 properties_set=1",
    )
  }
  let committed = match tx.commit_execution() {
    Ok(v) => v
    Err(e) => {
      db.close()
      return failed("counters.tx.commit", e.describe())
    }
  }
  let tx_visible = match
    db.query("MATCH (n:CounterNode {name: $name}) RETURN n.name AS name", {
      "name": @hawdb.Value::Text("beta"),
    }) {
    Ok(r) => r.row_count() == 1
    Err(_) => false
  }
  db.close()
  if committed.affected_rows != None ||
    committed.row_count() != committed.result.row_count() ||
    !tx_visible {
    return failed(
      "counters.tx.commit", "unexpected commit_execution metadata or visibility",
    )
  }
  println("CASE_PASS counters.and_affected_rows")
  true
}

///|
fn execute_many_case() -> Bool {
  let db = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("batch.open", e.describe())
  }
  match
    db.query_sql("CREATE TABLE batch_t (id BIGINT PRIMARY KEY, name TEXT)", []) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("batch.schema", e.describe())
    }
  }
  match
    db.execute_many_sql("INSERT INTO batch_t (id, name) VALUES ($1, $2)", [
      [@hawdb.Value::Int(1L), @hawdb.Value::Text("a")],
      [@hawdb.Value::Int(2L), @hawdb.Value::Text("b")],
      [@hawdb.Value::Int(3L), @hawdb.Value::Text("c")],
    ]) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("batch.sql", e.describe())
    }
  }
  match
    db.execute_many("CREATE (:BatchNode {id: $id})", [
      { "id": @hawdb.Value::Int(10L) },
      { "id": @hawdb.Value::Int(20L) },
    ]) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("batch.cypher", e.describe())
    }
  }
  // Empty batch must succeed as a no-op.
  match
    db.execute_many_sql("INSERT INTO batch_t (id, name) VALUES ($1, $2)", []) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("batch.empty", e.describe())
    }
  }
  // Transaction execute_many_sql.
  let tx_batch = db.with_transaction(fn(tx) {
    tx.execute_many_sql("INSERT INTO batch_t (id, name) VALUES ($1, $2)", [
      [@hawdb.Value::Int(4L), @hawdb.Value::Text("d")],
      [@hawdb.Value::Int(5L), @hawdb.Value::Text("e")],
    ])
  })
  match tx_batch {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("batch.tx", e.describe())
    }
  }
  let sql_rows = match db.query_sql("SELECT id FROM batch_t ORDER BY id", []) {
    Ok(r) => r.row_count()
    Err(e) => {
      db.close()
      return failed("batch.sql.verify", e.describe())
    }
  }
  let cypher_rows = match
    db.query("MATCH (n:BatchNode) RETURN n.id AS id", {}) {
    Ok(r) => r.row_count()
    Err(e) => {
      db.close()
      return failed("batch.cypher.verify", e.describe())
    }
  }
  db.close()
  if sql_rows != 5 || cypher_rows != 2 {
    return failed(
      "batch.verify",
      "unexpected counts: sql=" +
      sql_rows.to_string() +
      " cypher=" +
      cypher_rows.to_string(),
    )
  }
  println("CASE_PASS batch.execute_many")
  true
}

///|
fn open_options_and_explain_case() -> Bool {
  // Invalid in-memory options must be rejected.
  match
    @hawdb.open_in_memory_with_options(
      @hawdb.OpenOptions::relational_only_v9_recovery(),
    ) {
    Err(err) =>
      if err.code() != "invalid_argument" {
        return failed("opts.invalid_mem", "wrong error code: " + err.code())
      }
    Ok(db) => {
      db.close()
      return failed("opts.invalid_mem", "read_only in-memory open succeeded")
    }
  }
  // Invalid in-memory anchor must be rejected (matches Python/FFI).
  match
    @hawdb.open_in_memory_with_options({
      ..@hawdb.OpenOptions::default(),
      namespace_durability_anchor: Some("."),
    }) {
    Err(err) =>
      if err.code() != "invalid_argument" {
        return failed("opts.invalid_anchor", "wrong error code: " + err.code())
      }
    Ok(db) => {
      db.close()
      return failed(
        "opts.invalid_anchor", "in-memory open with anchor succeeded",
      )
    }
  }
  // Invalid disk_capacity_policy must fail closed.
  match @hawdb.DiskCapacityPolicy::new(20, 10, 30) {
    Err(err) =>
      if err.code() != "invalid_argument" {
        return failed("opts.invalid_disk_policy", err.describe())
      }
    Ok(_) =>
      return failed("opts.invalid_disk_policy", "invalid disk policy accepted")
  }
  let valid_disk_policy = match
    @hawdb.DiskCapacityPolicy::new(1, 2, 3, max_bytes=Some(1048576UL)) {
    Ok(v) => v
    Err(e) => return failed("opts.valid_disk_policy", e.describe())
  }
  // Open persistent DB with MobileEmbedded profile, anchor, and disk policy.
  let anchored_path = "./tests/conformance-maint-anchored"
  let anchored_opts : @hawdb.OpenOptions = {
    ..@hawdb.OpenOptions::mobile(),
    namespace_durability_anchor: Some("."),
    disk_capacity_policy: Some(valid_disk_policy),
  }
  let anchored_db = match
    @hawdb.open_with_options(anchored_path, anchored_opts) {
    Ok(v) => v
    Err(e) => return failed("opts.anchored_open", e.describe())
  }
  match anchored_db.query("CREATE (:Anchored {id: 1})", {}) {
    Ok(_) => ()
    Err(e) => {
      anchored_db.close()
      return failed("opts.anchored_write", e.describe())
    }
  }
  anchored_db.close()
  let opts : @hawdb.OpenOptions = {
    ..@hawdb.OpenOptions::default(),
    max_read_result_rows: Some(2),
    relational_monotonic_append_fast_path: true,
    release_mapped_pages_after_search: true,
  }
  let db = match @hawdb.open_in_memory_with_options(opts) {
    Ok(v) => v
    Err(e) => return failed("opts.open_mem", e.describe())
  }
  let plan = match db.explain("UNWIND [1, 2] AS x RETURN x", {}) {
    Ok(text) => text
    Err(e) => {
      db.close()
      return failed("explain.run", e.describe())
    }
  }
  if plan.length() == 0 {
    db.close()
    return failed("explain.run", "empty explain plan")
  }
  // Exceeding max_read_result_rows (2) must fail.
  let over_limit = match db.query("UNWIND [1, 2, 3] AS x RETURN x", {}) {
    Err(_) => true
    Ok(_) => false
  }
  db.close()
  if !over_limit {
    return failed("opts.max_rows", "max_read_result_rows ceiling not enforced")
  }
  println("CASE_PASS opts.and_explain")
  true
}

///|
fn maintenance_and_dump_case() -> Bool {
  let src_path = "./tests/conformance-maint-src"
  let backup_path = "./tests/conformance-maint-backup"
  let restored_path = "./tests/conformance-maint-restored"
  let dump_path = "./tests/conformance-maint-dump"
  let imported_path = "./tests/conformance-maint-imported"

  let opts : @hawdb.OpenOptions = {
    ..@hawdb.OpenOptions::default(),
    durability: @hawdb.DurabilityPolicy::SyncOnCheckpoint,
  }
  let db = match @hawdb.open_with_options(src_path, opts) {
    Ok(v) => v
    Err(e) => return failed("maint.open", e.describe())
  }
  match
    db.query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, title TEXT)", []) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("maint.schema", e.describe())
    }
  }
  // Settle pending schema checkpoint should succeed without error.
  match db.settle_pending_schema_checkpoints() {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("maint.settle", e.describe())
    }
  }
  match
    db.query_sql("INSERT INTO docs (id, title) VALUES ($1, $2)", [
      @hawdb.Value::Int(1L),
      @hawdb.Value::Text("HawDB 0.47"),
    ]) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("maint.insert", e.describe())
    }
  }
  match
    db.query("CREATE (:Note {id: $id, body: $body})", {
      "id": @hawdb.Value::Text("n1"),
      "body": @hawdb.Value::Text("graph-ok"),
    }) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("maint.graph", e.describe())
    }
  }
  match db.checkpoint() {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("maint.checkpoint", e.describe())
    }
  }
  let scrub = match db.scrub_storage() {
    Ok(r) => r
    Err(e) => {
      db.close()
      return failed("maint.scrub", e.describe())
    }
  }
  if scrub.checked_file_count == 0UL {
    db.close()
    return failed("maint.scrub", "scrub reported 0 checked files")
  }
  let backup = match db.backup_to(backup_path) {
    Ok(r) => r
    Err(e) => {
      db.close()
      return failed("maint.backup", e.describe())
    }
  }
  let export_report = match db.export_logical_dump(dump_path) {
    Ok(r) => r
    Err(e) => {
      db.close()
      return failed("maint.export", e.describe())
    }
  }
  db.close()

  let restored_report = match
    @hawdb.restore_backup(backup_path, restored_path) {
    Ok(r) => r
    Err(e) => return failed("maint.restore", e.describe())
  }
  if restored_report.manifest_checksum != backup.manifest_checksum {
    return failed("maint.restore", "restored manifest checksum mismatch")
  }
  let restored_db = match @hawdb.open_read_only(restored_path) {
    Ok(v) => v
    Err(e) => return failed("maint.restore.open", e.describe())
  }
  let restored_ok = match
    restored_db.query_sql("SELECT title FROM docs WHERE id = 1", []) {
    Ok(r) =>
      match r.get(0, "title") {
        Some(@hawdb.Value::Text("HawDB 0.47")) => true
        _ => false
      }
    Err(_) => false
  }
  restored_db.close()
  if !restored_ok {
    return failed("maint.restore.verify", "restored data mismatch")
  }

  let verify_report = match @hawdb.verify_logical_dump(dump_path) {
    Ok(r) => r
    Err(e) => return failed("maint.verify_dump", e.describe())
  }
  if verify_report.manifest_sha256 != export_report.manifest_sha256 ||
    verify_report.table_row_count != export_report.table_row_count ||
    verify_report.table_row_count < 1UL ||
    verify_report.node_count != 1UL {
    return failed("maint.verify_dump", "verified dump counts or hash mismatch")
  }
  match @hawdb.confirm_logical_dump_publication(dump_path) {
    Ok(_) => ()
    Err(e) => return failed("maint.confirm_dump", e.describe())
  }
  let import_report = match
    @hawdb.import_logical_dump(dump_path, imported_path) {
    Ok(r) => r
    Err(e) => return failed("maint.import_dump", e.describe())
  }
  if import_report.table_row_count != export_report.table_row_count ||
    import_report.node_count != 1UL {
    return failed("maint.import_dump", "imported dump counts mismatch")
  }
  let imported_db = match @hawdb.open_read_only(imported_path) {
    Ok(v) => v
    Err(e) => return failed("maint.import.open", e.describe())
  }
  let imported_sql_ok = match
    imported_db.query_sql("SELECT title FROM docs WHERE id = 1", []) {
    Ok(r) =>
      match r.get(0, "title") {
        Some(@hawdb.Value::Text("HawDB 0.47")) => true
        _ => false
      }
    Err(_) => false
  }
  let imported_graph_ok = match
    imported_db.query("MATCH (n:Note {id: 'n1'}) RETURN n.body AS body", {}) {
    Ok(r) =>
      match r.get(0, "body") {
        Some(@hawdb.Value::Text("graph-ok")) => true
        _ => false
      }
    Err(_) => false
  }
  imported_db.close()
  if !imported_sql_ok || !imported_graph_ok {
    return failed("maint.import.verify", "imported SQL or Cypher data mismatch")
  }
  println("CASE_PASS maint.checkpoint_backup_scrub_dump")
  true
}

///|
fn schema_migrations_case() -> Bool {
  if @hawdb.engine_system_schema_expected_version() < 1UL {
    return failed(
      "schema.engine_ver", "engine_system_schema_expected_version < 1",
    )
  }
  let db_path = "./tests/conformance-maint-schema"
  let db = match @hawdb.open(db_path) {
    Ok(v) => v
    Err(e) => return failed("schema.open", e.describe())
  }
  let reg_a_v1 = @hawdb.SchemaMigrationRegistry::new("conformance.alpha", [
    @hawdb.SchemaMigration::new(1UL, "create_items", [
      "CREATE TABLE sm_items (id BIGINT PRIMARY KEY, body TEXT)",
    ]).with_cypher(["CREATE INDEX ON :SmItem(id)"]),
  ])
  let reg_b_v1 = @hawdb.SchemaMigrationRegistry::new("conformance.beta", [
    @hawdb.SchemaMigration::new(1UL, "create_tags", [
      "CREATE TABLE sm_tags (tag TEXT PRIMARY KEY)",
    ]),
  ])
  // Status before apply: engine current, both app owners pending at 0 -> 1.
  let statuses_before = match db.schema_migration_status([reg_a_v1, reg_b_v1]) {
    Ok(s) => s
    Err(e) => {
      db.close()
      return failed("schema.status_before", e.describe())
    }
  }
  if statuses_before.length() != 3 {
    db.close()
    return failed(
      "schema.status_len",
      "expected 3 statuses (engine + 2 owners), got " +
      statuses_before.length().to_string(),
    )
  }
  if statuses_before[1].owner != "conformance.alpha" ||
    statuses_before[1].installed_version != 0UL ||
    statuses_before[1].expected_version != 1UL ||
    !statuses_before[1].pending {
    db.close()
    return failed("schema.status_alpha", "unexpected alpha initial status")
  }
  // Apply both registries in one atomic WAL transaction.
  let reports_v1 = match
    db.apply_schema_migration_registries([reg_a_v1, reg_b_v1]) {
    Ok(r) => r
    Err(e) => {
      db.close()
      return failed("schema.apply_v1", e.describe())
    }
  }
  if reports_v1.length() != 2 ||
    reports_v1[0].previous_version != 0UL ||
    reports_v1[0].current_version != 1UL ||
    reports_v1[0].applied_versions != [1UL] ||
    reports_v1[1].current_version != 1UL {
    db.close()
    return failed("schema.apply_v1_report", "unexpected v1 apply report")
  }
  // Insert a row before v2 ALTER TABLE ADD COLUMN to verify row rewrite.
  match
    db.query_sql("INSERT INTO sm_items (id, body) VALUES ($1, $2)", [
      @hawdb.Value::Int(1L),
      @hawdb.Value::Text("hello"),
    ]) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("schema.insert_v1", e.describe())
    }
  }
  // Upgrade alpha to v2 with ALTER TABLE ADD COLUMN.
  let reg_a_v2 = @hawdb.SchemaMigrationRegistry::new("conformance.alpha", [
    @hawdb.SchemaMigration::new(1UL, "create_items", [
      "CREATE TABLE sm_items (id BIGINT PRIMARY KEY, body TEXT)",
    ]).with_cypher(["CREATE INDEX ON :SmItem(id)"]),
    @hawdb.SchemaMigration::new(2UL, "add_label", [
      "ALTER TABLE sm_items ADD COLUMN label TEXT DEFAULT 'v2'",
    ]),
  ])
  let report_v2 = match db.apply_schema_migration_registry(reg_a_v2) {
    Ok(r) => r
    Err(e) => {
      db.close()
      return failed("schema.apply_v2", e.describe())
    }
  }
  if report_v2.previous_version != 1UL ||
    report_v2.current_version != 2UL ||
    report_v2.applied_versions != [2UL] {
    db.close()
    return failed("schema.apply_v2_report", "unexpected v2 report")
  }
  // Verify the pre-existing row got the default value for the added column.
  let row_check = match
    db.query_sql("SELECT label FROM sm_items WHERE id = 1", []) {
    Ok(r) => r
    Err(e) => {
      db.close()
      return failed("schema.select_v2", e.describe())
    }
  }
  match row_check.get(0, "label") {
    Some(@hawdb.Value::Text("v2")) => ()
    _ => {
      db.close()
      return failed(
        "schema.v2_default", "expected default 'v2' on migrated row",
      )
    }
  }
  // Idempotent re-apply returns empty applied_versions.
  let report_noop = match db.apply_schema_migration_registry(reg_a_v2) {
    Ok(r) => r
    Err(e) => {
      db.close()
      return failed("schema.apply_noop", e.describe())
    }
  }
  if !report_noop.applied_versions.is_empty() {
    db.close()
    return failed(
      "schema.noop_versions", "expected no applied versions on noop",
    )
  }
  // Checksum drift must fail closed.
  let reg_drifted = @hawdb.SchemaMigrationRegistry::new("conformance.alpha", [
    @hawdb.SchemaMigration::new(1UL, "create_items", [
      "CREATE TABLE sm_items (id BIGINT PRIMARY KEY, body TEXT NOT NULL)",
    ]),
  ])
  match db.schema_migration_status([reg_drifted]) {
    Ok(_) => {
      db.close()
      return failed("schema.drift", "expected checksum drift to fail closed")
    }
    Err(_) => ()
  }
  // Read-only open with pending v3 must return system_schema_upgrade_required.
  db.close()
  let ro = match
    @hawdb.open_with_options(db_path, @hawdb.OpenOptions::read_only()) {
    Ok(v) => v
    Err(e) => return failed("schema.open_ro", e.describe())
  }
  let reg_a_v3 = @hawdb.SchemaMigrationRegistry::new("conformance.alpha", [
    @hawdb.SchemaMigration::new(1UL, "create_items", [
      "CREATE TABLE sm_items (id BIGINT PRIMARY KEY, body TEXT)",
    ]).with_cypher(["CREATE INDEX ON :SmItem(id)"]),
    @hawdb.SchemaMigration::new(2UL, "add_label", [
      "ALTER TABLE sm_items ADD COLUMN label TEXT DEFAULT 'v2'",
    ]),
    @hawdb.SchemaMigration::new(3UL, "add_extra", [
      "ALTER TABLE sm_items ADD COLUMN extra BIGINT DEFAULT 0",
    ]),
  ])
  let ro_refused = match ro.apply_schema_migration_registry(reg_a_v3) {
    Err(e) => e.is_schema_migration_required()
    Ok(_) => false
  }
  ro.close()
  if !ro_refused {
    return failed(
      "schema.ro_pending", "expected system_schema_upgrade_required on read-only pending upgrade",
    )
  }
  println("CASE_PASS schema.migrations")
  true
}

///|
fn mainline_apis_case() -> Bool {
  // 1. In-memory runtime introspection, EXPLAIN ANALYZE, and logical dump archive.
  let mem = match @hawdb.open_in_memory() {
    Ok(v) => v
    Err(e) => return failed("mainline.mem.open", e.describe())
  }
  match mem.is_in_memory() {
    Ok(true) => ()
    Ok(false) => {
      mem.close()
      return failed("mainline.mem.is_in_memory", "expected true")
    }
    Err(e) => {
      mem.close()
      return failed("mainline.mem.is_in_memory", e.describe())
    }
  }
  match mem.deployment_profile() {
    Ok(@hawdb.DeploymentProfile::SharedHost) => ()
    Ok(_) => {
      mem.close()
      return failed("mainline.mem.profile", "expected SharedHost")
    }
    Err(e) => {
      mem.close()
      return failed("mainline.mem.profile", e.describe())
    }
  }
  match mem.refresh_runtime_resources() {
    Ok(_) => ()
    Err(e) => {
      mem.close()
      return failed("mainline.mem.refresh", e.describe())
    }
  }
  match
    mem.query("CREATE (:MainlineArchive {id: 1, tag: $tag})", {
      "tag": @hawdb.Value::Text("v056-中文-🚀-café"),
    }) {
    Ok(_) => ()
    Err(e) => {
      mem.close()
      return failed("mainline.mem.write", e.describe())
    }
  }
  match mem.query("MATCH (n:MainlineArchive {id: 1}) RETURN n.tag AS tag", {}) {
    Ok(res) =>
      match res.get(0, "tag") {
        Some(@hawdb.Value::Text("v056-中文-🚀-café")) => ()
        _ => {
          mem.close()
          return failed(
            "mainline.mem.utf8", "multibyte UTF-8 roundtrip mismatch",
          )
        }
      }
    Err(e) => {
      mem.close()
      return failed("mainline.mem.utf8", e.describe())
    }
  }
  let analyzed = match
    mem.explain_analyze(
      "MATCH (n:MainlineArchive {id: $id}) RETURN n.tag AS tag",
      { "id": @hawdb.Value::Int(1L) },
    ) {
    Ok(text) => text
    Err(e) => {
      mem.close()
      return failed("mainline.explain_analyze", e.describe())
    }
  }
  if analyzed.length() == 0 {
    mem.close()
    return failed("mainline.explain_analyze", "empty explain_analyze output")
  }
  // EXPLAIN ANALYZE must reject write queries.
  match mem.explain_analyze("CREATE (:DisallowedWrite {id: 2})", {}) {
    Ok(_) => {
      mem.close()
      return failed(
        "mainline.explain_analyze.write", "write query should be refused by explain_analyze",
      )
    }
    Err(_) => ()
  }
  // Logical dump archive export & verify round-trip (zero filesystem).
  let (archive_bytes, archive_export) = match
    mem.export_logical_dump_archive() {
    Ok(v) => v
    Err(e) => {
      mem.close()
      return failed("mainline.archive.export", e.describe())
    }
  }
  if archive_bytes.length() == 0 || archive_export.node_count != 1UL {
    mem.close()
    return failed("mainline.archive.export", "unexpected archive export report")
  }
  let archive_verify = match @hawdb.verify_logical_dump_archive(archive_bytes) {
    Ok(v) => v
    Err(e) => {
      mem.close()
      return failed("mainline.archive.verify", e.describe())
    }
  }
  if archive_verify.node_count != 1UL ||
    archive_verify.manifest_sha256 != archive_export.manifest_sha256 {
    mem.close()
    return failed("mainline.archive.verify", "archive verify mismatch")
  }
  // Corrupt archive bytes must fail closed.
  match @hawdb.verify_logical_dump_archive(b"not-a-valid-archive") {
    Ok(_) => {
      mem.close()
      return failed("mainline.archive.corrupt", "corrupt archive accepted")
    }
    Err(_) => ()
  }
  mem.close()
  // Closed handle scalar/archive paths must report Closed without panicking.
  match mem.commit_epoch() {
    Err(@hawdb.HawdbError::Closed) => ()
    _ =>
      return failed("mainline.closed.epoch", "expected Closed on commit_epoch")
  }
  match mem.is_in_memory() {
    Err(@hawdb.HawdbError::Closed) => ()
    _ =>
      return failed(
        "mainline.closed.is_in_memory", "expected Closed on is_in_memory",
      )
  }
  match mem.export_logical_dump_archive() {
    Err(@hawdb.HawdbError::Closed) => ()
    _ =>
      return failed(
        "mainline.closed.archive", "expected Closed on export_logical_dump_archive",
      )
  }

  // 2. Persistent DB: MobileEmbedded profile, disk capacity runtime tuning,
  //    commit epochs, slow-query log, branch lifecycle, and migration-verified dump import.
  let db_path = "./tests/conformance-maint-mainline"
  let dump_path = "./tests/conformance-maint-mainline-dump"
  let imported_path = "./tests/conformance-maint-mainline-imported"
  let bad_imported_path = "./tests/conformance-maint-mainline-imported-bad"
  let slow_log_path = "./tests/conformance-maint-mainline-slow.jsonl"
  let opts : @hawdb.OpenOptions = {
    ..@hawdb.OpenOptions::mobile(),
    namespace_durability_anchor: Some("."),
  }
  let db = match @hawdb.open_with_options(db_path, opts) {
    Ok(v) => v
    Err(e) => return failed("mainline.persist.open", e.describe())
  }
  match db.is_in_memory() {
    Ok(false) => ()
    _ => {
      db.close()
      return failed("mainline.persist.is_in_memory", "expected false")
    }
  }
  match db.deployment_profile() {
    Ok(@hawdb.DeploymentProfile::MobileEmbedded) => ()
    _ => {
      db.close()
      return failed("mainline.persist.profile", "expected MobileEmbedded")
    }
  }
  // Disk capacity policy runtime set/get/snapshot/clear.
  match db.disk_capacity_policy() {
    Ok(None) => ()
    _ => {
      db.close()
      return failed("mainline.disk.initial", "expected None initially")
    }
  }
  let policy = match
    @hawdb.DiskCapacityPolicy::new(1, 2, 3, max_bytes=Some(1048576UL)) {
    Ok(p) => p
    Err(e) => {
      db.close()
      return failed("mainline.disk.new", e.describe())
    }
  }
  match db.set_disk_capacity_policy(Some(policy)) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("mainline.disk.set", e.describe())
    }
  }
  match db.disk_capacity_policy() {
    Ok(Some(got)) if got == policy => ()
    _ => {
      db.close()
      return failed("mainline.disk.get", "disk policy did not round-trip")
    }
  }
  match db.disk_capacity_snapshot() {
    Ok(Some(snap)) =>
      if snap.thresholds.recovery_bytes == 0UL || !snap.admits_mutation() {
        db.close()
        return failed("mainline.disk.snapshot", "unexpected snapshot state")
      }
    Ok(None) => {
      db.close()
      return failed(
        "mainline.disk.snapshot", "expected snapshot when policy set",
      )
    }
    Err(e) => {
      db.close()
      return failed("mainline.disk.snapshot", e.describe())
    }
  }
  match db.set_disk_capacity_policy(None) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("mainline.disk.clear", e.describe())
    }
  }
  // Schema registry + graph write to advance commit epochs.
  let reg = @hawdb.SchemaMigrationRegistry::new("conformance.mainline", [
    @hawdb.SchemaMigration::new(1UL, "init_ml", [
      "CREATE TABLE ml_events (id BIGINT PRIMARY KEY, note TEXT)",
    ]),
  ])
  match db.apply_schema_migration_registry(reg) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("mainline.schema.apply", e.describe())
    }
  }
  let epoch_before = match db.commit_epoch() {
    Ok(e) => e
    Err(e) => {
      db.close()
      return failed("mainline.epoch.before", e.describe())
    }
  }
  match db.query("CREATE (:MainlineNode {id: 1})", {}) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("mainline.graph.write", e.describe())
    }
  }
  let epoch_after = match db.commit_epoch() {
    Ok(e) => e
    Err(e) => {
      db.close()
      return failed("mainline.epoch.after", e.describe())
    }
  }
  let graph_epoch = match db.graph_change_commit_epoch() {
    Ok(e) => e
    Err(e) => {
      db.close()
      return failed("mainline.epoch.graph", e.describe())
    }
  }
  if epoch_after <= epoch_before || graph_epoch == 0UL {
    db.close()
    return failed("mainline.epoch.advance", "commit epochs did not advance")
  }
  match db.write_slow_query_log_jsonl(slow_log_path) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("mainline.slow_log", e.describe())
    }
  }
  // Branch lifecycle: list, describe main, create child (idempotent), delete child.
  let branches0 = match db.list_branches() {
    Ok(b) => b
    Err(e) => {
      db.close()
      return failed("mainline.branch.list0", e.describe())
    }
  }
  if branches0.length() < 1 {
    db.close()
    return failed("mainline.branch.list0", "expected main branch")
  }
  let main_branch = match
    db.describe_branch(@hawdb.BranchSelector::Name("main")) {
    Ok(b) => b
    Err(e) => {
      db.close()
      return failed("mainline.branch.describe_main", e.describe())
    }
  }
  if main_branch.name != "main" ||
    main_branch.state != @hawdb.BranchLifecycleState::Ready {
    db.close()
    return failed("mainline.branch.main_state", "unexpected main branch record")
  }
  let child = match
    db.create_branch(
      @hawdb.BranchSelector::Name("main"),
      epoch_after,
      "conformance-create-child-1",
      name=Some("feature-a"),
      owner=Some("conformance"),
    ) {
    Ok(b) => b
    Err(e) => {
      db.close()
      return failed("mainline.branch.create", e.describe())
    }
  }
  if child.name != "feature-a" ||
    child.parent_id != Some(main_branch.id) ||
    child.owner != Some("conformance") {
    db.close()
    return failed("mainline.branch.child", "unexpected child branch record")
  }
  // Idempotent retry returns the same branch UUID.
  let child_retry = match
    db.create_branch(
      @hawdb.BranchSelector::Name("main"),
      epoch_after,
      "conformance-create-child-1",
      name=Some("feature-a"),
      owner=Some("conformance"),
    ) {
    Ok(b) => b
    Err(e) => {
      db.close()
      return failed("mainline.branch.create_retry", e.describe())
    }
  }
  if child_retry.id != child.id {
    db.close()
    return failed(
      "mainline.branch.idempotent", "retry created a different branch",
    )
  }
  match db.describe_branch(@hawdb.BranchSelector::Id(child.id)) {
    Ok(b) if b.id == child.id => ()
    _ => {
      db.close()
      return failed("mainline.branch.describe_id", "describe by UUID failed")
    }
  }
  let deleted = match db.delete_branch(@hawdb.BranchSelector::Id(child.id)) {
    Ok(b) => b
    Err(e) => {
      db.close()
      return failed("mainline.branch.delete", e.describe())
    }
  }
  if deleted.state != @hawdb.BranchLifecycleState::Deleted {
    db.close()
    return failed("mainline.branch.delete_state", "expected Deleted state")
  }
  // Export logical dump and verify migration-checked import.
  match db.export_logical_dump(dump_path) {
    Ok(_) => ()
    Err(e) => {
      db.close()
      return failed("mainline.dump.export", e.describe())
    }
  }
  db.close()
  match
    @hawdb.import_logical_dump_with_schema_migrations(
      dump_path,
      imported_path,
      [reg],
    ) {
    Ok(report) =>
      if report.node_count != 1UL {
        return failed(
          "mainline.dump.import_reg", "unexpected imported node count",
        )
      }
    Err(e) => return failed("mainline.dump.import_reg", e.describe())
  }
  // Mismatched registry must fail closed before publishing destination.
  let wrong_reg = @hawdb.SchemaMigrationRegistry::new("conformance.mainline", [
    @hawdb.SchemaMigration::new(1UL, "init_ml", [
      "CREATE TABLE ml_events (id BIGINT PRIMARY KEY, different TEXT)",
    ]),
  ])
  match
    @hawdb.import_logical_dump_with_schema_migrations(
      dump_path,
      bad_imported_path,
      [wrong_reg],
    ) {
    Ok(_) =>
      return failed(
        "mainline.dump.import_wrong_reg", "mismatched registry should fail closed",
      )
    Err(_) => ()
  }
  println("CASE_PASS mainline.apis")
  true
}

///|
fn main {
  if !graph_case() {
    return
  }
  if !sql_case() {
    return
  }
  if !vector_case() {
    return
  }
  if !session_case() {
    return
  }
  if !error_case() {
    return
  }
  if !typed_case() {
    return
  }
  if !api_error_contract_case() {
    return
  }
  if !typed_value_roundtrip() {
    return
  }
  if !typed_vector_roundtrip() {
    return
  }
  if !typed_temporal_roundtrip() {
    return
  }
  if !typed_decimal_roundtrip() {
    return
  }
  if !typed_non_finite_roundtrip() {
    return
  }
  if !typed_marker_map_case() {
    return
  }
  if !typed_vector_range_case() {
    return
  }
  if !typed_rejections() {
    return
  }
  if !transaction_case() {
    return
  }
  if !parent_close_transaction_case() {
    return
  }
  if !lifecycle_stress_case() {
    return
  }
  if !transaction_boundary_case() {
    return
  }
  if !readonly_case() {
    return
  }
  if !scoped_transaction_case() {
    return
  }
  if !scoped_cleanup_case() {
    return
  }
  if !transaction_sql_case() {
    return
  }
  if !nested_depth_case() {
    return
  }
  if !format_and_probe_case() {
    return
  }
  if !counters_and_affected_rows_case() {
    return
  }
  if !execute_many_case() {
    return
  }
  if !open_options_and_explain_case() {
    return
  }
  if !maintenance_and_dump_case() {
    return
  }
  if !schema_migrations_case() {
    return
  }
  if !mainline_apis_case() {
    return
  }
  println("HAWDB_MOONBIT_BUSINESS_SUITE_PASS")
}
