// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

///|
/// Compact binary wire codec shared with `bindings/moonbit/native/src/wire.rs`.
/// Eliminates JSON DOM construction, Base64 encoding, intermediate UTF-8
/// `Bytes` allocations on parameter writes, and per-cell `Result` boxing via
/// checked `raise HawdbError` paths.

///|
const TAG_NULL : Byte = b'\x00'

///|
const TAG_FALSE : Byte = b'\x01'

///|
const TAG_TRUE : Byte = b'\x02'

///|
const TAG_INT : Byte = b'\x03'

///|
const TAG_FLOAT : Byte = b'\x04'

///|
const TAG_TEXT : Byte = b'\x05'

///|
const TAG_BINARY : Byte = b'\x06'

///|
const TAG_UUID : Byte = b'\x07'

///|
const TAG_DECIMAL : Byte = b'\x08'

///|
const TAG_TEMPORAL : Byte = b'\x09'

///|
const TAG_VECTOR : Byte = b'\x0a'

///|
const TAG_LIST : Byte = b'\x0b'

///|
const TAG_MAP : Byte = b'\x0c'

///|
const TEMPORAL_DATE : Byte = b'\x00'

///|
const TEMPORAL_LOCALTIME : Byte = b'\x01'

///|
const TEMPORAL_LOCALDATETIME : Byte = b'\x02'

///|
const TEMPORAL_DATETIME : Byte = b'\x03'

///|
const TEMPORAL_DURATION : Byte = b'\x04'

///|
const EMPTY_BYTES : Bytes = b""

///|
fn temporal_kind_to_tag(kind : String) -> Byte? {
  match kind {
    "date" => Some(TEMPORAL_DATE)
    "localtime" => Some(TEMPORAL_LOCALTIME)
    "localdatetime" => Some(TEMPORAL_LOCALDATETIME)
    "datetime" => Some(TEMPORAL_DATETIME)
    "duration" => Some(TEMPORAL_DURATION)
    _ => None
  }
}

///|
fn temporal_tag_to_kind(tag : Byte) -> String? {
  match tag {
    TEMPORAL_DATE => Some("date")
    TEMPORAL_LOCALTIME => Some("localtime")
    TEMPORAL_LOCALDATETIME => Some("localdatetime")
    TEMPORAL_DATETIME => Some("datetime")
    TEMPORAL_DURATION => Some("duration")
    _ => None
  }
}

///|
/// Exact UTF-8 byte length matching `@buffer.Buffer::write_string_utf8`
/// without allocating an intermediate `Bytes`.
fn utf8_byte_length(text : String) -> Int32 {
  let mut len = 0
  for ch in text {
    let code = ch.to_int()
    if code < 0x80 {
      len += 1
    } else if code < 0x800 {
      len += 2
    } else if code < 0x10000 {
      len += 3
    } else {
      len += 4
    }
  }
  len
}

///|
fn write_bin_str(buf : @buffer.Buffer, text : String) -> Unit {
  buf.write_uint_le(utf8_byte_length(text).reinterpret_as_uint())
  buf.write_string_utf8(text)
}

///|
fn encode_bin_value(
  buf : @buffer.Buffer,
  value : Value,
  depth : Int32,
) -> Unit raise HawdbError {
  if depth > 64 {
    raise HawdbError::Codec("parameter nests deeper than 64 levels")
  }
  match value {
    Value::Null => buf.write_byte(TAG_NULL)
    Value::Bool(false) => buf.write_byte(TAG_FALSE)
    Value::Bool(true) => buf.write_byte(TAG_TRUE)
    Value::Int(v) => {
      buf.write_byte(TAG_INT)
      buf.write_int64_le(v)
    }
    Value::Float(v) => {
      buf.write_byte(TAG_FLOAT)
      buf.write_double_le(v)
    }
    Value::Text(v) => {
      buf.write_byte(TAG_TEXT)
      write_bin_str(buf, v)
    }
    Value::Binary(v) => {
      buf.write_byte(TAG_BINARY)
      buf.write_uint_le(v.length().reinterpret_as_uint())
      buf.write_bytesview(v[:])
    }
    Value::Uuid(v) => {
      buf.write_byte(TAG_UUID)
      write_bin_str(buf, v)
    }
    Value::Decimal(v) => {
      buf.write_byte(TAG_DECIMAL)
      write_bin_str(buf, v)
    }
    Value::Temporal(kind, text) => {
      guard temporal_kind_to_tag(kind) is Some(tag) else {
        raise HawdbError::Codec("unknown temporal kind: " + kind)
      }
      buf.write_byte(TAG_TEMPORAL)
      buf.write_byte(tag)
      write_bin_str(buf, text)
    }
    Value::Vector(values) => {
      if values.is_empty() {
        raise HawdbError::Codec("vector must contain at least one coordinate")
      }
      buf.write_byte(TAG_VECTOR)
      buf.write_uint_le(values.length().reinterpret_as_uint())
      for coord in values {
        if coord.is_nan() || coord.is_inf() {
          raise HawdbError::Codec("non-finite vector element")
        }
        buf.write_double_le(coord)
      }
    }
    Value::List(values) => {
      buf.write_byte(TAG_LIST)
      buf.write_uint_le(values.length().reinterpret_as_uint())
      for entry in values {
        encode_bin_value(buf, entry, depth + 1)
      }
    }
    Value::Map(values) => {
      buf.write_byte(TAG_MAP)
      buf.write_uint_le(values.length().reinterpret_as_uint())
      for key, entry in values {
        write_bin_str(buf, key)
        encode_bin_value(buf, entry, depth + 1)
      }
    }
  }
}

///|
fn write_bin_named_params_into(
  buf : @buffer.Buffer,
  params : Map[String, Value],
) -> Unit raise HawdbError {
  buf.write_uint_le(params.length().reinterpret_as_uint())
  for name, item in params {
    write_bin_str(buf, name)
    encode_bin_value(buf, item, 0)
  }
}

///|
fn write_bin_sql_params_into(
  buf : @buffer.Buffer,
  params : Array[Value],
) -> Unit raise HawdbError {
  buf.write_uint_le(params.length().reinterpret_as_uint())
  for item in params {
    encode_bin_value(buf, item, 0)
  }
}

///|
fn encode_bin_named_params(
  params : Map[String, Value],
) -> Result[Bytes, HawdbError] {
  if params.is_empty() {
    return Ok(EMPTY_BYTES)
  }
  let buf = @buffer.Buffer(capacity=params.length() * 32)
  try {
    write_bin_named_params_into(buf, params)
    Ok(buf.to_bytes())
  } catch {
    err => Err(err)
  }
}

///|
fn encode_bin_sql_params(params : Array[Value]) -> Result[Bytes, HawdbError] {
  if params.is_empty() {
    return Ok(EMPTY_BYTES)
  }
  let buf = @buffer.Buffer(capacity=params.length() * 24)
  try {
    write_bin_sql_params_into(buf, params)
    Ok(buf.to_bytes())
  } catch {
    err => Err(err)
  }
}

///|
fn encode_bin_named_batches(
  batches : Array[Map[String, Value]],
) -> Result[Bytes, HawdbError] {
  if batches.is_empty() {
    return Ok(EMPTY_BYTES)
  }
  let buf = @buffer.Buffer(capacity=batches.length() * 64)
  try {
    buf.write_uint_le(batches.length().reinterpret_as_uint())
    for batch in batches {
      write_bin_named_params_into(buf, batch)
    }
    Ok(buf.to_bytes())
  } catch {
    err => Err(err)
  }
}

///|
fn encode_bin_sql_batches(
  batches : Array[Array[Value]],
) -> Result[Bytes, HawdbError] {
  if batches.is_empty() {
    return Ok(EMPTY_BYTES)
  }
  let buf = @buffer.Buffer(capacity=batches.length() * 48)
  try {
    buf.write_uint_le(batches.length().reinterpret_as_uint())
    for batch in batches {
      write_bin_sql_params_into(buf, batch)
    }
    Ok(buf.to_bytes())
  } catch {
    err => Err(err)
  }
}

///|
priv struct BinReader {
  data : Bytes
  mut pos : Int32
}

///|
fn BinReader::new(data : Bytes) -> BinReader {
  { data, pos: 0, }
}

///|
fn BinReader::remaining(self : BinReader) -> Int32 {
  self.data.length() - self.pos
}

///|
fn BinReader::read_byte(self : BinReader) -> Byte raise HawdbError {
  if self.pos >= self.data.length() {
    raise HawdbError::Codec("unexpected end of binary response")
  }
  let b = self.data[self.pos]
  self.pos += 1
  b
}

///|
fn BinReader::read_u32(self : BinReader) -> UInt32 raise HawdbError {
  if self.remaining() < 4 {
    raise HawdbError::Codec("unexpected end of binary response")
  }
  let p = self.pos
  let d = self.data
  let value = d[p].to_uint() |
    (d[p + 1].to_uint() << 8) |
    (d[p + 2].to_uint() << 16) |
    (d[p + 3].to_uint() << 24)
  self.pos = p + 4
  value
}

///|
fn BinReader::read_len(self : BinReader) -> Int32 raise HawdbError {
  let n = self.read_u32().reinterpret_as_int()
  if n < 0 {
    raise HawdbError::Codec("binary response length exceeds Int32")
  }
  n
}

///|
fn BinReader::read_u64(self : BinReader) -> UInt64 raise HawdbError {
  if self.remaining() < 8 {
    raise HawdbError::Codec("unexpected end of binary response")
  }
  let p = self.pos
  let d = self.data
  let lo = d[p].to_uint64() |
    (d[p + 1].to_uint64() << 8) |
    (d[p + 2].to_uint64() << 16) |
    (d[p + 3].to_uint64() << 24)
  let hi = d[p + 4].to_uint64() |
    (d[p + 5].to_uint64() << 8) |
    (d[p + 6].to_uint64() << 16) |
    (d[p + 7].to_uint64() << 24)
  self.pos = p + 8
  lo | (hi << 32)
}

///|
fn BinReader::read_string(self : BinReader) -> String raise HawdbError {
  let len = self.read_len()
  if self.remaining() < len {
    raise HawdbError::Codec("truncated string in binary response")
  }
  let start = self.pos
  let end = start + len
  self.pos = end
  @utf8.decode_lossy(self.data.unsafe_view(start~, end~))
}

///|
fn BinReader::read_bytes(self : BinReader) -> Bytes raise HawdbError {
  let len = self.read_len()
  if self.remaining() < len {
    raise HawdbError::Codec("truncated bytes in binary response")
  }
  let start = self.pos
  let end = start + len
  self.pos = end
  self.data.unsafe_view(start~, end~).to_owned()
}

///|
fn BinReader::read_value(
  self : BinReader,
  depth : Int32,
) -> Value raise HawdbError {
  if depth > 64 {
    raise HawdbError::Codec("result nests deeper than 64 levels")
  }
  match self.read_byte() {
    TAG_NULL => Value::Null
    TAG_FALSE => Value::Bool(false)
    TAG_TRUE => Value::Bool(true)
    TAG_INT => Value::Int(self.read_u64().reinterpret_as_int64())
    TAG_FLOAT => Value::Float(self.read_u64().reinterpret_as_double())
    TAG_TEXT => Value::Text(self.read_string())
    TAG_BINARY => Value::Binary(self.read_bytes())
    TAG_UUID => Value::Uuid(self.read_string())
    TAG_DECIMAL => Value::Decimal(self.read_string())
    TAG_TEMPORAL => {
      let kind_tag = self.read_byte()
      guard temporal_tag_to_kind(kind_tag) is Some(kind) else {
        raise HawdbError::Codec("unknown temporal tag in response")
      }
      Value::Temporal(kind, self.read_string())
    }
    TAG_VECTOR => {
      let count = self.read_len()
      if self.remaining() < count * 4 {
        raise HawdbError::Codec("truncated vector in binary response")
      }
      let coords : Array[Double] = Array(capacity=count)
      for _ in 0..<count {
        coords.push(Float::reinterpret_from_uint(self.read_u32()).to_double())
      }
      Value::Vector(coords)
    }
    TAG_LIST => {
      let count = self.read_len()
      let items : Array[Value] = Array(capacity=count)
      for _ in 0..<count {
        items.push(self.read_value(depth + 1))
      }
      Value::List(items)
    }
    TAG_MAP => {
      let count = self.read_len()
      let decoded : Map[String, Value] = Map([], capacity=count)
      for _ in 0..<count {
        let key = self.read_string()
        decoded[key] = self.read_value(depth + 1)
      }
      Value::Map(decoded)
    }
    _ => raise HawdbError::Codec("unknown binary value tag in response")
  }
}

///|
fn decode_execution_binary(response : Bytes) -> QueryExecution raise HawdbError {
  let reader = BinReader::new(response)
  let col_count = reader.read_len()
  let columns : Array[String] = Array(capacity=col_count)
  for _ in 0..<col_count {
    let name = reader.read_string()
    if columns.contains(name) {
      raise HawdbError::Codec("duplicate result column: " + name)
    }
    columns.push(name)
  }
  let row_count = reader.read_len()
  let rows : Array[Array[Value]] = Array(capacity=row_count)
  for _ in 0..<row_count {
    let row : Array[Value] = Array(capacity=col_count)
    for _ in 0..<col_count {
      row.push(reader.read_value(0))
    }
    rows.push(row)
  }
  let counters : QueryCounters = {
    nodes_created: reader.read_u64(),
    nodes_deleted: reader.read_u64(),
    relationships_created: reader.read_u64(),
    relationships_deleted: reader.read_u64(),
    properties_set: reader.read_u64(),
    labels_added: reader.read_u64(),
    labels_removed: reader.read_u64(),
    indexes_added: reader.read_u64(),
    indexes_removed: reader.read_u64(),
    constraints_added: reader.read_u64(),
    constraints_removed: reader.read_u64(),
  }
  let affected_rows : Int64? = match reader.read_byte() {
    b'\x01' => Some(reader.read_u64().reinterpret_as_int64())
    b'\x00' => None
    _ => raise HawdbError::Codec("invalid affected_rows flag in response")
  }
  { result: { columns, rows, }, counters, affected_rows, }
}

///|
fn execution_from_binary(
  response : Bytes,
) -> Result[QueryExecution, HawdbError] {
  Ok(decode_execution_binary(response)) catch {
    err => Err(err)
  }
}
