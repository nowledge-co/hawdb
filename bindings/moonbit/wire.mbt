// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

///|
/// Compact binary wire codec shared with `bindings/moonbit/native/src/wire.rs`.
/// Eliminates JSON DOM construction, Base64 encoding, and float/int decimal
/// formatting on typed query calls.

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
fn write_bin_str(buf : @buffer.Buffer, text : String) -> Unit {
  let encoded = @utf8.encode(text)
  buf.write_uint_le(encoded.length().reinterpret_as_uint())
  buf.write_bytesview(encoded[:])
}

///|
fn encode_bin_value(
  buf : @buffer.Buffer,
  value : Value,
  depth : Int32,
) -> Result[Unit, HawdbError] {
  if depth > 64 {
    return Err(HawdbError::Codec("parameter nests deeper than 64 levels"))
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
    Value::Temporal(kind, text) =>
      match temporal_kind_to_tag(kind) {
        Some(tag) => {
          buf.write_byte(TAG_TEMPORAL)
          buf.write_byte(tag)
          write_bin_str(buf, text)
        }
        None => return Err(HawdbError::Codec("unknown temporal kind: " + kind))
      }
    Value::Vector(values) => {
      if values.length() == 0 {
        return Err(
          HawdbError::Codec("vector must contain at least one coordinate"),
        )
      }
      buf.write_byte(TAG_VECTOR)
      buf.write_uint_le(values.length().reinterpret_as_uint())
      for coord in values {
        if coord != coord ||
          coord == @double.infinity ||
          coord == -@double.infinity {
          return Err(HawdbError::Codec("non-finite vector element"))
        }
        buf.write_double_le(coord)
      }
    }
    Value::List(values) => {
      buf.write_byte(TAG_LIST)
      buf.write_uint_le(values.length().reinterpret_as_uint())
      for entry in values {
        match encode_bin_value(buf, entry, depth + 1) {
          Ok(_) => ()
          Err(err) => return Err(err)
        }
      }
    }
    Value::Map(values) => {
      buf.write_byte(TAG_MAP)
      buf.write_uint_le(values.length().reinterpret_as_uint())
      for key, entry in values {
        write_bin_str(buf, key)
        match encode_bin_value(buf, entry, depth + 1) {
          Ok(_) => ()
          Err(err) => return Err(err)
        }
      }
    }
  }
  Ok(())
}

///|
fn write_bin_named_params_into(
  buf : @buffer.Buffer,
  params : Map[String, Value],
) -> Result[Unit, HawdbError] {
  buf.write_uint_le(params.length().reinterpret_as_uint())
  for name, item in params {
    write_bin_str(buf, name)
    match encode_bin_value(buf, item, 0) {
      Ok(_) => ()
      Err(err) => return Err(err)
    }
  }
  Ok(())
}

///|
fn write_bin_sql_params_into(
  buf : @buffer.Buffer,
  params : Array[Value],
) -> Result[Unit, HawdbError] {
  buf.write_uint_le(params.length().reinterpret_as_uint())
  for item in params {
    match encode_bin_value(buf, item, 0) {
      Ok(_) => ()
      Err(err) => return Err(err)
    }
  }
  Ok(())
}

///|
fn encode_bin_named_params(
  params : Map[String, Value],
) -> Result[Bytes, HawdbError] {
  if params.length() == 0 {
    return Ok(EMPTY_BYTES)
  }
  let buf = @buffer.Buffer(capacity=params.length() * 32)
  match write_bin_named_params_into(buf, params) {
    Ok(_) => Ok(buf.to_bytes())
    Err(err) => Err(err)
  }
}

///|
fn encode_bin_sql_params(params : Array[Value]) -> Result[Bytes, HawdbError] {
  if params.length() == 0 {
    return Ok(EMPTY_BYTES)
  }
  let buf = @buffer.Buffer(capacity=params.length() * 24)
  match write_bin_sql_params_into(buf, params) {
    Ok(_) => Ok(buf.to_bytes())
    Err(err) => Err(err)
  }
}

///|
fn encode_bin_named_batches(
  batches : Array[Map[String, Value]],
) -> Result[Bytes, HawdbError] {
  if batches.length() == 0 {
    return Ok(EMPTY_BYTES)
  }
  let buf = @buffer.Buffer(capacity=batches.length() * 64)
  buf.write_uint_le(batches.length().reinterpret_as_uint())
  for batch in batches {
    match write_bin_named_params_into(buf, batch) {
      Ok(_) => ()
      Err(err) => return Err(err)
    }
  }
  Ok(buf.to_bytes())
}

///|
fn encode_bin_sql_batches(
  batches : Array[Array[Value]],
) -> Result[Bytes, HawdbError] {
  if batches.length() == 0 {
    return Ok(EMPTY_BYTES)
  }
  let buf = @buffer.Buffer(capacity=batches.length() * 48)
  buf.write_uint_le(batches.length().reinterpret_as_uint())
  for batch in batches {
    match write_bin_sql_params_into(buf, batch) {
      Ok(_) => ()
      Err(err) => return Err(err)
    }
  }
  Ok(buf.to_bytes())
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
fn BinReader::read_byte(self : BinReader) -> Result[Byte, HawdbError] {
  if self.pos >= self.data.length() {
    return Err(HawdbError::Codec("unexpected end of binary response"))
  }
  let b = self.data[self.pos]
  self.pos = self.pos + 1
  Ok(b)
}

///|
fn BinReader::read_u32(self : BinReader) -> Result[UInt32, HawdbError] {
  if self.remaining() < 4 {
    return Err(HawdbError::Codec("unexpected end of binary response"))
  }
  let p = self.pos
  let d = self.data
  let value = d[p].to_uint() |
    (d[p + 1].to_uint() << 8) |
    (d[p + 2].to_uint() << 16) |
    (d[p + 3].to_uint() << 24)
  self.pos = p + 4
  Ok(value)
}

///|
fn BinReader::read_len(self : BinReader) -> Result[Int32, HawdbError] {
  match self.read_u32() {
    Ok(u) => {
      let n = u.reinterpret_as_int()
      if n < 0 {
        Err(HawdbError::Codec("binary response length exceeds Int32"))
      } else {
        Ok(n)
      }
    }
    Err(err) => Err(err)
  }
}

///|
fn BinReader::read_u64(self : BinReader) -> Result[UInt64, HawdbError] {
  if self.remaining() < 8 {
    return Err(HawdbError::Codec("unexpected end of binary response"))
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
  Ok(lo | (hi << 32))
}

///|
fn BinReader::read_string(self : BinReader) -> Result[String, HawdbError] {
  let len = match self.read_len() {
    Ok(n) => n
    Err(err) => return Err(err)
  }
  if self.remaining() < len {
    return Err(HawdbError::Codec("truncated string in binary response"))
  }
  let start = self.pos
  let end = start + len
  self.pos = end
  Ok(@utf8.decode_lossy(self.data[start:end]))
}

///|
fn BinReader::read_bytes(self : BinReader) -> Result[Bytes, HawdbError] {
  let len = match self.read_len() {
    Ok(n) => n
    Err(err) => return Err(err)
  }
  if self.remaining() < len {
    return Err(HawdbError::Codec("truncated bytes in binary response"))
  }
  let start = self.pos
  let end = start + len
  self.pos = end
  Ok(self.data[start:end].to_owned())
}

///|
fn BinReader::read_value(
  self : BinReader,
  depth : Int32,
) -> Result[Value, HawdbError] {
  if depth > 64 {
    return Err(HawdbError::Codec("result nests deeper than 64 levels"))
  }
  let tag = match self.read_byte() {
    Ok(b) => b
    Err(err) => return Err(err)
  }
  match tag {
    TAG_NULL => Ok(Value::Null)
    TAG_FALSE => Ok(Value::Bool(false))
    TAG_TRUE => Ok(Value::Bool(true))
    TAG_INT =>
      match self.read_u64() {
        Ok(bits) => Ok(Value::Int(bits.reinterpret_as_int64()))
        Err(err) => Err(err)
      }
    TAG_FLOAT =>
      match self.read_u64() {
        Ok(bits) => Ok(Value::Float(bits.reinterpret_as_double()))
        Err(err) => Err(err)
      }
    TAG_TEXT =>
      match self.read_string() {
        Ok(s) => Ok(Value::Text(s))
        Err(err) => Err(err)
      }
    TAG_BINARY =>
      match self.read_bytes() {
        Ok(b) => Ok(Value::Binary(b))
        Err(err) => Err(err)
      }
    TAG_UUID =>
      match self.read_string() {
        Ok(s) => Ok(Value::Uuid(s))
        Err(err) => Err(err)
      }
    TAG_DECIMAL =>
      match self.read_string() {
        Ok(s) => Ok(Value::Decimal(s))
        Err(err) => Err(err)
      }
    TAG_TEMPORAL => {
      let kind_tag = match self.read_byte() {
        Ok(b) => b
        Err(err) => return Err(err)
      }
      let kind = match temporal_tag_to_kind(kind_tag) {
        Some(k) => k
        None =>
          return Err(HawdbError::Codec("unknown temporal tag in response"))
      }
      match self.read_string() {
        Ok(text) => Ok(Value::Temporal(kind, text))
        Err(err) => Err(err)
      }
    }
    TAG_VECTOR => {
      let count = match self.read_len() {
        Ok(n) => n
        Err(err) => return Err(err)
      }
      if self.remaining() < count * 4 {
        return Err(HawdbError::Codec("truncated vector in binary response"))
      }
      let coords : Array[Double] = Array(capacity=count)
      for i = 0; i < count; i = i + 1 {
        let bits = match self.read_u32() {
          Ok(u) => u
          Err(err) => return Err(err)
        }
        coords.push(Float::reinterpret_from_uint(bits).to_double())
      }
      Ok(Value::Vector(coords))
    }
    TAG_LIST => {
      let count = match self.read_len() {
        Ok(n) => n
        Err(err) => return Err(err)
      }
      let items : Array[Value] = Array(capacity=count)
      for i = 0; i < count; i = i + 1 {
        match self.read_value(depth + 1) {
          Ok(v) => items.push(v)
          Err(err) => return Err(err)
        }
      }
      Ok(Value::List(items))
    }
    TAG_MAP => {
      let count = match self.read_len() {
        Ok(n) => n
        Err(err) => return Err(err)
      }
      let decoded : Map[String, Value] = Map([], capacity=count)
      for i = 0; i < count; i = i + 1 {
        let key = match self.read_string() {
          Ok(k) => k
          Err(err) => return Err(err)
        }
        let val = match self.read_value(depth + 1) {
          Ok(v) => v
          Err(err) => return Err(err)
        }
        decoded[key] = val
      }
      Ok(Value::Map(decoded))
    }
    _ => Err(HawdbError::Codec("unknown binary value tag in response"))
  }
}

///|
fn execution_from_binary(
  response : Bytes,
) -> Result[QueryExecution, HawdbError] {
  let reader = BinReader::new(response)
  let col_count = match reader.read_len() {
    Ok(n) => n
    Err(err) => return Err(err)
  }
  let columns : Array[String] = Array(capacity=col_count)
  for i = 0; i < col_count; i = i + 1 {
    let name = match reader.read_string() {
      Ok(s) => s
      Err(err) => return Err(err)
    }
    if columns.contains(name) {
      return Err(HawdbError::Codec("duplicate result column: " + name))
    }
    columns.push(name)
  }
  let row_count = match reader.read_len() {
    Ok(n) => n
    Err(err) => return Err(err)
  }
  let rows : Array[Array[Value]] = Array(capacity=row_count)
  for r = 0; r < row_count; r = r + 1 {
    let row : Array[Value] = Array(capacity=col_count)
    for c = 0; c < col_count; c = c + 1 {
      match reader.read_value(0) {
        Ok(v) => row.push(v)
        Err(err) => return Err(err)
      }
    }
    rows.push(row)
  }
  let nodes_created = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let nodes_deleted = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let relationships_created = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let relationships_deleted = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let properties_set = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let labels_added = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let labels_removed = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let indexes_added = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let indexes_removed = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let constraints_added = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let constraints_removed = match reader.read_u64() {
    Ok(v) => v
    Err(err) => return Err(err)
  }
  let has_affected = match reader.read_byte() {
    Ok(b) => b
    Err(err) => return Err(err)
  }
  let affected_rows : Int64? = if has_affected == b'\x01' {
    match reader.read_u64() {
      Ok(v) => Some(v.reinterpret_as_int64())
      Err(err) => return Err(err)
    }
  } else if has_affected == b'\x00' {
    None
  } else {
    return Err(HawdbError::Codec("invalid affected_rows flag in response"))
  }
  let counters : QueryCounters = {
    nodes_created,
    nodes_deleted,
    relationships_created,
    relationships_deleted,
    properties_set,
    labels_added,
    labels_removed,
    indexes_added,
    indexes_removed,
    constraints_added,
    constraints_removed,
  }
  Ok({ result: { columns, rows, }, counters, affected_rows, })
}
