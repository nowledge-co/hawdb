// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Compact binary wire codec for direct Rust <-> MoonBit typed queries, plus
//! streaming JSON encoding and zero-clone JSON parameter decoding for the raw
//! JSON transport.

use std::collections::BTreeMap;
use std::io::Write as _;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use hawdb::{QueryCounters, QueryOutput, Uuid, Value};
use serde_json::Value as Json;

use crate::{fail, Failure};

// Binary value tags shared with `bindings/moonbit/wire.mbt`.
const TAG_NULL: u8 = 0;
const TAG_FALSE: u8 = 1;
const TAG_TRUE: u8 = 2;
const TAG_INT: u8 = 3;
const TAG_FLOAT: u8 = 4;
const TAG_TEXT: u8 = 5;
const TAG_BINARY: u8 = 6;
const TAG_UUID: u8 = 7;
const TAG_DECIMAL: u8 = 8;
const TAG_TEMPORAL: u8 = 9;
const TAG_VECTOR: u8 = 10;
const TAG_LIST: u8 = 11;
const TAG_MAP: u8 = 12;

const TEMPORAL_DATE: u8 = 0;
const TEMPORAL_LOCALTIME: u8 = 1;
const TEMPORAL_LOCALDATETIME: u8 = 2;
const TEMPORAL_DATETIME: u8 = 3;
const TEMPORAL_DURATION: u8 = 4;

const MAX_NESTING_DEPTH: usize = 64;

struct BinReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> BinReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn is_eof(&self) -> bool {
        self.pos == self.data.len()
    }

    fn read_u8(&mut self) -> Result<u8, Failure> {
        let byte = *self
            .data
            .get(self.pos)
            .ok_or_else(|| fail("invalid_argument", "unexpected end of binary parameters"))?;
        self.pos += 1;
        Ok(byte)
    }

    fn read_u32(&mut self) -> Result<u32, Failure> {
        let slice = self.read_bytes(4)?;
        Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
    }

    fn read_i64(&mut self) -> Result<i64, Failure> {
        let slice = self.read_bytes(8)?;
        Ok(i64::from_le_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    fn read_f64(&mut self) -> Result<f64, Failure> {
        let slice = self.read_bytes(8)?;
        Ok(f64::from_le_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8], Failure> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| fail("invalid_argument", "binary length overflow"))?;
        let slice = self
            .data
            .get(self.pos..end)
            .ok_or_else(|| fail("invalid_argument", "unexpected end of binary parameters"))?;
        self.pos = end;
        Ok(slice)
    }

    fn read_str(&mut self) -> Result<&'a str, Failure> {
        let len = self.read_u32()? as usize;
        let bytes = self.read_bytes(len)?;
        std::str::from_utf8(bytes)
            .map_err(|_| fail("invalid_argument", "binary string is not valid UTF-8"))
    }

    fn read_value(&mut self, depth: usize) -> Result<Value, Failure> {
        if depth > MAX_NESTING_DEPTH {
            return Err(fail(
                "invalid_argument",
                "parameter nests deeper than 64 levels",
            ));
        }
        match self.read_u8()? {
            TAG_NULL => Ok(Value::Null),
            TAG_FALSE => Ok(Value::Bool(false)),
            TAG_TRUE => Ok(Value::Bool(true)),
            TAG_INT => Ok(Value::Int(self.read_i64()?)),
            TAG_FLOAT => Ok(Value::Float(self.read_f64()?)),
            TAG_TEXT => Ok(Value::String(self.read_str()?.to_owned())),
            TAG_BINARY => {
                let len = self.read_u32()? as usize;
                Ok(Value::Binary(self.read_bytes(len)?.to_vec()))
            }
            TAG_UUID => {
                let text = self.read_str()?;
                text.parse::<Uuid>()
                    .map(Value::Uuid)
                    .map_err(|e| fail("invalid_argument", e.to_string()))
            }
            TAG_DECIMAL => {
                let text = self.read_str()?;
                text.parse::<hawdb::Decimal>()
                    .map(Value::Decimal)
                    .map_err(|e| fail("invalid_argument", format!("invalid $decimal: {e}")))
            }
            TAG_TEMPORAL => {
                let kind = self.read_u8()?;
                let tag = match kind {
                    TEMPORAL_DATE => "$date",
                    TEMPORAL_LOCALTIME => "$localtime",
                    TEMPORAL_LOCALDATETIME => "$localdatetime",
                    TEMPORAL_DATETIME => "$datetime",
                    TEMPORAL_DURATION => "$duration",
                    _ => return Err(fail("invalid_argument", "unknown temporal kind tag")),
                };
                let text = self.read_str()?;
                hawdb::temporal::from_json_tag(tag, text)
                    .expect("checked temporal tag")
                    .map_err(|e| fail("invalid_argument", format!("invalid {tag}: {e}")))
            }
            TAG_VECTOR => {
                let count = self.read_u32()? as usize;
                if count == 0 {
                    return Err(fail(
                        "invalid_argument",
                        "vector must contain at least one coordinate",
                    ));
                }
                let byte_len = count
                    .checked_mul(8)
                    .ok_or_else(|| fail("invalid_argument", "vector length overflow"))?;
                let raw = self.read_bytes(byte_len)?;
                let mut coords = Vec::with_capacity(count);
                for &chunk in raw.as_chunks::<8>().0 {
                    let x = f64::from_le_bytes(chunk);
                    let coord = x as f32;
                    if !coord.is_finite() {
                        return Err(fail(
                            "invalid_argument",
                            "$vector coordinate is outside finite f32 range",
                        ));
                    }
                    coords.push(coord);
                }
                hawdb::Vector::new(&coords)
                    .map(Value::Vector)
                    .map_err(|e| fail("invalid_argument", e.to_string()))
            }
            TAG_LIST => {
                let count = self.read_u32()? as usize;
                let mut items = Vec::with_capacity(count.min(1024));
                for _ in 0..count {
                    items.push(self.read_value(depth + 1)?);
                }
                Ok(Value::List(items))
            }
            TAG_MAP => {
                let count = self.read_u32()? as usize;
                let mut map = BTreeMap::new();
                for _ in 0..count {
                    let key = self.read_str()?.to_owned();
                    let val = self.read_value(depth + 1)?;
                    if map.insert(key, val).is_some() {
                        return Err(fail("invalid_argument", "duplicate map key"));
                    }
                }
                Ok(Value::Map(map))
            }
            tag => Err(fail(
                "invalid_argument",
                format!("unknown binary value tag {tag}"),
            )),
        }
    }

    fn read_named_params(&mut self) -> Result<BTreeMap<String, Value>, Failure> {
        let count = self.read_u32()? as usize;
        let mut map = BTreeMap::new();
        for _ in 0..count {
            let key = self.read_str()?.to_owned();
            let val = self.read_value(0)?;
            map.insert(key, val);
        }
        Ok(map)
    }

    fn read_sql_params(&mut self) -> Result<Vec<Value>, Failure> {
        let count = self.read_u32()? as usize;
        let mut items = Vec::with_capacity(count.min(1024));
        for _ in 0..count {
            items.push(self.read_value(0)?);
        }
        Ok(items)
    }
}

pub(crate) fn decode_bin_named_params(data: &[u8]) -> Result<BTreeMap<String, Value>, Failure> {
    if data.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut reader = BinReader::new(data);
    let params = reader.read_named_params()?;
    if !reader.is_eof() {
        return Err(fail(
            "invalid_argument",
            "trailing bytes in binary named parameters",
        ));
    }
    Ok(params)
}

pub(crate) fn decode_bin_sql_params(data: &[u8]) -> Result<Vec<Value>, Failure> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    let mut reader = BinReader::new(data);
    let params = reader.read_sql_params()?;
    if !reader.is_eof() {
        return Err(fail(
            "invalid_argument",
            "trailing bytes in binary SQL parameters",
        ));
    }
    Ok(params)
}

pub(crate) fn decode_bin_named_batches(
    data: &[u8],
) -> Result<Vec<BTreeMap<String, Value>>, Failure> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    let mut reader = BinReader::new(data);
    let count = reader.read_u32()? as usize;
    let mut batches = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        batches.push(reader.read_named_params()?);
    }
    if !reader.is_eof() {
        return Err(fail(
            "invalid_argument",
            "trailing bytes in binary named batch parameters",
        ));
    }
    Ok(batches)
}

pub(crate) fn decode_bin_sql_batches(data: &[u8]) -> Result<Vec<Vec<Value>>, Failure> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    let mut reader = BinReader::new(data);
    let count = reader.read_u32()? as usize;
    let mut batches = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        batches.push(reader.read_sql_params()?);
    }
    if !reader.is_eof() {
        return Err(fail(
            "invalid_argument",
            "trailing bytes in binary SQL batch parameters",
        ));
    }
    Ok(batches)
}

fn write_u32(buf: &mut Vec<u8>, value: usize) -> Result<(), Failure> {
    let len = u32::try_from(value)
        .map_err(|_| fail("execution", "binary wire length exceeds u32::MAX"))?;
    buf.extend_from_slice(&len.to_le_bytes());
    Ok(())
}

fn write_str(buf: &mut Vec<u8>, text: &str) -> Result<(), Failure> {
    write_u32(buf, text.len())?;
    buf.extend_from_slice(text.as_bytes());
    Ok(())
}

fn write_bin_value(buf: &mut Vec<u8>, value: &Value, scratch: &mut String) -> Result<(), Failure> {
    match value {
        Value::Null => buf.push(TAG_NULL),
        Value::Bool(false) => buf.push(TAG_FALSE),
        Value::Bool(true) => buf.push(TAG_TRUE),
        Value::Int(v) => {
            buf.push(TAG_INT);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Float(v) => {
            buf.push(TAG_FLOAT);
            buf.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        Value::String(v) => {
            buf.push(TAG_TEXT);
            write_str(buf, v)?;
        }
        Value::Binary(v) => {
            buf.push(TAG_BINARY);
            write_u32(buf, v.len())?;
            buf.extend_from_slice(v);
        }
        Value::Uuid(v) => {
            buf.push(TAG_UUID);
            scratch.clear();
            let _ = std::fmt::Write::write_fmt(scratch, format_args!("{v}"));
            write_str(buf, scratch)?;
        }
        Value::Decimal(v) => {
            buf.push(TAG_DECIMAL);
            scratch.clear();
            let _ = std::fmt::Write::write_fmt(scratch, format_args!("{v}"));
            write_str(buf, scratch)?;
        }
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => {
            let kind = match value {
                Value::Date(_) => TEMPORAL_DATE,
                Value::LocalTime(_) => TEMPORAL_LOCALTIME,
                Value::LocalDateTime(_) => TEMPORAL_LOCALDATETIME,
                Value::DateTime(_) => TEMPORAL_DATETIME,
                Value::Duration(_) => TEMPORAL_DURATION,
                _ => unreachable!(),
            };
            buf.push(TAG_TEMPORAL);
            buf.push(kind);
            scratch.clear();
            let _ = std::fmt::Write::write_fmt(scratch, format_args!("{value}"));
            write_str(buf, scratch)?;
        }
        Value::Vector(v) => {
            buf.push(TAG_VECTOR);
            let coords = v.as_ref().coordinates();
            write_u32(buf, coords.len())?;
            buf.reserve(coords.len().saturating_mul(4));
            for coord in coords {
                buf.extend_from_slice(&coord.to_bits().to_le_bytes());
            }
        }
        Value::List(items) => {
            buf.push(TAG_LIST);
            write_u32(buf, items.len())?;
            for item in items {
                write_bin_value(buf, item, scratch)?;
            }
        }
        Value::Map(entries) => {
            buf.push(TAG_MAP);
            write_u32(buf, entries.len())?;
            for (key, item) in entries {
                write_str(buf, key)?;
                write_bin_value(buf, item, scratch)?;
            }
        }
    }
    Ok(())
}

fn write_bin_counters(buf: &mut Vec<u8>, counters: &QueryCounters) {
    let QueryCounters {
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
    } = *counters;
    for count in [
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
    ] {
        buf.extend_from_slice(&count.to_le_bytes());
    }
}

/// Encode a `QueryOutput` (plus optional SQL `affected_rows`) into the compact
/// binary wire format for typed MoonBit queries.
pub(crate) fn encode_bin_result(
    output: &QueryOutput,
    affected_rows: Option<usize>,
) -> Result<Vec<u8>, Failure> {
    let columns = output.schema().columns();
    let row_count = output.rows.len();
    let estimated = 128usize
        .saturating_add(columns.len().saturating_mul(16))
        .saturating_add(
            row_count
                .saturating_mul(columns.len().max(1))
                .saturating_mul(12),
        );
    let mut buf = Vec::with_capacity(estimated);
    let mut scratch = String::new();
    write_u32(&mut buf, columns.len())?;
    for column in columns {
        write_str(&mut buf, column)?;
    }
    write_u32(&mut buf, row_count)?;
    for row in output.value_rows() {
        for cell in row {
            write_bin_value(&mut buf, cell, &mut scratch)?;
        }
    }
    write_bin_counters(&mut buf, &output.counters);
    match affected_rows {
        Some(count) => {
            buf.push(1);
            buf.extend_from_slice(&(count as u64).to_le_bytes());
        }
        None => buf.push(0),
    }
    Ok(buf)
}

pub(crate) fn encode_empty_bin_result() -> Vec<u8> {
    // 0 columns (4B) + 0 rows (4B) + 11 zero u64 counters (88B) + no affected_rows (1B) = 97 bytes.
    vec![0u8; 4 + 4 + 11 * 8 + 1]
}

// ============================================================================
// Streaming JSON transport (used by query_raw / query_sql_raw)
// ============================================================================

/// Singleton-map keys that the JSON transport reads as typed values.
pub(crate) fn is_reserved_tag(key: &str) -> bool {
    matches!(
        key,
        "$binary" | "$uuid" | "$vector" | "$map" | "$float" | "$decimal"
    ) || hawdb::temporal::JSON_TAGS.contains(&key)
}

fn non_finite_text(value: f64) -> &'static str {
    if value.is_nan() {
        "NaN"
    } else if value > 0.0 {
        "Infinity"
    } else {
        "-Infinity"
    }
}

fn non_finite_value(text: &str) -> Option<f64> {
    match text {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        _ => None,
    }
}

/// Consume an owned `serde_json::Value` into a HawDB `Value` without cloning
/// strings or map keys.
pub(crate) fn decode_json_into_value(value: Json) -> Result<Value, Failure> {
    Ok(match value {
        Json::Null => Value::Null,
        Json::Bool(v) => Value::Bool(v),
        Json::Number(v) => {
            if let Some(i) = v.as_i64() {
                Value::Int(i)
            } else if let Some(f) = v.as_f64() {
                Value::Float(f)
            } else {
                return Err(fail("invalid_argument", "number out of range"));
            }
        }
        Json::String(v) => Value::String(v),
        Json::Array(values) => Value::List(
            values
                .into_iter()
                .map(decode_json_into_value)
                .collect::<Result<_, _>>()?,
        ),
        Json::Object(mut values) => {
            if values.len() == 1 {
                if let Some(v) = values.get("$map") {
                    let entries = v
                        .as_array()
                        .ok_or_else(|| fail("invalid_argument", "$map must be an array"))?;
                    let mut map = BTreeMap::new();
                    for entry in entries {
                        let pair = entry
                            .as_array()
                            .filter(|p| p.len() == 2)
                            .ok_or_else(|| fail("invalid_argument", "$map entry must be a pair"))?;
                        let key = pair[0]
                            .as_str()
                            .ok_or_else(|| fail("invalid_argument", "$map key must be a string"))?;
                        if map
                            .insert(key.to_owned(), decode_json_into_value(pair[1].clone())?)
                            .is_some()
                        {
                            return Err(fail("invalid_argument", "duplicate $map key"));
                        }
                    }
                    return Ok(Value::Map(map));
                }
                if let Some(v) = values.get("$vector") {
                    let numbers = v
                        .as_array()
                        .ok_or_else(|| fail("invalid_argument", "$vector must be an array"))?
                        .iter()
                        .map(|v| {
                            let x = v.as_f64().ok_or_else(|| {
                                fail("invalid_argument", "$vector requires numbers")
                            })?;
                            let coordinate = x as f32;
                            if !coordinate.is_finite() {
                                return Err(fail(
                                    "invalid_argument",
                                    "$vector coordinate is outside finite f32 range",
                                ));
                            }
                            Ok(coordinate)
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    return hawdb::Vector::new(&numbers)
                        .map(Value::Vector)
                        .map_err(|e| fail("invalid_argument", e.to_string()));
                }
                if let Some(v) = values.get("$binary") {
                    let bytes = v
                        .as_str()
                        .ok_or_else(|| fail("invalid_argument", "$binary must be a string"))?;
                    return BASE64
                        .decode(bytes)
                        .map(Value::Binary)
                        .map_err(|e| fail("invalid_argument", e.to_string()));
                }
                if let Some(v) = values.get("$decimal") {
                    let text = v.as_str().ok_or_else(|| {
                        fail("invalid_argument", "$decimal must be a decimal string")
                    })?;
                    return text
                        .parse::<hawdb::Decimal>()
                        .map(Value::Decimal)
                        .map_err(|e| fail("invalid_argument", format!("invalid $decimal: {e}")));
                }
                if let Some(v) = values.get("$uuid") {
                    let uuid = v
                        .as_str()
                        .ok_or_else(|| fail("invalid_argument", "$uuid must be a string"))?;
                    return uuid
                        .parse::<Uuid>()
                        .map(Value::Uuid)
                        .map_err(|e| fail("invalid_argument", e.to_string()));
                }
                if let Some(v) = values.get("$float") {
                    return v
                        .as_str()
                        .and_then(non_finite_value)
                        .map(Value::Float)
                        .ok_or_else(|| {
                            fail(
                                "invalid_argument",
                                "$float must be \"NaN\", \"Infinity\" or \"-Infinity\"",
                            )
                        });
                }
                if let Some((tag, v)) = values.iter().next()
                    && hawdb::temporal::JSON_TAGS.contains(&tag.as_str())
                {
                    let text = v.as_str().ok_or_else(|| {
                        fail(
                            "invalid_argument",
                            format!("{tag} must be an ISO 8601 string"),
                        )
                    })?;
                    return hawdb::temporal::from_json_tag(tag, text)
                        .expect("checked temporal tag")
                        .map_err(|e| fail("invalid_argument", format!("invalid {tag}: {e}")));
                }
            }
            let mut map = BTreeMap::new();
            for (key, value) in std::mem::take(&mut values) {
                map.insert(key, decode_json_into_value(value)?);
            }
            Value::Map(map)
        }
    })
}

pub(crate) fn decode_json_named_params(data: &str) -> Result<BTreeMap<String, Value>, Failure> {
    let trimmed = data.trim();
    if trimmed.is_empty() || trimmed == "{}" {
        return Ok(BTreeMap::new());
    }
    let parsed: Json =
        serde_json::from_str(data).map_err(|e| fail("invalid_argument", e.to_string()))?;
    let Json::Object(obj) = parsed else {
        return Err(fail("invalid_argument", "Cypher params must be an object"));
    };
    obj.into_iter()
        .map(|(key, val)| Ok((key, decode_json_into_value(val)?)))
        .collect()
}

pub(crate) fn decode_json_sql_params(data: &str) -> Result<Vec<Value>, Failure> {
    let trimmed = data.trim();
    if trimmed.is_empty() || trimmed == "[]" {
        return Ok(Vec::new());
    }
    let parsed: Json =
        serde_json::from_str(data).map_err(|e| fail("invalid_argument", e.to_string()))?;
    let Json::Array(arr) = parsed else {
        return Err(fail("invalid_argument", "SQL params must be an array"));
    };
    arr.into_iter().map(decode_json_into_value).collect()
}

fn write_json_str(buf: &mut Vec<u8>, text: &str) {
    let bytes = text.as_bytes();
    if bytes.iter().all(|&b| b >= 0x20 && b != b'"' && b != b'\\') {
        buf.push(b'"');
        buf.extend_from_slice(bytes);
        buf.push(b'"');
    } else {
        serde_json::to_writer(buf, text).expect("writing JSON string into Vec<u8> cannot fail");
    }
}

pub(crate) fn write_value_json(buf: &mut Vec<u8>, value: &Value, base64_scratch: &mut String) {
    match value {
        Value::Null => buf.extend_from_slice(b"null"),
        Value::Bool(true) => buf.extend_from_slice(b"true"),
        Value::Bool(false) => buf.extend_from_slice(b"false"),
        Value::Int(item) => {
            let _ = write!(buf, "{item}");
        }
        Value::Float(item) if item.is_finite() => {
            serde_json::to_writer(buf, item).expect("writing JSON float into Vec<u8> cannot fail");
        }
        Value::Float(item) => {
            let _ = write!(buf, "{{\"$float\":\"{}\"}}", non_finite_text(*item));
        }
        Value::String(item) => write_json_str(buf, item),
        Value::Binary(item) => {
            buf.extend_from_slice(b"{\"$binary\":\"");
            base64_scratch.clear();
            BASE64.encode_string(item, base64_scratch);
            buf.extend_from_slice(base64_scratch.as_bytes());
            buf.extend_from_slice(b"\"}");
        }
        Value::Uuid(item) => {
            let _ = write!(buf, "{{\"$uuid\":\"{item}\"}}");
        }
        Value::Decimal(item) => {
            let _ = write!(buf, "{{\"$decimal\":\"{item}\"}}");
        }
        Value::Vector(item) => {
            buf.extend_from_slice(b"{\"$vector\":[");
            for (index, coord) in item.as_ref().coordinates().enumerate() {
                if index > 0 {
                    buf.push(b',');
                }
                serde_json::to_writer(&mut *buf, &coord)
                    .expect("writing JSON f32 into Vec<u8> cannot fail");
            }
            buf.extend_from_slice(b"]}");
        }
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => {
            let tag = hawdb::temporal::json_tag(value).expect("temporal value");
            let _ = write!(buf, "{{\"{tag}\":\"{value}\"}}");
        }
        Value::List(items) => {
            buf.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    buf.push(b',');
                }
                write_value_json(buf, item, base64_scratch);
            }
            buf.push(b']');
        }
        Value::Map(items)
            if items.len() == 1 && items.keys().next().is_some_and(|key| is_reserved_tag(key)) =>
        {
            buf.extend_from_slice(b"{\"$map\":[");
            for (index, (key, item)) in items.iter().enumerate() {
                if index > 0 {
                    buf.push(b',');
                }
                buf.push(b'[');
                write_json_str(buf, key);
                buf.push(b',');
                write_value_json(buf, item, base64_scratch);
                buf.push(b']');
            }
            buf.extend_from_slice(b"]}");
        }
        Value::Map(items) => {
            buf.push(b'{');
            for (index, (key, item)) in items.iter().enumerate() {
                if index > 0 {
                    buf.push(b',');
                }
                write_json_str(buf, key);
                buf.push(b':');
                write_value_json(buf, item, base64_scratch);
            }
            buf.push(b'}');
        }
    }
}

fn write_counters_json(buf: &mut Vec<u8>, counters: &QueryCounters) {
    let QueryCounters {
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
    } = *counters;
    let _ = write!(
        buf,
        "{{\"constraints_added\":{constraints_added},\"constraints_removed\":{constraints_removed},\
         \"indexes_added\":{indexes_added},\"indexes_removed\":{indexes_removed},\
         \"labels_added\":{labels_added},\"labels_removed\":{labels_removed},\
         \"nodes_created\":{nodes_created},\"nodes_deleted\":{nodes_deleted},\
         \"properties_set\":{properties_set},\
         \"relationships_created\":{relationships_created},\"relationships_deleted\":{relationships_deleted}}}"
    );
}

/// Stream a `QueryOutput` directly into compact UTF-8 JSON bytes without an
/// intermediate `serde_json::Value` tree.
pub(crate) fn encode_json_result(output: &QueryOutput, affected_rows: Option<usize>) -> Vec<u8> {
    let columns = output.schema().columns();
    let row_count = output.rows.len();
    let estimated = 256usize
        .saturating_add(columns.len().saturating_mul(16))
        .saturating_add(
            row_count
                .saturating_mul(columns.len().max(1))
                .saturating_mul(16),
        );
    let mut buf = Vec::with_capacity(estimated);
    let mut base64_scratch = String::new();
    buf.extend_from_slice(b"{\"columns\":[");
    for (index, column) in columns.iter().enumerate() {
        if index > 0 {
            buf.push(b',');
        }
        write_json_str(&mut buf, column);
    }
    buf.extend_from_slice(b"],\"rows\":[");
    for (row_index, row) in output.value_rows().enumerate() {
        if row_index > 0 {
            buf.push(b',');
        }
        buf.push(b'[');
        for (col_index, cell) in row.iter().enumerate() {
            if col_index > 0 {
                buf.push(b',');
            }
            write_value_json(&mut buf, cell, &mut base64_scratch);
        }
        buf.push(b']');
    }
    buf.extend_from_slice(b"],\"counters\":");
    write_counters_json(&mut buf, &output.counters);
    if let Some(count) = affected_rows {
        let _ = write!(buf, ",\"affected_rows\":{count}");
    }
    buf.push(b'}');
    buf
}
