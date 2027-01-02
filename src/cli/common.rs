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

use hawdb::{Database, DatabaseConfig, HawDBError, RecoveryMode, Result, Value};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

pub type CliArgs = std::iter::Peekable<std::iter::Skip<std::env::Args>>;

pub fn print_json(value: &serde_json::Value) {
    println!("{}", serde_json::to_string_pretty(value).unwrap());
}

pub fn open_read_only_strict(path: impl AsRef<Path>) -> Result<Database> {
    Database::open_with_config(
        path,
        DatabaseConfig {
            read_only: true,
            recovery_mode: RecoveryMode::Strict,
            ..DatabaseConfig::default()
        },
    )
}

pub fn read_json_file(path: &Path) -> Result<serde_json::Value> {
    let bytes = fs::read(path)?;
    serde_json::from_slice(&bytes)
        .map_err(|_| HawDBError::Execution("invalid JSON file: invalid_json".to_string()))
}

pub fn parse_positive_usize(flag: &str, raw_value: &str) -> Result<usize> {
    let value = raw_value
        .parse::<usize>()
        .map_err(|error| HawDBError::Semantic(format!("invalid {flag} '{raw_value}': {error}")))?;
    if value == 0 {
        return Err(HawDBError::Semantic(format!(
            "{flag} must be greater than zero"
        )));
    }
    Ok(value)
}

pub fn parse_parameters_json(raw_parameters: &str) -> Result<BTreeMap<String, Value>> {
    let value = serde_json::from_str::<serde_json::Value>(raw_parameters)
        .map_err(|error| HawDBError::Semantic(format!("invalid --params-json object: {error}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| HawDBError::Semantic("--params-json must be a JSON object".to_string()))?;
    object
        .iter()
        .map(|(key, value)| Ok((key.clone(), value_from_json(value)?)))
        .collect()
}

pub fn value_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Bool(value) => serde_json::Value::Bool(*value),
        Value::Int(value) => serde_json::json!(value),
        Value::Float(value) => serde_json::json!(value),
        Value::String(value) => serde_json::Value::String(value.clone()),
        Value::Binary(value) => serde_json::json!({
            "$binary": value.iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
        }),
        Value::Uuid(value) => serde_json::json!({ "$uuid": value.to_string() }),
        Value::Decimal(value) => serde_json::json!({ "$decimal": value.to_string() }),
        Value::Vector(value) => serde_json::json!({
            "$vector": value.as_ref().coordinates().collect::<Vec<_>>()
        }),
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => serde_json::json!({
            hawdb_core::temporal::json_tag(value).expect("temporal value"): value.to_string()
        }),
        Value::List(values) => {
            serde_json::Value::Array(values.iter().map(value_json).collect::<Vec<_>>())
        }
        Value::Map(values) => serde_json::Value::Object(
            values
                .iter()
                .map(|(key, value)| (key.clone(), value_json(value)))
                .collect(),
        ),
    }
}

pub fn value_from_json(value: &serde_json::Value) -> Result<Value> {
    match value {
        serde_json::Value::Null => Ok(Value::Null),
        serde_json::Value::Bool(value) => Ok(Value::Bool(*value)),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                Ok(Value::Int(value))
            } else if let Some(value) = value.as_f64() {
                Ok(Value::Float(value))
            } else {
                Err(HawDBError::Semantic(format!(
                    "unsupported JSON number in --params-json: {value}"
                )))
            }
        }
        serde_json::Value::String(value) => Ok(Value::String(value.clone())),
        serde_json::Value::Array(values) => values
            .iter()
            .map(value_from_json)
            .collect::<Result<Vec<_>>>()
            .map(Value::List),
        serde_json::Value::Object(values) => {
            if values.len() == 1
                && let Some(encoded) = values.get("$decimal")
            {
                let text = encoded.as_str().ok_or_else(|| {
                    HawDBError::Semantic("$decimal must be a decimal string".into())
                })?;
                return text
                    .parse::<hawdb_core::Decimal>()
                    .map(Value::Decimal)
                    .map_err(|error| {
                        HawDBError::Semantic(format!("invalid $decimal value: {error}"))
                    });
            }
            if values.len() == 1
                && let Some(serde_json::Value::String(encoded)) = values.get("$binary")
            {
                return decode_json_binary(encoded).map(Value::Binary);
            }
            if values.len() == 1
                && let Some(serde_json::Value::String(encoded)) = values.get("$uuid")
            {
                return hawdb_core::Uuid::parse_str(encoded)
                    .map(Value::Uuid)
                    .map_err(|error| {
                        HawDBError::Semantic(format!("invalid $uuid value: {error}"))
                    });
            }
            if values.len() == 1
                && let Some((tag, serde_json::Value::String(encoded))) = values.iter().next()
                && let Some(decoded) = hawdb_core::temporal::from_json_tag(tag, encoded)
            {
                return decoded.map_err(|error| {
                    HawDBError::Semantic(format!("invalid {tag} value: {error}"))
                });
            }
            if values.len() == 1
                && let Some(encoded) = values.get("$vector")
            {
                let coordinates = encoded
                    .as_array()
                    .ok_or_else(|| HawDBError::Semantic("$vector must be a numeric array".into()))?
                    .iter()
                    .map(|value| {
                        value.as_f64().map(|value| value as f32).ok_or_else(|| {
                            HawDBError::Semantic("$vector must contain numbers".into())
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                return hawdb_core::Vector::new(&coordinates).map(Value::Vector);
            }
            values
                .iter()
                .map(|(key, value)| Ok((key.clone(), value_from_json(value)?)))
                .collect::<Result<BTreeMap<_, _>>>()
                .map(Value::Map)
        }
    }
}

fn decode_json_binary(encoded: &str) -> Result<Vec<u8>> {
    if !encoded.len().is_multiple_of(2) {
        return Err(HawDBError::Semantic(
            "$binary must contain an even number of hex digits".to_string(),
        ));
    }
    encoded
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|digits| {
            let high = decode_json_hex_digit(digits[0])?;
            let low = decode_json_hex_digit(digits[1])?;
            Ok((high << 4) | low)
        })
        .collect()
}

fn decode_json_hex_digit(digit: u8) -> Result<u8> {
    match digit {
        b'0'..=b'9' => Ok(digit - b'0'),
        b'a'..=b'f' => Ok(digit - b'a' + 10),
        b'A'..=b'F' => Ok(digit - b'A' + 10),
        _ => Err(HawDBError::Semantic(format!(
            "$binary contains invalid hex digit {:?}",
            char::from(digit)
        ))),
    }
}
