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

//! Header parsing and strict typed value conversion for offline CSV import.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use hawdb_core::{HawDBError, Result, Value};

use super::{CsvColumnType, CsvHeaderFormat, ForeignKeySpec, NodeCsvSource, RelationshipCsvSource};

#[derive(Debug, Clone)]
pub(super) enum NodeColumnRole {
    Id {
        property_name: Option<String>,
    },
    Label,
    Property {
        name: String,
        ty: Option<CsvColumnType>,
        infer_list: bool,
    },
    ForeignKey {
        spec_index: usize,
        property_name: Option<String>,
        ty: Option<CsvColumnType>,
        infer_list: bool,
    },
    Ignore,
}

#[derive(Debug, Clone)]
pub(super) struct ParsedNodeHeader {
    pub columns: Vec<NodeColumnRole>,
    pub id_column: usize,
    pub id_group: String,
    pub label_column: Option<usize>,
    pub default_label: Option<String>,
}

#[derive(Debug, Clone)]
pub(super) enum RelColumnRole {
    StartId,
    EndId,
    Type,
    Property {
        name: String,
        ty: Option<CsvColumnType>,
        infer_list: bool,
    },
    Ignore,
}

#[derive(Debug, Clone)]
pub(super) struct ParsedRelationshipHeader {
    pub columns: Vec<RelColumnRole>,
    pub start_column: usize,
    pub end_column: usize,
    pub type_column: Option<usize>,
    pub source_group: String,
    pub target_group: String,
    pub default_type: Option<String>,
}

pub(super) fn semantic_error(
    path: &Path,
    line: Option<u64>,
    message: impl AsRef<str>,
) -> HawDBError {
    match line {
        Some(line) => HawDBError::Semantic(format!(
            "bulk import {} line {line}: {}",
            path.display(),
            message.as_ref()
        )),
        None => HawDBError::Semantic(format!(
            "bulk import {}: {}",
            path.display(),
            message.as_ref()
        )),
    }
}

pub(super) fn parse_node_header(
    source: &NodeCsvSource,
    raw_fields: &[Option<String>],
) -> Result<ParsedNodeHeader> {
    if raw_fields.is_empty() {
        return Err(semantic_error(&source.path, Some(1), "header row is empty"));
    }
    let fk_by_col: BTreeMap<&str, (usize, &ForeignKeySpec)> = source
        .foreign_keys
        .iter()
        .enumerate()
        .map(|(idx, spec)| (spec.column.as_str(), (idx, spec)))
        .collect();

    let mut columns = Vec::with_capacity(raw_fields.len());
    let mut id_column = None;
    let mut id_group = source.id_group.clone().unwrap_or_default();
    let mut label_column = None;
    let mut seen_props = BTreeSet::new();

    match source.format {
        CsvHeaderFormat::Neo4jAdmin => {
            for (idx, field) in raw_fields.iter().enumerate() {
                let raw = field
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        semantic_error(
                            &source.path,
                            Some(1),
                            format!("column {} header is empty", idx + 1),
                        )
                    })?;
                if let Some((prefix, group)) = split_special_role(raw, "ID") {
                    if id_column.is_some() {
                        return Err(semantic_error(
                            &source.path,
                            Some(1),
                            "multiple :ID columns are not supported",
                        ));
                    }
                    let prop = (!prefix.is_empty()).then(|| prefix.to_string());
                    if let Some(name) = &prop
                        && !seen_props.insert(name.clone())
                    {
                        return Err(semantic_error(
                            &source.path,
                            Some(1),
                            format!("duplicate property column '{name}'"),
                        ));
                    }
                    if let Some(group) = group {
                        id_group = group.to_string();
                    }
                    id_column = Some(idx);
                    columns.push(NodeColumnRole::Id {
                        property_name: prop,
                    });
                } else if split_special_role(raw, "LABEL").is_some() {
                    if label_column.is_some() {
                        return Err(semantic_error(
                            &source.path,
                            Some(1),
                            "multiple :LABEL columns are not supported",
                        ));
                    }
                    label_column = Some(idx);
                    columns.push(NodeColumnRole::Label);
                } else if split_special_role(raw, "IGNORE").is_some() {
                    columns.push(NodeColumnRole::Ignore);
                } else {
                    let (name, ty) = parse_neo4j_property_header(&source.path, raw)?;
                    if !seen_props.insert(name.clone()) {
                        return Err(semantic_error(
                            &source.path,
                            Some(1),
                            format!("duplicate property column '{name}'"),
                        ));
                    }
                    let ty = ty.or_else(|| source.column_types.get(&name).copied());
                    let infer_list = ty.is_none() && source.list_columns.contains(&name);
                    if let Some((spec_index, spec)) = fk_by_col.get(name.as_str()) {
                        columns.push(NodeColumnRole::ForeignKey {
                            spec_index: *spec_index,
                            property_name: (!spec.drop_property).then_some(name),
                            ty,
                            infer_list,
                        });
                    } else {
                        columns.push(NodeColumnRole::Property {
                            name,
                            ty: (!infer_list).then_some(ty.unwrap_or(CsvColumnType::String)),
                            infer_list,
                        });
                    }
                }
            }
        }
        CsvHeaderFormat::Plain => {
            let names = parse_plain_column_names(&source.path, raw_fields)?;
            let chosen_id = match &source.id_column {
                Some(target) => names
                    .iter()
                    .position(|name| name == target)
                    .ok_or_else(|| {
                        semantic_error(
                            &source.path,
                            Some(1),
                            format!("declared id_column '{target}' is missing from header"),
                        )
                    })?,
                None => 0,
            };
            id_column = Some(chosen_id);
            for (idx, name) in names.into_iter().enumerate() {
                if !seen_props.insert(name.clone()) {
                    return Err(semantic_error(
                        &source.path,
                        Some(1),
                        format!("duplicate column '{name}'"),
                    ));
                }
                let ty = source.column_types.get(&name).copied();
                let infer_list = ty.is_none() && source.list_columns.contains(&name);
                if idx == chosen_id {
                    columns.push(NodeColumnRole::Id {
                        property_name: Some(name),
                    });
                } else if let Some((spec_index, spec)) = fk_by_col.get(name.as_str()) {
                    columns.push(NodeColumnRole::ForeignKey {
                        spec_index: *spec_index,
                        property_name: (!spec.drop_property).then_some(name),
                        ty,
                        infer_list,
                    });
                } else {
                    columns.push(NodeColumnRole::Property {
                        name,
                        ty,
                        infer_list,
                    });
                }
            }
        }
    }

    let id_column = id_column.ok_or_else(|| {
        semantic_error(
            &source.path,
            Some(1),
            "node CSV is missing a required :ID column",
        )
    })?;
    if label_column.is_none()
        && source
            .default_label
            .as_deref()
            .is_none_or(|label| label.trim().is_empty())
    {
        return Err(semantic_error(
            &source.path,
            Some(1),
            "node CSV requires either a :LABEL column or a non-empty default_label",
        ));
    }

    // Ensure every declared foreign key references an existing column.
    for spec in &source.foreign_keys {
        if !seen_props.contains(&spec.column) {
            return Err(semantic_error(
                &source.path,
                Some(1),
                format!(
                    "declared foreign key column '{}' is missing from header",
                    spec.column
                ),
            ));
        }
    }

    Ok(ParsedNodeHeader {
        columns,
        id_column,
        id_group,
        label_column,
        default_label: source
            .default_label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
    })
}

pub(super) fn parse_relationship_header(
    source: &RelationshipCsvSource,
    raw_fields: &[Option<String>],
) -> Result<ParsedRelationshipHeader> {
    if raw_fields.is_empty() {
        return Err(semantic_error(&source.path, Some(1), "header row is empty"));
    }

    let mut columns = Vec::with_capacity(raw_fields.len());
    let mut start_column = None;
    let mut end_column = None;
    let mut type_column = None;
    let mut source_group = source.source_group.clone().unwrap_or_default();
    let mut target_group = source.target_group.clone().unwrap_or_default();
    let mut seen_props = BTreeSet::new();

    match source.format {
        CsvHeaderFormat::Neo4jAdmin => {
            for (idx, field) in raw_fields.iter().enumerate() {
                let raw = field
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        semantic_error(
                            &source.path,
                            Some(1),
                            format!("column {} header is empty", idx + 1),
                        )
                    })?;
                if let Some((_, group)) = split_special_role(raw, "START_ID") {
                    if start_column.is_some() {
                        return Err(semantic_error(
                            &source.path,
                            Some(1),
                            "multiple :START_ID columns are not supported",
                        ));
                    }
                    if let Some(group) = group {
                        source_group = group.to_string();
                    }
                    start_column = Some(idx);
                    columns.push(RelColumnRole::StartId);
                } else if let Some((_, group)) = split_special_role(raw, "END_ID") {
                    if end_column.is_some() {
                        return Err(semantic_error(
                            &source.path,
                            Some(1),
                            "multiple :END_ID columns are not supported",
                        ));
                    }
                    if let Some(group) = group {
                        target_group = group.to_string();
                    }
                    end_column = Some(idx);
                    columns.push(RelColumnRole::EndId);
                } else if split_special_role(raw, "TYPE").is_some() {
                    if type_column.is_some() {
                        return Err(semantic_error(
                            &source.path,
                            Some(1),
                            "multiple :TYPE columns are not supported",
                        ));
                    }
                    type_column = Some(idx);
                    columns.push(RelColumnRole::Type);
                } else if split_special_role(raw, "IGNORE").is_some() {
                    columns.push(RelColumnRole::Ignore);
                } else {
                    let (name, ty) = parse_neo4j_property_header(&source.path, raw)?;
                    if !seen_props.insert(name.clone()) {
                        return Err(semantic_error(
                            &source.path,
                            Some(1),
                            format!("duplicate property column '{name}'"),
                        ));
                    }
                    let ty = ty.or_else(|| source.column_types.get(&name).copied());
                    let infer_list = ty.is_none() && source.list_columns.contains(&name);
                    columns.push(RelColumnRole::Property {
                        name,
                        ty: (!infer_list).then_some(ty.unwrap_or(CsvColumnType::String)),
                        infer_list,
                    });
                }
            }
        }
        CsvHeaderFormat::Plain => {
            let names = parse_plain_column_names(&source.path, raw_fields)?;
            if names.len() < 2 {
                return Err(semantic_error(
                    &source.path,
                    Some(1),
                    "plain relationship CSV requires at least source and target columns",
                ));
            }
            start_column = Some(0);
            end_column = Some(1);
            columns.push(RelColumnRole::StartId);
            columns.push(RelColumnRole::EndId);
            for name in names.into_iter().skip(2) {
                if !seen_props.insert(name.clone()) {
                    return Err(semantic_error(
                        &source.path,
                        Some(1),
                        format!("duplicate property column '{name}'"),
                    ));
                }
                let ty = source.column_types.get(&name).copied();
                let infer_list = ty.is_none() && source.list_columns.contains(&name);
                columns.push(RelColumnRole::Property {
                    name,
                    ty,
                    infer_list,
                });
            }
        }
    }

    let start_column = start_column.ok_or_else(|| {
        semantic_error(
            &source.path,
            Some(1),
            "relationship CSV is missing a required :START_ID column",
        )
    })?;
    let end_column = end_column.ok_or_else(|| {
        semantic_error(
            &source.path,
            Some(1),
            "relationship CSV is missing a required :END_ID column",
        )
    })?;
    if type_column.is_none()
        && source
            .default_type
            .as_deref()
            .is_none_or(|ty| ty.trim().is_empty())
    {
        return Err(semantic_error(
            &source.path,
            Some(1),
            "relationship CSV requires either a :TYPE column or a non-empty default_type",
        ));
    }

    Ok(ParsedRelationshipHeader {
        columns,
        start_column,
        end_column,
        type_column,
        source_group,
        target_group,
        default_type: source
            .default_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
    })
}

fn parse_plain_column_names(path: &Path, raw_fields: &[Option<String>]) -> Result<Vec<String>> {
    raw_fields
        .iter()
        .enumerate()
        .map(|(idx, field)| {
            field
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .ok_or_else(|| {
                    semantic_error(path, Some(1), format!("column {} header is empty", idx + 1))
                })
        })
        .collect()
}

/// Parses `prefix:ROLE` or `prefix:ROLE(Group)` case-insensitively on `ROLE`.
fn split_special_role<'a>(raw: &'a str, role: &str) -> Option<(&'a str, Option<&'a str>)> {
    let (prefix, rest) = raw.split_once(':')?;
    if rest.eq_ignore_ascii_case(role) {
        return Some((prefix.trim(), None));
    }
    let role_prefix_len = role.len();
    if rest.len() > role_prefix_len + 2
        && rest
            .get(..role_prefix_len)
            .is_some_and(|head| head.eq_ignore_ascii_case(role))
        && rest.as_bytes()[role_prefix_len] == b'('
        && rest.ends_with(')')
    {
        let group = &rest[role_prefix_len + 1..rest.len() - 1];
        return Some((prefix.trim(), Some(group.trim())));
    }
    None
}

fn parse_neo4j_property_header(path: &Path, raw: &str) -> Result<(String, Option<CsvColumnType>)> {
    let Some((name, suffix)) = raw.rsplit_once(':') else {
        return Ok((raw.to_string(), None));
    };
    let name = name.trim();
    if name.is_empty() {
        return Err(semantic_error(
            path,
            Some(1),
            format!("unsupported special header '{raw}'"),
        ));
    }
    let ty = match suffix.trim().to_ascii_lowercase().as_str() {
        "string" => CsvColumnType::String,
        "int" | "byte" | "short" => CsvColumnType::Int,
        "long" => CsvColumnType::Long,
        "float" => CsvColumnType::Float,
        "double" => CsvColumnType::Double,
        "boolean" => CsvColumnType::Boolean,
        "string[]" => CsvColumnType::StringList,
        "int[]" | "byte[]" | "short[]" => CsvColumnType::IntList,
        "long[]" => CsvColumnType::LongList,
        "float[]" => CsvColumnType::FloatList,
        "double[]" => CsvColumnType::DoubleList,
        "boolean[]" => CsvColumnType::BooleanList,
        other => {
            return Err(semantic_error(
                path,
                Some(1),
                format!("unsupported neo4j-admin column type ':{other}' in '{raw}'"),
            ));
        }
    };
    Ok((name.to_string(), Some(ty)))
}

/// Parses a single property cell strictly according to its explicit column type,
/// list flag, or `Int -> Float -> String` inference.
pub(super) fn parse_property_value(
    path: &Path,
    line: u64,
    column_name: &str,
    raw: &str,
    ty: Option<CsvColumnType>,
    infer_list: bool,
    array_delimiter: char,
) -> Result<Value> {
    if infer_list {
        let items = raw
            .split(array_delimiter)
            .map(infer_scalar)
            .collect::<Vec<_>>();
        return Ok(Value::List(items));
    }
    match ty {
        None => Ok(infer_scalar(raw)),
        Some(CsvColumnType::String) => Ok(Value::String(raw.to_string())),
        Some(CsvColumnType::Int | CsvColumnType::Long) => parse_int(path, line, column_name, raw),
        Some(CsvColumnType::Float | CsvColumnType::Double) => {
            parse_float(path, line, column_name, raw)
        }
        Some(CsvColumnType::Boolean) => parse_bool(path, line, column_name, raw),
        Some(CsvColumnType::StringList) => Ok(Value::List(
            raw.split(array_delimiter)
                .map(|item| Value::String(item.to_string()))
                .collect(),
        )),
        Some(CsvColumnType::IntList | CsvColumnType::LongList) => raw
            .split(array_delimiter)
            .map(|item| parse_int(path, line, column_name, item))
            .collect::<Result<Vec<_>>>()
            .map(Value::List),
        Some(CsvColumnType::FloatList | CsvColumnType::DoubleList) => raw
            .split(array_delimiter)
            .map(|item| parse_float(path, line, column_name, item))
            .collect::<Result<Vec<_>>>()
            .map(Value::List),
        Some(CsvColumnType::BooleanList) => raw
            .split(array_delimiter)
            .map(|item| parse_bool(path, line, column_name, item))
            .collect::<Result<Vec<_>>>()
            .map(Value::List),
    }
}

/// Plain-mode scalar inference: `Int -> Float -> String`.
pub(super) fn infer_scalar(raw: &str) -> Value {
    if let Ok(value) = raw.parse::<i64>() {
        return Value::Int(value);
    }
    if let Ok(value) = raw.parse::<f64>()
        && value.is_finite()
    {
        return Value::Float(value);
    }
    Value::String(raw.to_string())
}

fn parse_int(path: &Path, line: u64, column_name: &str, raw: &str) -> Result<Value> {
    raw.parse::<i64>().map(Value::Int).map_err(|_| {
        semantic_error(
            path,
            Some(line),
            format!("column '{column_name}' expected integer, got '{raw}'"),
        )
    })
}

fn parse_float(path: &Path, line: u64, column_name: &str, raw: &str) -> Result<Value> {
    match raw.parse::<f64>() {
        Ok(value) if value.is_finite() => Ok(Value::Float(value)),
        _ => Err(semantic_error(
            path,
            Some(line),
            format!("column '{column_name}' expected finite float, got '{raw}'"),
        )),
    }
}

fn parse_bool(path: &Path, line: u64, column_name: &str, raw: &str) -> Result<Value> {
    match raw.to_ascii_lowercase().as_str() {
        "true" => Ok(Value::Bool(true)),
        "false" => Ok(Value::Bool(false)),
        _ => Err(semantic_error(
            path,
            Some(line),
            format!("column '{column_name}' expected boolean (true/false), got '{raw}'"),
        )),
    }
}
