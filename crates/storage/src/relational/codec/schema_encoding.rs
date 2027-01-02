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

//! One borrowed schema/value grammar for ordinary and checkpoint writers.

use super::*;

pub(crate) trait Sink {
    fn raw(&mut self, bytes: &[u8]) -> Result<(), RelationalError>;

    fn value(&mut self, item: &RelationalValue) -> Result<(), RelationalError>
    where
        Self: Sized,
    {
        value(self, item)
    }
}

pub(crate) struct Schema<'a> {
    pub(crate) materialized_view: Option<&'a MaterializedViewDefinition>,
    pub(crate) name: &'a str,
    pub(crate) columns: &'a [RelationalColumnSchema],
    pub(crate) primary_key: &'a [String],
    pub(crate) primary_key_suffix: &'a [String],
    pub(crate) unique_constraints: &'a [Vec<String>],
    pub(crate) foreign_keys: &'a [RelationalForeignKeySchema],
    pub(crate) indexes: &'a [RelationalIndexSchema],
}

impl<'a> From<&'a RelationalTableSchema> for Schema<'a> {
    fn from(schema: &'a RelationalTableSchema) -> Self {
        Self {
            materialized_view: schema.materialized_view.as_deref(),
            name: &schema.name,
            columns: &schema.columns,
            primary_key: &schema.primary_key,
            primary_key_suffix: &[],
            unique_constraints: &schema.unique_constraints,
            foreign_keys: &schema.foreign_keys,
            indexes: &schema.indexes,
        }
    }
}

pub(crate) fn count(
    sink: &mut impl Sink,
    len: usize,
    context: &str,
) -> Result<(), RelationalError> {
    let count = u32::try_from(len).map_err(|_| {
        RelationalError::Admission(format!("{context} count exceeds durable codec limit"))
    })?;
    sink.raw(&count.to_le_bytes())
}

pub(super) fn bytes(sink: &mut impl Sink, data: &[u8]) -> Result<(), RelationalError> {
    let len = u64::try_from(data.len())
        .map_err(|_| RelationalError::Admission("durable byte string is too large".into()))?;
    sink.raw(&len.to_le_bytes())?;
    sink.raw(data)
}

fn strings(sink: &mut impl Sink, values: &[String]) -> Result<(), RelationalError> {
    count(sink, values.len(), "string list")?;
    for item in values {
        bytes(sink, item.as_bytes())?;
    }
    Ok(())
}

pub(crate) fn row(sink: &mut impl Sink, row: &RelationalRow) -> Result<(), RelationalError> {
    count(sink, row.values().len(), "row values")?;
    for item in row.values() {
        sink.value(item)?;
    }
    Ok(())
}

pub(crate) fn scalar_tag(kind: RelationalScalarType) -> u8 {
    match kind {
        RelationalScalarType::Boolean => 1,
        RelationalScalarType::BigInt => 2,
        RelationalScalarType::DoublePrecision => 3,
        RelationalScalarType::Text => 4,
        RelationalScalarType::Bytea => 5,
        RelationalScalarType::Uuid => 6,
        RelationalScalarType::Vector(_) => 7,
        RelationalScalarType::Decimal(_) => 8,
        RelationalScalarType::Timestamp(_) => 9,
        RelationalScalarType::TimestampTz(_) => 10,
    }
}

pub(crate) fn value(sink: &mut impl Sink, item: &RelationalValue) -> Result<(), RelationalError> {
    match item {
        RelationalValue::Null => sink.raw(&[0]),
        RelationalValue::Boolean(value) => sink.raw(&[1, u8::from(*value)]),
        RelationalValue::BigInt(value) => {
            sink.raw(&[2])?;
            sink.raw(&value.to_le_bytes())
        }
        RelationalValue::Decimal(value) => {
            sink.raw(&[9])?;
            sink.raw(&value.to_le_bytes())
        }
        RelationalValue::Timestamp(value) => {
            sink.raw(&[10])?;
            let encoded = hawdb_core::sql_timestamp::encode_micros(value.get())
                .map_err(|error| RelationalError::Schema(error.to_string()))?;
            sink.raw(encoded.as_bytes())
        }
        RelationalValue::TimestampTz(value) => {
            sink.raw(&[11])?;
            let encoded = hawdb_core::sql_timestamp::encode_micros(value.get())
                .map_err(|error| RelationalError::Schema(error.to_string()))?;
            sink.raw(encoded.as_bytes())
        }
        RelationalValue::DoublePrecision(value) => {
            sink.raw(&[3])?;
            sink.raw(&value.to_bits().to_le_bytes())
        }
        RelationalValue::Text(value) => {
            sink.raw(&[4])?;
            bytes(sink, value.as_bytes())
        }
        RelationalValue::Bytea(value) => {
            sink.raw(&[5])?;
            bytes(sink, value)
        }
        RelationalValue::Vector(value) => {
            sink.raw(&[8])?;
            bytes(sink, value.encoded())
        }
        RelationalValue::Uuid(value) => {
            sink.raw(&[7])?;
            sink.raw(value.as_bytes())
        }
        RelationalValue::Overflow(reference) => {
            if !matches!(
                reference.scalar_type,
                RelationalScalarType::Text | RelationalScalarType::Bytea
            ) {
                return Err(RelationalError::Schema(
                    "overflow values require TEXT or BYTEA".into(),
                ));
            }
            sink.raw(&[6])?;
            sink.raw(reference.digest.as_bytes())?;
            sink.raw(&[scalar_tag(reference.scalar_type)])?;
            sink.raw(&reference.compressed_bytes.to_le_bytes())?;
            sink.raw(&reference.uncompressed_bytes.to_le_bytes())
        }
    }
}

fn action(value: RelationalReferentialAction) -> u8 {
    match value {
        RelationalReferentialAction::NoAction => 0,
        RelationalReferentialAction::Restrict => 1,
        RelationalReferentialAction::Cascade => 2,
    }
}

pub(crate) fn schema(sink: &mut impl Sink, schema: Schema<'_>) -> Result<(), RelationalError> {
    schema_for_layout(sink, schema, super::IndexSchemaLayout::Combined)
}

pub(super) fn schema_for_layout(
    sink: &mut impl Sink,
    schema: Schema<'_>,
    layout: super::IndexSchemaLayout,
) -> Result<(), RelationalError> {
    bytes(sink, schema.name.as_bytes())?;
    count(sink, schema.columns.len(), "table columns")?;
    for column in schema.columns {
        bytes(sink, column.name.as_bytes())?;
        sink.raw(&[scalar_tag(column.scalar_type)])?;
        if let RelationalScalarType::Vector(dimension) = column.scalar_type {
            sink.raw(&dimension.get().to_le_bytes())?;
        }
        if let RelationalScalarType::Timestamp(precision)
        | RelationalScalarType::TimestampTz(precision) = column.scalar_type
        {
            sink.raw(&[precision.get()])?;
        }
        if let RelationalScalarType::Decimal(kind) = column.scalar_type {
            sink.raw(&[kind.precision(), kind.scale()])?;
        }
        sink.raw(&[u8::from(column.nullable)])?;
        match &column.default {
            None => sink.raw(&[0])?,
            Some(RelationalColumnDefault::UuidV7) => sink.raw(&[2])?,
            Some(RelationalColumnDefault::CurrentTimestamp(kind)) => {
                sink.raw(&[3])?;
                sink.raw(&crate::relational::clock_default_bytes(*kind))?;
            }
            Some(RelationalColumnDefault::Identity(spec)) => {
                sink.raw(&[4])?;
                sink.raw(&crate::relational::identity_default_bytes(*spec))?;
            }
            Some(RelationalColumnDefault::Literal(value)) => {
                sink.raw(&[1])?;
                sink.value(value)?;
            }
        }
    }
    let keys = schema
        .primary_key
        .len()
        .checked_add(schema.primary_key_suffix.len())
        .ok_or_else(|| {
            RelationalError::Admission("string list count exceeds durable codec limit".into())
        })?;
    count(sink, keys, "string list")?;
    for key in schema.primary_key.iter().chain(schema.primary_key_suffix) {
        bytes(sink, key.as_bytes())?;
    }
    count(sink, schema.unique_constraints.len(), "unique constraints")?;
    for columns in schema.unique_constraints {
        strings(sink, columns)?;
    }
    count(sink, schema.foreign_keys.len(), "foreign keys")?;
    for foreign in schema.foreign_keys {
        strings(sink, &foreign.columns)?;
        bytes(sink, foreign.referenced_table.as_bytes())?;
        strings(sink, &foreign.referenced_columns)?;
        sink.raw(&[action(foreign.on_delete), action(foreign.on_update)])?;
    }
    count(sink, schema.indexes.len(), "indexes")?;
    for index in schema.indexes {
        bytes(sink, index.name.as_bytes())?;
        strings(sink, &index.columns)?;
        if layout.has_includes() {
            strings(sink, &index.included_columns)?;
        } else if !index.included_columns.is_empty() {
            return Err(RelationalError::Schema(
                "legacy relational schema cannot encode INCLUDE columns".into(),
            ));
        }
        sink.raw(&[u8::from(index.unique)])?;
        if layout.has_predicates() {
            sink.raw(&[u8::from(index.predicate.is_some())])?;
            if let Some(index_predicate) = &index.predicate {
                predicate(sink, index_predicate)?;
            }
        } else if index.predicate.is_some() {
            return Err(RelationalError::Schema(
                "legacy relational schema cannot encode a partial index".into(),
            ));
        }
    }
    materialized_view(sink, schema.materialized_view)
}

impl Sink for Encoder {
    fn raw(&mut self, bytes: &[u8]) -> Result<(), RelationalError> {
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn value(&mut self, item: &RelationalValue) -> Result<(), RelationalError> {
        Encoder::value(self, item)
    }
}

fn materialized_view(
    sink: &mut impl Sink,
    definition: Option<&MaterializedViewDefinition>,
) -> Result<(), RelationalError> {
    // Tag 0: none; 1: materialized view; 2: search index (source, column,
    // analyzer tag, physical layout tag). Readers refuse unknown tags rather
    // than guessing a layout.
    if let Some(spec) = definition.and_then(|view| view.search.as_ref()) {
        let view = definition.expect("search definition");
        sink.raw(&[2])?;
        bytes(sink, view.source.as_bytes())?;
        bytes(sink, spec.column.as_bytes())?;
        let layout_tag = match (spec.filter_columns.is_empty(), spec.backfill_pending) {
            (true, false) => super::super::materialized_view::SEARCH_INDEX_LAYOUT_TAG,
            (false, false) => super::super::materialized_view::SEARCH_INDEX_FILTERED_LAYOUT_TAG,
            (true, true) => {
                super::super::materialized_view::SEARCH_INDEX_PENDING_BACKFILL_LAYOUT_TAG
            }
            (false, true) => {
                super::super::materialized_view::SEARCH_INDEX_FILTERED_PENDING_BACKFILL_LAYOUT_TAG
            }
        };
        sink.raw(&[spec.analyzer.tag(), layout_tag])?;
        if !spec.filter_columns.is_empty() {
            strings(sink, &spec.filter_columns)?;
        }
        return Ok(());
    }
    sink.raw(&[u8::from(definition.is_some())])?;
    if let Some(view) = definition {
        bytes(sink, view.source.as_bytes())?;
        strings(sink, &view.group_by)?;
        count(sink, view.columns.len(), "materialized view columns")?;
        for column in &view.columns {
            bytes(sink, column.name.as_bytes())?;
            match &column.expression {
                MaterializedViewExpression::Column(name) => {
                    sink.raw(&[0])?;
                    bytes(sink, name.as_bytes())?;
                }
                MaterializedViewExpression::Count(None) => sink.raw(&[1])?,
                MaterializedViewExpression::Count(Some(name)) => {
                    sink.raw(&[2])?;
                    bytes(sink, name.as_bytes())?;
                }
                MaterializedViewExpression::Sum(name) => {
                    sink.raw(&[3])?;
                    bytes(sink, name.as_bytes())?;
                }
                MaterializedViewExpression::Min(name) => {
                    sink.raw(&[4])?;
                    bytes(sink, name.as_bytes())?;
                }
                MaterializedViewExpression::Max(name) => {
                    sink.raw(&[5])?;
                    bytes(sink, name.as_bytes())?;
                }
            }
        }
        sink.raw(&[u8::from(view.filter.is_some())])?;
        if let Some(filter) = &view.filter {
            predicate(sink, filter)?;
        }
    }
    Ok(())
}

pub(super) fn predicate(
    sink: &mut impl Sink,
    input: &RelationalPredicate,
) -> Result<(), RelationalError> {
    match input {
        RelationalPredicate::NumericCompare { left, op, right } => {
            sink.raw(&[5])?;
            super::numeric::encode(sink, left)?;
            sink.raw(&[comparison_tag(*op)])?;
            super::numeric::encode(sink, right)?;
        }
        RelationalPredicate::NumericIsNull {
            expression,
            negated,
        } => {
            sink.raw(&[6])?;
            super::numeric::encode(sink, expression)?;
            sink.raw(&[u8::from(*negated)])?;
        }
        RelationalPredicate::RowCompare { fields, op } => {
            sink.raw(&[7, comparison_tag(*op)])?;
            count(sink, fields.len(), "row comparison fields")?;
            let ordered = !matches!(
                op,
                RelationalComparisonOp::Eq | RelationalComparisonOp::NotEq
            );
            for field in fields {
                predicate(sink, &field.equality)?;
                if ordered {
                    predicate(
                        sink,
                        field.ordering.as_ref().ok_or_else(|| {
                            RelationalError::Durability(
                                "ordered row comparison field is missing its ordering predicate"
                                    .into(),
                            )
                        })?,
                    )?;
                } else if field.ordering.is_some() {
                    return Err(RelationalError::Durability(
                        "equality row comparison field has an ordering predicate".into(),
                    ));
                }
            }
        }
        RelationalPredicate::And(left, right) | RelationalPredicate::Or(left, right) => {
            sink.raw(&[u8::from(matches!(input, RelationalPredicate::Or(..)))])?;
            predicate(sink, left)?;
            predicate(sink, right)?;
        }
        RelationalPredicate::Not(inner) => {
            sink.raw(&[2])?;
            predicate(sink, inner)?;
        }
        RelationalPredicate::Compare { column, op, value } => {
            sink.raw(&[3])?;
            bytes(sink, column.as_bytes())?;
            sink.raw(&[comparison_tag(*op)])?;
            if matches!(value, RelationalValue::Overflow(_)) {
                return Err(RelationalError::Durability(
                    "WAL predicates and assignments must contain logical values".into(),
                ));
            }
            sink.value(value)?;
        }
        RelationalPredicate::IsNull { column, negated } => {
            sink.raw(&[4])?;
            bytes(sink, column.as_bytes())?;
            sink.raw(&[u8::from(*negated)])?;
        }
    }
    Ok(())
}

pub(super) fn comparison_tag(op: RelationalComparisonOp) -> u8 {
    match op {
        RelationalComparisonOp::Eq => 0,
        RelationalComparisonOp::NotEq => 1,
        RelationalComparisonOp::Lt => 2,
        RelationalComparisonOp::Lte => 3,
        RelationalComparisonOp::Gt => 4,
        RelationalComparisonOp::Gte => 5,
    }
}
