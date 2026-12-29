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

//! Hash the existing schema wire identity without retaining a full encoding.
//! Scratch capacity is admitted before allocation and retained through hashing.
//! Source schema/map ownership and allocator latency need separate accounting.

use super::*;
use crate::background::{CheckpointBytes, CheckpointWorkContext, CheckpointWorkError};

#[cfg(test)]
mod tests;

pub(super) fn work_error(error: CheckpointWorkError) -> RelationalIndexShadowError {
    match error.stop_reason() {
        Some(reason) => RelationalIndexShadowError::Stopped(reason),
        None => RelationalIndexShadowError::Admission(error.to_string()),
    }
}

pub(in crate::relational) fn relational_schema_digest_with_work_context(
    schema: &RelationalTableSchema,
    work: &CheckpointWorkContext,
) -> Result<Sha256Digest, RelationalIndexShadowError> {
    digest_with_include_metadata(schema, work, true)
}

pub(super) fn digest_with_include_metadata(
    schema: &RelationalTableSchema,
    work: &CheckpointWorkContext,
    include_metadata: bool,
) -> Result<Sha256Digest, RelationalIndexShadowError> {
    let mut output = SchemaDigest {
        hasher: IntegrityHasher::new(),
        work,
    };
    output.bytes(schema.name.as_bytes())?;
    output.count(schema.columns.len(), "columns")?;
    for column in &schema.columns {
        output.bytes(column.name.as_bytes())?;
        output.update(&[scalar_type_tag(column.scalar_type)])?;
        if let RelationalScalarType::Vector(dimension) = column.scalar_type {
            output.update(&dimension.get().to_le_bytes())?;
        }
        if let RelationalScalarType::Decimal(kind) = column.scalar_type {
            output.update(&[kind.precision(), kind.scale()])?;
        }
        if let RelationalScalarType::Timestamp(precision)
        | RelationalScalarType::TimestampTz(precision) = column.scalar_type
        {
            output.update(&[precision.get()])?;
        }
        output.update(&[u8::from(column.nullable)])?;
        match &column.default {
            None => output.update(&[0])?,
            Some(RelationalColumnDefault::Literal(value)) => {
                output.update(&[1])?;
                output.value(value)?;
            }
            Some(RelationalColumnDefault::UuidV7) => output.update(&[2])?,
            Some(RelationalColumnDefault::CurrentTimestamp(kind)) => {
                output.update(&[3])?;
                output.update(&crate::relational::clock_default_bytes(*kind))?;
            }
            Some(RelationalColumnDefault::Identity(spec)) => {
                output.update(&[4, u8::from(spec.always)])?;
                output.update(&spec.start.to_le_bytes())?;
                output.update(&spec.increment.to_le_bytes())?;
            }
        }
    }
    output.strings(&schema.primary_key)?;
    output.count(schema.unique_constraints.len(), "unique constraints")?;
    for columns in &schema.unique_constraints {
        output.strings(columns)?;
    }
    output.count(schema.foreign_keys.len(), "foreign keys")?;
    for foreign in &schema.foreign_keys {
        output.strings(&foreign.columns)?;
        output.bytes(foreign.referenced_table.as_bytes())?;
        output.strings(&foreign.referenced_columns)?;
        output.update(&[
            referential_action_tag(foreign.on_delete),
            referential_action_tag(foreign.on_update),
        ])?;
    }
    output.count(schema.indexes.len(), "indexes")?;
    for index in &schema.indexes {
        output.bytes(index.name.as_bytes())?;
        output.strings(&index.columns)?;
        if include_metadata {
            output.strings(&index.included_columns)?;
        }
        output.update(&[u8::from(index.unique)])?;
        if let Some(predicate) = &index.predicate {
            // Full-index schemas retain their legacy durable digest. Partial
            // indexes append an explicit marker and their predicate identity.
            output.update(&[1])?;
            output.predicate(predicate)?;
        }
    }
    work.checkpoint().map_err(work_error)?;
    Ok(output.hasher.finish().sha256)
}

struct SchemaDigest<'a> {
    hasher: IntegrityHasher,
    work: &'a CheckpointWorkContext,
}

impl SchemaDigest<'_> {
    fn update(&mut self, bytes: &[u8]) -> Result<(), RelationalIndexShadowError> {
        for block in bytes.chunks(64 * 1024) {
            let unit = self.work.start_unit().map_err(work_error)?;
            self.hasher.update(block);
            unit.finish();
        }
        self.work.checkpoint().map_err(work_error)
    }

    fn bytes(&mut self, bytes: &[u8]) -> Result<(), RelationalIndexShadowError> {
        let len = u32::try_from(bytes.len()).map_err(|_| {
            RelationalIndexShadowError::Admission("byte string length does not fit u32".into())
        })?;
        self.update(&len.to_le_bytes())?;
        self.update(bytes)
    }

    fn count(&mut self, count: usize, context: &str) -> Result<(), RelationalIndexShadowError> {
        let count = u32::try_from(count).map_err(|_| {
            RelationalIndexShadowError::Admission(format!("{context} count does not fit u32"))
        })?;
        self.update(&count.to_le_bytes())
    }

    fn strings(&mut self, values: &[String]) -> Result<(), RelationalIndexShadowError> {
        self.count(values.len(), "string list")?;
        for value in values {
            self.bytes(value.as_bytes())?;
        }
        self.work.checkpoint().map_err(work_error)
    }

    fn value(&mut self, value: &RelationalValue) -> Result<(), RelationalIndexShadowError> {
        if let RelationalValue::Vector(value) = value {
            self.update(&[8])?;
            return self.bytes(value.encoded());
        }
        let variable = match value {
            RelationalValue::Text(text) => Some((4, text.as_bytes())),
            RelationalValue::Bytea(bytes) => Some((5, bytes.as_slice())),
            _ => None,
        };
        if let Some((tag, bytes)) = variable {
            self.update(&[tag])?;
            let mut escaped = CheckpointBytes::zeroed(64 * 1024, self.work).map_err(work_error)?;
            // Zero escaping expands at most twofold. Each output/hash remains
            // at most 64 KiB, including an input made entirely of zero bytes.
            for block in bytes.chunks(32 * 1024) {
                let unit = self.work.start_unit().map_err(work_error)?;
                let scratch = escaped.as_mut_slice();
                let mut length = 0;
                for byte in block {
                    if *byte == 0 {
                        scratch[length..length + 2].copy_from_slice(&[0, 255]);
                        length += 2;
                    } else {
                        scratch[length] = *byte;
                        length += 1;
                    }
                }
                self.hasher.update(&scratch[..length]);
                unit.finish();
            }
            self.update(&[0, 0])
        } else {
            let unit = self.work.start_unit().map_err(work_error)?;
            // These exhaustively listed scalar encodings write at most 41
            // bytes through the unchanged ordinary codec. Variable encodings
            // use the bounded escaped scratch path above; no Vec can grow.
            match value {
                RelationalValue::Null
                | RelationalValue::Boolean(_)
                | RelationalValue::BigInt(_)
                | RelationalValue::DoublePrecision(_)
                | RelationalValue::Uuid(_)
                | RelationalValue::Timestamp(_)
                | RelationalValue::TimestampTz(_)
                | RelationalValue::Decimal(_) => {}
                RelationalValue::Vector(_) => return Err(
                    crate::relational::ordered_key::OrderedRelationalKeyError::UnsupportedVector
                        .into(),
                ),
                RelationalValue::Overflow(_) => {
                    return Err(crate::relational::ordered_key::OrderedRelationalKeyError::UnsupportedOverflow.into());
                }
                RelationalValue::Text(_) | RelationalValue::Bytea(_) => {
                    unreachable!("variable default uses escaped scratch")
                }
            }
            let memory = self.work.reserve_memory(48).map_err(work_error)?;
            let mut encoded = Vec::new();
            encoded.try_reserve_exact(48).map_err(|error| {
                work_error(self.work.record_failure(CheckpointWorkError::Allocation {
                    bytes: 48,
                    reason: error.to_string(),
                }))
            })?;
            if encoded.capacity() != 48 {
                return Err(work_error(self.work.record_failure(
                    CheckpointWorkError::Allocation {
                        bytes: 48,
                        reason: format!(
                            "allocator granted {} scalar bytes beyond admitted capacity 48",
                            encoded.capacity()
                        ),
                    },
                )));
            }
            encode_ordered_relational_value(&mut encoded, value)?;
            self.hasher.update(&encoded);
            drop(encoded);
            drop(memory);
            unit.finish();
            self.work.checkpoint().map_err(work_error)
        }
    }

    fn predicate(
        &mut self,
        predicate: &RelationalPredicate,
    ) -> Result<(), RelationalIndexShadowError> {
        match predicate {
            RelationalPredicate::And(left, right) | RelationalPredicate::Or(left, right) => {
                self.update(&[u8::from(matches!(predicate, RelationalPredicate::Or(..)))])?;
                self.predicate(left)?;
                self.predicate(right)
            }
            RelationalPredicate::Not(predicate) => {
                self.update(&[2])?;
                self.predicate(predicate)
            }
            RelationalPredicate::Compare { column, op, value } => {
                self.update(&[3])?;
                self.bytes(column.as_bytes())?;
                self.update(&[match op {
                    RelationalComparisonOp::Eq => 0,
                    RelationalComparisonOp::NotEq => 1,
                    RelationalComparisonOp::Lt => 2,
                    RelationalComparisonOp::Lte => 3,
                    RelationalComparisonOp::Gt => 4,
                    RelationalComparisonOp::Gte => 5,
                }])?;
                self.value(value)
            }
            RelationalPredicate::IsNull { column, negated } => {
                self.update(&[4])?;
                self.bytes(column.as_bytes())?;
                self.update(&[u8::from(*negated)])
            }
            RelationalPredicate::RowCompare { .. }
            | RelationalPredicate::NumericCompare { .. }
            | RelationalPredicate::NumericIsNull { .. } => {
                Err(RelationalIndexShadowError::Admission(
                    "partial-index schema contains an unsupported predicate".into(),
                ))
            }
        }
    }
}
