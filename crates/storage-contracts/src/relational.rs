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

//! Storage-neutral relational scalar, overflow reference, value, and key contracts.

use hawdb_core::{LogicalType, Uuid};
use hawdb_integrity::Sha256Digest;
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RelationalOverflowRef {
    pub digest: Sha256Digest,
    pub scalar_type: RelationalScalarType,
    pub compressed_bytes: u64,
    pub uncompressed_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RelationalScalarType {
    Boolean,
    BigInt,
    DoublePrecision,
    Decimal(hawdb_core::DecimalType),
    Text,
    Bytea,
    Uuid,
    Vector(hawdb_core::VectorDimension),
    /// `TIMESTAMP(p)`: local date and time, microseconds since 1970-01-01.
    Timestamp(hawdb_core::TimestampPrecision),
    /// `TIMESTAMPTZ(p)`: a UTC instant, microseconds since 1970-01-01.
    TimestampTz(hawdb_core::TimestampPrecision),
}

impl RelationalScalarType {
    /// Index identity is numeric for Decimal, independent of declaration scale,
    /// and chronological for timestamps, independent of declared precision.
    pub fn same_value_domain(self, other: Option<Self>) -> bool {
        matches!(
            (self, other),
            (Self::Decimal(_), Some(Self::Decimal(_)))
                | (Self::Timestamp(_), Some(Self::Timestamp(_)))
                | (Self::TimestampTz(_), Some(Self::TimestampTz(_)))
        ) || other == Some(self)
    }

    /// Whether a value of `value_type` belongs to this column type's domain
    /// for comparison and key lookup. Timestamp precision does not
    /// participate; other types require identical scalar types.
    pub fn value_type_matches(self, value_type: Option<Self>) -> bool {
        match (self, value_type) {
            (Self::Timestamp(_), Some(Self::Timestamp(_)))
            | (Self::TimestampTz(_), Some(Self::TimestampTz(_))) => true,
            _ => value_type == Some(self),
        }
    }

    /// Whether a non-NULL stored value has exactly this column type, including
    /// a timestamp rounded to the declared precision.
    pub fn holds(self, value: RelationalValueRef<'_>) -> bool {
        match (self, value) {
            (Self::Timestamp(precision), RelationalValueRef::Timestamp(value))
            | (Self::TimestampTz(precision), RelationalValueRef::TimestampTz(value)) => {
                precision.accepts(value.get())
            }
            (_, value) => value.scalar_type() == Some(self),
        }
    }

    pub fn accepts(self, value: RelationalValueRef<'_>) -> bool {
        match (self, value) {
            (_, RelationalValueRef::Null) => true,
            (Self::Decimal(kind), RelationalValueRef::Decimal(value)) => kind.accepts(value),
            (Self::Timestamp(precision), RelationalValueRef::Timestamp(value))
            | (Self::TimestampTz(precision), RelationalValueRef::TimestampTz(value)) => {
                precision.accepts(value.get())
            }
            (_, value) => value.scalar_type() == Some(self),
        }
    }

    pub const fn logical_type(self) -> LogicalType {
        match self {
            Self::Boolean => LogicalType::Boolean,
            Self::BigInt => LogicalType::Int64,
            Self::DoublePrecision => LogicalType::Float64,
            Self::Decimal(_) => LogicalType::Decimal,
            Self::Text => LogicalType::Text,
            Self::Bytea => LogicalType::Binary,
            Self::Uuid => LogicalType::Uuid,
            Self::Vector(dimension) => LogicalType::Vector(dimension),
            Self::Timestamp(_) => LogicalType::LocalDateTime,
            Self::TimestampTz(_) => LogicalType::DateTime,
        }
    }
}

#[derive(Debug, Clone)]
pub enum RelationalValue {
    Null,
    Boolean(bool),
    BigInt(i64),
    DoublePrecision(f64),
    Decimal(hawdb_core::Decimal),
    Text(String),
    Bytea(Vec<u8>),
    Vector(hawdb_core::Vector),
    Uuid(Uuid),
    /// Microseconds since 1970-01-01 00:00:00 (local, no zone).
    Timestamp(hawdb_core::sql_timestamp::TimestampMicros),
    /// Microseconds since 1970-01-01 00:00:00 UTC.
    TimestampTz(hawdb_core::sql_timestamp::TimestampMicros),
    Overflow(RelationalOverflowRef),
}

/// An allocation-free view over a relational scalar.
///
/// Variable-width inline values borrow their backing row page or resident row.
/// Call [`RelationalValueRef::to_owned_value`] only when the value must outlive
/// the current scan callback.
#[derive(Debug, Clone, Copy)]
pub enum RelationalValueRef<'a> {
    Null,
    Boolean(bool),
    BigInt(i64),
    DoublePrecision(f64),
    Decimal(hawdb_core::Decimal),
    Text(&'a str),
    Bytea(&'a [u8]),
    Vector(hawdb_core::VectorRef<'a>),
    Uuid(Uuid),
    /// Microseconds since 1970-01-01 00:00:00 (local, no zone).
    Timestamp(hawdb_core::sql_timestamp::TimestampMicros),
    /// Microseconds since 1970-01-01 00:00:00 UTC.
    TimestampTz(hawdb_core::sql_timestamp::TimestampMicros),
    Overflow(RelationalOverflowRef),
}

impl RelationalValue {
    pub fn as_ref(&self) -> RelationalValueRef<'_> {
        self.into()
    }

    pub fn scalar_type(&self) -> Option<RelationalScalarType> {
        match self {
            Self::Null => None,
            Self::Boolean(_) => Some(RelationalScalarType::Boolean),
            Self::BigInt(_) => Some(RelationalScalarType::BigInt),
            Self::DoublePrecision(_) => Some(RelationalScalarType::DoublePrecision),
            Self::Decimal(value) => Some(RelationalScalarType::Decimal(value.decimal_type())),
            Self::Text(_) => Some(RelationalScalarType::Text),
            Self::Bytea(_) => Some(RelationalScalarType::Bytea),
            Self::Vector(value) => Some(RelationalScalarType::Vector(value.dimension())),
            Self::Uuid(_) => Some(RelationalScalarType::Uuid),
            Self::Timestamp(_) => Some(RelationalScalarType::Timestamp(
                hawdb_core::TimestampPrecision::DEFAULT,
            )),
            Self::TimestampTz(_) => Some(RelationalScalarType::TimestampTz(
                hawdb_core::TimestampPrecision::DEFAULT,
            )),
            Self::Overflow(reference) => Some(reference.scalar_type),
        }
    }

    pub fn logical_type(&self) -> Option<LogicalType> {
        self.scalar_type().map(RelationalScalarType::logical_type)
    }

    pub fn estimated_payload_bytes(&self) -> usize {
        match self {
            Self::Null => 0,
            Self::Boolean(_) => 1,
            Self::BigInt(_) | Self::DoublePrecision(_) => 8,
            Self::Timestamp(value) | Self::TimestampTz(value) => {
                hawdb_core::sql_timestamp::encoded_micros_len(value.get())
            }
            Self::Decimal(_) => hawdb_core::Decimal::ENCODED_LEN,
            Self::Text(value) => value.len(),
            Self::Bytea(value) => value.len(),
            Self::Vector(value) => value.encoded().len(),
            Self::Uuid(_) => 16,
            Self::Overflow(_) => std::mem::size_of::<RelationalOverflowRef>(),
        }
    }

    fn kind_rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Boolean(_) => 1,
            Self::BigInt(_) => 2,
            Self::Decimal(_) => 9,
            Self::DoublePrecision(_) => 3,
            Self::Text(_) => 4,
            Self::Bytea(_) => 5,
            Self::Vector(_) => 8,
            Self::Uuid(_) => 6,
            Self::Overflow(_) => 7,
            Self::Timestamp(_) => 10,
            Self::TimestampTz(_) => 11,
        }
    }
}

impl<'a> RelationalValueRef<'a> {
    pub const fn scalar_type(self) -> Option<RelationalScalarType> {
        match self {
            Self::Null => None,
            Self::Boolean(_) => Some(RelationalScalarType::Boolean),
            Self::BigInt(_) => Some(RelationalScalarType::BigInt),
            Self::DoublePrecision(_) => Some(RelationalScalarType::DoublePrecision),
            Self::Decimal(value) => Some(RelationalScalarType::Decimal(value.decimal_type())),
            Self::Text(_) => Some(RelationalScalarType::Text),
            Self::Bytea(_) => Some(RelationalScalarType::Bytea),
            Self::Vector(value) => Some(RelationalScalarType::Vector(value.dimension())),
            Self::Uuid(_) => Some(RelationalScalarType::Uuid),
            Self::Timestamp(_) => Some(RelationalScalarType::Timestamp(
                hawdb_core::TimestampPrecision::DEFAULT,
            )),
            Self::TimestampTz(_) => Some(RelationalScalarType::TimestampTz(
                hawdb_core::TimestampPrecision::DEFAULT,
            )),
            Self::Overflow(reference) => Some(reference.scalar_type),
        }
    }

    pub const fn logical_type(self) -> Option<LogicalType> {
        match self.scalar_type() {
            Some(scalar_type) => Some(scalar_type.logical_type()),
            None => None,
        }
    }

    pub const fn estimated_payload_bytes(self) -> usize {
        match self {
            Self::Null => 0,
            Self::Boolean(_) => 1,
            Self::BigInt(_) | Self::DoublePrecision(_) => 8,
            Self::Timestamp(value) | Self::TimestampTz(value) => {
                hawdb_core::sql_timestamp::encoded_micros_len(value.get())
            }
            Self::Decimal(_) => hawdb_core::Decimal::ENCODED_LEN,
            Self::Text(value) => value.len(),
            Self::Bytea(value) => value.len(),
            Self::Vector(value) => value.encoded().len(),
            Self::Uuid(_) => 16,
            Self::Overflow(_) => std::mem::size_of::<RelationalOverflowRef>(),
        }
    }

    pub fn to_owned_value(self) -> RelationalValue {
        match self {
            Self::Null => RelationalValue::Null,
            Self::Boolean(value) => RelationalValue::Boolean(value),
            Self::BigInt(value) => RelationalValue::BigInt(value),
            Self::Decimal(value) => RelationalValue::Decimal(value),
            Self::DoublePrecision(value) => RelationalValue::DoublePrecision(value),
            Self::Text(value) => RelationalValue::Text(value.to_owned()),
            Self::Bytea(value) => RelationalValue::Bytea(value.to_vec()),
            Self::Vector(value) => RelationalValue::Vector(value.to_owned()),
            Self::Uuid(value) => RelationalValue::Uuid(value),
            Self::Timestamp(value) => RelationalValue::Timestamp(value),
            Self::TimestampTz(value) => RelationalValue::TimestampTz(value),
            Self::Overflow(reference) => RelationalValue::Overflow(reference),
        }
    }

    #[inline]
    const fn kind_rank(self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Boolean(_) => 1,
            Self::BigInt(_) => 2,
            Self::Decimal(_) => 9,
            Self::DoublePrecision(_) => 3,
            Self::Text(_) => 4,
            Self::Bytea(_) => 5,
            Self::Vector(_) => 8,
            Self::Uuid(_) => 6,
            Self::Overflow(_) => 7,
            Self::Timestamp(_) => 10,
            Self::TimestampTz(_) => 11,
        }
    }
}

impl<'a> From<&'a RelationalValue> for RelationalValueRef<'a> {
    fn from(value: &'a RelationalValue) -> Self {
        match value {
            RelationalValue::Null => Self::Null,
            RelationalValue::Boolean(value) => Self::Boolean(*value),
            RelationalValue::BigInt(value) => Self::BigInt(*value),
            RelationalValue::Decimal(value) => Self::Decimal(*value),
            RelationalValue::DoublePrecision(value) => Self::DoublePrecision(*value),
            RelationalValue::Text(value) => Self::Text(value),
            RelationalValue::Bytea(value) => Self::Bytea(value),
            RelationalValue::Vector(value) => Self::Vector(value.as_ref()),
            RelationalValue::Uuid(value) => Self::Uuid(*value),
            RelationalValue::Timestamp(value) => Self::Timestamp(*value),
            RelationalValue::TimestampTz(value) => Self::TimestampTz(*value),
            RelationalValue::Overflow(reference) => Self::Overflow(*reference),
        }
    }
}

impl PartialEq for RelationalValueRef<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        match (*self, *other) {
            (Self::BigInt(left), Self::BigInt(right)) => left == right,
            (Self::Text(left), Self::Text(right)) => left == right,
            (Self::Null, Self::Null) => true,
            (Self::Boolean(left), Self::Boolean(right)) => left == right,
            (Self::Decimal(left), Self::Decimal(right)) => left == right,
            // Match `f64::total_cmp` equality bit-for-bit (distinguishes -0.0/+0.0 and NaN payloads).
            (Self::DoublePrecision(left), Self::DoublePrecision(right)) => {
                left.to_bits() == right.to_bits()
            }
            (Self::Bytea(left), Self::Bytea(right)) => left == right,
            (Self::Vector(left), Self::Vector(right)) => left == right,
            (Self::Uuid(left), Self::Uuid(right)) => left == right,
            (Self::Timestamp(left), Self::Timestamp(right))
            | (Self::TimestampTz(left), Self::TimestampTz(right)) => left == right,
            (Self::Overflow(left), Self::Overflow(right)) => left == right,
            _ => false,
        }
    }
}

impl Eq for RelationalValueRef<'_> {}

impl PartialOrd for RelationalValueRef<'_> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RelationalValueRef<'_> {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        match (*self, *other) {
            (Self::BigInt(left), Self::BigInt(right)) => left.cmp(&right),
            (Self::Text(left), Self::Text(right)) => left.cmp(right),
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Boolean(left), Self::Boolean(right)) => left.cmp(&right),
            (Self::Decimal(left), Self::Decimal(right)) => left.cmp(&right),
            (Self::DoublePrecision(left), Self::DoublePrecision(right)) => left.total_cmp(&right),
            (Self::Bytea(left), Self::Bytea(right)) => left.cmp(right),
            (Self::Vector(left), Self::Vector(right)) => left.cmp(&right),
            (Self::Uuid(left), Self::Uuid(right)) => left.cmp(&right),
            (Self::Timestamp(left), Self::Timestamp(right))
            | (Self::TimestampTz(left), Self::TimestampTz(right)) => left.cmp(&right),
            (Self::Overflow(left), Self::Overflow(right)) => left.cmp(&right),
            _ => self.kind_rank().cmp(&other.kind_rank()),
        }
    }
}

impl PartialEq for RelationalValue {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::BigInt(left), Self::BigInt(right)) => left == right,
            (Self::Text(left), Self::Text(right)) => left == right,
            (Self::Null, Self::Null) => true,
            (Self::Boolean(left), Self::Boolean(right)) => left == right,
            (Self::Decimal(left), Self::Decimal(right)) => left == right,
            // Match `f64::total_cmp` equality bit-for-bit (distinguishes -0.0/+0.0 and NaN payloads).
            (Self::DoublePrecision(left), Self::DoublePrecision(right)) => {
                left.to_bits() == right.to_bits()
            }
            (Self::Bytea(left), Self::Bytea(right)) => left == right,
            (Self::Vector(left), Self::Vector(right)) => left == right,
            (Self::Uuid(left), Self::Uuid(right)) => left == right,
            (Self::Timestamp(left), Self::Timestamp(right))
            | (Self::TimestampTz(left), Self::TimestampTz(right)) => left == right,
            (Self::Overflow(left), Self::Overflow(right)) => left == right,
            _ => false,
        }
    }
}

impl Eq for RelationalValue {}

impl PartialOrd for RelationalValue {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RelationalValue {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::BigInt(left), Self::BigInt(right)) => left.cmp(right),
            (Self::Text(left), Self::Text(right)) => left.cmp(right),
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Boolean(left), Self::Boolean(right)) => left.cmp(right),
            (Self::Decimal(left), Self::Decimal(right)) => left.cmp(right),
            (Self::DoublePrecision(left), Self::DoublePrecision(right)) => left.total_cmp(right),
            (Self::Bytea(left), Self::Bytea(right)) => left.cmp(right),
            (Self::Vector(left), Self::Vector(right)) => left.cmp(right),
            (Self::Uuid(left), Self::Uuid(right)) => left.cmp(right),
            (Self::Timestamp(left), Self::Timestamp(right))
            | (Self::TimestampTz(left), Self::TimestampTz(right)) => left.cmp(right),
            (Self::Overflow(left), Self::Overflow(right)) => left.cmp(right),
            _ => self.kind_rank().cmp(&other.kind_rank()),
        }
    }
}

impl Hash for RelationalValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.kind_rank().hash(state);
        match self {
            Self::Null => {}
            Self::Boolean(value) => value.hash(state),
            Self::BigInt(value) => value.hash(state),
            Self::Decimal(value) => value.hash(state),
            Self::DoublePrecision(value) => value.to_bits().hash(state),
            Self::Text(value) => value.hash(state),
            Self::Bytea(value) => value.hash(state),
            Self::Vector(value) => value.hash(state),
            Self::Uuid(value) => value.hash(state),
            Self::Timestamp(value) | Self::TimestampTz(value) => value.hash(state),
            Self::Overflow(reference) => reference.hash(state),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RelationalKey(pub Vec<RelationalValue>);

#[cfg(test)]
mod cmp_tests {
    use super::*;

    #[test]
    fn eq_and_ord_agree_for_owned_and_borrowed_values() {
        let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan_b = f64::from_bits(0x7ff8_0000_0000_0002);
        let values = vec![
            RelationalValue::Null,
            RelationalValue::Boolean(false),
            RelationalValue::Boolean(true),
            RelationalValue::BigInt(-1),
            RelationalValue::BigInt(0),
            RelationalValue::BigInt(42),
            RelationalValue::DoublePrecision(-0.0),
            RelationalValue::DoublePrecision(0.0),
            RelationalValue::DoublePrecision(nan_a),
            RelationalValue::DoublePrecision(nan_b),
            RelationalValue::Text("a".into()),
            RelationalValue::Text("b".into()),
            RelationalValue::Bytea(vec![1]),
            RelationalValue::Bytea(vec![2]),
            RelationalValue::Uuid(Uuid::from_bytes([0; 16])),
            RelationalValue::Uuid(Uuid::from_bytes([1; 16])),
        ];
        for (i, left) in values.iter().enumerate() {
            for (j, right) in values.iter().enumerate() {
                let ord = left.cmp(right);
                assert_eq!(
                    left == right,
                    ord == Ordering::Equal,
                    "{left:?} vs {right:?}"
                );
                assert_eq!(ord == Ordering::Equal, i == j, "{left:?} vs {right:?}");
                let left_ref = RelationalValueRef::from(left);
                let right_ref = RelationalValueRef::from(right);
                assert_eq!(
                    left_ref.cmp(&right_ref),
                    ord,
                    "ref cmp {left:?} vs {right:?}"
                );
                assert_eq!(
                    left_ref == right_ref,
                    ord == Ordering::Equal,
                    "ref eq {left:?} vs {right:?}"
                );
            }
        }
    }
}
