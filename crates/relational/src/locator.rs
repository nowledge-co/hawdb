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

use hawdb_core::{HawDBError, Result};
use hawdb_executor::columnar::RelationalRowLocator;
use hawdb_executor::external_order::ExternalOrderRecord;
use hawdb_expression::BindingId;
use hawdb_sql::{SqlNullOrder, SqlOrderDirection};
use hawdb_storage::relational::{
    RelationalKey, RelationalScalarType, RelationalTableSchema, RelationalValue,
};
use std::cmp::Ordering;
use std::io::{Cursor, Read};

const TYPED_LOCATOR_RECORD_VERSION: u8 = 1;
const HASH_SPILL_LOCATOR_RECORD_VERSION: u8 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowSetLocator {
    rows: Box<[Option<RelationalRowLocator>]>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelationalSortKey {
    value: RelationalValue,
    direction: SqlOrderDirection,
    nulls: SqlNullOrder,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelationalSortRecord {
    sort_keys: Box<[RelationalSortKey]>,
    locator: RelationalRowSetLocator,
}

impl RelationalRowSetLocator {
    pub fn new(rows: Vec<Option<RelationalRowLocator>>) -> Self {
        Self {
            rows: rows.into_boxed_slice(),
        }
    }

    pub fn rows(&self) -> &[Option<RelationalRowLocator>] {
        &self.rows
    }

    /// Encodes a compact, typed reference to relational rows for a spill run.
    ///
    /// The payload deliberately carries only primary-key locators. The executor
    /// must re-read rows from the query snapshot before evaluating join keys or
    /// residual predicates, so spill files never retain a second copy of rows.
    pub fn encode_hash_spill_record(&self) -> Result<Vec<u8>> {
        let mut output = Vec::new();
        output.push(HASH_SPILL_LOCATOR_RECORD_VERSION);
        write_len(&mut output, self.rows.len())?;
        for locator in &self.rows {
            match locator {
                None => output.push(0),
                Some(locator) => {
                    output.push(1);
                    output.extend_from_slice(&locator.table_id().to_le_bytes());
                    write_len(&mut output, locator.primary_key().0.len())?;
                    for value in &locator.primary_key().0 {
                        write_relational_value(&mut output, value, false)?;
                    }
                }
            }
        }
        Ok(output)
    }

    pub fn decode_hash_spill_record(input: &[u8]) -> Result<Self> {
        let mut cursor = Cursor::new(input);
        if read_u8(&mut cursor)? != HASH_SPILL_LOCATOR_RECORD_VERSION {
            return Err(invalid_typed_record(
                "unsupported hash spill locator version",
            ));
        }
        let locator_count = read_len(&mut cursor, input.len())?;
        let mut rows = Vec::with_capacity(locator_count);
        for _ in 0..locator_count {
            match read_u8(&mut cursor)? {
                0 => rows.push(None),
                1 => {
                    let table_id = read_u32(&mut cursor)?;
                    let value_count = read_len(&mut cursor, input.len())?;
                    let mut values = Vec::with_capacity(value_count);
                    for _ in 0..value_count {
                        values.push(read_relational_value(&mut cursor, input.len(), false)?);
                    }
                    rows.push(Some(RelationalRowLocator::new(
                        table_id,
                        RelationalKey(values),
                    )));
                }
                _ => {
                    return Err(invalid_typed_record(
                        "invalid hash spill locator presence tag",
                    ))
                }
            }
        }
        if cursor.position() != input.len() as u64 {
            return Err(invalid_typed_record("trailing hash spill locator bytes"));
        }
        Ok(Self::new(rows))
    }

    pub fn memory_bytes(&self) -> usize {
        self.rows.iter().fold(
            std::mem::size_of::<Self>().saturating_add(
                self.rows
                    .len()
                    .saturating_mul(std::mem::size_of::<Option<RelationalRowLocator>>()),
            ),
            |total, locator| {
                locator.as_ref().map_or(total, |locator| {
                    total.saturating_add(locator.allocated_bytes())
                })
            },
        )
    }
}

impl RelationalSortKey {
    pub fn new(
        value: RelationalValue,
        direction: SqlOrderDirection,
        nulls: SqlNullOrder,
    ) -> Result<Self> {
        if matches!(value, RelationalValue::Overflow(_)) {
            return Err(HawDBError::Execution(
                "ORDER BY requires overflow hydration before qualification".to_string(),
            ));
        }
        Ok(Self {
            value,
            direction,
            nulls,
        })
    }

    fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(self.value.estimated_payload_bytes())
    }

    fn compare(&self, other: &Self) -> Ordering {
        debug_assert_eq!(self.direction, other.direction);
        debug_assert_eq!(self.nulls, other.nulls);
        compare_sort_values(&self.value, &other.value, self.direction, self.nulls)
    }
}

fn compare_sort_values(
    left: &RelationalValue,
    right: &RelationalValue,
    direction: SqlOrderDirection,
    nulls: SqlNullOrder,
) -> Ordering {
    let left_null = matches!(left, RelationalValue::Null);
    let right_null = matches!(right, RelationalValue::Null);
    if left_null || right_null {
        let nulls_first = match nulls {
            SqlNullOrder::First => true,
            SqlNullOrder::Last => false,
            SqlNullOrder::DialectDefault => direction == SqlOrderDirection::Desc,
        };
        return match (left_null, right_null, nulls_first) {
            (true, true, _) => Ordering::Equal,
            (true, false, true) | (false, true, false) => Ordering::Less,
            (true, false, false) | (false, true, true) => Ordering::Greater,
            (false, false, _) => unreachable!("null branch requires at least one null"),
        };
    }
    match direction {
        SqlOrderDirection::Asc => left.cmp(right),
        SqlOrderDirection::Desc => left.cmp(right).reverse(),
    }
}

fn cloned_relational_key_allocated_bytes(key: &RelationalKey) -> usize {
    key.0
        .len()
        .saturating_mul(std::mem::size_of::<RelationalValue>())
        .saturating_add(
            key.0
                .iter()
                .map(|value| match value {
                    RelationalValue::Text(value) => value.len(),
                    RelationalValue::Bytea(value) => value.len(),
                    RelationalValue::Vector(value) => value.encoded().len(),
                    RelationalValue::Null
                    | RelationalValue::Boolean(_)
                    | RelationalValue::BigInt(_)
                    | RelationalValue::DoublePrecision(_)
                    | RelationalValue::Decimal(_)
                    | RelationalValue::Uuid(_)
                    | RelationalValue::Timestamp(_)
                    | RelationalValue::TimestampTz(_)
                    | RelationalValue::Overflow(_) => 0,
                })
                .sum::<usize>(),
        )
}

impl RelationalSortRecord {
    pub fn new(sort_keys: Vec<RelationalSortKey>, locator: RelationalRowSetLocator) -> Self {
        Self {
            sort_keys: sort_keys.into_boxed_slice(),
            locator,
        }
    }

    pub fn into_locator(self) -> RelationalRowSetLocator {
        self.locator
    }

    /// Compares borrowed sort values against `other` in sort order without
    /// cloning values or building a [`RelationalRowSetLocator`].
    ///
    /// Returns [`Ordering::Less`] when `sort_values` orders strictly before `other`.
    pub fn compare_borrowed(
        sort_values: &[&RelationalValue],
        specs: &[(SqlOrderDirection, SqlNullOrder)],
        other: &Self,
    ) -> Ordering {
        debug_assert_eq!(sort_values.len(), specs.len());
        for ((value, &(direction, nulls)), right) in
            sort_values.iter().zip(specs).zip(&other.sort_keys)
        {
            debug_assert_eq!(direction, right.direction);
            debug_assert_eq!(nulls, right.nulls);
            let ordering = compare_sort_values(value, &right.value, direction, nulls);
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        sort_values.len().cmp(&other.sort_keys.len())
    }

    /// Returns the exact [`ExternalOrderRecord::memory_bytes`] a record built
    /// by cloning `sort_values` and `primary_keys` will report.
    pub fn estimated_memory_bytes_borrowed(
        sort_values: &[&RelationalValue],
        primary_keys: &[Option<&RelationalKey>],
    ) -> usize {
        let sort_key_bytes = sort_values.iter().fold(0usize, |total, value| {
            total
                .saturating_add(std::mem::size_of::<RelationalSortKey>())
                .saturating_add(value.estimated_payload_bytes())
        });
        let locator_bytes = primary_keys.iter().fold(
            std::mem::size_of::<RelationalRowSetLocator>().saturating_add(
                primary_keys
                    .len()
                    .saturating_mul(std::mem::size_of::<Option<RelationalRowLocator>>()),
            ),
            |total, key| {
                key.map_or(total, |key| {
                    total.saturating_add(cloned_relational_key_allocated_bytes(key))
                })
            },
        );
        std::mem::size_of::<Self>()
            .saturating_add(sort_key_bytes)
            .saturating_add(locator_bytes)
    }
}

impl ExternalOrderRecord for RelationalSortRecord {
    fn compare(&self, other: &Self) -> Ordering {
        for (left, right) in self.sort_keys.iter().zip(&other.sort_keys) {
            let ordering = left.compare(right);
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        self.sort_keys.len().cmp(&other.sort_keys.len())
    }

    fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(
                self.sort_keys
                    .iter()
                    .map(RelationalSortKey::memory_bytes)
                    .sum::<usize>(),
            )
            .saturating_add(self.locator.memory_bytes())
    }

    fn encoded_len(&self) -> Result<usize> {
        typed_record_encoded_len(self)
    }

    fn encode(&self, output: &mut Vec<u8>) -> Result<()> {
        encode_typed_record(self, output)
    }

    fn decode(input: &[u8]) -> Result<Self> {
        decode_typed_record(input)
    }
}

pub struct RelationalLocatorLayout<'a> {
    pub bindings: Vec<RelationalLocatorBindingLayout<'a>>,
}

pub struct RelationalLocatorBindingLayout<'a> {
    pub binding: BindingId,
    pub table: &'a str,
    pub qualifier: &'a str,
    pub schema: &'a RelationalTableSchema,
    primary_key_types: Vec<RelationalScalarType>,
}

impl<'a> RelationalLocatorLayout<'a> {
    pub fn from_bindings(
        bindings: impl IntoIterator<Item = (BindingId, &'a str, &'a str, &'a RelationalTableSchema)>,
    ) -> Result<Self> {
        bindings
            .into_iter()
            .map(|(binding, table, qualifier, schema)| {
                RelationalLocatorBindingLayout::new(binding, table, qualifier, schema)
            })
            .collect::<Result<Vec<_>>>()
            .map(|bindings| Self { bindings })
    }

    pub fn validate(&self, locator: &RelationalRowSetLocator) -> Result<()> {
        if locator.rows.len() != self.bindings.len() {
            return Err(HawDBError::Execution(format!(
                "typed relational locator has {} bindings but the query layout requires {}",
                locator.rows.len(),
                self.bindings.len()
            )));
        }
        for (table_id, (locator, layout)) in locator.rows.iter().zip(&self.bindings).enumerate() {
            let Some(locator) = locator else {
                continue;
            };
            let expected_table_id = u32::try_from(table_id).map_err(|_| {
                HawDBError::Execution(
                    "typed relational locator table count exceeds u32".to_string(),
                )
            })?;
            if locator.table_id() != expected_table_id {
                return Err(HawDBError::Execution(format!(
                    "typed relational locator table id {} does not match layout slot {expected_table_id}",
                    locator.table_id()
                )));
            }
            layout.validate_primary_key(locator.primary_key())?;
        }
        Ok(())
    }
}

impl<'a> RelationalLocatorBindingLayout<'a> {
    fn new(
        binding: BindingId,
        table: &'a str,
        qualifier: &'a str,
        schema: &'a RelationalTableSchema,
    ) -> Result<Self> {
        let mut primary_key_types = schema
            .primary_key
            .iter()
            .map(|column| {
                schema
                    .column_position(column)
                    .map(|position| schema.columns[position].scalar_type)
                    .ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "relational locator layout references unknown primary-key column {column} in table {table}"
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        if schema.primary_key.is_empty() {
            primary_key_types.push(RelationalScalarType::BigInt);
        }
        Ok(Self {
            binding,
            table,
            qualifier,
            schema,
            primary_key_types,
        })
    }

    fn validate_primary_key(&self, key: &RelationalKey) -> Result<()> {
        if key.0.len() != self.primary_key_types.len() {
            return Err(HawDBError::Execution(format!(
                "typed relational locator for table {} has {} key values but the schema requires {}",
                self.table,
                key.0.len(),
                self.primary_key_types.len()
            )));
        }
        for (value, scalar_type) in key.0.iter().zip(&self.primary_key_types) {
            let matches = matches!(
                (scalar_type, value),
                (RelationalScalarType::Boolean, RelationalValue::Boolean(_))
                    | (RelationalScalarType::BigInt, RelationalValue::BigInt(_))
                    | (
                        RelationalScalarType::DoublePrecision,
                        RelationalValue::DoublePrecision(_)
                    )
                    | (RelationalScalarType::Text, RelationalValue::Text(_))
                    | (RelationalScalarType::Bytea, RelationalValue::Bytea(_))
                    | (RelationalScalarType::Uuid, RelationalValue::Uuid(_))
                    | (
                        RelationalScalarType::Decimal(_),
                        RelationalValue::Decimal(_)
                    )
                    | (
                        RelationalScalarType::Timestamp(_),
                        RelationalValue::Timestamp(_)
                    )
                    | (
                        RelationalScalarType::TimestampTz(_),
                        RelationalValue::TimestampTz(_)
                    )
            );
            if !matches {
                return Err(HawDBError::Execution(format!(
                    "typed relational locator key for table {} does not match schema type {scalar_type:?}",
                    self.table
                )));
            }
        }
        Ok(())
    }
}

fn typed_record_encoded_len(record: &RelationalSortRecord) -> Result<usize> {
    let mut len = 1usize;
    len = checked_add(len, 4, "sort-key count")?;
    for key in &record.sort_keys {
        len = checked_add(len, 2, "sort-key metadata")?;
        len = checked_add(len, relational_value_encoded_len(&key.value)?, "sort key")?;
    }
    len = checked_add(len, 4, "locator count")?;
    for locator in &record.locator.rows {
        len = checked_add(len, 1, "locator presence")?;
        let Some(locator) = locator else {
            continue;
        };
        len = checked_add(len, 8, "locator metadata")?;
        for value in &locator.primary_key().0 {
            len = checked_add(len, relational_value_encoded_len(value)?, "primary key")?;
        }
    }
    Ok(len)
}

fn encode_typed_record(record: &RelationalSortRecord, output: &mut Vec<u8>) -> Result<()> {
    output.push(TYPED_LOCATOR_RECORD_VERSION);
    write_len(output, record.sort_keys.len())?;
    for key in &record.sort_keys {
        output.push(match key.direction {
            SqlOrderDirection::Asc => 0,
            SqlOrderDirection::Desc => 1,
        });
        output.push(match key.nulls {
            SqlNullOrder::DialectDefault => 0,
            SqlNullOrder::First => 1,
            SqlNullOrder::Last => 2,
        });
        write_relational_value(output, &key.value, true)?;
    }
    write_len(output, record.locator.rows.len())?;
    for locator in &record.locator.rows {
        match locator {
            None => output.push(0),
            Some(locator) => {
                output.push(1);
                output.extend_from_slice(&locator.table_id().to_le_bytes());
                write_len(output, locator.primary_key().0.len())?;
                for value in &locator.primary_key().0 {
                    write_relational_value(output, value, false)?;
                }
            }
        }
    }
    Ok(())
}

fn decode_typed_record(input: &[u8]) -> Result<RelationalSortRecord> {
    let mut cursor = Cursor::new(input);
    if read_u8(&mut cursor)? != TYPED_LOCATOR_RECORD_VERSION {
        return Err(invalid_typed_record("unsupported version"));
    }
    let sort_key_count = read_len(&mut cursor, input.len())?;
    let mut sort_keys = Vec::with_capacity(sort_key_count);
    for _ in 0..sort_key_count {
        let direction = match read_u8(&mut cursor)? {
            0 => SqlOrderDirection::Asc,
            1 => SqlOrderDirection::Desc,
            _ => return Err(invalid_typed_record("invalid sort direction")),
        };
        let nulls = match read_u8(&mut cursor)? {
            0 => SqlNullOrder::DialectDefault,
            1 => SqlNullOrder::First,
            2 => SqlNullOrder::Last,
            _ => return Err(invalid_typed_record("invalid null ordering")),
        };
        sort_keys.push(RelationalSortKey {
            value: read_relational_value(&mut cursor, input.len(), true)?,
            direction,
            nulls,
        });
    }
    let locator_count = read_len(&mut cursor, input.len())?;
    let mut rows = Vec::with_capacity(locator_count);
    for _ in 0..locator_count {
        match read_u8(&mut cursor)? {
            0 => rows.push(None),
            1 => {
                let table_id = read_u32(&mut cursor)?;
                let value_count = read_len(&mut cursor, input.len())?;
                let mut values = Vec::with_capacity(value_count);
                for _ in 0..value_count {
                    values.push(read_relational_value(&mut cursor, input.len(), false)?);
                }
                rows.push(Some(RelationalRowLocator::new(
                    table_id,
                    RelationalKey(values),
                )));
            }
            _ => return Err(invalid_typed_record("invalid locator presence tag")),
        }
    }
    if cursor.position() != input.len() as u64 {
        return Err(invalid_typed_record("trailing bytes"));
    }
    Ok(RelationalSortRecord::new(
        sort_keys,
        RelationalRowSetLocator::new(rows),
    ))
}

fn relational_value_encoded_len(value: &RelationalValue) -> Result<usize> {
    match value {
        RelationalValue::Null => Ok(1),
        RelationalValue::Boolean(_) => Ok(2),
        RelationalValue::BigInt(_) | RelationalValue::DoublePrecision(_) => Ok(9),
        RelationalValue::Timestamp(value) | RelationalValue::TimestampTz(value) => {
            Ok(1 + hawdb_core::sql_timestamp::encoded_micros_len(value.get()))
        }
        RelationalValue::Text(value) => checked_add(5, value.len(), "text value"),
        RelationalValue::Bytea(value) => checked_add(5, value.len(), "bytea value"),
        RelationalValue::Vector(value) => checked_add(5, value.encoded().len(), "vector value"),
        RelationalValue::Uuid(_) => Ok(17),
        RelationalValue::Decimal(_) => Ok(18),
        RelationalValue::Overflow(_) => Err(HawDBError::Execution(
            "typed relational locator cannot spill an overflow reference".to_string(),
        )),
    }
}

fn write_relational_value(
    output: &mut Vec<u8>,
    value: &RelationalValue,
    allow_null: bool,
) -> Result<()> {
    match value {
        RelationalValue::Null if allow_null => output.push(0),
        RelationalValue::Null => {
            return Err(HawDBError::Execution(
                "typed relational locator contains a null primary-key value".to_string(),
            ));
        }
        RelationalValue::Boolean(value) => {
            output.push(1);
            output.push(u8::from(*value));
        }
        RelationalValue::BigInt(value) => {
            output.push(2);
            output.extend_from_slice(&value.to_le_bytes());
        }
        RelationalValue::DoublePrecision(value) => {
            output.push(3);
            output.extend_from_slice(&value.to_bits().to_le_bytes());
        }
        RelationalValue::Decimal(value) => {
            output.push(8);
            output.extend_from_slice(&value.to_le_bytes());
        }
        RelationalValue::Text(value) => {
            output.push(4);
            write_bytes(output, value.as_bytes())?;
        }
        RelationalValue::Bytea(value) => {
            output.push(5);
            write_bytes(output, value)?;
        }
        RelationalValue::Vector(value) => {
            output.push(7);
            write_bytes(output, value.encoded())?;
        }
        RelationalValue::Uuid(value) => {
            output.push(6);
            output.extend_from_slice(value.as_bytes());
        }
        RelationalValue::Timestamp(value) => {
            output.push(9);
            output.extend_from_slice(
                hawdb_core::sql_timestamp::encode_micros(value.get())?.as_bytes(),
            );
        }
        RelationalValue::TimestampTz(value) => {
            output.push(10);
            output.extend_from_slice(
                hawdb_core::sql_timestamp::encode_micros(value.get())?.as_bytes(),
            );
        }
        RelationalValue::Overflow(_) => {
            return Err(HawDBError::Execution(
                "typed relational locator cannot spill an overflow reference".to_string(),
            ));
        }
    }
    Ok(())
}

fn read_relational_value(
    input: &mut Cursor<&[u8]>,
    record_bytes: usize,
    allow_null: bool,
) -> Result<RelationalValue> {
    Ok(match read_u8(input)? {
        0 if allow_null => RelationalValue::Null,
        0 => return Err(invalid_typed_record("null primary-key value")),
        1 => match read_u8(input)? {
            0 => RelationalValue::Boolean(false),
            1 => RelationalValue::Boolean(true),
            _ => return Err(invalid_typed_record("invalid boolean value")),
        },
        2 => RelationalValue::BigInt(i64::from_le_bytes(read_array(input)?)),
        3 => {
            RelationalValue::DoublePrecision(f64::from_bits(u64::from_le_bytes(read_array(input)?)))
        }
        4 => RelationalValue::Text(
            String::from_utf8(read_bytes(input, record_bytes)?)
                .map_err(|_| invalid_typed_record("invalid UTF-8 text"))?,
        ),
        5 => RelationalValue::Bytea(read_bytes(input, record_bytes)?),
        6 => RelationalValue::Uuid(hawdb_core::Uuid::from_bytes(read_array(input)?)),
        7 => RelationalValue::Vector(
            hawdb_core::Vector::from_encoded(read_bytes(input, record_bytes)?)
                .map_err(|_| invalid_typed_record("invalid vector value"))?,
        ),
        8 => RelationalValue::Decimal(
            hawdb_core::Decimal::from_le_bytes(read_array(input)?)
                .map_err(|_| invalid_typed_record("invalid Decimal value"))?,
        ),
        tag @ (9 | 10) => {
            let narrow = i64::from_le_bytes(read_array(input)?);
            let excess = if narrow == hawdb_core::sql_timestamp::EXTENDED_MICROS {
                Some(u64::from_le_bytes(read_array(input)?))
            } else {
                None
            };
            let micros = hawdb_core::sql_timestamp::join_micros(narrow, excess)
                .map_err(|_| invalid_typed_record("invalid TIMESTAMP value"))?;
            if tag == 9 {
                RelationalValue::Timestamp(micros.into())
            } else {
                RelationalValue::TimestampTz(micros.into())
            }
        }
        _ => return Err(invalid_typed_record("invalid relational value tag")),
    })
}

fn checked_add(left: usize, right: usize, field: &str) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| HawDBError::Execution(format!("typed relational {field} size overflow")))
}

fn write_len(output: &mut Vec<u8>, value: usize) -> Result<()> {
    output.extend_from_slice(
        &u32::try_from(value)
            .map_err(|_| {
                HawDBError::Execution("typed relational collection exceeds u32".to_string())
            })?
            .to_le_bytes(),
    );
    Ok(())
}

fn write_bytes(output: &mut Vec<u8>, value: &[u8]) -> Result<()> {
    write_len(output, value.len())?;
    output.extend_from_slice(value);
    Ok(())
}

fn read_len(input: &mut Cursor<&[u8]>, record_bytes: usize) -> Result<usize> {
    let len = read_u32(input)? as usize;
    let remaining = record_bytes.saturating_sub(input.position() as usize);
    if len > remaining {
        return Err(invalid_typed_record(
            "declared collection length exceeds remaining payload",
        ));
    }
    Ok(len)
}

fn read_bytes(input: &mut Cursor<&[u8]>, record_bytes: usize) -> Result<Vec<u8>> {
    let len = read_len(input, record_bytes)?;
    let remaining = record_bytes.saturating_sub(input.position() as usize);
    if len > remaining {
        return Err(invalid_typed_record("truncated byte string"));
    }
    let mut value = vec![0; len];
    input
        .read_exact(&mut value)
        .map_err(|_| invalid_typed_record("truncated byte string"))?;
    Ok(value)
}

fn read_u8(input: &mut Cursor<&[u8]>) -> Result<u8> {
    Ok(read_array::<1>(input)?[0])
}

fn read_u32(input: &mut Cursor<&[u8]>) -> Result<u32> {
    Ok(u32::from_le_bytes(read_array(input)?))
}

fn read_array<const N: usize>(input: &mut Cursor<&[u8]>) -> Result<[u8; N]> {
    let mut value = [0; N];
    input
        .read_exact(&mut value)
        .map_err(|_| invalid_typed_record("truncated fixed-width value"))?;
    Ok(value)
}

fn invalid_typed_record(reason: &str) -> HawDBError {
    HawDBError::Execution(format!(
        "typed relational spill record is invalid: {reason}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_executor::binding::value_memory_bytes;
    use hawdb_storage::relational::RelationalColumnSchema;
    use std::collections::BTreeMap;

    use hawdb_core::Value;

    #[test]
    fn typed_locator_record_round_trips_schema_typed_composite_keys() {
        let primary_schema = locator_schema(
            "records",
            &[
                ("active", RelationalScalarType::Boolean),
                ("sequence", RelationalScalarType::BigInt),
                ("score", RelationalScalarType::DoublePrecision),
                ("name", RelationalScalarType::Text),
                ("digest", RelationalScalarType::Bytea),
            ],
        );
        let optional_schema =
            locator_schema("optional_records", &[("id", RelationalScalarType::Text)]);
        let layout = RelationalLocatorLayout::from_bindings([
            (BindingId::new(0), "records", "r", &primary_schema),
            (
                BindingId::new(1),
                "optional_records",
                "optional",
                &optional_schema,
            ),
        ])
        .expect("locator layout");
        let key = RelationalKey(vec![
            RelationalValue::Boolean(true),
            RelationalValue::BigInt(42),
            RelationalValue::DoublePrecision(3.5),
            RelationalValue::Text("record-42".to_string()),
            RelationalValue::Bytea(vec![0, 1, 127, 255]),
        ]);
        let record = RelationalSortRecord::new(
            vec![
                RelationalSortKey::new(
                    RelationalValue::Text("sort-key".to_string()),
                    SqlOrderDirection::Asc,
                    SqlNullOrder::Last,
                )
                .unwrap(),
                RelationalSortKey::new(
                    RelationalValue::Null,
                    SqlOrderDirection::Desc,
                    SqlNullOrder::DialectDefault,
                )
                .unwrap(),
            ],
            RelationalRowSetLocator::new(vec![
                Some(RelationalRowLocator::new(0, key.clone())),
                None,
            ]),
        );
        let mut encoded = Vec::new();
        record.encode(&mut encoded).unwrap();
        assert_eq!(encoded.len(), record.encoded_len().unwrap());
        let decoded = RelationalSortRecord::decode(&encoded).unwrap();
        layout.validate(&decoded.locator).unwrap();
        assert_eq!(decoded, record);

        let legacy = legacy_locator_value(&key);
        assert!(
            record.locator.memory_bytes() < value_memory_bytes(&legacy),
            "typed locator must retain fewer estimated bytes than self-describing Value maps"
        );
    }

    #[test]
    fn hash_spill_locator_round_trips_without_row_payloads() {
        let locator = RelationalRowSetLocator::new(vec![
            Some(RelationalRowLocator::new(
                0,
                RelationalKey(vec![
                    RelationalValue::Text("left-7".to_string()),
                    RelationalValue::BigInt(7),
                ]),
            )),
            None,
        ]);

        let encoded = locator
            .encode_hash_spill_record()
            .expect("encode typed hash spill locator");
        let decoded = RelationalRowSetLocator::decode_hash_spill_record(&encoded)
            .expect("decode typed hash spill locator");
        assert_eq!(decoded, locator);
        assert!(
            RelationalRowSetLocator::decode_hash_spill_record(&encoded[..encoded.len() - 1])
                .is_err()
        );
    }

    #[test]
    fn typed_locator_rejects_layout_identity_and_type_drift() {
        let schema = locator_schema("records", &[("id", RelationalScalarType::BigInt)]);
        let layout =
            RelationalLocatorLayout::from_bindings([(BindingId::new(0), "records", "r", &schema)])
                .expect("locator layout");

        let error = layout
            .validate(&RelationalRowSetLocator::new(Vec::new()))
            .expect_err("binding count drift must fail closed");
        assert!(error.to_string().contains("requires 1"));

        let error = layout
            .validate(&RelationalRowSetLocator::new(vec![Some(
                RelationalRowLocator::new(1, RelationalKey(vec![RelationalValue::BigInt(7)])),
            )]))
            .expect_err("table identity drift must fail closed");
        assert!(error.to_string().contains("does not match layout slot 0"));

        let error = layout
            .validate(&RelationalRowSetLocator::new(vec![Some(
                RelationalRowLocator::new(
                    0,
                    RelationalKey(vec![RelationalValue::Text("wrong-type".to_string())]),
                ),
            )]))
            .expect_err("key type drift must fail closed");
        assert!(error
            .to_string()
            .contains("does not match schema type BigInt"));
    }

    #[test]
    fn typed_locator_codec_rejects_truncation_and_trailing_bytes() {
        let record = RelationalSortRecord::new(
            vec![RelationalSortKey::new(
                RelationalValue::BigInt(7),
                SqlOrderDirection::Asc,
                SqlNullOrder::DialectDefault,
            )
            .unwrap()],
            RelationalRowSetLocator::new(vec![Some(RelationalRowLocator::new(
                0,
                RelationalKey(vec![RelationalValue::BigInt(7)]),
            ))]),
        );
        let mut encoded = Vec::new();
        record.encode(&mut encoded).unwrap();
        assert!(RelationalSortRecord::decode(&encoded[..encoded.len() - 1]).is_err());
        encoded.push(0);
        assert!(RelationalSortRecord::decode(&encoded).is_err());
    }

    #[test]
    fn timestamp_spill_keys_preserve_extended_microseconds_and_reject_torn_records() {
        for micros in [
            hawdb_core::sql_timestamp::min_micros(),
            -1,
            0,
            i128::from(i64::MAX) - 1,
            i128::from(i64::MAX),
            hawdb_core::sql_timestamp::max_micros(),
        ] {
            let record = RelationalSortRecord::new(
                vec![RelationalSortKey::new(
                    RelationalValue::Timestamp(micros.into()),
                    SqlOrderDirection::Asc,
                    SqlNullOrder::DialectDefault,
                )
                .unwrap()],
                RelationalRowSetLocator::new(vec![Some(RelationalRowLocator::new(
                    0,
                    RelationalKey(vec![RelationalValue::TimestampTz(micros.into())]),
                ))]),
            );
            let mut encoded = Vec::new();
            record.encode(&mut encoded).unwrap();
            assert_eq!(record.encoded_len().unwrap(), encoded.len());
            assert_eq!(RelationalSortRecord::decode(&encoded).unwrap(), record);
            for length in 0..encoded.len() {
                assert!(RelationalSortRecord::decode(&encoded[..length]).is_err());
            }
        }
    }

    #[test]
    fn typed_sort_keys_preserve_postgres_null_and_direction_ordering() {
        let record = |value, direction, nulls| {
            RelationalSortRecord::new(
                vec![RelationalSortKey::new(value, direction, nulls).unwrap()],
                RelationalRowSetLocator::new(Vec::new()),
            )
        };

        let asc_null = record(
            RelationalValue::Null,
            SqlOrderDirection::Asc,
            SqlNullOrder::DialectDefault,
        );
        let asc_value = record(
            RelationalValue::BigInt(7),
            SqlOrderDirection::Asc,
            SqlNullOrder::DialectDefault,
        );
        assert_eq!(asc_null.compare(&asc_value), Ordering::Greater);

        let desc_null = record(
            RelationalValue::Null,
            SqlOrderDirection::Desc,
            SqlNullOrder::DialectDefault,
        );
        let desc_value = record(
            RelationalValue::BigInt(7),
            SqlOrderDirection::Desc,
            SqlNullOrder::DialectDefault,
        );
        assert_eq!(desc_null.compare(&desc_value), Ordering::Less);

        let explicit_first = record(
            RelationalValue::Null,
            SqlOrderDirection::Asc,
            SqlNullOrder::First,
        );
        let explicit_first_value = record(
            RelationalValue::BigInt(7),
            SqlOrderDirection::Asc,
            SqlNullOrder::First,
        );
        assert_eq!(
            explicit_first.compare(&explicit_first_value),
            Ordering::Less
        );
    }

    #[test]
    fn borrowed_compare_and_memory_estimate_match_owned_sort_record() {
        let mut oversized_text = String::with_capacity(64);
        oversized_text.push_str("abc");
        let mut oversized_bytes = Vec::with_capacity(48);
        oversized_bytes.extend_from_slice(&[1, 2, 3, 4]);
        let uuid = hawdb_core::Uuid::from_bytes([7u8; 16]);
        let decimal = hawdb_core::Decimal::new(12345, 2).unwrap();
        let ts = 42i128.into();
        let key = RelationalKey(vec![
            RelationalValue::Boolean(true),
            RelationalValue::BigInt(9),
            RelationalValue::DoublePrecision(-0.0),
            RelationalValue::Decimal(decimal),
            RelationalValue::Text(oversized_text),
            RelationalValue::Bytea(oversized_bytes),
            RelationalValue::Uuid(uuid),
            RelationalValue::Timestamp(ts),
        ]);
        let empty_key = RelationalKey(Vec::new());
        let values = [
            RelationalValue::Null,
            RelationalValue::DoublePrecision(f64::NAN),
            RelationalValue::DoublePrecision(-0.0),
            RelationalValue::DoublePrecision(0.0),
            RelationalValue::Decimal(decimal),
            RelationalValue::Text("sort-me".to_string()),
            RelationalValue::Bytea(vec![9, 8, 7]),
            RelationalValue::BigInt(12),
        ];
        let specs = [
            (SqlOrderDirection::Desc, SqlNullOrder::DialectDefault),
            (SqlOrderDirection::Asc, SqlNullOrder::Last),
            (SqlOrderDirection::Asc, SqlNullOrder::First),
            (SqlOrderDirection::Desc, SqlNullOrder::First),
            (SqlOrderDirection::Asc, SqlNullOrder::DialectDefault),
            (SqlOrderDirection::Desc, SqlNullOrder::Last),
            (SqlOrderDirection::Asc, SqlNullOrder::Last),
            (SqlOrderDirection::Desc, SqlNullOrder::DialectDefault),
        ];
        let borrowed_values = values.iter().collect::<Vec<_>>();
        let primary_keys = [Some(&key), None, Some(&empty_key)];
        let estimated =
            RelationalSortRecord::estimated_memory_bytes_borrowed(&borrowed_values, &primary_keys);
        let owned = RelationalSortRecord::new(
            values
                .iter()
                .zip(specs)
                .map(|(value, (direction, nulls))| {
                    RelationalSortKey::new(value.clone(), direction, nulls).unwrap()
                })
                .collect(),
            RelationalRowSetLocator::new(vec![
                Some(RelationalRowLocator::new(0, key.clone())),
                None,
                Some(RelationalRowLocator::new(2, empty_key)),
            ]),
        );
        assert_eq!(estimated, owned.memory_bytes());
        assert_eq!(
            RelationalSortRecord::compare_borrowed(&borrowed_values, &specs, &owned),
            Ordering::Equal
        );

        let mut other_values = values.clone();
        other_values[0] = RelationalValue::BigInt(1);
        let other = RelationalSortRecord::new(
            other_values
                .iter()
                .zip(specs)
                .map(|(value, (direction, nulls))| {
                    RelationalSortKey::new(value.clone(), direction, nulls).unwrap()
                })
                .collect(),
            RelationalRowSetLocator::new(Vec::new()),
        );
        assert_eq!(
            RelationalSortRecord::compare_borrowed(&borrowed_values, &specs, &other),
            owned.compare(&other)
        );
        assert_eq!(owned.compare(&other), Ordering::Less);
    }

    fn locator_schema(
        table: &str,
        columns: &[(&str, RelationalScalarType)],
    ) -> RelationalTableSchema {
        RelationalTableSchema {
            materialized_view: None,
            name: table.to_string(),
            columns: columns
                .iter()
                .map(|(name, scalar_type)| RelationalColumnSchema {
                    name: (*name).to_string(),
                    scalar_type: *scalar_type,
                    nullable: false,
                    default: None,
                })
                .collect(),
            primary_key: columns
                .iter()
                .map(|(name, _)| (*name).to_string())
                .collect(),
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        }
    }

    fn legacy_locator_value(key: &RelationalKey) -> Value {
        Value::List(vec![
            Value::Map(BTreeMap::from([
                ("table".to_string(), Value::String("records".to_string())),
                ("qualifier".to_string(), Value::String("r".to_string())),
                (
                    "key".to_string(),
                    Value::List(key.0.iter().map(legacy_key_value).collect()),
                ),
            ])),
            Value::Map(BTreeMap::from([
                (
                    "table".to_string(),
                    Value::String("optional_records".to_string()),
                ),
                (
                    "qualifier".to_string(),
                    Value::String("optional".to_string()),
                ),
                ("key".to_string(), Value::Null),
            ])),
        ])
    }

    fn legacy_key_value(value: &RelationalValue) -> Value {
        let (kind, value) = match value {
            RelationalValue::Boolean(value) => ("bool", Value::Bool(*value)),
            RelationalValue::BigInt(value) => ("int", Value::Int(*value)),
            RelationalValue::DoublePrecision(value) => ("float", Value::Float(*value)),
            RelationalValue::Decimal(value) => ("decimal", Value::Decimal(*value)),
            RelationalValue::Text(value) => ("text", Value::String(value.clone())),
            RelationalValue::Bytea(value) => ("bytea", Value::Binary(value.clone())),
            RelationalValue::Uuid(value) => ("uuid", Value::Uuid(*value)),
            RelationalValue::Null
            | RelationalValue::Overflow(_)
            | RelationalValue::Vector(_)
            | RelationalValue::Timestamp(_)
            | RelationalValue::TimestampTz(_) => {
                panic!("test key must be inline and non-null")
            }
        };
        Value::Map(BTreeMap::from([
            ("kind".to_string(), Value::String(kind.to_string())),
            ("value".to_string(), value),
        ]))
    }
}
