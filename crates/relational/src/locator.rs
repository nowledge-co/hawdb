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

const NO_SECOND_KEY_META: u8 = u8::MAX;
const COMPACT_KIND_NULL: u8 = 0;
const COMPACT_KIND_BOOL: u8 = 1;
const COMPACT_KIND_BIGINT: u8 = 2;
const COMPACT_KIND_DOUBLE: u8 = 3;

#[inline]
fn encode_compact_scalar(value: &RelationalValue) -> Option<(u8, u64)> {
    match value {
        RelationalValue::Null => Some((COMPACT_KIND_NULL, 0)),
        RelationalValue::Boolean(v) => Some((COMPACT_KIND_BOOL, u64::from(*v))),
        RelationalValue::BigInt(v) => Some((COMPACT_KIND_BIGINT, *v as u64)),
        RelationalValue::DoublePrecision(v) => Some((COMPACT_KIND_DOUBLE, v.to_bits())),
        RelationalValue::Decimal(_)
        | RelationalValue::Text(_)
        | RelationalValue::Bytea(_)
        | RelationalValue::Vector(_)
        | RelationalValue::Uuid(_)
        | RelationalValue::Timestamp(_)
        | RelationalValue::TimestampTz(_)
        | RelationalValue::Overflow(_) => None,
    }
}

#[inline]
fn decode_compact_scalar(kind: u8, bits: u64) -> RelationalValue {
    match kind {
        COMPACT_KIND_NULL => RelationalValue::Null,
        COMPACT_KIND_BOOL => RelationalValue::Boolean(bits != 0),
        COMPACT_KIND_BIGINT => RelationalValue::BigInt(bits as i64),
        COMPACT_KIND_DOUBLE => RelationalValue::DoublePrecision(f64::from_bits(bits)),
        _ => unreachable!("invalid compact sort scalar kind {kind}"),
    }
}

#[inline]
fn pack_sort_meta(kind: u8, direction: SqlOrderDirection, nulls: SqlNullOrder) -> u8 {
    let dir_bits = match direction {
        SqlOrderDirection::Asc => 0u8,
        SqlOrderDirection::Desc => 1u8,
    };
    let null_bits = match nulls {
        SqlNullOrder::DialectDefault => 0u8,
        SqlNullOrder::First => 1u8,
        SqlNullOrder::Last => 2u8,
    };
    (kind & 0b11) | (dir_bits << 2) | (null_bits << 3)
}

#[inline]
fn unpack_sort_meta(meta: u8) -> (u8, SqlOrderDirection, SqlNullOrder) {
    let kind = meta & 0b11;
    let direction = match (meta >> 2) & 0b1 {
        0 => SqlOrderDirection::Asc,
        _ => SqlOrderDirection::Desc,
    };
    let nulls = match (meta >> 3) & 0b11 {
        0 => SqlNullOrder::DialectDefault,
        1 => SqlNullOrder::First,
        _ => SqlNullOrder::Last,
    };
    (kind, direction, nulls)
}

#[inline]
fn compare_compact_scalar(kind: u8, left_bits: u64, right_bits: u64) -> Ordering {
    match kind {
        COMPACT_KIND_NULL => Ordering::Equal,
        COMPACT_KIND_BOOL => (left_bits != 0).cmp(&(right_bits != 0)),
        COMPACT_KIND_BIGINT => (left_bits as i64).cmp(&(right_bits as i64)),
        COMPACT_KIND_DOUBLE => f64::from_bits(left_bits).total_cmp(&f64::from_bits(right_bits)),
        _ => unreachable!("invalid compact sort scalar kind {kind}"),
    }
}

#[inline]
fn compare_sort_key_borrowed(
    value: &RelationalValue,
    direction: SqlOrderDirection,
    nulls: SqlNullOrder,
    right_value: &RelationalValue,
    right_direction: SqlOrderDirection,
    right_nulls: SqlNullOrder,
) -> Ordering {
    debug_assert_eq!(direction, right_direction);
    debug_assert_eq!(nulls, right_nulls);
    compare_sort_values(value, right_value, direction, nulls)
}

fn compute_pk_alias_tail(sort_values: &[&RelationalValue], pk: &RelationalKey) -> u8 {
    let pk_len = pk.0.len();
    if pk_len == 0 || pk_len > sort_values.len() {
        return 0;
    }
    let Ok(tail) = u8::try_from(pk_len) else {
        return 0;
    };
    let tail_start = sort_values.len() - pk_len;
    if sort_values[tail_start..]
        .iter()
        .zip(&pk.0)
        .all(|(&sort_val, pk_val)| sort_val == pk_val)
    {
        tail
    } else {
        0
    }
}

fn compute_owned_pk_alias_tail(sort_keys: &[RelationalSortKey], pk: &RelationalKey) -> u8 {
    let pk_len = pk.0.len();
    if pk_len == 0 || pk_len > sort_keys.len() {
        return 0;
    }
    let Ok(tail) = u8::try_from(pk_len) else {
        return 0;
    };
    let tail_start = sort_keys.len() - pk_len;
    if sort_keys[tail_start..]
        .iter()
        .zip(&pk.0)
        .all(|(sort_key, pk_val)| sort_key.value == *pk_val)
    {
        tail
    } else {
        0
    }
}

#[derive(Debug, Clone)]
struct MultiTableSortRecord {
    sort_keys: Box<[RelationalSortKey]>,
    locator: RelationalRowSetLocator,
}

/// Compact 32-byte single-allocation payload for 2-table sorts (table ids `0` and `1`)
/// with 1–2 compact scalar sort keys and 1-column compact scalar (or `None`) primary keys.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TwoTableScalarRecord {
    flags: u8,
    meta: [u8; 4],
    vals: [u64; 3],
}

impl TwoTableScalarRecord {
    fn try_from_borrowed(
        sort_values: &[&RelationalValue],
        specs: &[(SqlOrderDirection, SqlNullOrder)],
        primary_keys: &[Option<&RelationalKey>],
    ) -> Option<Self> {
        if primary_keys.len() != 2 || !(1..=2).contains(&sort_values.len()) {
            return None;
        }
        let pk0 = match primary_keys[0] {
            None => None,
            Some(pk) if pk.0.len() == 1 => Some(encode_compact_scalar(&pk.0[0])?),
            Some(_) => return None,
        };
        let pk1 = match primary_keys[1] {
            None => None,
            Some(pk) if pk.0.len() == 1 => Some(encode_compact_scalar(&pk.0[0])?),
            Some(_) => return None,
        };
        let (k0_kind, k0_bits) = encode_compact_scalar(sort_values[0])?;
        let mut meta = [
            pack_sort_meta(k0_kind, specs[0].0, specs[0].1),
            NO_SECOND_KEY_META,
            0,
            0,
        ];
        let mut vals = [k0_bits, 0, 0];
        let last_val = *sort_values.last()?;
        let mut flags = 0u8;
        let alias0 = if let Some(pk) = primary_keys[0] {
            flags |= 0b0001;
            let a = pk.0[0] == *last_val;
            if a {
                flags |= 0b0100;
            }
            a
        } else {
            false
        };
        let alias1 = if let Some(pk) = primary_keys[1] {
            flags |= 0b0010;
            let a = pk.0[0] == *last_val;
            if a {
                flags |= 0b1000;
            }
            a
        } else {
            false
        };
        if sort_values.len() == 2 {
            if !alias0 && !alias1 && pk0.is_some() && pk1.is_some() {
                return None;
            }
            let (k1_kind, k1_bits) = encode_compact_scalar(sort_values[1])?;
            meta[1] = pack_sort_meta(k1_kind, specs[1].0, specs[1].1);
            vals[1] = k1_bits;
            if !alias0 && let Some((kind, bits)) = pk0 {
                meta[2] = kind;
                vals[2] = bits;
            } else if !alias1 && let Some((kind, bits)) = pk1 {
                meta[3] = kind;
                vals[2] = bits;
            }
        } else {
            let mut slot = 1usize;
            if !alias0 && let Some((kind, bits)) = pk0 {
                meta[2] = kind;
                vals[slot] = bits;
                slot += 1;
            }
            if !alias1 && let Some((kind, bits)) = pk1 {
                meta[3] = kind;
                vals[slot] = bits;
            }
        }
        Some(Self { flags, meta, vals })
    }

    #[inline]
    fn sort_key_count(&self) -> usize {
        if self.meta[1] == NO_SECOND_KEY_META {
            1
        } else {
            2
        }
    }

    #[inline]
    fn pk_pair(&self) -> (Option<RelationalValue>, Option<RelationalValue>) {
        let alias0 = self.flags & 0b0100 != 0;
        let alias1 = self.flags & 0b1000 != 0;
        let sort_len = self.sort_key_count();
        let last_meta = if sort_len == 2 {
            self.meta[1]
        } else {
            self.meta[0]
        };
        let last_bits = if sort_len == 2 {
            self.vals[1]
        } else {
            self.vals[0]
        };
        let last_kind = unpack_sort_meta(last_meta).0;
        let p0 = if self.flags & 0b0001 != 0 {
            if alias0 {
                Some(decode_compact_scalar(last_kind, last_bits))
            } else if sort_len == 2 {
                Some(decode_compact_scalar(self.meta[2], self.vals[2]))
            } else {
                Some(decode_compact_scalar(self.meta[2], self.vals[1]))
            }
        } else {
            None
        };
        let p1 = if self.flags & 0b0010 != 0 {
            if alias1 {
                Some(decode_compact_scalar(last_kind, last_bits))
            } else if sort_len == 2 {
                Some(decode_compact_scalar(self.meta[3], self.vals[2]))
            } else {
                let slot = if self.flags & 0b0001 != 0 && !alias0 {
                    2
                } else {
                    1
                };
                Some(decode_compact_scalar(self.meta[3], self.vals[slot]))
            }
        } else {
            None
        };
        (p0, p1)
    }
}

#[derive(Debug, Clone)]
enum SortRecordRepr {
    /// Zero-allocation representation for a single table with a 1-column
    /// compact scalar primary key and either 1 compact sort key or 2 compact
    /// sort keys where the second sort key equals the primary key.
    InlineScalar {
        meta: [u8; 3],
        table_id: u32,
        vals: [u64; 2],
    },
    /// Single-allocation representation for any single-table sort.
    ///
    /// `entries[..sort_key_len]` stores the sort keys. When `pk_alias_tail > 0`,
    /// the primary key equals the last `pk_alias_tail` sort key values;
    /// otherwise `entries[sort_key_len..]` stores the primary key values.
    SingleTableFlat {
        pk_alias_tail: u8,
        sort_key_len: u16,
        table_id: u32,
        entries: Box<[RelationalSortKey]>,
    },
    /// Single-allocation 32-byte representation for 2-table compact scalar sorts.
    TwoTableScalar(Box<TwoTableScalarRecord>),
    /// Single-allocation representation for a 2-table sort (table ids `0` and `1`).
    ///
    /// `flags`:
    /// - bit 0 (`0b0001`): table 0 is `Some(_)`
    /// - bit 1 (`0b0010`): table 1 is `Some(_)`
    /// - bit 2 (`0b0100`): table 0's 1-column PK aliases `entries[sort_key_len - 1]`
    /// - bit 3 (`0b1000`): table 1's 1-column PK aliases `entries[sort_key_len - 1]`
    ///
    /// `entries[..sort_key_len]` stores the sort keys. Non-aliased primary-key
    /// values follow in table order (`pk0` then `pk1`).
    TwoTableFlat {
        flags: u8,
        pk0_len: u8,
        pk1_len: u8,
        sort_key_len: u16,
        entries: Box<[RelationalSortKey]>,
    },
    /// General fallback for 3+-table, non-canonical table-id, or empty-locator sort records.
    MultiTable(Box<MultiTableSortRecord>),
}

enum PkSliceView<'a> {
    Single(RelationalValue),
    SortKeys(&'a [RelationalSortKey]),
    Values(&'a [RelationalValue]),
}

impl PkSliceView<'_> {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Single(_) => 1,
            Self::SortKeys(keys) => keys.len(),
            Self::Values(values) => values.len(),
        }
    }

    #[inline]
    fn value_at(&self, index: usize) -> &RelationalValue {
        match self {
            Self::Single(value) => value,
            Self::SortKeys(keys) => &keys[index].value,
            Self::Values(values) => &values[index],
        }
    }

    #[inline]
    fn eq_view(&self, other: &Self) -> bool {
        self.len() == other.len() && (0..self.len()).all(|i| self.value_at(i) == other.value_at(i))
    }
}

#[derive(Debug, Clone)]
pub struct RelationalSortRecord {
    repr: SortRecordRepr,
}

impl PartialEq for RelationalSortRecord {
    fn eq(&self, other: &Self) -> bool {
        if let (
            SortRecordRepr::InlineScalar {
                meta: lm,
                table_id: lt,
                vals: lv,
            },
            SortRecordRepr::InlineScalar {
                meta: rm,
                table_id: rt,
                vals: rv,
            },
        ) = (&self.repr, &other.repr)
        {
            return lm == rm && lt == rt && lv == rv;
        }
        if let (SortRecordRepr::TwoTableScalar(left), SortRecordRepr::TwoTableScalar(right)) =
            (&self.repr, &other.repr)
        {
            return left == right;
        }
        if self.sort_key_count() != other.sort_key_count() {
            return false;
        }
        for i in 0..self.sort_key_count() {
            let keys_eq = self.with_sort_key(i, |lv, ld, ln| {
                other.with_sort_key(i, |rv, rd, rn| ld == rd && ln == rn && lv == rv)
            });
            if !keys_eq {
                return false;
            }
        }
        self.locators_equal(other)
    }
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
        Self::from_owned_parts(sort_keys, locator.rows.into_vec())
    }

    fn try_inline_scalar_borrowed(
        sort_values: &[&RelationalValue],
        specs: &[(SqlOrderDirection, SqlNullOrder)],
        primary_keys: &[Option<&RelationalKey>],
    ) -> Option<(u32, [u8; 3], [u64; 2])> {
        if primary_keys.len() != 1 {
            return None;
        }
        let pk = primary_keys[0]?;
        if pk.0.len() != 1 {
            return None;
        }
        let (pk_kind, pk_bits) = encode_compact_scalar(&pk.0[0])?;
        let (k0_kind, k0_bits) = encode_compact_scalar(sort_values.first()?)?;
        match sort_values.len() {
            1 => Some((
                0,
                [
                    pack_sort_meta(k0_kind, specs[0].0, specs[0].1),
                    NO_SECOND_KEY_META,
                    pk_kind,
                ],
                [k0_bits, pk_bits],
            )),
            2 if *sort_values[1] == pk.0[0] => Some((
                0,
                [
                    pack_sort_meta(k0_kind, specs[0].0, specs[0].1),
                    pack_sort_meta(pk_kind, specs[1].0, specs[1].1),
                    pk_kind,
                ],
                [k0_bits, pk_bits],
            )),
            _ => None,
        }
    }

    fn from_owned_parts(
        sort_keys: Vec<RelationalSortKey>,
        rows: Vec<Option<RelationalRowLocator>>,
    ) -> Self {
        if rows.len() == 1
            && let Some(loc) = rows[0].as_ref()
            && let Ok(sort_key_len) = u16::try_from(sort_keys.len())
        {
            let table_id = loc.table_id();
            let pk = loc.primary_key();
            if pk.0.len() == 1
                && let Some((pk_kind, pk_bits)) = encode_compact_scalar(&pk.0[0])
                && let Some(k0) = sort_keys.first()
                && let Some((k0_kind, k0_bits)) = encode_compact_scalar(&k0.value)
            {
                let meta1 = match sort_keys.len() {
                    1 => Some(NO_SECOND_KEY_META),
                    2 if sort_keys[1].value == pk.0[0] => Some(pack_sort_meta(
                        pk_kind,
                        sort_keys[1].direction,
                        sort_keys[1].nulls,
                    )),
                    _ => None,
                };
                if let Some(meta1) = meta1 {
                    return Self {
                        repr: SortRecordRepr::InlineScalar {
                            meta: [
                                pack_sort_meta(k0_kind, k0.direction, k0.nulls),
                                meta1,
                                pk_kind,
                            ],
                            table_id,
                            vals: [k0_bits, pk_bits],
                        },
                    };
                }
            }
            let pk_alias_tail = compute_owned_pk_alias_tail(&sort_keys, pk);
            let mut entries = sort_keys;
            if pk_alias_tail == 0 {
                let mut rows = rows;
                if let Some(Some(loc)) = rows.pop() {
                    entries.reserve_exact(loc.primary_key().0.len());
                    for value in loc.primary_key().0.iter().cloned() {
                        entries.push(RelationalSortKey {
                            value,
                            direction: SqlOrderDirection::Asc,
                            nulls: SqlNullOrder::DialectDefault,
                        });
                    }
                }
            }
            return Self {
                repr: SortRecordRepr::SingleTableFlat {
                    pk_alias_tail,
                    sort_key_len,
                    table_id,
                    entries: entries.into_boxed_slice(),
                },
            };
        }
        if rows.len() == 2
            && let Ok(sort_key_len) = u16::try_from(sort_keys.len())
            && rows[0].as_ref().is_none_or(|loc| loc.table_id() == 0)
            && rows[1].as_ref().is_none_or(|loc| loc.table_id() == 1)
            && let Ok(pk0_len) =
                u8::try_from(rows[0].as_ref().map_or(0, |l| l.primary_key().0.len()))
            && let Ok(pk1_len) =
                u8::try_from(rows[1].as_ref().map_or(0, |l| l.primary_key().0.len()))
        {
            let mut inline_vals = [&RelationalValue::Null; 2];
            let mut inline_specs = [(SqlOrderDirection::Asc, SqlNullOrder::DialectDefault); 2];
            if (1..=2).contains(&sort_keys.len()) {
                for (i, k) in sort_keys.iter().enumerate() {
                    inline_vals[i] = &k.value;
                    inline_specs[i] = (k.direction, k.nulls);
                }
                let pks = [
                    rows[0].as_ref().map(RelationalRowLocator::primary_key),
                    rows[1].as_ref().map(RelationalRowLocator::primary_key),
                ];
                if let Some(scalar) = TwoTableScalarRecord::try_from_borrowed(
                    &inline_vals[..sort_keys.len()],
                    &inline_specs[..sort_keys.len()],
                    &pks,
                ) {
                    return Self {
                        repr: SortRecordRepr::TwoTableScalar(Box::new(scalar)),
                    };
                }
            }
            let last_sort = sort_keys.last().map(|k| &k.value);
            let mut flags = 0u8;
            if rows[0].is_some() {
                flags |= 0b0001;
                if pk0_len == 1
                    && last_sort == rows[0].as_ref().and_then(|l| l.primary_key().0.first())
                {
                    flags |= 0b0100;
                }
            }
            if rows[1].is_some() {
                flags |= 0b0010;
                if pk1_len == 1
                    && last_sort == rows[1].as_ref().and_then(|l| l.primary_key().0.first())
                {
                    flags |= 0b1000;
                }
            }
            let stored0 = if flags & 0b0100 != 0 {
                0
            } else {
                usize::from(pk0_len)
            };
            let stored1 = if flags & 0b1000 != 0 {
                0
            } else {
                usize::from(pk1_len)
            };
            let mut entries = sort_keys;
            entries.reserve_exact(stored0 + stored1);
            if stored0 > 0
                && let Some(loc) = &rows[0]
            {
                for value in &loc.primary_key().0 {
                    entries.push(RelationalSortKey {
                        value: value.clone(),
                        direction: SqlOrderDirection::Asc,
                        nulls: SqlNullOrder::DialectDefault,
                    });
                }
            }
            if stored1 > 0
                && let Some(loc) = &rows[1]
            {
                for value in &loc.primary_key().0 {
                    entries.push(RelationalSortKey {
                        value: value.clone(),
                        direction: SqlOrderDirection::Asc,
                        nulls: SqlNullOrder::DialectDefault,
                    });
                }
            }
            return Self {
                repr: SortRecordRepr::TwoTableFlat {
                    flags,
                    pk0_len,
                    pk1_len,
                    sort_key_len,
                    entries: entries.into_boxed_slice(),
                },
            };
        }
        Self {
            repr: SortRecordRepr::MultiTable(Box::new(MultiTableSortRecord {
                sort_keys: sort_keys.into_boxed_slice(),
                locator: RelationalRowSetLocator::new(rows),
            })),
        }
    }

    /// Builds a [`RelationalSortRecord`] directly from borrowed sort values and
    /// primary keys using the most compact representation (zero allocations for
    /// single-table compact scalar keys, one allocation for other single-table sorts).
    pub fn from_borrowed(
        sort_values: &[&RelationalValue],
        specs: &[(SqlOrderDirection, SqlNullOrder)],
        primary_keys: &[Option<&RelationalKey>],
    ) -> Result<Self> {
        debug_assert_eq!(sort_values.len(), specs.len());
        for &value in sort_values {
            if matches!(value, RelationalValue::Overflow(_)) {
                return Err(HawDBError::Execution(
                    "ORDER BY requires overflow hydration before qualification".to_string(),
                ));
            }
        }
        if let Some((table_id, meta, vals)) =
            Self::try_inline_scalar_borrowed(sort_values, specs, primary_keys)
        {
            return Ok(Self {
                repr: SortRecordRepr::InlineScalar {
                    meta,
                    table_id,
                    vals,
                },
            });
        }
        if primary_keys.len() == 1
            && let Some(pk) = primary_keys[0]
            && let Ok(sort_key_len) = u16::try_from(sort_values.len())
        {
            let pk_alias_tail = compute_pk_alias_tail(sort_values, pk);
            let extra = if pk_alias_tail == 0 { pk.0.len() } else { 0 };
            let mut entries = Vec::with_capacity(sort_values.len() + extra);
            for (&value, &(direction, nulls)) in sort_values.iter().zip(specs) {
                entries.push(RelationalSortKey {
                    value: value.clone(),
                    direction,
                    nulls,
                });
            }
            if pk_alias_tail == 0 {
                for value in &pk.0 {
                    entries.push(RelationalSortKey {
                        value: value.clone(),
                        direction: SqlOrderDirection::Asc,
                        nulls: SqlNullOrder::DialectDefault,
                    });
                }
            }
            return Ok(Self {
                repr: SortRecordRepr::SingleTableFlat {
                    pk_alias_tail,
                    sort_key_len,
                    table_id: 0,
                    entries: entries.into_boxed_slice(),
                },
            });
        }
        if let Some(scalar) =
            TwoTableScalarRecord::try_from_borrowed(sort_values, specs, primary_keys)
        {
            return Ok(Self {
                repr: SortRecordRepr::TwoTableScalar(Box::new(scalar)),
            });
        }
        if primary_keys.len() == 2
            && let Ok(sort_key_len) = u16::try_from(sort_values.len())
            && let Ok(pk0_len) = u8::try_from(primary_keys[0].map_or(0, |pk| pk.0.len()))
            && let Ok(pk1_len) = u8::try_from(primary_keys[1].map_or(0, |pk| pk.0.len()))
        {
            let last_sort = sort_values.last().copied();
            let mut flags = 0u8;
            if primary_keys[0].is_some() {
                flags |= 0b0001;
                if pk0_len == 1 && last_sort == primary_keys[0].and_then(|pk| pk.0.first()) {
                    flags |= 0b0100;
                }
            }
            if primary_keys[1].is_some() {
                flags |= 0b0010;
                if pk1_len == 1 && last_sort == primary_keys[1].and_then(|pk| pk.0.first()) {
                    flags |= 0b1000;
                }
            }
            let stored0 = if flags & 0b0100 != 0 {
                0
            } else {
                usize::from(pk0_len)
            };
            let stored1 = if flags & 0b1000 != 0 {
                0
            } else {
                usize::from(pk1_len)
            };
            let mut entries = Vec::with_capacity(sort_values.len() + stored0 + stored1);
            for (&value, &(direction, nulls)) in sort_values.iter().zip(specs) {
                entries.push(RelationalSortKey {
                    value: value.clone(),
                    direction,
                    nulls,
                });
            }
            if stored0 > 0
                && let Some(pk) = primary_keys[0]
            {
                for value in &pk.0 {
                    entries.push(RelationalSortKey {
                        value: value.clone(),
                        direction: SqlOrderDirection::Asc,
                        nulls: SqlNullOrder::DialectDefault,
                    });
                }
            }
            if stored1 > 0
                && let Some(pk) = primary_keys[1]
            {
                for value in &pk.0 {
                    entries.push(RelationalSortKey {
                        value: value.clone(),
                        direction: SqlOrderDirection::Asc,
                        nulls: SqlNullOrder::DialectDefault,
                    });
                }
            }
            return Ok(Self {
                repr: SortRecordRepr::TwoTableFlat {
                    flags,
                    pk0_len,
                    pk1_len,
                    sort_key_len,
                    entries: entries.into_boxed_slice(),
                },
            });
        }
        let mut sort_keys = Vec::with_capacity(sort_values.len());
        for (&value, &(direction, nulls)) in sort_values.iter().zip(specs) {
            sort_keys.push(RelationalSortKey::new(value.clone(), direction, nulls)?);
        }
        let mut locators = Vec::with_capacity(primary_keys.len());
        for (table_id, primary_key) in primary_keys.iter().enumerate() {
            let locator = primary_key.map(|primary_key| {
                let table_id = u32::try_from(table_id).expect("validated locator table id");
                RelationalRowLocator::new(table_id, primary_key.clone())
            });
            locators.push(locator);
        }
        Ok(Self {
            repr: SortRecordRepr::MultiTable(Box::new(MultiTableSortRecord {
                sort_keys: sort_keys.into_boxed_slice(),
                locator: RelationalRowSetLocator::new(locators),
            })),
        })
    }

    pub fn into_locator(self) -> RelationalRowSetLocator {
        match self.repr {
            SortRecordRepr::InlineScalar {
                meta,
                table_id,
                vals,
            } => {
                let value = decode_compact_scalar(meta[2], vals[1]);
                RelationalRowSetLocator::new(vec![Some(RelationalRowLocator::new(
                    table_id,
                    RelationalKey(vec![value]),
                ))])
            }
            SortRecordRepr::SingleTableFlat {
                pk_alias_tail,
                sort_key_len,
                table_id,
                entries,
            } => {
                let sort_len = usize::from(sort_key_len);
                let mut vec = entries.into_vec();
                let pk_values = if pk_alias_tail > 0 {
                    let start = sort_len - usize::from(pk_alias_tail);
                    vec.drain(start..sort_len).map(|k| k.value).collect()
                } else {
                    vec.drain(sort_len..).map(|k| k.value).collect()
                };
                RelationalRowSetLocator::new(vec![Some(RelationalRowLocator::new(
                    table_id,
                    RelationalKey(pk_values),
                ))])
            }
            SortRecordRepr::TwoTableScalar(inner) => {
                let (p0, p1) = inner.pk_pair();
                let slot0 = p0.map(|v| RelationalRowLocator::new(0, RelationalKey(vec![v])));
                let slot1 = p1.map(|v| RelationalRowLocator::new(1, RelationalKey(vec![v])));
                RelationalRowSetLocator::new(vec![slot0, slot1])
            }
            SortRecordRepr::TwoTableFlat {
                flags,
                pk0_len,
                pk1_len,
                sort_key_len,
                entries,
            } => {
                let sort_len = usize::from(sort_key_len);
                let alias0 = flags & 0b0100 != 0;
                let alias1 = flags & 0b1000 != 0;
                let stored0 = if alias0 { 0 } else { usize::from(pk0_len) };
                let stored1 = if alias1 { 0 } else { usize::from(pk1_len) };
                let mut vec = entries.into_vec();
                let mut tail = vec.drain(sort_len..);
                let slot0_stored = if flags & 0b0001 != 0 && !alias0 {
                    let mut vals = Vec::with_capacity(stored0);
                    for entry in tail.by_ref().take(stored0) {
                        vals.push(entry.value);
                    }
                    Some(vals)
                } else {
                    None
                };
                let slot1_stored = if flags & 0b0010 != 0 && !alias1 {
                    let mut vals = Vec::with_capacity(stored1);
                    for entry in tail.by_ref().take(stored1) {
                        vals.push(entry.value);
                    }
                    Some(vals)
                } else {
                    None
                };
                drop(tail);
                let mut aliased = if alias0 || alias1 {
                    vec.drain(sort_len - 1..sort_len).next().map(|k| k.value)
                } else {
                    None
                };
                let slot0 = if flags & 0b0001 != 0 {
                    let vals = if alias0 {
                        let v = if alias1 {
                            aliased.clone()
                        } else {
                            aliased.take()
                        }
                        .expect("aliased sort key");
                        vec![v]
                    } else {
                        slot0_stored.expect("stored pk0")
                    };
                    Some(RelationalRowLocator::new(0, RelationalKey(vals)))
                } else {
                    None
                };
                let slot1 = if flags & 0b0010 != 0 {
                    let vals = if alias1 {
                        vec![aliased.expect("aliased sort key")]
                    } else {
                        slot1_stored.expect("stored pk1")
                    };
                    Some(RelationalRowLocator::new(1, RelationalKey(vals)))
                } else {
                    None
                };
                RelationalRowSetLocator::new(vec![slot0, slot1])
            }
            SortRecordRepr::MultiTable(inner) => inner.locator,
        }
    }

    #[inline]
    fn sort_key_count(&self) -> usize {
        match &self.repr {
            SortRecordRepr::InlineScalar { meta, .. } => {
                if meta[1] == NO_SECOND_KEY_META {
                    1
                } else {
                    2
                }
            }
            SortRecordRepr::TwoTableScalar(inner) => inner.sort_key_count(),
            SortRecordRepr::SingleTableFlat { sort_key_len, .. }
            | SortRecordRepr::TwoTableFlat { sort_key_len, .. } => usize::from(*sort_key_len),
            SortRecordRepr::MultiTable(inner) => inner.sort_keys.len(),
        }
    }

    fn with_sort_key<R>(
        &self,
        index: usize,
        visit: impl FnOnce(&RelationalValue, SqlOrderDirection, SqlNullOrder) -> R,
    ) -> R {
        match &self.repr {
            SortRecordRepr::InlineScalar { meta, vals, .. } => {
                let (m, b) = if index == 0 {
                    (meta[0], vals[0])
                } else {
                    (meta[1], vals[1])
                };
                let (kind, direction, nulls) = unpack_sort_meta(m);
                let value = decode_compact_scalar(kind, b);
                visit(&value, direction, nulls)
            }
            SortRecordRepr::TwoTableScalar(inner) => {
                let (m, b) = if index == 0 {
                    (inner.meta[0], inner.vals[0])
                } else {
                    (inner.meta[1], inner.vals[1])
                };
                let (kind, direction, nulls) = unpack_sort_meta(m);
                let value = decode_compact_scalar(kind, b);
                visit(&value, direction, nulls)
            }
            SortRecordRepr::SingleTableFlat { entries, .. }
            | SortRecordRepr::TwoTableFlat { entries, .. } => {
                let key = &entries[index];
                visit(&key.value, key.direction, key.nulls)
            }
            SortRecordRepr::MultiTable(inner) => {
                let key = &inner.sort_keys[index];
                visit(&key.value, key.direction, key.nulls)
            }
        }
    }

    #[inline]
    fn locator_slot_count(&self) -> usize {
        match &self.repr {
            SortRecordRepr::InlineScalar { .. } | SortRecordRepr::SingleTableFlat { .. } => 1,
            SortRecordRepr::TwoTableScalar(_) | SortRecordRepr::TwoTableFlat { .. } => 2,
            SortRecordRepr::MultiTable(inner) => inner.locator.rows.len(),
        }
    }

    #[inline]
    fn with_locator_slot<R>(
        &self,
        slot: usize,
        visit: impl FnOnce(Option<(u32, PkSliceView<'_>)>) -> R,
    ) -> R {
        match &self.repr {
            SortRecordRepr::InlineScalar {
                meta,
                table_id,
                vals,
            } => {
                debug_assert_eq!(slot, 0);
                let value = decode_compact_scalar(meta[2], vals[1]);
                visit(Some((*table_id, PkSliceView::Single(value))))
            }
            SortRecordRepr::SingleTableFlat {
                pk_alias_tail,
                sort_key_len,
                table_id,
                entries,
            } => {
                debug_assert_eq!(slot, 0);
                let sort_len = usize::from(*sort_key_len);
                let slice = if *pk_alias_tail > 0 {
                    &entries[sort_len - usize::from(*pk_alias_tail)..sort_len]
                } else {
                    &entries[sort_len..]
                };
                visit(Some((*table_id, PkSliceView::SortKeys(slice))))
            }
            SortRecordRepr::TwoTableScalar(inner) => {
                let (p0, p1) = inner.pk_pair();
                let entry = match slot {
                    0 => p0.map(|value| (0u32, PkSliceView::Single(value))),
                    1 => p1.map(|value| (1u32, PkSliceView::Single(value))),
                    _ => unreachable!("TwoTableScalar slot index out of bounds: {slot}"),
                };
                visit(entry)
            }
            SortRecordRepr::TwoTableFlat {
                flags,
                pk0_len,
                pk1_len: _,
                sort_key_len,
                entries,
            } => {
                let sort_len = usize::from(*sort_key_len);
                let alias0 = flags & 0b0100 != 0;
                let s0 = if alias0 { 0 } else { usize::from(*pk0_len) };
                let entry = match slot {
                    0 if flags & 0b0001 != 0 => {
                        let slice = if alias0 {
                            &entries[sort_len - 1..sort_len]
                        } else {
                            &entries[sort_len..sort_len + s0]
                        };
                        Some((0u32, PkSliceView::SortKeys(slice)))
                    }
                    1 if flags & 0b0010 != 0 => {
                        let alias1 = flags & 0b1000 != 0;
                        let slice = if alias1 {
                            &entries[sort_len - 1..sort_len]
                        } else {
                            &entries[sort_len + s0..]
                        };
                        Some((1u32, PkSliceView::SortKeys(slice)))
                    }
                    0 | 1 => None,
                    _ => unreachable!("TwoTableFlat slot index out of bounds: {slot}"),
                };
                visit(entry)
            }
            SortRecordRepr::MultiTable(inner) => {
                let entry = inner.locator.rows[slot]
                    .as_ref()
                    .map(|loc| (loc.table_id(), PkSliceView::Values(&loc.primary_key().0)));
                visit(entry)
            }
        }
    }

    fn locators_equal(&self, other: &Self) -> bool {
        match (&self.repr, &other.repr) {
            (SortRecordRepr::MultiTable(left), SortRecordRepr::MultiTable(right)) => {
                left.locator == right.locator
            }
            (
                SortRecordRepr::SingleTableFlat {
                    pk_alias_tail: lt,
                    sort_key_len: ll,
                    table_id: ltid,
                    entries: le,
                },
                SortRecordRepr::SingleTableFlat {
                    pk_alias_tail: rt,
                    sort_key_len: rl,
                    table_id: rtid,
                    entries: re,
                },
            ) => {
                if ltid != rtid {
                    return false;
                }
                let l_slice = if *lt > 0 {
                    let s = usize::from(*ll) - usize::from(*lt);
                    &le[s..usize::from(*ll)]
                } else {
                    &le[usize::from(*ll)..]
                };
                let r_slice = if *rt > 0 {
                    let s = usize::from(*rl) - usize::from(*rt);
                    &re[s..usize::from(*rl)]
                } else {
                    &re[usize::from(*rl)..]
                };
                l_slice.len() == r_slice.len()
                    && l_slice.iter().zip(r_slice).all(|(l, r)| l.value == r.value)
            }
            (
                SortRecordRepr::TwoTableFlat {
                    flags: lf,
                    pk0_len: lp0,
                    pk1_len: lp1,
                    sort_key_len: ll,
                    entries: le,
                },
                SortRecordRepr::TwoTableFlat {
                    flags: rf,
                    pk0_len: rp0,
                    pk1_len: rp1,
                    sort_key_len: rl,
                    entries: re,
                },
            ) => {
                if lf & 0b0011 != rf & 0b0011 || lp0 != rp0 || lp1 != rp1 {
                    return false;
                }
                let l_sl = usize::from(*ll);
                let r_sl = usize::from(*rl);
                let l_a0 = lf & 0b0100 != 0;
                let r_a0 = rf & 0b0100 != 0;
                let l_s0 = if l_a0 { 0 } else { usize::from(*lp0) };
                let r_s0 = if r_a0 { 0 } else { usize::from(*rp0) };
                let l_pk0 = if l_a0 {
                    &le[l_sl - 1..l_sl]
                } else {
                    &le[l_sl..l_sl + l_s0]
                };
                let r_pk0 = if r_a0 {
                    &re[r_sl - 1..r_sl]
                } else {
                    &re[r_sl..r_sl + r_s0]
                };
                if l_pk0.len() != r_pk0.len()
                    || !l_pk0.iter().zip(r_pk0).all(|(l, r)| l.value == r.value)
                {
                    return false;
                }
                let l_a1 = lf & 0b1000 != 0;
                let r_a1 = rf & 0b1000 != 0;
                let l_pk1 = if l_a1 {
                    &le[l_sl - 1..l_sl]
                } else {
                    &le[l_sl + l_s0..]
                };
                let r_pk1 = if r_a1 {
                    &re[r_sl - 1..r_sl]
                } else {
                    &re[r_sl + r_s0..]
                };
                l_pk1.len() == r_pk1.len()
                    && l_pk1.iter().zip(r_pk1).all(|(l, r)| l.value == r.value)
            }
            _ => {
                let count = self.locator_slot_count();
                if count != other.locator_slot_count() {
                    return false;
                }
                (0..count).all(|slot| {
                    self.with_locator_slot(slot, |left| {
                        other.with_locator_slot(slot, |right| match (left, right) {
                            (None, None) => true,
                            (Some((lt, lp)), Some((rt, rp))) => lt == rt && lp.eq_view(&rp),
                            _ => false,
                        })
                    })
                })
            }
        }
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
        match &other.repr {
            SortRecordRepr::InlineScalar { meta, vals, .. } => {
                let right_len = if meta[1] == NO_SECOND_KEY_META { 1 } else { 2 };
                let limit = sort_values.len().min(right_len);
                for i in 0..limit {
                    let (m, b) = if i == 0 {
                        (meta[0], vals[0])
                    } else {
                        (meta[1], vals[1])
                    };
                    let (rkind, rdir, rnulls) = unpack_sort_meta(m);
                    let ord = if let Some((lkind, lbits)) = encode_compact_scalar(sort_values[i])
                        && lkind == rkind
                        && lkind != COMPACT_KIND_NULL
                    {
                        debug_assert_eq!(specs[i].0, rdir);
                        debug_assert_eq!(specs[i].1, rnulls);
                        let raw = compare_compact_scalar(lkind, lbits, b);
                        if rdir == SqlOrderDirection::Desc {
                            raw.reverse()
                        } else {
                            raw
                        }
                    } else {
                        let rval = decode_compact_scalar(rkind, b);
                        compare_sort_key_borrowed(
                            sort_values[i],
                            specs[i].0,
                            specs[i].1,
                            &rval,
                            rdir,
                            rnulls,
                        )
                    };
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                sort_values.len().cmp(&right_len)
            }
            SortRecordRepr::TwoTableScalar(inner) => {
                let right_len = inner.sort_key_count();
                let limit = sort_values.len().min(right_len);
                for i in 0..limit {
                    let (m, b) = if i == 0 {
                        (inner.meta[0], inner.vals[0])
                    } else {
                        (inner.meta[1], inner.vals[1])
                    };
                    let (rkind, rdir, rnulls) = unpack_sort_meta(m);
                    let ord = if let Some((lkind, lbits)) = encode_compact_scalar(sort_values[i])
                        && lkind == rkind
                        && lkind != COMPACT_KIND_NULL
                    {
                        debug_assert_eq!(specs[i].0, rdir);
                        debug_assert_eq!(specs[i].1, rnulls);
                        let raw = compare_compact_scalar(lkind, lbits, b);
                        if rdir == SqlOrderDirection::Desc {
                            raw.reverse()
                        } else {
                            raw
                        }
                    } else {
                        let rval = decode_compact_scalar(rkind, b);
                        compare_sort_key_borrowed(
                            sort_values[i],
                            specs[i].0,
                            specs[i].1,
                            &rval,
                            rdir,
                            rnulls,
                        )
                    };
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                sort_values.len().cmp(&right_len)
            }
            SortRecordRepr::SingleTableFlat {
                sort_key_len,
                entries,
                ..
            }
            | SortRecordRepr::TwoTableFlat {
                sort_key_len,
                entries,
                ..
            } => {
                let right_keys = &entries[..usize::from(*sort_key_len)];
                for ((value, &(direction, nulls)), right) in
                    sort_values.iter().zip(specs).zip(right_keys)
                {
                    let ord = compare_sort_key_borrowed(
                        value,
                        direction,
                        nulls,
                        &right.value,
                        right.direction,
                        right.nulls,
                    );
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                sort_values.len().cmp(&right_keys.len())
            }
            SortRecordRepr::MultiTable(inner) => {
                for ((value, &(direction, nulls)), right) in
                    sort_values.iter().zip(specs).zip(&inner.sort_keys)
                {
                    let ord = compare_sort_key_borrowed(
                        value,
                        direction,
                        nulls,
                        &right.value,
                        right.direction,
                        right.nulls,
                    );
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                sort_values.len().cmp(&inner.sort_keys.len())
            }
        }
    }

    /// Returns the exact [`ExternalOrderRecord::memory_bytes`] a record built
    /// by [`Self::from_borrowed`] will report.
    pub fn estimated_memory_bytes_for_build(
        sort_values: &[&RelationalValue],
        specs: &[(SqlOrderDirection, SqlNullOrder)],
        primary_keys: &[Option<&RelationalKey>],
    ) -> usize {
        if Self::try_inline_scalar_borrowed(sort_values, specs, primary_keys).is_some() {
            return std::mem::size_of::<Self>();
        }
        if primary_keys.len() == 1
            && let Some(pk) = primary_keys[0]
            && u16::try_from(sort_values.len()).is_ok()
        {
            let pk_alias_tail = compute_pk_alias_tail(sort_values, pk);
            let extra = if pk_alias_tail == 0 { pk.0.len() } else { 0 };
            let entry_count = sort_values.len().saturating_add(extra);
            let mut payload = sort_values.iter().fold(0usize, |acc, value| {
                acc.saturating_add(value.estimated_payload_bytes())
            });
            if pk_alias_tail == 0 {
                payload = pk.0.iter().fold(payload, |acc, value| {
                    acc.saturating_add(value.estimated_payload_bytes())
                });
            }
            return std::mem::size_of::<Self>()
                .saturating_add(
                    entry_count.saturating_mul(std::mem::size_of::<RelationalSortKey>()),
                )
                .saturating_add(payload);
        }
        if TwoTableScalarRecord::try_from_borrowed(sort_values, specs, primary_keys).is_some() {
            return std::mem::size_of::<Self>()
                .saturating_add(std::mem::size_of::<TwoTableScalarRecord>());
        }
        if primary_keys.len() == 2
            && u16::try_from(sort_values.len()).is_ok()
            && let Ok(pk0_len) = u8::try_from(primary_keys[0].map_or(0, |pk| pk.0.len()))
            && let Ok(pk1_len) = u8::try_from(primary_keys[1].map_or(0, |pk| pk.0.len()))
        {
            let last_sort = sort_values.last().copied();
            let alias0 = pk0_len == 1 && last_sort == primary_keys[0].and_then(|pk| pk.0.first());
            let alias1 = pk1_len == 1 && last_sort == primary_keys[1].and_then(|pk| pk.0.first());
            let stored0 = if alias0 { 0 } else { usize::from(pk0_len) };
            let stored1 = if alias1 { 0 } else { usize::from(pk1_len) };
            let entry_count = sort_values
                .len()
                .saturating_add(stored0)
                .saturating_add(stored1);
            let mut payload = sort_values.iter().fold(0usize, |acc, value| {
                acc.saturating_add(value.estimated_payload_bytes())
            });
            if stored0 > 0
                && let Some(pk) = primary_keys[0]
            {
                payload = pk.0.iter().fold(payload, |acc, value| {
                    acc.saturating_add(value.estimated_payload_bytes())
                });
            }
            if stored1 > 0
                && let Some(pk) = primary_keys[1]
            {
                payload = pk.0.iter().fold(payload, |acc, value| {
                    acc.saturating_add(value.estimated_payload_bytes())
                });
            }
            return std::mem::size_of::<Self>()
                .saturating_add(
                    entry_count.saturating_mul(std::mem::size_of::<RelationalSortKey>()),
                )
                .saturating_add(payload);
        }
        std::mem::size_of::<MultiTableSortRecord>().saturating_add(
            Self::estimated_memory_bytes_borrowed(sort_values, primary_keys),
        )
    }

    /// Returns the exact memory bytes of the legacy heap sort-key + locator layout.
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
        if let (
            SortRecordRepr::InlineScalar {
                meta: lm, vals: lv, ..
            },
            SortRecordRepr::InlineScalar {
                meta: rm, vals: rv, ..
            },
        ) = (&self.repr, &other.repr)
        {
            let llen = if lm[1] == NO_SECOND_KEY_META { 1 } else { 2 };
            let rlen = if rm[1] == NO_SECOND_KEY_META { 1 } else { 2 };
            let limit = llen.min(rlen);
            for i in 0..limit {
                let (lmeta, lbits) = if i == 0 {
                    (lm[0], lv[0])
                } else {
                    (lm[1], lv[1])
                };
                let (rmeta, rbits) = if i == 0 {
                    (rm[0], rv[0])
                } else {
                    (rm[1], rv[1])
                };
                let (lkind, ldir, lnulls) = unpack_sort_meta(lmeta);
                let (rkind, rdir, rnulls) = unpack_sort_meta(rmeta);
                let ord = if lkind == rkind && lkind != COMPACT_KIND_NULL {
                    debug_assert_eq!(ldir, rdir);
                    debug_assert_eq!(lnulls, rnulls);
                    let raw = compare_compact_scalar(lkind, lbits, rbits);
                    if ldir == SqlOrderDirection::Desc {
                        raw.reverse()
                    } else {
                        raw
                    }
                } else {
                    let lval = decode_compact_scalar(lkind, lbits);
                    let rval = decode_compact_scalar(rkind, rbits);
                    compare_sort_key_borrowed(&lval, ldir, lnulls, &rval, rdir, rnulls)
                };
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            return llen.cmp(&rlen);
        }
        let llen = self.sort_key_count();
        let rlen = other.sort_key_count();
        for i in 0..llen.min(rlen) {
            let ord = self.with_sort_key(i, |lv, ld, ln| {
                other.with_sort_key(i, |rv, rd, rn| {
                    compare_sort_key_borrowed(lv, ld, ln, rv, rd, rn)
                })
            });
            if ord != Ordering::Equal {
                return ord;
            }
        }
        llen.cmp(&rlen)
    }

    fn memory_bytes(&self) -> usize {
        match &self.repr {
            SortRecordRepr::InlineScalar { .. } => std::mem::size_of::<Self>(),
            SortRecordRepr::TwoTableScalar(_) => std::mem::size_of::<Self>()
                .saturating_add(std::mem::size_of::<TwoTableScalarRecord>()),
            SortRecordRepr::SingleTableFlat { entries, .. }
            | SortRecordRepr::TwoTableFlat { entries, .. } => std::mem::size_of::<Self>()
                .saturating_add(
                    entries
                        .len()
                        .saturating_mul(std::mem::size_of::<RelationalSortKey>()),
                )
                .saturating_add(
                    entries
                        .iter()
                        .map(|entry| entry.value.estimated_payload_bytes())
                        .sum::<usize>(),
                ),
            SortRecordRepr::MultiTable(inner) => std::mem::size_of::<Self>()
                .saturating_add(std::mem::size_of::<MultiTableSortRecord>())
                .saturating_add(
                    inner
                        .sort_keys
                        .iter()
                        .map(RelationalSortKey::memory_bytes)
                        .sum::<usize>(),
                )
                .saturating_add(inner.locator.memory_bytes()),
        }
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
    let key_count = record.sort_key_count();
    len = checked_add(len, 4, "sort-key count")?;
    for i in 0..key_count {
        len = checked_add(len, 2, "sort-key metadata")?;
        len = record.with_sort_key(i, |value, _, _| {
            checked_add(len, relational_value_encoded_len(value)?, "sort key")
        })?;
    }
    len = checked_add(len, 4, "locator count")?;
    match &record.repr {
        SortRecordRepr::InlineScalar { meta, vals, .. } => {
            len = checked_add(len, 1, "locator presence")?;
            len = checked_add(len, 8, "locator metadata")?;
            let value = decode_compact_scalar(meta[2], vals[1]);
            len = checked_add(len, relational_value_encoded_len(&value)?, "primary key")?;
        }
        SortRecordRepr::SingleTableFlat {
            pk_alias_tail,
            sort_key_len,
            entries,
            ..
        } => {
            len = checked_add(len, 1, "locator presence")?;
            len = checked_add(len, 8, "locator metadata")?;
            let sort_len = usize::from(*sort_key_len);
            let pk_slice = if *pk_alias_tail > 0 {
                &entries[sort_len - usize::from(*pk_alias_tail)..sort_len]
            } else {
                &entries[sort_len..]
            };
            for entry in pk_slice {
                len = checked_add(
                    len,
                    relational_value_encoded_len(&entry.value)?,
                    "primary key",
                )?;
            }
        }
        SortRecordRepr::TwoTableScalar(inner) => {
            let (p0, p1) = inner.pk_pair();
            for value_opt in [p0.as_ref(), p1.as_ref()] {
                len = checked_add(len, 1, "locator presence")?;
                let Some(value) = value_opt else {
                    continue;
                };
                len = checked_add(len, 8, "locator metadata")?;
                len = checked_add(len, relational_value_encoded_len(value)?, "primary key")?;
            }
        }
        SortRecordRepr::TwoTableFlat {
            flags,
            pk0_len,
            pk1_len: _,
            sort_key_len,
            entries,
        } => {
            let sort_len = usize::from(*sort_key_len);
            let alias0 = flags & 0b0100 != 0;
            let alias1 = flags & 0b1000 != 0;
            let s0 = if alias0 { 0 } else { usize::from(*pk0_len) };
            let pk0_slice = if alias0 {
                &entries[sort_len - 1..sort_len]
            } else {
                &entries[sort_len..sort_len + s0]
            };
            let pk1_slice = if alias1 {
                &entries[sort_len - 1..sort_len]
            } else {
                &entries[sort_len + s0..]
            };
            for (bit, slice) in [(0b0001u8, pk0_slice), (0b0010u8, pk1_slice)] {
                len = checked_add(len, 1, "locator presence")?;
                if flags & bit == 0 {
                    continue;
                }
                len = checked_add(len, 8, "locator metadata")?;
                for entry in slice {
                    len = checked_add(
                        len,
                        relational_value_encoded_len(&entry.value)?,
                        "primary key",
                    )?;
                }
            }
        }
        SortRecordRepr::MultiTable(inner) => {
            for locator in &inner.locator.rows {
                len = checked_add(len, 1, "locator presence")?;
                let Some(locator) = locator else {
                    continue;
                };
                len = checked_add(len, 8, "locator metadata")?;
                for value in &locator.primary_key().0 {
                    len = checked_add(len, relational_value_encoded_len(value)?, "primary key")?;
                }
            }
        }
    }
    Ok(len)
}

fn encode_typed_record(record: &RelationalSortRecord, output: &mut Vec<u8>) -> Result<()> {
    output.push(TYPED_LOCATOR_RECORD_VERSION);
    let key_count = record.sort_key_count();
    write_len(output, key_count)?;
    for i in 0..key_count {
        record.with_sort_key(i, |value, direction, nulls| {
            output.push(match direction {
                SqlOrderDirection::Asc => 0,
                SqlOrderDirection::Desc => 1,
            });
            output.push(match nulls {
                SqlNullOrder::DialectDefault => 0,
                SqlNullOrder::First => 1,
                SqlNullOrder::Last => 2,
            });
            write_relational_value(output, value, true)
        })?;
    }
    match &record.repr {
        SortRecordRepr::InlineScalar {
            meta,
            table_id,
            vals,
        } => {
            write_len(output, 1)?;
            output.push(1);
            output.extend_from_slice(&table_id.to_le_bytes());
            write_len(output, 1)?;
            let value = decode_compact_scalar(meta[2], vals[1]);
            write_relational_value(output, &value, false)?;
        }
        SortRecordRepr::SingleTableFlat {
            pk_alias_tail,
            sort_key_len,
            table_id,
            entries,
        } => {
            write_len(output, 1)?;
            output.push(1);
            output.extend_from_slice(&table_id.to_le_bytes());
            let sort_len = usize::from(*sort_key_len);
            let pk_slice = if *pk_alias_tail > 0 {
                &entries[sort_len - usize::from(*pk_alias_tail)..sort_len]
            } else {
                &entries[sort_len..]
            };
            write_len(output, pk_slice.len())?;
            for entry in pk_slice {
                write_relational_value(output, &entry.value, false)?;
            }
        }
        SortRecordRepr::TwoTableScalar(inner) => {
            write_len(output, 2)?;
            let (p0, p1) = inner.pk_pair();
            for (table_id, value_opt) in [(0u32, p0.as_ref()), (1u32, p1.as_ref())] {
                let Some(value) = value_opt else {
                    output.push(0);
                    continue;
                };
                output.push(1);
                output.extend_from_slice(&table_id.to_le_bytes());
                write_len(output, 1)?;
                write_relational_value(output, value, false)?;
            }
        }
        SortRecordRepr::TwoTableFlat {
            flags,
            pk0_len,
            pk1_len: _,
            sort_key_len,
            entries,
        } => {
            write_len(output, 2)?;
            let sort_len = usize::from(*sort_key_len);
            let alias0 = flags & 0b0100 != 0;
            let alias1 = flags & 0b1000 != 0;
            let s0 = if alias0 { 0 } else { usize::from(*pk0_len) };
            let pk0_slice = if alias0 {
                &entries[sort_len - 1..sort_len]
            } else {
                &entries[sort_len..sort_len + s0]
            };
            let pk1_slice = if alias1 {
                &entries[sort_len - 1..sort_len]
            } else {
                &entries[sort_len + s0..]
            };
            for (table_id, bit, slice) in [(0u32, 0b0001u8, pk0_slice), (1u32, 0b0010u8, pk1_slice)]
            {
                if flags & bit == 0 {
                    output.push(0);
                    continue;
                }
                output.push(1);
                output.extend_from_slice(&table_id.to_le_bytes());
                write_len(output, slice.len())?;
                for entry in slice {
                    write_relational_value(output, &entry.value, false)?;
                }
            }
        }
        SortRecordRepr::MultiTable(inner) => {
            write_len(output, inner.locator.rows.len())?;
            for locator in &inner.locator.rows {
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
        layout.validate(&decoded.clone().into_locator()).unwrap();
        assert_eq!(decoded, record);

        let legacy = legacy_locator_value(&key);
        assert!(
            record.clone().into_locator().memory_bytes() < value_memory_bytes(&legacy),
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
        let estimated = RelationalSortRecord::estimated_memory_bytes_for_build(
            &borrowed_values,
            &specs,
            &primary_keys,
        );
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

    #[test]
    fn compact_sort_record_size_accounting_roundtrip_and_spill_parity() {
        #[cfg(target_pointer_width = "64")]
        assert_eq!(std::mem::size_of::<RelationalSortRecord>(), 24);
        let encode_rec = |rec: &RelationalSortRecord| {
            let mut buf = Vec::new();
            rec.encode(&mut buf).expect("encode");
            assert_eq!(buf.len(), rec.encoded_len().expect("encoded_len"));
            buf
        };

        // InlineScalar: 2-key aliased BigInt PK (ORDER BY qty DESC, id ASC).
        let v_qty = RelationalValue::BigInt(42);
        let v_id = RelationalValue::BigInt(7);
        let pk_id = RelationalKey(vec![v_id.clone()]);
        let specs2 = [
            (SqlOrderDirection::Desc, SqlNullOrder::DialectDefault),
            (SqlOrderDirection::Asc, SqlNullOrder::DialectDefault),
        ];
        let est_i2 = RelationalSortRecord::estimated_memory_bytes_for_build(
            &[&v_qty, &v_id],
            &specs2,
            &[Some(&pk_id)],
        );
        let rec_i2 =
            RelationalSortRecord::from_borrowed(&[&v_qty, &v_id], &specs2, &[Some(&pk_id)])
                .expect("inline 2-key");
        assert!(matches!(rec_i2.repr, SortRecordRepr::InlineScalar { .. }));
        assert_eq!(est_i2, rec_i2.memory_bytes());
        #[cfg(target_pointer_width = "64")]
        assert_eq!(rec_i2.memory_bytes(), 24);
        assert_eq!(
            RelationalSortRecord::compare_borrowed(&[&v_qty, &v_id], &specs2, &rec_i2),
            Ordering::Equal
        );
        let enc_i2 = encode_rec(&rec_i2);
        let dec_i2 = RelationalSortRecord::decode(&enc_i2).expect("decode inline 2-key");
        assert_eq!(dec_i2, rec_i2);
        assert_eq!(
            dec_i2.into_locator(),
            RelationalRowSetLocator::new(vec![Some(RelationalRowLocator::new(0, pk_id.clone()))])
        );

        // InlineScalar: 1-key with DoublePrecision -0.0 vs +0.0 bit-exact ordering.
        let neg_zero = RelationalValue::DoublePrecision(-0.0);
        let pos_zero = RelationalValue::DoublePrecision(0.0);
        let specs1 = [(SqlOrderDirection::Asc, SqlNullOrder::First)];
        let r_neg = RelationalSortRecord::from_borrowed(&[&neg_zero], &specs1, &[Some(&pk_id)])
            .expect("inline neg_zero");
        let r_pos = RelationalSortRecord::from_borrowed(&[&pos_zero], &specs1, &[Some(&pk_id)])
            .expect("inline pos_zero");
        assert!(matches!(r_neg.repr, SortRecordRepr::InlineScalar { .. }));
        assert_eq!(r_neg.compare(&r_pos), Ordering::Less);
        assert_ne!(r_neg, r_pos);
        assert_eq!(
            RelationalSortRecord::compare_borrowed(&[&neg_zero], &specs1, &r_pos),
            Ordering::Less
        );
        assert_eq!(
            RelationalSortRecord::estimated_memory_bytes_for_build(
                &[&neg_zero],
                &specs1,
                &[Some(&pk_id)]
            ),
            r_neg.memory_bytes()
        );
        let dec_neg = RelationalSortRecord::decode(&encode_rec(&r_neg)).expect("decode neg");
        assert_eq!(dec_neg, r_neg);

        // InlineScalar: NULL sort value vs non-NULL BigInt with NULLS LAST / FIRST.
        let null_v = RelationalValue::Null;
        let specs_null_last = [(SqlOrderDirection::Asc, SqlNullOrder::Last)];
        let r_null =
            RelationalSortRecord::from_borrowed(&[&null_v], &specs_null_last, &[Some(&pk_id)])
                .expect("inline null");
        let r_num =
            RelationalSortRecord::from_borrowed(&[&v_qty], &specs_null_last, &[Some(&pk_id)])
                .expect("inline num");
        assert_eq!(r_null.compare(&r_num), Ordering::Greater);
        assert_eq!(
            RelationalSortRecord::compare_borrowed(&[&null_v], &specs_null_last, &r_num),
            Ordering::Greater
        );
        assert_eq!(
            RelationalSortRecord::decode(&encode_rec(&r_null)).expect("decode null"),
            r_null
        );

        // SingleTableFlat with pk_alias_tail = 1 (TEXT PK) and pk_alias_tail = 0.
        let v_code = RelationalValue::Text("item_0007".to_string());
        let pk_code = RelationalKey(vec![v_code.clone()]);
        let est_t1 = RelationalSortRecord::estimated_memory_bytes_for_build(
            &[&v_qty, &v_code],
            &specs2,
            &[Some(&pk_code)],
        );
        let rec_t1 =
            RelationalSortRecord::from_borrowed(&[&v_qty, &v_code], &specs2, &[Some(&pk_code)])
                .expect("flat text alias=1");
        assert!(matches!(
            rec_t1.repr,
            SortRecordRepr::SingleTableFlat {
                pk_alias_tail: 1,
                ..
            }
        ));
        assert_eq!(est_t1, rec_t1.memory_bytes());
        let dec_t1 = RelationalSortRecord::decode(&encode_rec(&rec_t1)).expect("decode t1");
        assert_eq!(dec_t1, rec_t1);
        assert_eq!(
            dec_t1.into_locator(),
            RelationalRowSetLocator::new(vec![Some(RelationalRowLocator::new(0, pk_code.clone()))])
        );

        let est_t0 = RelationalSortRecord::estimated_memory_bytes_for_build(
            &[&v_qty],
            &specs1,
            &[Some(&pk_code)],
        );
        let rec_t0 = RelationalSortRecord::from_borrowed(&[&v_qty], &specs1, &[Some(&pk_code)])
            .expect("flat text alias=0");
        assert!(matches!(
            rec_t0.repr,
            SortRecordRepr::SingleTableFlat {
                pk_alias_tail: 0,
                ..
            }
        ));
        assert_eq!(est_t0, rec_t0.memory_bytes());
        assert_eq!(
            RelationalSortRecord::decode(&encode_rec(&rec_t0)).expect("decode t0"),
            rec_t0
        );
        assert_eq!(
            rec_t0.into_locator(),
            RelationalRowSetLocator::new(vec![Some(RelationalRowLocator::new(0, pk_code.clone()))])
        );

        // SingleTableFlat with pk_alias_tail = 2 (composite (BIGINT, TEXT) PK).
        let v_k1 = RelationalValue::BigInt(12);
        let v_k2 = RelationalValue::Text("east".to_string());
        let pk_comp = RelationalKey(vec![v_k1.clone(), v_k2.clone()]);
        let specs3 = [
            (SqlOrderDirection::Desc, SqlNullOrder::DialectDefault),
            (SqlOrderDirection::Asc, SqlNullOrder::DialectDefault),
            (SqlOrderDirection::Asc, SqlNullOrder::DialectDefault),
        ];
        let est_c2 = RelationalSortRecord::estimated_memory_bytes_for_build(
            &[&v_qty, &v_k1, &v_k2],
            &specs3,
            &[Some(&pk_comp)],
        );
        let rec_c2 = RelationalSortRecord::from_borrowed(
            &[&v_qty, &v_k1, &v_k2],
            &specs3,
            &[Some(&pk_comp)],
        )
        .expect("flat comp alias=2");
        assert!(matches!(
            rec_c2.repr,
            SortRecordRepr::SingleTableFlat {
                pk_alias_tail: 2,
                ..
            }
        ));
        assert_eq!(est_c2, rec_c2.memory_bytes());
        let dec_c2 = RelationalSortRecord::decode(&encode_rec(&rec_c2)).expect("decode c2");
        assert_eq!(dec_c2, rec_c2);
        assert_eq!(
            dec_c2.into_locator(),
            RelationalRowSetLocator::new(vec![Some(RelationalRowLocator::new(0, pk_comp))])
        );

        // TwoTableScalar (32 B heap payload, 56 B total accounted):
        // LEFT OUTER (Some, None), 2-key aliased pk0 + separate pk1, and NULL ordering.
        assert_eq!(std::mem::size_of::<TwoTableScalarRecord>(), 32);
        let est_2t_left = RelationalSortRecord::estimated_memory_bytes_for_build(
            &[&v_qty],
            &specs1,
            &[Some(&pk_id), None],
        );
        let rec_2t_left =
            RelationalSortRecord::from_borrowed(&[&v_qty], &specs1, &[Some(&pk_id), None])
                .expect("two-table left outer");
        assert!(matches!(
            rec_2t_left.repr,
            SortRecordRepr::TwoTableScalar(_)
        ));
        assert_eq!(est_2t_left, rec_2t_left.memory_bytes());
        assert_eq!(rec_2t_left.memory_bytes(), 56);
        let v_id2 = RelationalValue::BigInt(99);
        let pk_id2 = RelationalKey(vec![v_id2.clone()]);
        let est_2t_sc = RelationalSortRecord::estimated_memory_bytes_for_build(
            &[&v_qty, &v_id],
            &specs2,
            &[Some(&pk_id), Some(&pk_id2)],
        );
        let rec_2t_sc = RelationalSortRecord::from_borrowed(
            &[&v_qty, &v_id],
            &specs2,
            &[Some(&pk_id), Some(&pk_id2)],
        )
        .expect("two-table scalar alias pk0");
        assert!(matches!(rec_2t_sc.repr, SortRecordRepr::TwoTableScalar(_)));
        assert_eq!(est_2t_sc, rec_2t_sc.memory_bytes());
        assert_eq!(rec_2t_sc.memory_bytes(), 56);
        assert_eq!(
            RelationalSortRecord::compare_borrowed(&[&v_qty, &v_id], &specs2, &rec_2t_sc),
            Ordering::Equal
        );
        assert_eq!(
            RelationalSortRecord::decode(&encode_rec(&rec_2t_sc)).expect("decode 2t scalar"),
            rec_2t_sc
        );
        assert_eq!(
            rec_2t_sc.into_locator(),
            RelationalRowSetLocator::new(vec![
                Some(RelationalRowLocator::new(0, pk_id.clone())),
                Some(RelationalRowLocator::new(1, pk_id2)),
            ])
        );
        assert!(
            rec_2t_left.memory_bytes()
                < std::mem::size_of::<MultiTableSortRecord>().saturating_add(
                    RelationalSortRecord::estimated_memory_bytes_borrowed(
                        &[&v_qty],
                        &[Some(&pk_id), None]
                    )
                )
        );
        let dec_2t_left =
            RelationalSortRecord::decode(&encode_rec(&rec_2t_left)).expect("decode 2t left");
        assert_eq!(dec_2t_left, rec_2t_left);
        assert_eq!(
            dec_2t_left.into_locator(),
            RelationalRowSetLocator::new(vec![
                Some(RelationalRowLocator::new(0, pk_id.clone())),
                None,
            ])
        );

        let empty_key = RelationalKey(Vec::new());
        let rec_2t_empty = RelationalSortRecord::from_borrowed(
            &[&null_v, &v_code],
            &specs2,
            &[None, Some(&empty_key)],
        )
        .expect("two-table empty key");
        assert!(matches!(
            rec_2t_empty.repr,
            SortRecordRepr::TwoTableFlat {
                flags: 0b0010,
                pk0_len: 0,
                pk1_len: 0,
                sort_key_len: 2,
                ..
            }
        ));
        assert_eq!(
            RelationalSortRecord::estimated_memory_bytes_for_build(
                &[&null_v, &v_code],
                &specs2,
                &[None, Some(&empty_key)],
            ),
            rec_2t_empty.memory_bytes()
        );
        let dec_2t_empty =
            RelationalSortRecord::decode(&encode_rec(&rec_2t_empty)).expect("decode 2t empty");
        assert_eq!(dec_2t_empty, rec_2t_empty);
        assert_eq!(
            dec_2t_empty.into_locator(),
            RelationalRowSetLocator::new(vec![
                None,
                Some(RelationalRowLocator::new(1, empty_key.clone())),
            ])
        );

        let rec_2t_both = RelationalSortRecord::from_borrowed(
            &[&v_qty, &v_code],
            &specs2,
            &[Some(&pk_id), Some(&pk_code)],
        )
        .expect("two-table both");
        let rec_2t_both_alt = RelationalSortRecord::from_borrowed(
            &[&null_v, &v_code],
            &specs2,
            &[Some(&pk_id), Some(&pk_code)],
        )
        .expect("two-table both null");
        assert!(matches!(
            rec_2t_both.repr,
            SortRecordRepr::TwoTableFlat {
                flags: 0b1011,
                pk0_len: 1,
                pk1_len: 1,
                sort_key_len: 2,
                ..
            }
        ));
        // Aliased pk0 (ORDER BY qty DESC, id ASC) saves one RelationalSortKey slot.
        let est_2t_alias = RelationalSortRecord::estimated_memory_bytes_for_build(
            &[&v_qty, &v_id],
            &specs2,
            &[Some(&pk_id), Some(&pk_code)],
        );
        let rec_2t_alias = RelationalSortRecord::from_borrowed(
            &[&v_qty, &v_id],
            &specs2,
            &[Some(&pk_id), Some(&pk_code)],
        )
        .expect("two-table alias pk0");
        assert!(matches!(
            rec_2t_alias.repr,
            SortRecordRepr::TwoTableFlat {
                flags: 0b0111,
                pk0_len: 1,
                pk1_len: 1,
                sort_key_len: 2,
                ..
            }
        ));
        assert_eq!(est_2t_alias, rec_2t_alias.memory_bytes());
        assert_eq!(
            RelationalSortRecord::decode(&encode_rec(&rec_2t_alias)).expect("decode 2t alias"),
            rec_2t_alias
        );
        assert_eq!(
            rec_2t_alias.into_locator(),
            RelationalRowSetLocator::new(vec![
                Some(RelationalRowLocator::new(0, pk_id.clone())),
                Some(RelationalRowLocator::new(1, pk_code.clone())),
            ])
        );
        assert_eq!(
            RelationalSortRecord::compare_borrowed(&[&v_qty, &v_code], &specs2, &rec_2t_both_alt),
            rec_2t_both.compare(&rec_2t_both_alt)
        );
        assert_eq!(
            RelationalSortRecord::decode(&encode_rec(&rec_2t_both)).expect("decode 2t both"),
            rec_2t_both
        );

        // Non-canonical table_id and 3-table joins still use MultiTable fallback.
        let rec_noncanon = RelationalSortRecord::new(
            vec![RelationalSortKey::new(v_qty.clone(), specs1[0].0, specs1[0].1).unwrap()],
            RelationalRowSetLocator::new(vec![
                Some(RelationalRowLocator::new(5, pk_id.clone())),
                None,
            ]),
        );
        assert!(matches!(rec_noncanon.repr, SortRecordRepr::MultiTable(_)));

        let est_m = RelationalSortRecord::estimated_memory_bytes_for_build(
            &[&v_qty],
            &specs1,
            &[Some(&pk_id), None, Some(&empty_key)],
        );
        let rec_m = RelationalSortRecord::from_borrowed(
            &[&v_qty],
            &specs1,
            &[Some(&pk_id), None, Some(&empty_key)],
        )
        .expect("multi-table");
        assert!(matches!(rec_m.repr, SortRecordRepr::MultiTable(_)));
        assert_eq!(est_m, rec_m.memory_bytes());
        assert_eq!(
            RelationalSortRecord::decode(&encode_rec(&rec_m)).expect("decode multi"),
            rec_m
        );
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

    #[test]
    fn sort_record_eq_and_locators_equal_borrowed_across_all_reprs() {
        let multi_from = |rec: &RelationalSortRecord| {
            let sort_keys = (0..rec.sort_key_count())
                .map(|i| {
                    rec.with_sort_key(i, |v, d, n| RelationalSortKey {
                        value: v.clone(),
                        direction: d,
                        nulls: n,
                    })
                })
                .collect::<Vec<_>>()
                .into_boxed_slice();
            let locator = rec.clone().into_locator();
            RelationalSortRecord {
                repr: SortRecordRepr::MultiTable(Box::new(MultiTableSortRecord {
                    sort_keys,
                    locator,
                })),
            }
        };
        let oracle_eq = |a: &RelationalSortRecord, b: &RelationalSortRecord| {
            if let (
                SortRecordRepr::InlineScalar {
                    meta: lm,
                    table_id: lt,
                    vals: lv,
                },
                SortRecordRepr::InlineScalar {
                    meta: rm,
                    table_id: rt,
                    vals: rv,
                },
            ) = (&a.repr, &b.repr)
            {
                return lm == rm && lt == rt && lv == rv;
            }
            if let (SortRecordRepr::TwoTableScalar(left), SortRecordRepr::TwoTableScalar(right)) =
                (&a.repr, &b.repr)
            {
                return left == right;
            }
            if a.sort_key_count() != b.sort_key_count() {
                return false;
            }
            for i in 0..a.sort_key_count() {
                let ak = a.with_sort_key(i, |v, d, n| RelationalSortKey {
                    value: v.clone(),
                    direction: d,
                    nulls: n,
                });
                let bk = b.with_sort_key(i, |v, d, n| RelationalSortKey {
                    value: v.clone(),
                    direction: d,
                    nulls: n,
                });
                if ak != bk {
                    return false;
                }
            }
            a.clone().into_locator() == b.clone().into_locator()
        };

        let asc = (SqlOrderDirection::Asc, SqlNullOrder::DialectDefault);
        let desc_first = (SqlOrderDirection::Desc, SqlNullOrder::First);
        let pk_int = RelationalKey(vec![RelationalValue::BigInt(7)]);
        let pk_int_other = RelationalKey(vec![RelationalValue::BigInt(8)]);
        let pk_text = RelationalKey(vec![RelationalValue::Text("row-pk-payload".into())]);
        let pk_bytes = RelationalKey(vec![RelationalValue::Bytea(vec![1, 2, 3, 4])]);
        let pk_comp = RelationalKey(vec![
            RelationalValue::BigInt(7),
            RelationalValue::Text("sub".into()),
        ]);

        let v_null = RelationalValue::Null;
        let v_bool = RelationalValue::Boolean(true);
        let v_int = RelationalValue::BigInt(7);
        let v_pos0 = RelationalValue::DoublePrecision(0.0);
        let v_neg0 = RelationalValue::DoublePrecision(-0.0);
        let v_nan = RelationalValue::DoublePrecision(f64::NAN);
        let v_dec = RelationalValue::Decimal(hawdb_core::Decimal::new(1250, 2).unwrap());
        let v_text = RelationalValue::Text("alpha-sort-payload".into());
        let v_bytea = RelationalValue::Bytea(vec![9, 8, 7]);
        let v_vec = RelationalValue::Vector(hawdb_core::Vector::new(&[1.0_f32, -2.5_f32]).unwrap());

        let inline_int =
            RelationalSortRecord::from_borrowed(&[&v_int], &[asc], &[Some(&pk_int)]).unwrap();
        assert!(matches!(
            inline_int.repr,
            SortRecordRepr::InlineScalar { .. }
        ));
        let inline_int_tbl1 = RelationalSortRecord::new(
            vec![RelationalSortKey::new(v_int.clone(), asc.0, asc.1).unwrap()],
            RelationalRowSetLocator::new(vec![Some(RelationalRowLocator::new(1, pk_int.clone()))]),
        );
        let inline_neg0 =
            RelationalSortRecord::from_borrowed(&[&v_neg0], &[asc], &[Some(&pk_int)]).unwrap();
        let inline_pos0 =
            RelationalSortRecord::from_borrowed(&[&v_pos0], &[asc], &[Some(&pk_int)]).unwrap();
        let inline_nan =
            RelationalSortRecord::from_borrowed(&[&v_nan], &[asc], &[Some(&pk_int)]).unwrap();
        let inline_null =
            RelationalSortRecord::from_borrowed(&[&v_null], &[desc_first], &[Some(&pk_int)])
                .unwrap();
        let inline_bool =
            RelationalSortRecord::from_borrowed(&[&v_bool], &[asc], &[Some(&pk_int)]).unwrap();
        let inline_2k =
            RelationalSortRecord::from_borrowed(&[&v_bool, &v_int], &[asc, asc], &[Some(&pk_int)])
                .unwrap();

        let single_flat_text =
            RelationalSortRecord::from_borrowed(&[&v_text], &[asc], &[Some(&pk_text)]).unwrap();
        assert!(matches!(
            single_flat_text.repr,
            SortRecordRepr::SingleTableFlat { .. }
        ));
        let single_flat_dec = RelationalSortRecord::from_borrowed(
            &[&v_dec, &v_bytea, &v_vec],
            &[asc, desc_first, asc],
            &[Some(&pk_comp)],
        )
        .unwrap();
        assert!(matches!(
            single_flat_dec.repr,
            SortRecordRepr::SingleTableFlat { .. }
        ));
        let single_flat_bytes =
            RelationalSortRecord::from_borrowed(&[&v_int], &[asc], &[Some(&pk_bytes)]).unwrap();

        let two_scalar_both = RelationalSortRecord::from_borrowed(
            &[&v_int],
            &[asc],
            &[Some(&pk_int), Some(&pk_int_other)],
        )
        .unwrap();
        assert!(matches!(
            two_scalar_both.repr,
            SortRecordRepr::TwoTableScalar(_)
        ));
        let two_scalar_none_right =
            RelationalSortRecord::from_borrowed(&[&v_int], &[asc], &[Some(&pk_int), None]).unwrap();
        let two_scalar_none_left =
            RelationalSortRecord::from_borrowed(&[&v_int], &[asc], &[None, Some(&pk_int)]).unwrap();

        let two_flat_text = RelationalSortRecord::from_borrowed(
            &[&v_text],
            &[asc],
            &[Some(&pk_text), Some(&pk_bytes)],
        )
        .unwrap();
        assert!(matches!(
            two_flat_text.repr,
            SortRecordRepr::TwoTableFlat { .. }
        ));
        let two_flat_alias = RelationalSortRecord::from_borrowed(
            &[&v_text],
            &[asc],
            &[Some(&RelationalKey(vec![v_text.clone()])), None],
        )
        .unwrap();
        let two_flat_none_left =
            RelationalSortRecord::from_borrowed(&[&v_text], &[asc], &[None, Some(&pk_text)])
                .unwrap();

        let empty_multi = RelationalSortRecord {
            repr: SortRecordRepr::MultiTable(Box::new(MultiTableSortRecord {
                sort_keys: Box::new([]),
                locator: RelationalRowSetLocator::new(Vec::new()),
            })),
        };
        let three_table = RelationalSortRecord::from_borrowed(
            &[&v_int],
            &[asc],
            &[Some(&pk_int), None, Some(&pk_int_other)],
        )
        .unwrap();
        assert!(matches!(three_table.repr, SortRecordRepr::MultiTable(_)));

        let base_records = vec![
            inline_int,
            inline_int_tbl1,
            inline_neg0,
            inline_pos0,
            inline_nan,
            inline_null,
            inline_bool,
            inline_2k,
            single_flat_text,
            single_flat_dec,
            single_flat_bytes,
            two_scalar_both,
            two_scalar_none_right,
            two_scalar_none_left,
            two_flat_text,
            two_flat_alias,
            two_flat_none_left,
            empty_multi,
            three_table,
        ];
        let mut all_records = Vec::with_capacity(base_records.len() * 2);
        for rec in &base_records {
            all_records.push(rec.clone());
            all_records.push(multi_from(rec));
        }

        // Full pairwise parity across all 5 reprs vs clone-based oracle.
        for (i, left) in all_records.iter().enumerate() {
            for (j, right) in all_records.iter().enumerate() {
                assert_eq!(
                    left == right,
                    oracle_eq(left, right),
                    "eq mismatch at ({i}, {j}): left={left:?}, right={right:?}"
                );
            }
        }
        // Cross-repr positive checks (every base record equals its MultiTable counterpart,
        // including DoublePrecision NaN which compares equal under RelationalValue::PartialEq).
        for rec in &base_records {
            let m = multi_from(rec);
            assert_eq!(rec, &m, "cross-repr equality failed for {rec:?}");
            assert_eq!(&m, rec, "cross-repr symmetry failed for {rec:?}");
        }
    }
}
