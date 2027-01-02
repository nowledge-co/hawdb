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

//! Typed columnar batches used by vectorized executor fragments.

use hawdb_core::{HawDBError, LogicalType, Result, Value, ValueRef};
use hawdb_plan_cypher::ComparisonOp;
use hawdb_storage_contracts::relational::{RelationalKey, RelationalValue};
use std::sync::Arc;

mod simd;
use simd::SimdCmpOp;
pub use simd::{sum_i64_bitmap, sum_i64_slice, Int64SumOverflow};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SlotId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Bool,
    Int64,
    Float64,
    Utf8,
    NodeId,
    RelationalRowLocator,
    Dynamic,
}

/// The semantic value type or executor-private role assigned to one slot.
///
/// Query-visible values use the shared [`LogicalType`]. Physical identifiers
/// and row locators remain explicit executor roles and cannot accidentally
/// escape as logical schema types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotType {
    Logical(LogicalType),
    NodeId,
    RelationalRowLocator,
}

impl SlotType {
    pub const fn logical(logical_type: LogicalType) -> Self {
        Self::Logical(logical_type)
    }

    pub const fn logical_type(self) -> Option<LogicalType> {
        match self {
            Self::Logical(logical_type) => Some(logical_type),
            Self::NodeId => Some(LogicalType::Int64),
            Self::RelationalRowLocator => None,
        }
    }

    pub const fn accepts(self, column_type: ColumnType) -> bool {
        match (self, column_type) {
            (
                Self::Logical(LogicalType::Any),
                ColumnType::Bool
                | ColumnType::Int64
                | ColumnType::Float64
                | ColumnType::Utf8
                | ColumnType::Dynamic,
            )
            | (Self::Logical(LogicalType::Boolean), ColumnType::Bool)
            | (Self::Logical(LogicalType::Int64), ColumnType::Int64)
            | (Self::Logical(LogicalType::Float64), ColumnType::Float64)
            | (Self::Logical(LogicalType::String | LogicalType::Text), ColumnType::Utf8)
            | (Self::NodeId, ColumnType::NodeId)
            | (Self::RelationalRowLocator, ColumnType::RelationalRowLocator) => true,
            (Self::Logical(logical_type), ColumnType::Dynamic) => {
                !matches!(logical_type, LogicalType::Binary)
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowLocator {
    table_id: u32,
    primary_key: RelationalKey,
}

impl RelationalRowLocator {
    pub fn new(table_id: u32, primary_key: RelationalKey) -> Self {
        Self {
            table_id,
            primary_key,
        }
    }

    pub fn table_id(&self) -> u32 {
        self.table_id
    }

    pub fn primary_key(&self) -> &RelationalKey {
        &self.primary_key
    }

    pub fn allocated_bytes(&self) -> usize {
        self.primary_key
            .0
            .capacity()
            .saturating_mul(std::mem::size_of::<RelationalValue>())
            .saturating_add(
                self.primary_key
                    .0
                    .iter()
                    .map(|value| match value {
                        RelationalValue::Text(value) => value.capacity(),
                        RelationalValue::Bytea(value) => value.capacity(),
                        RelationalValue::Vector(value) => value.retained_capacity(),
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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotDescriptor {
    pub id: SlotId,
    pub name: String,
    pub slot_type: SlotType,
}

impl SlotDescriptor {
    pub const fn logical_type(&self) -> Option<LogicalType> {
        self.slot_type.logical_type()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindingSchema {
    slots: Arc<[SlotDescriptor]>,
}

impl BindingSchema {
    pub fn try_new(slots: Vec<SlotDescriptor>) -> Result<Self> {
        for (index, slot) in slots.iter().enumerate() {
            if slot.id.0 as usize != index {
                return Err(HawDBError::Execution(format!(
                    "columnar schema slot ids must be dense: expected {index}, got {}",
                    slot.id.0
                )));
            }
        }
        Ok(Self {
            slots: slots.into(),
        })
    }

    pub fn slots(&self) -> &[SlotDescriptor] {
        &self.slots
    }

    pub fn slot(&self, id: SlotId) -> Option<&SlotDescriptor> {
        self.slots.get(id.0 as usize)
    }

    pub fn slot_by_name(&self, name: &str) -> Option<&SlotDescriptor> {
        self.slots.iter().find(|slot| slot.name == name)
    }

    pub fn len(&self) -> usize {
        self.slots.len()
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Validity {
    All { len: usize },
    Bitmap { len: usize, words: Arc<[u64]> },
}

impl Validity {
    pub fn all(len: usize) -> Self {
        Self::All { len }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::All { len } | Self::Bitmap { len, .. } => *len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_valid(&self, row: usize) -> bool {
        if row >= self.len() {
            return false;
        }
        match self {
            Self::All { .. } => true,
            Self::Bitmap { words, .. } => words
                .get(row / u64::BITS as usize)
                .is_some_and(|word| word & (1u64 << (row % u64::BITS as usize)) != 0),
        }
    }

    pub fn valid_count(&self) -> usize {
        match self {
            Self::All { len } => *len,
            Self::Bitmap { len, words } => count_bitmap_rows(words, *len),
        }
    }

    pub fn view(&self) -> ValidityView<'_> {
        match self {
            Self::All { len } => ValidityView::All { len: *len },
            Self::Bitmap { len, words } => ValidityView::Bitmap { len: *len, words },
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ValidityView<'a> {
    All { len: usize },
    Bitmap { len: usize, words: &'a [u64] },
}

impl ValidityView<'_> {
    pub fn len(self) -> usize {
        match self {
            Self::All { len } | Self::Bitmap { len, .. } => len,
        }
    }

    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    pub fn is_valid(self, row: usize) -> bool {
        if row >= self.len() {
            return false;
        }
        match self {
            Self::All { .. } => true,
            Self::Bitmap { words, .. } => words
                .get(row / u64::BITS as usize)
                .is_some_and(|word| word & (1u64 << (row % u64::BITS as usize)) != 0),
        }
    }

    pub fn valid_count(self) -> usize {
        match self {
            Self::All { len } => len,
            Self::Bitmap { len, words } => count_bitmap_rows(words, len),
        }
    }

    pub fn to_owned(self) -> Validity {
        match self {
            Self::All { len } => Validity::All { len },
            Self::Bitmap { len, words } => Validity::Bitmap {
                len,
                words: words.to_vec().into(),
            },
        }
    }
}

#[derive(Debug, Default)]
pub struct ValidityBuilder {
    len: usize,
    words: Vec<u64>,
    word_capacity: usize,
}

impl ValidityBuilder {
    pub fn with_capacity(rows: usize) -> Self {
        Self {
            len: 0,
            words: Vec::new(),
            word_capacity: rows.div_ceil(u64::BITS as usize),
        }
    }

    pub fn push(&mut self, valid: bool) {
        let word_index = self.len / u64::BITS as usize;
        let bit_index = self.len % u64::BITS as usize;
        if self.words.is_empty() {
            if !valid {
                if self.words.capacity() < self.word_capacity {
                    self.words.reserve(self.word_capacity);
                }
                self.words.resize(word_index + 1, u64::MAX);
                self.words[word_index] = if bit_index == 0 {
                    0
                } else {
                    (1u64 << bit_index) - 1
                };
            }
        } else {
            if word_index == self.words.len() {
                self.words.push(0);
            }
            if valid {
                self.words[word_index] |= 1u64 << bit_index;
            }
        }
        self.len = self.len.saturating_add(1);
    }

    pub fn clear(&mut self) {
        self.len = 0;
        self.words.clear();
    }

    pub fn view(&self) -> ValidityView<'_> {
        if self.words.is_empty() {
            ValidityView::All { len: self.len }
        } else {
            ValidityView::Bitmap {
                len: self.len,
                words: &self.words,
            }
        }
    }

    pub fn finish(self) -> Validity {
        if self.words.is_empty() {
            Validity::All { len: self.len }
        } else {
            Validity::Bitmap {
                len: self.len,
                words: self.words.into(),
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ColumnVector {
    Bool {
        values: Arc<[u8]>,
        validity: Validity,
    },
    Int64 {
        values: Arc<[i64]>,
        validity: Validity,
    },
    Float64 {
        values: Arc<[f64]>,
        validity: Validity,
    },
    Utf8 {
        values: Arc<[String]>,
        validity: Validity,
    },
    NodeId(Arc<[u64]>),
    RelationalRowLocator(Arc<[RelationalRowLocator]>),
    Dynamic(Arc<[Value]>),
}

impl ColumnVector {
    pub fn boolean(values: Vec<bool>, validity: Validity) -> Result<Self> {
        Self::boolean_bytes(values.into_iter().map(u8::from).collect(), validity)
    }

    pub fn boolean_bytes(values: Vec<u8>, validity: Validity) -> Result<Self> {
        ensure_column_len("Bool", values.len(), validity.len())?;
        if values.iter().any(|value| *value > 1) {
            return Err(HawDBError::Execution(
                "Bool column contains a value other than 0 or 1".to_string(),
            ));
        }
        Ok(Self::Bool {
            values: values.into(),
            validity,
        })
    }

    pub fn int64(values: Vec<i64>, validity: Validity) -> Result<Self> {
        ensure_column_len("Int64", values.len(), validity.len())?;
        Ok(Self::Int64 {
            values: values.into(),
            validity,
        })
    }

    pub fn float64(values: Vec<f64>, validity: Validity) -> Result<Self> {
        ensure_column_len("Float64", values.len(), validity.len())?;
        Ok(Self::Float64 {
            values: values.into(),
            validity,
        })
    }

    pub fn node_ids(values: Vec<u64>) -> Self {
        Self::NodeId(values.into())
    }

    pub fn relational_row_locators(values: Vec<RelationalRowLocator>) -> Self {
        Self::RelationalRowLocator(values.into())
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Bool { values, .. } => values.len(),
            Self::Int64 { values, .. } => values.len(),
            Self::Float64 { values, .. } => values.len(),
            Self::Utf8 { values, .. } => values.len(),
            Self::NodeId(values) => values.len(),
            Self::RelationalRowLocator(values) => values.len(),
            Self::Dynamic(values) => values.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn column_type(&self) -> ColumnType {
        match self {
            Self::Bool { .. } => ColumnType::Bool,
            Self::Int64 { .. } => ColumnType::Int64,
            Self::Float64 { .. } => ColumnType::Float64,
            Self::Utf8 { .. } => ColumnType::Utf8,
            Self::NodeId(_) => ColumnType::NodeId,
            Self::RelationalRowLocator(_) => ColumnType::RelationalRowLocator,
            Self::Dynamic(_) => ColumnType::Dynamic,
        }
    }

    pub fn is_valid(&self, row: usize) -> bool {
        match self {
            Self::Bool { validity, .. }
            | Self::Int64 { validity, .. }
            | Self::Float64 { validity, .. }
            | Self::Utf8 { validity, .. } => validity.is_valid(row),
            Self::NodeId(values) => row < values.len(),
            Self::RelationalRowLocator(values) => row < values.len(),
            Self::Dynamic(values) => values.get(row).is_some_and(|value| *value != Value::Null),
        }
    }

    pub fn value_ref(&self, row: usize) -> Option<ValueRef<'_>> {
        match self {
            Self::Bool { values, validity } if validity.is_valid(row) => {
                values.get(row).map(|value| ValueRef::Bool(*value != 0))
            }
            Self::Int64 { values, validity } if validity.is_valid(row) => {
                values.get(row).copied().map(ValueRef::Int)
            }
            Self::Float64 { values, validity } if validity.is_valid(row) => {
                values.get(row).copied().map(ValueRef::Float)
            }
            Self::Utf8 { values, validity } if validity.is_valid(row) => {
                values.get(row).map(|value| ValueRef::String(value))
            }
            Self::Bool { .. } | Self::Int64 { .. } | Self::Float64 { .. } | Self::Utf8 { .. }
                if row < self.len() =>
            {
                Some(ValueRef::Null)
            }
            Self::Bool { .. } | Self::Int64 { .. } | Self::Float64 { .. } | Self::Utf8 { .. } => {
                None
            }
            Self::NodeId(values) => values.get(row).map(|value| ValueRef::Int(*value as i64)),
            Self::RelationalRowLocator(_) => None,
            Self::Dynamic(values) => values.get(row).map(Value::as_ref),
        }
    }

    pub fn value(&self, row: usize) -> Option<Value> {
        self.value_ref(row).map(ValueRef::to_owned_value)
    }

    pub fn relational_row_locator(&self, row: usize) -> Option<&RelationalRowLocator> {
        let Self::RelationalRowLocator(values) = self else {
            return None;
        };
        values.get(row)
    }

    pub fn estimated_memory_bytes(&self) -> usize {
        let validity_bytes = match self {
            Self::Bool { validity, .. }
            | Self::Int64 { validity, .. }
            | Self::Float64 { validity, .. }
            | Self::Utf8 { validity, .. } => match validity {
                Validity::All { .. } => 0,
                Validity::Bitmap { words, .. } => words.len() * std::mem::size_of::<u64>(),
            },
            Self::NodeId(_) | Self::RelationalRowLocator(_) | Self::Dynamic(_) => 0,
        };
        validity_bytes.saturating_add(match self {
            Self::Bool { values, .. } => values.len(),
            Self::Int64 { values, .. } => values.len() * std::mem::size_of::<i64>(),
            Self::Float64 { values, .. } => values.len() * std::mem::size_of::<f64>(),
            Self::Utf8 { values, .. } => values.iter().fold(
                values.len() * std::mem::size_of::<String>(),
                |total, value| total.saturating_add(value.len()),
            ),
            Self::NodeId(values) => values.len() * std::mem::size_of::<u64>(),
            Self::RelationalRowLocator(values) => values.iter().fold(
                values
                    .len()
                    .saturating_mul(std::mem::size_of::<RelationalRowLocator>()),
                |total, locator| total.saturating_add(locator.allocated_bytes()),
            ),
            Self::Dynamic(values) => values.len() * std::mem::size_of::<Value>(),
        })
    }
}

fn ensure_column_len(kind: &str, values: usize, validity: usize) -> Result<()> {
    if values != validity {
        return Err(HawDBError::Execution(format!(
            "{kind} column has {values} values but {validity} validity entries"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selection {
    All {
        len: usize,
    },
    Bitmap {
        len: usize,
        words: Arc<[u64]>,
        selected: usize,
    },
    Indices {
        len: usize,
        rows: Arc<[u32]>,
    },
}

impl Selection {
    pub fn all(len: usize) -> Self {
        Self::All { len }
    }

    pub fn none(len: usize) -> Self {
        Self::Indices {
            len,
            rows: Arc::from([]),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::All { len } | Self::Bitmap { len, .. } | Self::Indices { len, .. } => *len,
        }
    }

    pub fn selected_count(&self) -> usize {
        match self {
            Self::All { len } => *len,
            Self::Bitmap { selected, .. } => *selected,
            Self::Indices { rows, .. } => rows.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.selected_count() == 0
    }

    pub fn iter(&self) -> SelectionIter<'_> {
        SelectionIter {
            selection: self,
            cursor: 0,
        }
    }

    pub fn limit(&self, offset: usize, max_rows: usize) -> Self {
        let mut output = SelectionBuilder::new(self.len());
        for row in self.iter().skip(offset).take(max_rows) {
            output.select(row);
        }
        output.finish()
    }

    pub fn estimated_memory_bytes(&self) -> usize {
        match self {
            Self::All { .. } => 0,
            Self::Bitmap { words, .. } => words.len() * std::mem::size_of::<u64>(),
            Self::Indices { rows, .. } => rows.len() * std::mem::size_of::<u32>(),
        }
    }
}

struct SelectionBuilder {
    len: usize,
    selected: usize,
    sparse_rows: Vec<u32>,
    bitmap_words: Option<Vec<u64>>,
}

impl SelectionBuilder {
    fn new(len: usize) -> Self {
        Self {
            len,
            selected: 0,
            sparse_rows: Vec::new(),
            bitmap_words: (len > u32::MAX as usize)
                .then(|| vec![0; len.div_ceil(u64::BITS as usize)]),
        }
    }

    fn select(&mut self, row: usize) {
        self.selected = self.selected.saturating_add(1);
        if let Some(words) = &mut self.bitmap_words {
            words[row / u64::BITS as usize] |= 1u64 << (row % u64::BITS as usize);
            return;
        }

        self.sparse_rows.push(row as u32);
        if self.selected.saturating_mul(8) > self.len {
            let rows = std::mem::take(&mut self.sparse_rows);
            let mut words = vec![0; self.len.div_ceil(u64::BITS as usize)];
            for row in rows {
                let row = row as usize;
                words[row / u64::BITS as usize] |= 1u64 << (row % u64::BITS as usize);
            }
            self.bitmap_words = Some(words);
        }
    }

    #[inline]
    fn select_word(&mut self, word_idx: usize, mut word: u64) {
        if word == 0 {
            return;
        }
        let count = word.count_ones() as usize;
        let next_selected = self.selected.saturating_add(count);
        if let Some(words) = &mut self.bitmap_words {
            words[word_idx] |= word;
            self.selected = next_selected;
            return;
        }
        if next_selected.saturating_mul(8) > self.len {
            let rows = std::mem::take(&mut self.sparse_rows);
            let mut words = vec![0u64; self.len.div_ceil(u64::BITS as usize)];
            for row in rows {
                let row = row as usize;
                words[row / u64::BITS as usize] |= 1u64 << (row % u64::BITS as usize);
            }
            words[word_idx] |= word;
            self.bitmap_words = Some(words);
            self.selected = next_selected;
            return;
        }
        let base = (word_idx * u64::BITS as usize) as u32;
        while word != 0 {
            self.sparse_rows.push(base + word.trailing_zeros());
            word &= word - 1;
        }
        self.selected = next_selected;
    }

    fn finish(self) -> Selection {
        if self.selected == self.len {
            return Selection::all(self.len);
        }
        if self.selected == 0 {
            return Selection::none(self.len);
        }
        match self.bitmap_words {
            Some(words) => Selection::Bitmap {
                len: self.len,
                words: words.into(),
                selected: self.selected,
            },
            None => Selection::Indices {
                len: self.len,
                rows: self.sparse_rows.into(),
            },
        }
    }
}

pub struct SelectionIter<'a> {
    selection: &'a Selection,
    cursor: usize,
}

impl Iterator for SelectionIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        match self.selection {
            Selection::All { len } => {
                let row = self.cursor;
                if row == *len {
                    return None;
                }
                self.cursor = self.cursor.saturating_add(1);
                Some(row)
            }
            Selection::Indices { rows, .. } => {
                let row = rows.get(self.cursor).copied()? as usize;
                self.cursor = self.cursor.saturating_add(1);
                Some(row)
            }
            Selection::Bitmap { len, words, .. } => {
                if self.cursor >= *len {
                    return None;
                }
                let mut word_idx = self.cursor / u64::BITS as usize;
                let bit_offset = self.cursor % u64::BITS as usize;
                let mut word = words[word_idx] & (!0u64 << bit_offset);
                loop {
                    if word != 0 {
                        let row = word_idx * u64::BITS as usize + word.trailing_zeros() as usize;
                        if row < *len {
                            self.cursor = row + 1;
                            return Some(row);
                        }
                        self.cursor = *len;
                        return None;
                    }
                    word_idx += 1;
                    if word_idx * u64::BITS as usize >= *len {
                        self.cursor = *len;
                        return None;
                    }
                    word = words[word_idx];
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnarBatch {
    schema: Arc<BindingSchema>,
    columns: Vec<Arc<ColumnVector>>,
    selection: Selection,
    row_count: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct ColumnarRowRef<'a> {
    batch: &'a ColumnarBatch,
    row: usize,
}

impl<'a> ColumnarRowRef<'a> {
    pub fn row_index(self) -> usize {
        self.row
    }

    pub fn schema(self) -> &'a BindingSchema {
        self.batch.schema()
    }

    pub fn value(self, slot: SlotId) -> Option<ValueRef<'a>> {
        self.batch.value_ref(slot, self.row)
    }

    pub fn get(self, name: &str) -> Option<ValueRef<'a>> {
        let slot = self.schema().slot_by_name(name)?;
        self.value(slot.id)
    }

    pub fn column(self, index: usize) -> Option<(&'a str, ValueRef<'a>)> {
        let slot = self.schema().slots().get(index)?;
        self.value(slot.id).map(|value| (slot.name.as_str(), value))
    }
}

impl ColumnarBatch {
    pub fn try_new(schema: Arc<BindingSchema>, columns: Vec<Arc<ColumnVector>>) -> Result<Self> {
        if schema.len() != columns.len() {
            return Err(HawDBError::Execution(format!(
                "columnar batch has {} slots but {} columns",
                schema.len(),
                columns.len()
            )));
        }
        let row_count = columns.first().map_or(0, |column| column.len());
        for (slot, column) in schema.slots().iter().zip(&columns) {
            if column.len() != row_count {
                return Err(HawDBError::Execution(format!(
                    "columnar slot '{}' has {} rows, expected {row_count}",
                    slot.name,
                    column.len()
                )));
            }
            if !slot.slot_type.accepts(column.column_type()) {
                return Err(HawDBError::Execution(format!(
                    "columnar slot '{}' expects {:?}, got {:?}",
                    slot.name,
                    slot.slot_type,
                    column.column_type()
                )));
            }
        }
        Ok(Self {
            schema,
            columns,
            selection: Selection::all(row_count),
            row_count,
        })
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }

    pub fn selected_count(&self) -> usize {
        self.selection.selected_count()
    }

    pub fn schema(&self) -> &BindingSchema {
        &self.schema
    }

    pub fn column(&self, slot: SlotId) -> Option<&Arc<ColumnVector>> {
        self.columns.get(slot.0 as usize)
    }

    pub fn value_ref(&self, slot: SlotId, row: usize) -> Option<ValueRef<'_>> {
        self.column(slot)?.value_ref(row)
    }

    pub fn selection(&self) -> &Selection {
        &self.selection
    }

    pub fn rows(&self) -> impl Iterator<Item = ColumnarRowRef<'_>> {
        self.selection
            .iter()
            .map(|row| ColumnarRowRef { batch: self, row })
    }

    pub fn with_selection(mut self, selection: Selection) -> Result<Self> {
        if selection.len() != self.row_count {
            return Err(HawDBError::Execution(format!(
                "columnar selection has {} rows, expected {}",
                selection.len(),
                self.row_count
            )));
        }
        self.selection = selection;
        Ok(self)
    }

    pub fn project(&self, slots: &[SlotId]) -> Result<Self> {
        let mut descriptors = Vec::with_capacity(slots.len());
        let mut columns = Vec::with_capacity(slots.len());
        for (output_index, slot) in slots.iter().copied().enumerate() {
            let descriptor = self.schema.slot(slot).ok_or_else(|| {
                HawDBError::Execution(format!("unknown columnar slot {}", slot.0))
            })?;
            descriptors.push(SlotDescriptor {
                id: SlotId(output_index as u32),
                name: descriptor.name.clone(),
                slot_type: descriptor.slot_type,
            });
            columns.push(Arc::clone(
                self.column(slot).expect("schema and columns align"),
            ));
        }
        Ok(Self {
            schema: Arc::new(BindingSchema::try_new(descriptors)?),
            columns,
            selection: self.selection.clone(),
            row_count: self.row_count,
        })
    }

    pub fn filter_numeric(
        &self,
        slot: SlotId,
        predicate: NumericPredicate,
        expected: NumericLiteral,
    ) -> Result<Self> {
        let column = self.column(slot).ok_or_else(|| {
            HawDBError::Execution(format!("unknown columnar filter slot {}", slot.0))
        })?;
        let selection = filter_numeric_column(column, &self.selection, predicate, expected)?;
        self.clone().with_selection(selection)
    }

    pub fn filter_boolean(&self, slot: SlotId, expected: bool) -> Result<Self> {
        let column = self.column(slot).ok_or_else(|| {
            HawDBError::Execution(format!("unknown columnar filter slot {}", slot.0))
        })?;
        let selection = filter_boolean_column(column, &self.selection, expected)?;
        self.clone().with_selection(selection)
    }

    pub fn limit(&self, offset: usize, max_rows: usize) -> Self {
        Self {
            schema: Arc::clone(&self.schema),
            columns: self.columns.clone(),
            selection: self.selection.limit(offset, max_rows),
            row_count: self.row_count,
        }
    }

    pub fn count_selected(&self) -> usize {
        self.selection.selected_count()
    }

    pub fn count_valid(&self, slot: SlotId) -> Result<usize> {
        let column = self.column(slot).ok_or_else(|| {
            HawDBError::Execution(format!("unknown columnar aggregate slot {}", slot.0))
        })?;
        let validity = match column.as_ref() {
            ColumnVector::Bool { validity, .. }
            | ColumnVector::Int64 { validity, .. }
            | ColumnVector::Float64 { validity, .. }
            | ColumnVector::Utf8 { validity, .. } => Some(validity),
            ColumnVector::NodeId(_) | ColumnVector::RelationalRowLocator(_) => {
                return Ok(self.selection.selected_count());
            }
            ColumnVector::Dynamic(_) => None,
        };
        if let Some(validity) = validity {
            return Ok(match (&self.selection, validity) {
                (_, Validity::All { .. }) => self.selection.selected_count(),
                (Selection::All { .. }, Validity::Bitmap { .. }) => validity.valid_count(),
                (
                    Selection::Bitmap {
                        len: sel_len,
                        words: sel_words,
                        ..
                    },
                    Validity::Bitmap {
                        len: val_len,
                        words: val_words,
                    },
                ) => simd::count_bitmap_and(sel_words, val_words, (*sel_len).min(*val_len)),
                (Selection::Indices { rows, .. }, Validity::Bitmap { .. }) => rows
                    .iter()
                    .filter(|&&row| validity.is_valid(row as usize))
                    .count(),
            });
        }
        Ok(self
            .selection
            .iter()
            .filter(|row| column.is_valid(*row))
            .count())
    }

    pub fn sum_int64(&self, slot: SlotId) -> Result<Option<i64>> {
        let column = self.column(slot).ok_or_else(|| {
            HawDBError::Execution(format!("unknown columnar aggregate slot {}", slot.0))
        })?;
        let ColumnVector::Int64 { values, validity } = column.as_ref() else {
            return Err(HawDBError::Execution(format!(
                "columnar SUM requires Int64, got {:?}",
                column.column_type()
            )));
        };
        let overflow = || HawDBError::Execution("columnar Int64 SUM overflow".into());
        match (&self.selection, validity) {
            (Selection::All { len }, Validity::All { .. }) => {
                let slice = &values[..(*len).min(values.len())];
                simd::sum_i64_slice(slice).map_err(|_| overflow())
            }
            (Selection::All { len }, Validity::Bitmap { words, len: vlen }) => {
                simd::sum_i64_bitmap(values, words, (*len).min(*vlen)).map_err(|_| overflow())
            }
            (
                Selection::Bitmap {
                    len: sel_len,
                    words: sel_words,
                    ..
                },
                Validity::All { len: vlen },
            ) => simd::sum_i64_bitmap(values, sel_words, (*sel_len).min(*vlen))
                .map_err(|_| overflow()),
            (
                Selection::Bitmap {
                    len: sel_len,
                    words: sel_words,
                    ..
                },
                Validity::Bitmap {
                    len: vlen,
                    words: val_words,
                },
            ) => simd::sum_i64_bitmap_and(values, sel_words, val_words, (*sel_len).min(*vlen))
                .map_err(|_| overflow()),
            (Selection::Indices { rows, .. }, Validity::All { .. }) => {
                let mut sum = None::<i64>;
                for &row in rows.iter() {
                    sum = Some(
                        sum.unwrap_or(0)
                            .checked_add(values[row as usize])
                            .ok_or_else(overflow)?,
                    );
                }
                Ok(sum)
            }
            (Selection::Indices { rows, .. }, Validity::Bitmap { .. }) => {
                let mut sum = None::<i64>;
                for &row in rows.iter() {
                    let row = row as usize;
                    if validity.is_valid(row) {
                        sum = Some(
                            sum.unwrap_or(0)
                                .checked_add(values[row])
                                .ok_or_else(overflow)?,
                        );
                    }
                }
                Ok(sum)
            }
        }
    }

    pub fn estimated_memory_bytes(&self) -> usize {
        let schema_bytes = self.schema.slots().iter().fold(
            self.schema.len() * std::mem::size_of::<SlotDescriptor>(),
            |total, slot| total.saturating_add(slot.name.len()),
        );
        self.columns
            .iter()
            .fold(schema_bytes, |total, column| {
                total.saturating_add(column.estimated_memory_bytes())
            })
            .saturating_add(self.selection.estimated_memory_bytes())
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum NumericLiteral {
    Int(i64),
    Float(f64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumericPredicate {
    Eq,
    Compare(ComparisonOp),
}

impl NumericLiteral {
    pub fn from_value(value: &Value) -> Option<Self> {
        Self::from_value_ref(value.as_ref())
    }

    pub fn from_value_ref(value: ValueRef<'_>) -> Option<Self> {
        match value {
            ValueRef::Int(value) => Some(Self::Int(value)),
            ValueRef::Float(value) => Some(Self::Float(value)),
            _ => None,
        }
    }
}

pub fn filter_numeric_column(
    column: &ColumnVector,
    input: &Selection,
    predicate: NumericPredicate,
    expected: NumericLiteral,
) -> Result<Selection> {
    if column.len() != input.len() {
        return Err(HawDBError::Execution(format!(
            "numeric filter column has {} rows but input selection has {}",
            column.len(),
            input.len()
        )));
    }
    match column {
        ColumnVector::Int64 { values, validity } => {
            filter_int64_values(values, validity, input, predicate, expected)
        }
        ColumnVector::Float64 { values, validity } => {
            filter_float64_values(values, validity, input, predicate, expected)
        }
        other => Err(HawDBError::Execution(format!(
            "numeric filter requires Int64 or Float64, got {:?}",
            other.column_type()
        ))),
    }
}

pub fn filter_boolean_column(
    column: &ColumnVector,
    input: &Selection,
    expected: bool,
) -> Result<Selection> {
    if column.len() != input.len() {
        return Err(HawDBError::Execution(format!(
            "boolean filter column has {} rows but input selection has {}",
            column.len(),
            input.len()
        )));
    }
    let ColumnVector::Bool { values, validity } = column else {
        return Err(HawDBError::Execution(format!(
            "boolean filter requires Bool, got {:?}",
            column.column_type()
        )));
    };
    let expected = u8::from(expected);
    if matches!(input, Selection::Indices { .. }) {
        let mut output = SelectionBuilder::new(input.len());
        for row in input.iter() {
            if validity.is_valid(row) && values[row] == expected {
                output.select(row);
            }
        }
        return Ok(output.finish());
    }
    filter_by_word_mask(values, validity.view(), input, |chunk| {
        simd::compare_bool_chunk(chunk, expected)
    })
}

pub fn filter_int64_values(
    values: &[i64],
    validity: &Validity,
    input: &Selection,
    predicate: NumericPredicate,
    expected: NumericLiteral,
) -> Result<Selection> {
    filter_int64_values_view(values, validity.view(), input, predicate, expected)
}

pub fn filter_int64_values_view(
    values: &[i64],
    validity: ValidityView<'_>,
    input: &Selection,
    predicate: NumericPredicate,
    expected: NumericLiteral,
) -> Result<Selection> {
    if values.len() != validity.len() || values.len() != input.len() {
        return Err(HawDBError::Execution(format!(
            "numeric filter has {} values, {} validity entries, and {} selected input rows",
            values.len(),
            validity.len(),
            input.len()
        )));
    }
    match (predicate, expected) {
        (NumericPredicate::Eq, NumericLiteral::Int(expected)) => {
            if matches!(input, Selection::Indices { .. }) {
                filter_numeric_values(values, validity, input, |actual| actual == expected)
            } else {
                filter_by_word_mask(values, validity, input, |chunk| {
                    simd::compare_i64_chunk(chunk, expected, SimdCmpOp::Eq)
                })
            }
        }
        (NumericPredicate::Eq, NumericLiteral::Float(_)) => Ok(Selection::none(input.len())),
        (NumericPredicate::Compare(op), NumericLiteral::Int(expected)) => {
            if matches!(input, Selection::Indices { .. }) {
                filter_ordered_values(values, validity, input, op, expected, |actual| actual)
            } else {
                let simd_op = simd_cmp_op(op);
                filter_by_word_mask(values, validity, input, |chunk| {
                    simd::compare_i64_chunk(chunk, expected, simd_op)
                })
            }
        }
        (NumericPredicate::Compare(op), NumericLiteral::Float(expected)) => filter_ordered_values(
            values,
            validity,
            input,
            op,
            float_total_order_key(expected),
            |actual| float_total_order_key(actual as f64),
        ),
    }
}

pub fn filter_float64_values(
    values: &[f64],
    validity: &Validity,
    input: &Selection,
    predicate: NumericPredicate,
    expected: NumericLiteral,
) -> Result<Selection> {
    filter_float64_values_view(values, validity.view(), input, predicate, expected)
}

pub fn filter_float64_values_view(
    values: &[f64],
    validity: ValidityView<'_>,
    input: &Selection,
    predicate: NumericPredicate,
    expected: NumericLiteral,
) -> Result<Selection> {
    if values.len() != validity.len() || values.len() != input.len() {
        return Err(HawDBError::Execution(format!(
            "numeric filter has {} values, {} validity entries, and {} selected input rows",
            values.len(),
            validity.len(),
            input.len()
        )));
    }
    match (predicate, expected) {
        (NumericPredicate::Eq, NumericLiteral::Int(_)) => Ok(Selection::none(input.len())),
        (NumericPredicate::Eq, NumericLiteral::Float(expected)) => {
            let expected_key = float_total_order_key(expected);
            if matches!(input, Selection::Indices { .. }) {
                filter_numeric_values(values, validity, input, |actual| {
                    float_total_order_key(actual) == expected_key
                })
            } else {
                filter_by_word_mask(values, validity, input, |chunk| {
                    simd::compare_f64_total_chunk(chunk, expected_key, SimdCmpOp::Eq)
                })
            }
        }
        (NumericPredicate::Compare(op), expected) => {
            let expected = match expected {
                NumericLiteral::Int(expected) => expected as f64,
                NumericLiteral::Float(expected) => expected,
            };
            let expected_key = float_total_order_key(expected);
            if matches!(input, Selection::Indices { .. }) {
                filter_ordered_values(
                    values,
                    validity,
                    input,
                    op,
                    expected_key,
                    float_total_order_key,
                )
            } else {
                let simd_op = simd_cmp_op(op);
                filter_by_word_mask(values, validity, input, |chunk| {
                    simd::compare_f64_total_chunk(chunk, expected_key, simd_op)
                })
            }
        }
    }
}

pub fn select_int64_values_view(
    values: &[i64],
    validity: ValidityView<'_>,
    predicate: NumericPredicate,
    expected: NumericLiteral,
    selected_rows: &mut Vec<u32>,
) -> Result<()> {
    match (predicate, expected) {
        (NumericPredicate::Eq, NumericLiteral::Int(expected)) => {
            select_by_word_mask(values, validity, selected_rows, |chunk| {
                simd::compare_i64_chunk(chunk, expected, SimdCmpOp::Eq)
            })
        }
        (NumericPredicate::Eq, NumericLiteral::Float(_)) => {
            validate_select_inputs(values.len(), validity.len())?;
            selected_rows.clear();
            Ok(())
        }
        (NumericPredicate::Compare(op), NumericLiteral::Int(expected)) => {
            let simd_op = simd_cmp_op(op);
            select_by_word_mask(values, validity, selected_rows, |chunk| {
                simd::compare_i64_chunk(chunk, expected, simd_op)
            })
        }
        (NumericPredicate::Compare(op), NumericLiteral::Float(expected)) => select_ordered_values(
            values,
            validity,
            selected_rows,
            op,
            float_total_order_key(expected),
            |actual| float_total_order_key(actual as f64),
        ),
    }
}

pub fn select_float64_values_view(
    values: &[f64],
    validity: ValidityView<'_>,
    predicate: NumericPredicate,
    expected: NumericLiteral,
    selected_rows: &mut Vec<u32>,
) -> Result<()> {
    match (predicate, expected) {
        (NumericPredicate::Eq, NumericLiteral::Int(_)) => {
            validate_select_inputs(values.len(), validity.len())?;
            selected_rows.clear();
            Ok(())
        }
        (NumericPredicate::Eq, NumericLiteral::Float(expected)) => {
            let expected_key = float_total_order_key(expected);
            select_by_word_mask(values, validity, selected_rows, |chunk| {
                simd::compare_f64_total_chunk(chunk, expected_key, SimdCmpOp::Eq)
            })
        }
        (NumericPredicate::Compare(op), expected) => {
            let expected = match expected {
                NumericLiteral::Int(expected) => expected as f64,
                NumericLiteral::Float(expected) => expected,
            };
            let expected_key = float_total_order_key(expected);
            let simd_op = simd_cmp_op(op);
            select_by_word_mask(values, validity, selected_rows, |chunk| {
                simd::compare_f64_total_chunk(chunk, expected_key, simd_op)
            })
        }
    }
}

#[inline]
const fn simd_cmp_op(op: ComparisonOp) -> SimdCmpOp {
    match op {
        ComparisonOp::Lt => SimdCmpOp::Lt,
        ComparisonOp::Lte => SimdCmpOp::Lte,
        ComparisonOp::Gt => SimdCmpOp::Gt,
        ComparisonOp::Gte => SimdCmpOp::Gte,
    }
}

fn validate_select_inputs(values_len: usize, validity_len: usize) -> Result<()> {
    if values_len != validity_len {
        return Err(HawDBError::Execution(format!(
            "numeric selection has {values_len} values and {validity_len} validity entries"
        )));
    }
    if values_len > u32::MAX as usize {
        return Err(HawDBError::Execution(format!(
            "numeric selection batch has {values_len} rows, exceeding the u32 row index limit"
        )));
    }
    Ok(())
}

fn filter_by_word_mask<T>(
    values: &[T],
    validity: ValidityView<'_>,
    input: &Selection,
    mut compare_chunk: impl FnMut(&[T]) -> u64,
) -> Result<Selection> {
    let len = values.len();
    let mut output = SelectionBuilder::new(len);
    for (word_idx, chunk) in values.chunks(u64::BITS as usize).enumerate() {
        let valid_word = match validity {
            ValidityView::All { .. } => !0u64,
            ValidityView::Bitmap { words, .. } => words[word_idx],
        };
        let input_word = match input {
            Selection::All { .. } => !0u64,
            Selection::Bitmap { words, .. } => words[word_idx],
            Selection::Indices { .. } => unreachable!("caller handles sparse Indices"),
        };
        let tail_mask = if chunk.len() == u64::BITS as usize {
            !0u64
        } else {
            (1u64 << chunk.len()) - 1
        };
        let active = valid_word & input_word & tail_mask;
        if active != 0 {
            let word = compare_chunk(chunk) & active;
            output.select_word(word_idx, word);
        }
    }
    Ok(output.finish())
}

fn select_by_word_mask<T>(
    values: &[T],
    validity: ValidityView<'_>,
    selected_rows: &mut Vec<u32>,
    mut compare_chunk: impl FnMut(&[T]) -> u64,
) -> Result<()> {
    validate_select_inputs(values.len(), validity.len())?;
    selected_rows.clear();
    if selected_rows.capacity() < values.len() {
        selected_rows.reserve(values.len());
    }
    for (word_idx, chunk) in values.chunks(u64::BITS as usize).enumerate() {
        let valid_word = match validity {
            ValidityView::All { .. } => !0u64,
            ValidityView::Bitmap { words, .. } => words[word_idx],
        };
        let tail_mask = if chunk.len() == u64::BITS as usize {
            !0u64
        } else {
            (1u64 << chunk.len()) - 1
        };
        let active = valid_word & tail_mask;
        if active == 0 {
            continue;
        }
        let mut mask = compare_chunk(chunk) & active;
        let base = (word_idx * u64::BITS as usize) as u32;
        while mask != 0 {
            selected_rows.push(base + mask.trailing_zeros());
            mask &= mask - 1;
        }
    }
    Ok(())
}

fn filter_ordered_values<T, K>(
    values: &[T],
    validity: ValidityView<'_>,
    input: &Selection,
    op: ComparisonOp,
    expected: K,
    key: impl Fn(T) -> K + Copy,
) -> Result<Selection>
where
    T: Copy,
    K: Copy + Ord,
{
    match op {
        ComparisonOp::Lt => {
            filter_numeric_values(values, validity, input, |actual| key(actual) < expected)
        }
        ComparisonOp::Lte => {
            filter_numeric_values(values, validity, input, |actual| key(actual) <= expected)
        }
        ComparisonOp::Gt => {
            filter_numeric_values(values, validity, input, |actual| key(actual) > expected)
        }
        ComparisonOp::Gte => {
            filter_numeric_values(values, validity, input, |actual| key(actual) >= expected)
        }
    }
}

fn select_ordered_values<T, K>(
    values: &[T],
    validity: ValidityView<'_>,
    selected_rows: &mut Vec<u32>,
    op: ComparisonOp,
    expected: K,
    key: impl Fn(T) -> K + Copy,
) -> Result<()>
where
    T: Copy,
    K: Copy + Ord,
{
    match op {
        ComparisonOp::Lt => select_numeric_values(values, validity, selected_rows, |actual| {
            key(actual) < expected
        }),
        ComparisonOp::Lte => select_numeric_values(values, validity, selected_rows, |actual| {
            key(actual) <= expected
        }),
        ComparisonOp::Gt => select_numeric_values(values, validity, selected_rows, |actual| {
            key(actual) > expected
        }),
        ComparisonOp::Gte => select_numeric_values(values, validity, selected_rows, |actual| {
            key(actual) >= expected
        }),
    }
}

fn select_numeric_values<T: Copy>(
    values: &[T],
    validity: ValidityView<'_>,
    selected_rows: &mut Vec<u32>,
    mut matches: impl FnMut(T) -> bool,
) -> Result<()> {
    if values.len() != validity.len() {
        return Err(HawDBError::Execution(format!(
            "numeric selection has {} values and {} validity entries",
            values.len(),
            validity.len()
        )));
    }
    if values.len() > u32::MAX as usize {
        return Err(HawDBError::Execution(format!(
            "numeric selection batch has {} rows, exceeding the u32 row index limit",
            values.len()
        )));
    }
    selected_rows.clear();
    if selected_rows.capacity() < values.len() {
        selected_rows.reserve(values.len());
    }
    match validity {
        ValidityView::All { .. } => {
            for (row, value) in values.iter().copied().enumerate() {
                if matches(value) {
                    selected_rows.push(row as u32);
                }
            }
        }
        ValidityView::Bitmap { .. } => {
            for (row, value) in values.iter().copied().enumerate() {
                if validity.is_valid(row) && matches(value) {
                    selected_rows.push(row as u32);
                }
            }
        }
    }
    Ok(())
}

fn filter_numeric_values<T: Copy>(
    values: &[T],
    validity: ValidityView<'_>,
    input: &Selection,
    mut matches: impl FnMut(T) -> bool,
) -> Result<Selection> {
    if values.len() != validity.len() || values.len() != input.len() {
        return Err(HawDBError::Execution(format!(
            "numeric filter has {} values, {} validity entries, and {} selected input rows",
            values.len(),
            validity.len(),
            input.len()
        )));
    }
    let mut output = SelectionBuilder::new(input.len());
    for row in input.iter() {
        if validity.is_valid(row) && matches(values[row]) {
            output.select(row);
        }
    }
    Ok(output.finish())
}

#[inline]
pub fn int64_value_matches(
    actual: i64,
    predicate: NumericPredicate,
    expected: NumericLiteral,
) -> bool {
    match predicate {
        NumericPredicate::Eq => {
            matches!(expected, NumericLiteral::Int(expected) if actual == expected)
        }
        NumericPredicate::Compare(op) => match expected {
            NumericLiteral::Int(expected) => compare_ordering(actual.cmp(&expected), op),
            NumericLiteral::Float(expected) => compare_ordering(
                float_total_order_key(actual as f64).cmp(&float_total_order_key(expected)),
                op,
            ),
        },
    }
}

#[inline]
pub fn float64_value_matches(
    actual: f64,
    predicate: NumericPredicate,
    expected: NumericLiteral,
) -> bool {
    match predicate {
        NumericPredicate::Eq => {
            matches!(expected, NumericLiteral::Float(expected) if actual.total_cmp(&expected).is_eq())
        }
        NumericPredicate::Compare(op) => {
            let expected = match expected {
                NumericLiteral::Int(expected) => expected as f64,
                NumericLiteral::Float(expected) => expected,
            };
            compare_ordering(
                float_total_order_key(actual).cmp(&float_total_order_key(expected)),
                op,
            )
        }
    }
}

#[inline(always)]
fn float_total_order_key(value: f64) -> i64 {
    let bits = value.to_bits() as i64;
    bits ^ (((bits >> 63) as u64 >> 1) as i64)
}

fn compare_ordering(ordering: std::cmp::Ordering, op: ComparisonOp) -> bool {
    match op {
        ComparisonOp::Lt => ordering == std::cmp::Ordering::Less,
        ComparisonOp::Lte => ordering != std::cmp::Ordering::Greater,
        ComparisonOp::Gt => ordering == std::cmp::Ordering::Greater,
        ComparisonOp::Gte => ordering != std::cmp::Ordering::Less,
    }
}

fn count_bitmap_rows(words: &[u64], len: usize) -> usize {
    words
        .iter()
        .enumerate()
        .fold(0usize, |total, (index, word)| {
            let bits = if index + 1 == words.len() && !len.is_multiple_of(u64::BITS as usize) {
                word & ((1u64 << (len % u64::BITS as usize)) - 1)
            } else {
                *word
            };
            total.saturating_add(bits.count_ones() as usize)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validity_uses_no_bitmap_for_dense_columns() {
        let mut builder = ValidityBuilder::with_capacity(3);
        builder.push(true);
        builder.push(true);
        builder.push(true);

        assert!(builder.words.is_empty());
        assert_eq!(builder.finish(), Validity::All { len: 3 });
    }

    #[test]
    fn validity_materializes_prior_rows_on_first_null() {
        let mut builder = ValidityBuilder::with_capacity(130);
        for _ in 0..65 {
            builder.push(true);
        }
        builder.push(false);
        builder.push(true);

        let validity = builder.finish();
        assert_eq!(validity.valid_count(), 66);
        assert!(validity.is_valid(64));
        assert!(!validity.is_valid(65));
        assert!(validity.is_valid(66));
    }

    #[test]
    fn value_ref_distinguishes_null_from_out_of_bounds() {
        let column = ColumnVector::int64(
            vec![1, 0],
            Validity::Bitmap {
                len: 2,
                words: Arc::from([0b01]),
            },
        )
        .unwrap();

        assert_eq!(column.value_ref(0), Some(ValueRef::Int(1)));
        assert_eq!(column.value_ref(1), Some(ValueRef::Null));
        assert_eq!(column.value_ref(2), None);
    }

    #[test]
    fn boolean_bytes_reject_non_canonical_values() {
        let error = ColumnVector::boolean_bytes(vec![0, 2], Validity::all(2)).unwrap_err();

        assert!(error.to_string().contains("other than 0 or 1"));
    }

    #[test]
    fn validity_builder_reuses_bitmap_storage_between_batches() {
        let mut builder = ValidityBuilder::with_capacity(130);
        builder.push(false);
        let words_ptr = builder.words.as_ptr();
        let words_capacity = builder.words.capacity();

        builder.clear();
        builder.push(true);
        builder.push(false);

        assert_eq!(builder.words.as_ptr(), words_ptr);
        assert_eq!(builder.words.capacity(), words_capacity);
        let validity = builder.view();
        assert!(!validity.is_empty());
        assert!(validity.is_valid(0));
        assert!(!validity.is_valid(1));
    }

    #[test]
    fn numeric_filter_preserves_null_and_nan_semantics() {
        let mut validity = ValidityBuilder::with_capacity(4);
        validity.push(true);
        validity.push(false);
        validity.push(true);
        validity.push(true);
        let column =
            ColumnVector::float64(vec![1.0, 0.0, f64::NAN, 3.0], validity.finish()).unwrap();

        let selection = filter_numeric_column(
            &column,
            &Selection::all(4),
            NumericPredicate::Compare(ComparisonOp::Gte),
            NumericLiteral::Float(2.0),
        )
        .unwrap();

        assert_eq!(selection.iter().collect::<Vec<_>>(), vec![2, 3]);
    }

    #[test]
    fn numeric_equality_filter_preserves_type_validity_and_float_ordering_semantics() {
        let mut validity = ValidityBuilder::with_capacity(5);
        validity.push(true);
        validity.push(false);
        validity.push(true);
        validity.push(true);
        validity.push(true);
        let nan = f64::from_bits(0x7ff8_0000_0000_0042);
        let column =
            ColumnVector::float64(vec![5.0, 5.0, nan, -0.0, 0.0], validity.finish()).unwrap();

        let nan_selection = filter_numeric_column(
            &column,
            &Selection::all(5),
            NumericPredicate::Eq,
            NumericLiteral::Float(nan),
        )
        .unwrap();
        let negative_zero_selection = filter_numeric_column(
            &column,
            &Selection::all(5),
            NumericPredicate::Eq,
            NumericLiteral::Float(-0.0),
        )
        .unwrap();
        let cross_type_selection = filter_numeric_column(
            &column,
            &Selection::all(5),
            NumericPredicate::Eq,
            NumericLiteral::Int(5),
        )
        .unwrap();

        assert_eq!(nan_selection.iter().collect::<Vec<_>>(), vec![2]);
        assert_eq!(negative_zero_selection.iter().collect::<Vec<_>>(), vec![3]);
        assert!(cross_type_selection.is_empty());
    }

    #[test]
    fn numeric_equality_selection_reuses_row_index_storage() {
        let mut selected_rows = Vec::new();
        select_int64_values_view(
            &[1, 2, 1, 3],
            ValidityView::Bitmap {
                len: 4,
                words: &[0b1101],
            },
            NumericPredicate::Eq,
            NumericLiteral::Int(1),
            &mut selected_rows,
        )
        .unwrap();
        assert_eq!(selected_rows, [0, 2]);
        let rows_ptr = selected_rows.as_ptr();

        select_int64_values_view(
            &[4, 5, 4, 6],
            ValidityView::All { len: 4 },
            NumericPredicate::Eq,
            NumericLiteral::Int(4),
            &mut selected_rows,
        )
        .unwrap();

        assert_eq!(selected_rows, [0, 2]);
        assert_eq!(selected_rows.as_ptr(), rows_ptr);
    }

    #[test]
    fn specialized_numeric_kernels_match_total_order_reference() {
        let int_values = [i64::MIN, -1, 0, 1, i64::MAX];
        let float_values = [
            f64::from_bits(0xfff8_0000_0000_0001),
            f64::NEG_INFINITY,
            -0.0,
            0.0,
            1.0,
            f64::INFINITY,
            f64::from_bits(0x7ff8_0000_0000_0001),
        ];
        let int_validity = Validity::Bitmap {
            len: int_values.len(),
            words: Arc::from([0b1_1101]),
        };
        let float_validity = Validity::Bitmap {
            len: float_values.len(),
            words: Arc::from([0b110_1111]),
        };
        let int_expected = [
            NumericLiteral::Int(0),
            NumericLiteral::Float(-0.0),
            NumericLiteral::Float(f64::INFINITY),
            NumericLiteral::Float(f64::from_bits(0x7ff8_0000_0000_0001)),
        ];
        let float_expected = [
            NumericLiteral::Int(0),
            NumericLiteral::Float(-0.0),
            NumericLiteral::Float(0.0),
            NumericLiteral::Float(f64::from_bits(0xfff8_0000_0000_0001)),
            NumericLiteral::Float(f64::from_bits(0x7ff8_0000_0000_0001)),
        ];

        assert_specialized_numeric_kernel(
            &int_values,
            &int_validity,
            &int_expected,
            filter_int64_values,
            select_int64_values_view,
            int64_value_matches,
            reference_int64_matches,
        );
        assert_specialized_numeric_kernel(
            &float_values,
            &float_validity,
            &float_expected,
            filter_float64_values,
            select_float64_values_view,
            float64_value_matches,
            reference_float64_matches,
        );
    }

    fn assert_specialized_numeric_kernel<T: Copy>(
        values: &[T],
        validity: &Validity,
        expected_literals: &[NumericLiteral],
        filter: impl Fn(
            &[T],
            &Validity,
            &Selection,
            NumericPredicate,
            NumericLiteral,
        ) -> Result<Selection>,
        select: impl for<'a> Fn(
            &[T],
            ValidityView<'a>,
            NumericPredicate,
            NumericLiteral,
            &mut Vec<u32>,
        ) -> Result<()>,
        point_matches: impl Fn(T, NumericPredicate, NumericLiteral) -> bool,
        reference_matches: impl Fn(T, ComparisonOp, NumericLiteral) -> bool,
    ) {
        for op in [
            ComparisonOp::Lt,
            ComparisonOp::Lte,
            ComparisonOp::Gt,
            ComparisonOp::Gte,
        ] {
            for &expected in expected_literals {
                let predicate = NumericPredicate::Compare(op);
                let reference = values
                    .iter()
                    .copied()
                    .enumerate()
                    .filter_map(|(row, actual)| {
                        assert_eq!(
                            point_matches(actual, predicate, expected),
                            reference_matches(actual, op, expected)
                        );
                        (validity.is_valid(row) && reference_matches(actual, op, expected))
                            .then_some(row)
                    })
                    .collect::<Vec<_>>();
                let filtered = filter(
                    values,
                    validity,
                    &Selection::all(values.len()),
                    predicate,
                    expected,
                )
                .unwrap();
                let mut selected = Vec::new();
                select(values, validity.view(), predicate, expected, &mut selected).unwrap();

                assert_eq!(filtered.iter().collect::<Vec<_>>(), reference);
                assert_eq!(
                    selected,
                    reference.iter().map(|row| *row as u32).collect::<Vec<_>>()
                );
            }
        }
    }

    fn reference_int64_matches(actual: i64, op: ComparisonOp, expected: NumericLiteral) -> bool {
        let ordering = match expected {
            NumericLiteral::Int(expected) => actual.cmp(&expected),
            NumericLiteral::Float(expected) => (actual as f64).total_cmp(&expected),
        };
        compare_ordering(ordering, op)
    }

    fn reference_float64_matches(actual: f64, op: ComparisonOp, expected: NumericLiteral) -> bool {
        let expected = match expected {
            NumericLiteral::Int(expected) => expected as f64,
            NumericLiteral::Float(expected) => expected,
        };
        compare_ordering(actual.total_cmp(&expected), op)
    }

    #[test]
    fn numeric_selection_reuses_row_index_storage() {
        let mut selected_rows = Vec::new();
        select_int64_values_view(
            &[1, 2, 3, 4],
            ValidityView::All { len: 4 },
            NumericPredicate::Compare(ComparisonOp::Gte),
            NumericLiteral::Int(3),
            &mut selected_rows,
        )
        .unwrap();
        assert_eq!(selected_rows, [2, 3]);
        let rows_ptr = selected_rows.as_ptr();

        select_int64_values_view(
            &[5, 6, 7, 8],
            ValidityView::Bitmap {
                len: 4,
                words: &[0b1101],
            },
            NumericPredicate::Compare(ComparisonOp::Lt),
            NumericLiteral::Int(8),
            &mut selected_rows,
        )
        .unwrap();

        assert_eq!(selected_rows, [0, 2]);
        assert_eq!(selected_rows.as_ptr(), rows_ptr);
    }

    #[test]
    fn sparse_filter_uses_index_selection() {
        let column = ColumnVector::int64((0..64).collect(), Validity::all(64)).unwrap();
        let selection = filter_numeric_column(
            &column,
            &Selection::all(64),
            NumericPredicate::Compare(ComparisonOp::Gte),
            NumericLiteral::Int(63),
        )
        .unwrap();

        assert!(matches!(selection, Selection::Indices { .. }));
        assert_eq!(selection.iter().collect::<Vec<_>>(), vec![63]);
    }

    #[test]
    fn dense_filter_uses_bitmap_selection() {
        let column = ColumnVector::int64((0..64).collect(), Validity::all(64)).unwrap();
        let selection = filter_numeric_column(
            &column,
            &Selection::all(64),
            NumericPredicate::Compare(ComparisonOp::Gte),
            NumericLiteral::Int(32),
        )
        .unwrap();

        assert!(matches!(selection, Selection::Bitmap { .. }));
        assert_eq!(selection.selected_count(), 32);
    }

    #[test]
    fn projection_reuses_column_storage() {
        let schema = Arc::new(
            BindingSchema::try_new(vec![SlotDescriptor {
                id: SlotId(0),
                name: "score".to_string(),
                slot_type: SlotType::logical(LogicalType::Int64),
            }])
            .unwrap(),
        );
        let column = Arc::new(ColumnVector::int64(vec![1, 2], Validity::all(2)).unwrap());
        let batch = ColumnarBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&column)]).unwrap();
        let projected = batch.project(&[SlotId(0)]).unwrap();

        assert!(Arc::ptr_eq(projected.column(SlotId(0)).unwrap(), &column));
    }

    #[test]
    fn utf8_value_ref_borrows_column_storage_until_materialization() {
        let schema = Arc::new(
            BindingSchema::try_new(vec![SlotDescriptor {
                id: SlotId(0),
                name: "content".to_string(),
                slot_type: SlotType::logical(LogicalType::Text),
            }])
            .unwrap(),
        );
        let values: Arc<[String]> = vec!["borrowed content".to_string()].into();
        let source_ptr = values[0].as_ptr();
        let column = Arc::new(ColumnVector::Utf8 {
            values,
            validity: Validity::all(1),
        });
        let batch = ColumnarBatch::try_new(schema, vec![column]).unwrap();

        let value = batch.value_ref(SlotId(0), 0).unwrap();
        assert_eq!(value.logical_type(), Some(LogicalType::String));
        assert_eq!(value.as_str().unwrap().as_ptr(), source_ptr);
        assert_eq!(
            value.to_owned_value(),
            Value::String("borrowed content".into())
        );
    }

    #[test]
    fn logical_and_physical_slot_types_are_validated_separately() {
        assert!(SlotType::logical(LogicalType::Any).accepts(ColumnType::Bool));
        assert!(SlotType::logical(LogicalType::Any).accepts(ColumnType::Utf8));
        assert!(!SlotType::logical(LogicalType::Any).accepts(ColumnType::NodeId));
        assert!(SlotType::logical(LogicalType::String).accepts(ColumnType::Utf8));
        assert!(SlotType::logical(LogicalType::Text).accepts(ColumnType::Utf8));
        assert!(SlotType::NodeId.accepts(ColumnType::NodeId));
        assert!(!SlotType::NodeId.accepts(ColumnType::Int64));
        assert_eq!(SlotType::NodeId.logical_type(), Some(LogicalType::Int64));
        assert_eq!(SlotType::RelationalRowLocator.logical_type(), None);
    }

    #[test]
    fn relational_locator_projection_preserves_compact_identity_storage() {
        let schema = Arc::new(
            BindingSchema::try_new(vec![SlotDescriptor {
                id: SlotId(0),
                name: "row_locator".to_string(),
                slot_type: SlotType::RelationalRowLocator,
            }])
            .unwrap(),
        );
        let locator = RelationalRowLocator::new(
            3,
            RelationalKey(vec![
                RelationalValue::BigInt(7),
                RelationalValue::Text("thread-1".to_string()),
            ]),
        );
        let nested_bytes = locator.allocated_bytes();
        let column = Arc::new(ColumnVector::relational_row_locators(vec![locator]));
        let batch = ColumnarBatch::try_new(schema, vec![Arc::clone(&column)]).unwrap();
        let projected = batch.project(&[SlotId(0)]).unwrap();

        assert!(Arc::ptr_eq(projected.column(SlotId(0)).unwrap(), &column));
        let actual = projected
            .column(SlotId(0))
            .unwrap()
            .relational_row_locator(0)
            .unwrap();
        assert_eq!(actual.table_id(), 3);
        assert_eq!(actual.primary_key().0.len(), 2);
        assert_eq!(column.value(0), None);
        assert_eq!(
            column.estimated_memory_bytes(),
            std::mem::size_of::<RelationalRowLocator>() + nested_bytes
        );
    }

    #[test]
    fn boolean_filter_limit_and_projection_share_storage() {
        let schema = Arc::new(
            BindingSchema::try_new(vec![
                SlotDescriptor {
                    id: SlotId(0),
                    name: "visible".to_string(),
                    slot_type: SlotType::logical(LogicalType::Boolean),
                },
                SlotDescriptor {
                    id: SlotId(1),
                    name: "id".to_string(),
                    slot_type: SlotType::NodeId,
                },
            ])
            .unwrap(),
        );
        let visible = Arc::new(
            ColumnVector::boolean(
                vec![true, false, true, true, false],
                Validity::Bitmap {
                    len: 5,
                    words: Arc::from([0b1_1011]),
                },
            )
            .unwrap(),
        );
        let ids = Arc::new(ColumnVector::node_ids(vec![10, 11, 12, 13, 14]));
        let batch = ColumnarBatch::try_new(schema, vec![Arc::clone(&visible), Arc::clone(&ids)])
            .unwrap()
            .filter_boolean(SlotId(0), true)
            .unwrap()
            .limit(1, 1)
            .project(&[SlotId(1)])
            .unwrap();

        assert_eq!(batch.selection().iter().collect::<Vec<_>>(), vec![3]);
        assert!(Arc::ptr_eq(batch.column(SlotId(0)).unwrap(), &ids));
    }

    #[test]
    fn count_and_sum_follow_selection_and_validity() {
        let schema = Arc::new(
            BindingSchema::try_new(vec![SlotDescriptor {
                id: SlotId(0),
                name: "token_count".to_string(),
                slot_type: SlotType::logical(LogicalType::Int64),
            }])
            .unwrap(),
        );
        let values = Arc::new(
            ColumnVector::int64(
                vec![4, 8, 16, 32],
                Validity::Bitmap {
                    len: 4,
                    words: Arc::from([0b1101]),
                },
            )
            .unwrap(),
        );
        let batch = ColumnarBatch::try_new(schema, vec![values])
            .unwrap()
            .filter_numeric(
                SlotId(0),
                NumericPredicate::Compare(ComparisonOp::Gte),
                NumericLiteral::Int(4),
            )
            .unwrap()
            .limit(1, 2);

        assert_eq!(batch.count_selected(), 2);
        assert_eq!(batch.count_valid(SlotId(0)).unwrap(), 2);
        assert_eq!(batch.sum_int64(SlotId(0)).unwrap(), Some(48));
    }

    #[test]
    fn int64_sum_fails_closed_on_overflow() {
        let schema = Arc::new(
            BindingSchema::try_new(vec![SlotDescriptor {
                id: SlotId(0),
                name: "value".to_string(),
                slot_type: SlotType::logical(LogicalType::Int64),
            }])
            .unwrap(),
        );
        let values = Arc::new(ColumnVector::int64(vec![i64::MAX, 1], Validity::all(2)).unwrap());
        let batch = ColumnarBatch::try_new(schema, vec![values]).unwrap();

        let error = batch.sum_int64(SlotId(0)).unwrap_err();
        assert!(error.to_string().contains("SUM overflow"));
    }

    #[test]
    fn simd_columnar_filters_match_scalar_across_lengths_extremes_and_nulls() {
        for len in [0usize, 1, 7, 63, 64, 65, 127, 128, 129, 517] {
            let ints: Vec<i64> = (0..len)
                .map(|i| match i % 7 {
                    0 => i64::MIN,
                    1 => i64::MAX,
                    2 => -1,
                    3 => 0,
                    4 => 42,
                    5 => 100,
                    _ => (i as i64) * 3 - 200,
                })
                .collect();
            let floats: Vec<f64> = (0..len)
                .map(|i| match i % 8 {
                    0 => f64::NEG_INFINITY,
                    1 => -0.0,
                    2 => 0.0,
                    3 => f64::INFINITY,
                    4 => f64::NAN,
                    5 => -f64::NAN,
                    6 => 42.5,
                    _ => (i as f64) * 0.25 - 10.0,
                })
                .collect();
            let bools: Vec<u8> = (0..len).map(|i| u8::from(i % 3 == 0)).collect();
            let validity_words: Vec<u64> = (0..len.div_ceil(64))
                .map(|w| 0xaaaa_5555_f0f0_0f0fu64.rotate_left((w as u32) * 7))
                .collect();
            let validity = Validity::Bitmap {
                len,
                words: validity_words.into(),
            };
            let bitmap_sel = Selection::Bitmap {
                len,
                words: (0..len.div_ceil(64))
                    .map(|w| 0x5555_aaaa_0f0f_f0f0u64.rotate_left((w as u32) * 5))
                    .collect::<Vec<_>>()
                    .into(),
                selected: len / 2,
            };

            for pred in [
                NumericPredicate::Eq,
                NumericPredicate::Compare(ComparisonOp::Lt),
                NumericPredicate::Compare(ComparisonOp::Lte),
                NumericPredicate::Compare(ComparisonOp::Gt),
                NumericPredicate::Compare(ComparisonOp::Gte),
            ] {
                for expected in [i64::MIN, -1, 0, 42, i64::MAX] {
                    for input in [Selection::all(len), bitmap_sel.clone()] {
                        let actual = filter_int64_values(
                            &ints,
                            &validity,
                            &input,
                            pred,
                            NumericLiteral::Int(expected),
                        )
                        .unwrap();
                        let expected_rows: Vec<usize> = input
                            .iter()
                            .filter(|&row| {
                                validity.is_valid(row)
                                    && int64_value_matches(
                                        ints[row],
                                        pred,
                                        NumericLiteral::Int(expected),
                                    )
                            })
                            .collect();
                        assert_eq!(actual.iter().collect::<Vec<_>>(), expected_rows);
                    }
                    let mut selected = Vec::new();
                    select_int64_values_view(
                        &ints,
                        validity.view(),
                        pred,
                        NumericLiteral::Int(expected),
                        &mut selected,
                    )
                    .unwrap();
                    let expected_rows: Vec<u32> = (0..len)
                        .filter(|&row| {
                            validity.is_valid(row)
                                && int64_value_matches(
                                    ints[row],
                                    pred,
                                    NumericLiteral::Int(expected),
                                )
                        })
                        .map(|r| r as u32)
                        .collect();
                    assert_eq!(selected, expected_rows);
                }

                for expected in [
                    f64::NEG_INFINITY,
                    -0.0,
                    0.0,
                    42.5,
                    f64::INFINITY,
                    f64::NAN,
                    -f64::NAN,
                ] {
                    let actual = filter_float64_values(
                        &floats,
                        &validity,
                        &Selection::all(len),
                        pred,
                        NumericLiteral::Float(expected),
                    )
                    .unwrap();
                    let expected_rows: Vec<usize> = (0..len)
                        .filter(|&row| {
                            validity.is_valid(row)
                                && float64_value_matches(
                                    floats[row],
                                    pred,
                                    NumericLiteral::Float(expected),
                                )
                        })
                        .collect();
                    assert_eq!(actual.iter().collect::<Vec<_>>(), expected_rows);
                }
            }

            let bool_col = ColumnVector::boolean_bytes(bools.clone(), validity.clone()).unwrap();
            for expected in [false, true] {
                let actual =
                    filter_boolean_column(&bool_col, &Selection::all(len), expected).unwrap();
                let expected_rows: Vec<usize> = (0..len)
                    .filter(|&row| validity.is_valid(row) && bools[row] == u8::from(expected))
                    .collect();
                assert_eq!(actual.iter().collect::<Vec<_>>(), expected_rows);
            }
        }
    }

    #[test]
    #[ignore = "manual release SIMD columnar filter benchmark"]
    fn simd_columnar_filter_benchmark() {
        use std::hint::black_box;
        use std::time::Instant;

        let len = 65_536usize;
        let ints: Vec<i64> = (0..len as i64).map(|i| (i * 37) % 1000).collect();
        let floats: Vec<f64> = ints.iter().map(|&v| v as f64 * 0.5).collect();
        let bools: Vec<u8> = ints.iter().map(|&v| u8::from(v % 10 == 0)).collect();
        let bool_col = ColumnVector::boolean_bytes(bools, Validity::all(len)).unwrap();
        let all = Selection::all(len);
        let mut selected = Vec::with_capacity(len);

        let t0 = Instant::now();
        for _ in 0..200 {
            let s = filter_int64_values(
                black_box(&ints),
                &Validity::all(len),
                &all,
                NumericPredicate::Compare(ComparisonOp::Lt),
                NumericLiteral::Int(100),
            )
            .unwrap();
            black_box(s);
        }
        let int_filter_us = t0.elapsed().as_micros() / 200;

        let t1 = Instant::now();
        for _ in 0..200 {
            select_int64_values_view(
                black_box(&ints),
                ValidityView::All { len },
                NumericPredicate::Compare(ComparisonOp::Lt),
                NumericLiteral::Int(100),
                &mut selected,
            )
            .unwrap();
            black_box(&selected);
        }
        let int_select_us = t1.elapsed().as_micros() / 200;

        let t2 = Instant::now();
        for _ in 0..200 {
            let s = filter_float64_values(
                black_box(&floats),
                &Validity::all(len),
                &all,
                NumericPredicate::Compare(ComparisonOp::Gte),
                NumericLiteral::Float(450.0),
            )
            .unwrap();
            black_box(s);
        }
        let float_filter_us = t2.elapsed().as_micros() / 200;

        let t3 = Instant::now();
        for _ in 0..200 {
            let s = filter_boolean_column(black_box(&bool_col), &all, true).unwrap();
            black_box(s);
        }
        let bool_filter_us = t3.elapsed().as_micros() / 200;

        println!(
            "COLUMNAR_65K int_filter_us={int_filter_us} int_select_us={int_select_us} float_filter_us={float_filter_us} bool_filter_us={bool_filter_us}"
        );
    }

    #[test]
    fn simd_sum_i64_and_popcnt_count_valid_match_scalar_across_edge_cases() {
        // 1. Empty, odd, 64-aligned, and multi-block slices match exact left-to-right checked_add.
        for len in [0usize, 1, 7, 63, 64, 65, 128, 257, 1024] {
            let values: Vec<i64> = (0..len)
                .map(|i| ((i as i64) * 37 - 500) * if i % 3 == 0 { -1 } else { 1 })
                .collect();
            let expected: std::result::Result<Option<i64>, Int64SumOverflow> = if values.is_empty()
            {
                Ok(None)
            } else {
                values
                    .iter()
                    .try_fold(0i64, |acc, &v| acc.checked_add(v).ok_or(Int64SumOverflow))
                    .map(Some)
            };
            assert_eq!(sum_i64_slice(&values), expected, "len={len}");
        }

        // 2. Overflow / underflow and i64::MIN / i64::MAX strict left-to-right parity.
        let mut overflow_mid = vec![0i64; 128];
        overflow_mid[0] = i64::MAX;
        overflow_mid[1] = 1;
        overflow_mid[4] = -1;
        assert_eq!(sum_i64_slice(&overflow_mid), Err(Int64SumOverflow));

        let mut safe_extreme = vec![0i64; 128];
        safe_extreme[0] = i64::MAX;
        safe_extreme[1] = -1;
        safe_extreme[2] = 1;
        assert_eq!(sum_i64_slice(&safe_extreme), Ok(Some(i64::MAX)));

        let mut min_underflow = vec![0i64; 128];
        min_underflow[0] = i64::MIN;
        min_underflow[63] = -1;
        assert_eq!(sum_i64_slice(&min_underflow), Err(Int64SumOverflow));

        let mut min_exact = vec![0i64; 128];
        min_exact[0] = i64::MIN;
        min_exact[64] = 42;
        assert_eq!(sum_i64_slice(&min_exact), Ok(Some(i64::MIN + 42)));

        // 3. Bitmap count_valid and sum_int64 with all Selection x Validity combinations.
        let len = 195usize;
        let values: Vec<i64> = (0..len).map(|i| (i as i64) * 3 - 100).collect();
        let mut val_builder = ValidityBuilder::with_capacity(len);
        for i in 0..len {
            val_builder.push(i % 5 != 0);
        }
        let validity = val_builder.finish();

        let schema = Arc::new(
            BindingSchema::try_new(vec![SlotDescriptor {
                id: SlotId(0),
                name: "x".into(),
                slot_type: SlotType::logical(LogicalType::Int64),
            }])
            .unwrap(),
        );
        let col = Arc::new(ColumnVector::Int64 {
            values: values.clone().into(),
            validity: validity.clone(),
        });
        let all_batch =
            ColumnarBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&col)]).unwrap();

        let expected_all_count = (0..len).filter(|&i| i % 5 != 0).count();
        let expected_all_sum: i64 = (0..len).filter(|&i| i % 5 != 0).map(|i| values[i]).sum();
        assert_eq!(
            all_batch.count_valid(SlotId(0)).unwrap(),
            expected_all_count
        );
        assert_eq!(
            all_batch.sum_int64(SlotId(0)).unwrap(),
            Some(expected_all_sum)
        );

        // Bitmap selection + Bitmap validity (triggers count_bitmap_and and sum_i64_bitmap_and).
        let mut sel_builder = SelectionBuilder::new(len);
        for i in 0..len {
            if i % 2 == 0 {
                sel_builder.select(i);
            }
        }
        let bitmap_sel = sel_builder.finish();
        assert!(matches!(bitmap_sel, Selection::Bitmap { .. }));
        let bitmap_batch = all_batch.clone().with_selection(bitmap_sel).unwrap();
        let expected_bm_count = (0..len).filter(|&i| i % 2 == 0 && i % 5 != 0).count();
        let expected_bm_sum: i64 = (0..len)
            .filter(|&i| i % 2 == 0 && i % 5 != 0)
            .map(|i| values[i])
            .sum();
        assert_eq!(
            bitmap_batch.count_valid(SlotId(0)).unwrap(),
            expected_bm_count
        );
        assert_eq!(
            bitmap_batch.sum_int64(SlotId(0)).unwrap(),
            Some(expected_bm_sum)
        );

        // Sparse Indices selection + Bitmap validity.
        let indices_batch = all_batch
            .with_selection(Selection::Indices {
                len,
                rows: Arc::from([0u32, 1, 5, 6, 194]),
            })
            .unwrap();
        assert_eq!(indices_batch.count_valid(SlotId(0)).unwrap(), 3);
        assert_eq!(
            indices_batch.sum_int64(SlotId(0)).unwrap(),
            Some(values[1] + values[6] + values[194])
        );
    }
}
