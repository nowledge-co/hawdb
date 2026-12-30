// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Shared borrowed projection preparation before output-row admission.

use super::{insert_projected_value, ProjectedValue};
use crate::binding::{binding_memory_bytes_with_values, Binding};
use crate::pipeline::{AccountedBindingBatch, BatchControl, BindingBatch, FilteredBatchControl};
use crate::{QueryMemoryAccount, QueryMemoryLease};
use hawdb_core::{Result, Value};
use hawdb_plan_cypher::{Projection, ProjectionExpression};
use std::borrow::Cow;
use std::collections::BTreeMap;

const INLINE_PROJECTION_CAPACITY: usize = 2;
const FLAT_UNIQUE_CHECK_LIMIT: usize = 64;

/// Borrowed projection values produced by [`prepare_borrowed_projection`].
///
/// Unique projections without seed annotations stay in lexicographical order
/// inside a 2-slot inline array (`<= INLINE_PROJECTION_CAPACITY`, zero heap
/// allocation) or a flat `Vec` (one allocation), avoiding the temporary
/// `BTreeMap<String, ProjectedValue<'a>>` and per-column `String` clones
/// before ownership transfer. Duplicate aliases, seed annotations, and wide
/// unsorted lists fall back to the general `BTreeMap`.
pub(crate) enum PreparedProjectionValues<'a> {
    Small {
        slots: [Option<(&'a str, ProjectedValue<'a>)>; INLINE_PROJECTION_CAPACITY],
        len: usize,
    },
    Flat(Vec<(&'a str, ProjectedValue<'a>)>),
    Map(BTreeMap<String, ProjectedValue<'a>>),
}

pub(crate) enum PreparedProjectionIter<'b, 'a> {
    Slice(std::slice::Iter<'b, Option<(&'a str, ProjectedValue<'a>)>>),
    Flat(std::slice::Iter<'b, (&'a str, ProjectedValue<'a>)>),
    Map(std::collections::btree_map::Iter<'b, String, ProjectedValue<'a>>),
}

impl<'b, 'a> Iterator for PreparedProjectionIter<'b, 'a> {
    type Item = (&'b str, &'b ProjectedValue<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Slice(iter) => iter.next().map(|slot| {
                let (name, value) = slot
                    .as_ref()
                    .expect("PreparedProjectionValues::Small slot initialized");
                (*name, value)
            }),
            Self::Flat(iter) => iter.next().map(|(name, value)| (*name, value)),
            Self::Map(iter) => iter.next().map(|(name, value)| (name.as_str(), value)),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Slice(iter) => iter.size_hint(),
            Self::Flat(iter) => iter.size_hint(),
            Self::Map(iter) => iter.size_hint(),
        }
    }
}

impl ExactSizeIterator for PreparedProjectionIter<'_, '_> {}

pub(crate) enum PreparedProjectionIntoIter<'a> {
    Small {
        slots: [Option<(&'a str, ProjectedValue<'a>)>; INLINE_PROJECTION_CAPACITY],
        index: usize,
        len: usize,
    },
    Flat(std::vec::IntoIter<(&'a str, ProjectedValue<'a>)>),
    Map(std::collections::btree_map::IntoIter<String, ProjectedValue<'a>>),
}

impl<'a> Iterator for PreparedProjectionIntoIter<'a> {
    type Item = (Cow<'a, str>, ProjectedValue<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Small { slots, index, len } => {
                if *index >= *len {
                    return None;
                }
                let (name, value) = slots[*index]
                    .take()
                    .expect("PreparedProjectionValues::Small slot initialized");
                *index += 1;
                Some((Cow::Borrowed(name), value))
            }
            Self::Flat(iter) => iter
                .next()
                .map(|(name, value)| (Cow::Borrowed(name), value)),
            Self::Map(iter) => iter.next().map(|(name, value)| (Cow::Owned(name), value)),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Small { index, len, .. } => {
                let remaining = len.saturating_sub(*index);
                (remaining, Some(remaining))
            }
            Self::Flat(iter) => iter.size_hint(),
            Self::Map(iter) => iter.size_hint(),
        }
    }
}

impl ExactSizeIterator for PreparedProjectionIntoIter<'_> {}

impl<'a> PreparedProjectionValues<'a> {
    pub(crate) fn iter(&self) -> PreparedProjectionIter<'_, 'a> {
        match self {
            Self::Small { slots, len } => PreparedProjectionIter::Slice(slots[..*len].iter()),
            Self::Flat(entries) => PreparedProjectionIter::Flat(entries.iter()),
            Self::Map(values) => PreparedProjectionIter::Map(values.iter()),
        }
    }

    pub(crate) fn into_pairs(self) -> PreparedProjectionIntoIter<'a> {
        match self {
            Self::Small { slots, len } => PreparedProjectionIntoIter::Small {
                slots,
                index: 0,
                len,
            },
            Self::Flat(entries) => PreparedProjectionIntoIter::Flat(entries.into_iter()),
            Self::Map(values) => PreparedProjectionIntoIter::Map(values.into_iter()),
        }
    }
}

fn names_are_strictly_ascending(items: &[Projection]) -> bool {
    items.windows(2).all(|pair| pair[0].name < pair[1].name)
}

fn has_unique_names(items: &[Projection]) -> bool {
    for (index, item) in items.iter().enumerate() {
        if items[..index]
            .iter()
            .any(|previous| previous.name == item.name)
        {
            return false;
        }
    }
    true
}

pub(crate) fn projection_preparation_bytes(
    items: &[Projection],
    annotations: Option<&Binding>,
) -> usize {
    let count = items.len().saturating_add(2);
    let suffix_bytes = count.ilog10() as usize + 2;
    let key_bytes = items.iter().fold(0usize, |total, item| {
        total
            .saturating_add(item.name.len())
            .saturating_add(suffix_bytes)
    });
    let annotation_bytes = annotations.map_or(0, |binding| {
        crate::scoring::borrowed_seed_annotations(binding)
            .map(|(name, _)| name.len())
            .sum::<usize>()
    });
    count
        .saturating_mul(std::mem::size_of::<(String, ProjectedValue<'_>)>() * 3)
        .saturating_add(key_bytes)
        .saturating_add(annotation_bytes)
        .saturating_add(items.iter().map(|item| item.name.len()).max().unwrap_or(0))
}

pub(crate) fn prepare_borrowed_projection<'a>(
    items: &'a [Projection],
    working: &QueryMemoryAccount,
    annotations: Option<&'a Binding>,
    mut evaluate: impl FnMut(&'a ProjectionExpression) -> Result<ProjectedValue<'a>>,
) -> Result<(PreparedProjectionValues<'a>, QueryMemoryLease)> {
    let layout = working.reserve(projection_preparation_bytes(items, annotations))?;
    if annotations.is_none() {
        let ascending = names_are_strictly_ascending(items);
        if ascending || (items.len() <= FLAT_UNIQUE_CHECK_LIMIT && has_unique_names(items)) {
            if items.len() <= INLINE_PROJECTION_CAPACITY {
                let mut slots: [Option<(&'a str, ProjectedValue<'a>)>; INLINE_PROJECTION_CAPACITY] =
                    std::array::from_fn(|_| None);
                for (index, item) in items.iter().enumerate() {
                    slots[index] = Some((item.name.as_str(), evaluate(&item.expression)?));
                }
                if !ascending
                    && items.len() == 2
                    && slots[0]
                        .as_ref()
                        .expect("PreparedProjectionValues::Small slot 0")
                        .0
                        > slots[1]
                            .as_ref()
                            .expect("PreparedProjectionValues::Small slot 1")
                            .0
                {
                    slots.swap(0, 1);
                }
                return Ok((
                    PreparedProjectionValues::Small {
                        slots,
                        len: items.len(),
                    },
                    layout,
                ));
            }
            let mut entries = Vec::with_capacity(items.len());
            for item in items {
                entries.push((item.name.as_str(), evaluate(&item.expression)?));
            }
            if !ascending {
                entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
            }
            return Ok((PreparedProjectionValues::Flat(entries), layout));
        }
    }
    let mut values = BTreeMap::new();
    for item in items {
        insert_projected_value(&mut values, &item.name, evaluate(&item.expression)?);
    }
    if let Some(binding) = annotations {
        for (name, value) in crate::scoring::borrowed_seed_annotations(binding) {
            values.insert(name.into(), ProjectedValue::borrowed(value));
        }
    }
    Ok((PreparedProjectionValues::Map(values), layout))
}

pub(crate) fn own_projection_values(
    values: PreparedProjectionValues<'_>,
    layout: QueryMemoryLease,
) -> BTreeMap<String, Value> {
    // Explicit inserts avoid `BTreeMap::from_iter`'s staging `Vec<(String, Value)>`
    // allocation on every projected row (#2341).
    let mut output = BTreeMap::new();
    for (name, value) in values.into_pairs() {
        output.insert(name.into_owned(), value.into_owned());
    }
    drop(layout);
    output
}

/// Optimized producers project values only. Release preparation for the next
/// row before a byte-boundary callback, and recreate it only after Continue.
pub(crate) fn push_borrowed_projection<'a>(
    output: &mut AccountedBindingBatch,
    prepare: impl FnMut() -> Result<(PreparedProjectionValues<'a>, QueryMemoryLease)>,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let empty = Binding::values(BTreeMap::new());
    push_prepared_projection(
        output,
        prepare,
        |values| {
            binding_memory_bytes_with_values(
                &empty,
                values.iter().map(|(name, value)| (name, value.as_ref())),
            )
        },
        |values, layout| Binding::values(own_projection_values(values, layout)),
        task_context,
        emit,
    )
}

/// Filtered variant of [`push_borrowed_projection`] that preserves borrowed
/// size estimation, pre-materialization admission, and consumer-boundary
/// release ordering before evaluating `filter` on the owned projected row.
pub(crate) fn push_borrowed_projection_filtered<'a>(
    output: &mut AccountedBindingBatch,
    prepare: impl FnMut() -> Result<(PreparedProjectionValues<'a>, QueryMemoryLease)>,
    filter: &mut dyn FnMut(&Binding) -> Result<bool>,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<FilteredBatchControl> {
    let empty = Binding::values(BTreeMap::new());
    push_prepared_projection_filtered(
        output,
        prepare,
        |values| {
            binding_memory_bytes_with_values(
                &empty,
                values.iter().map(|(name, value)| (name, value.as_ref())),
            )
        },
        |values, layout| Binding::values(own_projection_values(values, layout)),
        filter,
        task_context,
        emit,
    )
}

const SMALL_PROJECTION_CAPACITY: usize = 8;

struct SmallProjectionValues<'a> {
    slots: [Option<ProjectedValue<'a>>; SMALL_PROJECTION_CAPACITY],
    len: usize,
}

impl<'a> SmallProjectionValues<'a> {
    fn new() -> Self {
        Self {
            slots: std::array::from_fn(|_| None),
            len: 0,
        }
    }

    fn push(&mut self, value: ProjectedValue<'a>) {
        debug_assert!(self.len < SMALL_PROJECTION_CAPACITY);
        self.slots[self.len] = Some(value);
        self.len += 1;
    }

    fn iter(&self) -> impl Iterator<Item = &ProjectedValue<'a>> {
        self.slots[..self.len].iter().map(|slot| {
            slot.as_ref()
                .expect("SmallProjectionValues slot initialized")
        })
    }

    fn into_iter(self) -> impl Iterator<Item = ProjectedValue<'a>> {
        self.slots
            .into_iter()
            .take(self.len)
            .map(|slot| slot.expect("SmallProjectionValues slot initialized"))
    }
}

/// Validated small, simple projections with unique output names.
/// Duplicate aliases retain the general projection's suffix allocation rules.
#[derive(Clone, Copy)]
pub(crate) struct SmallBorrowedProjection<'plan> {
    items: &'plan [Projection],
    preparation_bytes: usize,
}

impl<'plan> SmallBorrowedProjection<'plan> {
    pub(crate) fn new(items: &'plan [Projection]) -> Option<Self> {
        Self::new_inner(items, true)
    }

    /// Accepts any unique `1..=SMALL_PROJECTION_CAPACITY` projection list,
    /// including computed expressions, so callers can evaluate into the
    /// stack-backed `SmallProjectionValues` struct without heap-allocating a
    /// `Vec<(&str, ProjectedValue)>` or enlarging `PreparedProjectionValues`.
    pub(crate) fn new_unique(items: &'plan [Projection]) -> Option<Self> {
        Self::new_inner(items, false)
    }

    fn new_inner(items: &'plan [Projection], require_simple: bool) -> Option<Self> {
        if items.is_empty() || items.len() > SMALL_PROJECTION_CAPACITY {
            return None;
        }
        if require_simple
            && items.iter().any(|item| {
                !matches!(
                    item.expression,
                    ProjectionExpression::Property { .. }
                        | ProjectionExpression::Id { .. }
                        | ProjectionExpression::Literal(_)
                )
            })
        {
            return None;
        }
        if items.iter().enumerate().any(|(index, item)| {
            items[..index]
                .iter()
                .any(|previous| previous.name == item.name)
        }) {
            return None;
        }
        Some(Self {
            items,
            // Preserve the existing conservative workspace allowance, including
            // its refusal boundary, while avoiding its temporary owned map.
            preparation_bytes: projection_preparation_bytes(items, None).max(
                std::mem::size_of::<Vec<ProjectedValue<'_>>>().saturating_add(
                    items
                        .len()
                        .saturating_mul(std::mem::size_of::<ProjectedValue<'_>>()),
                ),
            ),
        })
    }

    pub(crate) fn push<'a>(
        &'a self,
        output: &mut AccountedBindingBatch,
        working: &QueryMemoryAccount,
        mut evaluate: impl FnMut(&'a ProjectionExpression) -> Result<ProjectedValue<'a>>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let empty = Binding::values(BTreeMap::new());
        push_prepared_projection(
            output,
            || {
                let layout = working.reserve(self.preparation_bytes)?;
                let mut values = SmallProjectionValues::new();
                for item in self.items {
                    values.push(evaluate(&item.expression)?);
                }
                Ok((values, layout))
            },
            |values| {
                binding_memory_bytes_with_values(
                    &empty,
                    self.items
                        .iter()
                        .zip(values.iter())
                        .map(|(item, value)| (item.name.as_str(), value.as_ref())),
                )
            },
            |values, layout| {
                // Explicit inserts avoid `BTreeMap::from_iter`'s staging `Vec`.
                let mut owned = BTreeMap::new();
                for (value, item) in values.into_iter().zip(self.items) {
                    owned.insert(item.name.clone(), value.into_owned());
                }
                drop(layout);
                Binding::values(owned)
            },
            task_context,
            emit,
        )
    }

    pub(crate) fn push_filtered<'a>(
        &'a self,
        output: &mut AccountedBindingBatch,
        working: &QueryMemoryAccount,
        mut evaluate: impl FnMut(&'a ProjectionExpression) -> Result<ProjectedValue<'a>>,
        filter: &mut dyn FnMut(&Binding) -> Result<bool>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<FilteredBatchControl> {
        let empty = Binding::values(BTreeMap::new());
        push_prepared_projection_filtered(
            output,
            || {
                let layout = working.reserve(self.preparation_bytes)?;
                let mut values = SmallProjectionValues::new();
                for item in self.items {
                    values.push(evaluate(&item.expression)?);
                }
                Ok((values, layout))
            },
            |values| {
                binding_memory_bytes_with_values(
                    &empty,
                    self.items
                        .iter()
                        .zip(values.iter())
                        .map(|(item, value)| (item.name.as_str(), value.as_ref())),
                )
            },
            |values, layout| {
                // Explicit inserts avoid `BTreeMap::from_iter`'s staging `Vec`.
                let mut owned = BTreeMap::new();
                for (value, item) in values.into_iter().zip(self.items) {
                    owned.insert(item.name.clone(), value.into_owned());
                }
                drop(layout);
                Binding::values(owned)
            },
            filter,
            task_context,
            emit,
        )
    }
}

fn push_prepared_projection<T>(
    output: &mut AccountedBindingBatch,
    mut prepare: impl FnMut() -> Result<(T, QueryMemoryLease)>,
    estimate: impl Fn(&T) -> usize,
    own: impl FnOnce(T, QueryMemoryLease) -> Binding,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    crate::pipeline::runtime_checkpoint(task_context)?;
    let (mut values, mut layout) = prepare()?;
    let mut bytes = estimate(&values);
    output.check_row_size(bytes)?;
    if !output.is_empty() && output.would_exceed_payload(bytes) {
        drop(values);
        drop(layout);
        if output.emit(emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        crate::pipeline::runtime_checkpoint(task_context)?;
        (values, layout) = prepare()?;
        bytes = estimate(&values);
    }
    crate::pipeline::runtime_checkpoint(task_context)?;
    let control = output.push_generated(bytes, || own(values, layout), emit)?;
    if control == BatchControl::Continue {
        crate::pipeline::runtime_checkpoint(task_context)?;
    }
    Ok(control)
}

fn push_prepared_projection_filtered<T>(
    output: &mut AccountedBindingBatch,
    mut prepare: impl FnMut() -> Result<(T, QueryMemoryLease)>,
    estimate: impl Fn(&T) -> usize,
    own: impl FnOnce(T, QueryMemoryLease) -> Binding,
    filter: &mut dyn FnMut(&Binding) -> Result<bool>,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<FilteredBatchControl> {
    crate::pipeline::runtime_checkpoint(task_context)?;
    let (mut values, mut layout) = prepare()?;
    let mut bytes = estimate(&values);
    output.check_row_size(bytes)?;
    if !output.is_empty() && output.would_exceed_payload(bytes) {
        drop(values);
        drop(layout);
        if output.emit(emit)? == BatchControl::Stop {
            return Ok(FilteredBatchControl::Stop);
        }
        crate::pipeline::runtime_checkpoint(task_context)?;
        (values, layout) = prepare()?;
        bytes = estimate(&values);
        output.check_row_size(bytes)?;
    }
    crate::pipeline::runtime_checkpoint(task_context)?;
    let control = output.push_generated_if(bytes, || own(values, layout), filter, emit)?;
    if control != FilteredBatchControl::Stop {
        crate::pipeline::runtime_checkpoint(task_context)?;
    }
    Ok(control)
}

#[cfg(test)]
mod tests;
