// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Sorted graph-variable slots. Row clones share immutable records and names;
//! expanding a row copies only the small slot array. Mutating a record detaches
//! that record, preserving the owned Binding contract used by spill and writes.

use hawdb_core::ids::{SharedRecordBacking, MAX_SHARED_NODE_BACKING_OVERHEAD_BYTES};
use std::collections::BTreeMap;
use std::ops::{Deref, Index};
use std::sync::Arc;

type Slot<T> = (Arc<str>, Arc<T>);

struct SharedResident<T>(Arc<dyn SharedRecordBacking<T>>);

impl<T> SharedResident<T> {
    #[inline]
    fn backing_overhead_bytes(&self) -> usize {
        self.0.backing_overhead_bytes()
    }
}

impl<T> Clone for SharedResident<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for SharedResident<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt((*self.0).as_ref(), f)
    }
}

impl<T> Deref for SharedResident<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        (*self.0).as_ref()
    }
}

#[derive(Debug)]
enum SlotStorage<T> {
    /// Single slot stored inline without a separate `Arc<T>` allocation.
    /// `(Arc<str>, T)` is 72 B for `NodeRecord` and `RelRecord`, matching
    /// `Three([Slot<T>; 3])` so multi-slot storage does not grow.
    OneInline(Arc<str>, T),
    /// Single slot backed by an immutable external snapshot handle (such as
    /// `CowSegment<NodeRecord>`), avoiding both `T::clone` and a second `Arc`
    /// allocation. `(Arc<str>, SharedResident<T>)` is 32 B on 64-bit, so
    /// `SlotStorage<T>` does not grow (#2341).
    OneResident(Arc<str>, SharedResident<T>),
    /// Two sorted resident snapshot handles stored directly without nesting
    /// outer `Arc<SlotStorage<T>>` wrappers (`64 B` on 64-bit, retained bytes
    /// strictly within `graph_slot_memory_bytes(2)`) (#2341).
    PairResident([(Arc<str>, SharedResident<T>); 2]),
    /// Two sorted slots combining one resident snapshot handle (at
    /// `resident_index`) with one plain `Slot<T>` without nesting outer
    /// `Arc<SlotStorage<T>>` wrappers (`64 B` on 64-bit) (#2341).
    OneResidentPlus1 {
        resident_index: u8,
        resident: (Arc<str>, SharedResident<T>),
        extra: [Slot<T>; 1],
    },
    /// Two sorted slots combining one resident snapshot handle (at
    /// `resident_index`) with one `OneInline` base without nesting outer
    /// `Arc<SlotStorage<T>>` wrappers or cloning `T` (`48 B` on 64-bit,
    /// retained bytes strictly within `max(PairResident, PairInline)`) (#2341).
    OneResidentPlusInline {
        resident_index: u8,
        resident: (Arc<str>, SharedResident<T>),
        inline_base: Arc<SlotStorage<T>>,
    },
    /// Two `OneInline` bases in sorted key order, avoiding both `Arc<T>`
    /// allocation and `T` clone on joins like `gm_hash_join_basic`.
    PairInline([Arc<SlotStorage<T>>; 2]),
    /// Two slots combining one `OneInline` base (at `inline_index`) with one
    /// `Slot<T>` entry in sorted key order (zero `T` clone on 1-hop fanout).
    OneInlinePlus1 {
        inline_index: u8,
        base: Arc<SlotStorage<T>>,
        extra: [Slot<T>; 1],
    },
    /// Three slots combining one `OneInline` base (at `inline_index`) with two
    /// `Slot<T>` entries in sorted key order (zero `T` clone on 2-hop fanout).
    OneInlinePlus2 {
        inline_index: u8,
        base: Arc<SlotStorage<T>>,
        extra: [Slot<T>; 2],
    },
    /// Three slots combining a `PairInline` (two `OneInline` bases in sorted
    /// order) with one `Slot<T>` entry placed at `extra_index` (0, 1, or 2).
    PairInlinePlus1 {
        extra_index: u8,
        pair: [Arc<SlotStorage<T>>; 2],
        extra: Slot<T>,
    },
    /// Four slots combining a `PairInline` (two `OneInline` bases in sorted
    /// order) with two `Slot<T>` entries (in sorted order) placed at
    /// `extra_indices` (0..=3, strictly ascending).
    PairInlinePlus2 {
        extra_indices: [u8; 2],
        pair: [Arc<SlotStorage<T>>; 2],
        extra: [Slot<T>; 2],
    },
    /// Four or more slots combining one `OneInline` base (at `inline_index`)
    /// with heap-allocated `Slot<T>` entries in sorted key order (zero `T` clone).
    OneInlinePlusHeap {
        inline_index: usize,
        base: Arc<SlotStorage<T>>,
        extra: Box<[Slot<T>]>,
    },
    One([Slot<T>; 1]),
    Two([Slot<T>; 2]),
    Three([Slot<T>; 3]),
    Heap(Box<[Slot<T>]>),
}

#[inline]
fn inline_parts<T>(storage: &Arc<SlotStorage<T>>) -> (&Arc<str>, &T) {
    match storage.as_ref() {
        SlotStorage::OneInline(key, value) => (key, value),
        _ => unreachable!("inline base must be SlotStorage::OneInline"),
    }
}

#[inline]
fn make_one_resident_plus1<T>(
    resident: (Arc<str>, SharedResident<T>),
    other: Slot<T>,
) -> Arc<SlotStorage<T>> {
    let resident_index = u8::from(resident.0.as_ref() > other.0.as_ref());
    Arc::new(SlotStorage::OneResidentPlus1 {
        resident_index,
        resident,
        extra: [other],
    })
}

#[inline]
fn make_one_resident_plus_inline<T>(
    resident: (Arc<str>, SharedResident<T>),
    inline_base: Arc<SlotStorage<T>>,
) -> Arc<SlotStorage<T>> {
    let resident_index = u8::from(resident.0.as_ref() > inline_parts(&inline_base).0.as_ref());
    Arc::new(SlotStorage::OneResidentPlusInline {
        resident_index,
        resident,
        inline_base,
    })
}

#[inline]
fn inline_record_at<T>(storage: &Arc<SlotStorage<T>>) -> SharedGraphRecord<T> {
    match storage.as_ref() {
        SlotStorage::OneInline(..) => {
            SharedGraphRecord(SharedGraphRecordInner::Inline(Arc::clone(storage)))
        }
        _ => unreachable!("inline base must be SlotStorage::OneInline"),
    }
}

#[derive(Debug)]
enum SharedGraphRecordInner<T> {
    Shared(Arc<T>),
    /// Invariant: always `SlotStorage::OneInline(_, _)`.
    Inline(Arc<SlotStorage<T>>),
    /// External immutable snapshot handle (e.g. `CowSegment<NodeRecord>`),
    /// keeping only the backing `Arc` without retaining `SlotStorage<T>` (#2341).
    Resident(SharedResident<T>),
}

/// Shared immutable handle to a graph record (`NodeRecord` or `RelRecord`),
/// avoiding an extra `Arc<T>` allocation or `T::clone` when backed by
/// `SlotStorage::OneInline` or `SlotStorage::OneResident` (#2341).
#[derive(Debug)]
pub(crate) struct SharedGraphRecord<T>(SharedGraphRecordInner<T>);

impl<T> Clone for SharedGraphRecord<T> {
    #[inline]
    fn clone(&self) -> Self {
        match &self.0 {
            SharedGraphRecordInner::Shared(arc) => {
                Self(SharedGraphRecordInner::Shared(Arc::clone(arc)))
            }
            SharedGraphRecordInner::Inline(base) => {
                Self(SharedGraphRecordInner::Inline(Arc::clone(base)))
            }
            SharedGraphRecordInner::Resident(handle) => {
                Self(SharedGraphRecordInner::Resident(handle.clone()))
            }
        }
    }
}

impl<T> Deref for SharedGraphRecord<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        match &self.0 {
            SharedGraphRecordInner::Shared(arc) => arc.as_ref(),
            SharedGraphRecordInner::Inline(base) => inline_parts(base).1,
            SharedGraphRecordInner::Resident(handle) => handle.deref(),
        }
    }
}

impl<T> AsRef<T> for SharedGraphRecord<T> {
    #[inline]
    fn as_ref(&self) -> &T {
        self.deref()
    }
}

impl<T> SharedGraphRecord<T> {
    #[cfg(test)]
    #[inline]
    pub(crate) fn from_arc(arc: Arc<T>) -> Self {
        Self(SharedGraphRecordInner::Shared(arc))
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn ptr_eq(left: &Self, right: &Self) -> bool {
        std::ptr::eq(left.deref(), right.deref())
    }

    #[inline]
    pub(crate) fn retained_overhead_bytes(&self) -> usize {
        let word = std::mem::size_of::<usize>();
        match &self.0 {
            SharedGraphRecordInner::Shared(_) => 2 * word,
            SharedGraphRecordInner::Inline(base) => {
                let key_len = inline_parts(base).0.len();
                let storage_extra =
                    std::mem::size_of::<SlotStorage<T>>().saturating_sub(std::mem::size_of::<T>());
                // Outer `ArcInner<SlotStorage<T>>` header (2*w) + container bytes
                // beyond `size_of::<T>()` + embedded `OneInline` `Arc<str>` header/rounding (3*w) + key bytes.
                (5 * word)
                    .saturating_add(storage_extra)
                    .saturating_add(key_len)
            }
            SharedGraphRecordInner::Resident(handle) => handle.backing_overhead_bytes(),
        }
    }

    #[inline]
    pub(crate) fn try_unwrap(self) -> Result<T, Self> {
        match self.0 {
            SharedGraphRecordInner::Shared(arc) => {
                Arc::try_unwrap(arc).map_err(|arc| Self(SharedGraphRecordInner::Shared(arc)))
            }
            SharedGraphRecordInner::Inline(base) => Arc::try_unwrap(base)
                .map(|storage| match storage {
                    SlotStorage::OneInline(_, value) => value,
                    _ => unreachable!("inline base must be SlotStorage::OneInline"),
                })
                .map_err(|base| Self(SharedGraphRecordInner::Inline(base))),
            SharedGraphRecordInner::Resident(handle) => {
                Err(Self(SharedGraphRecordInner::Resident(handle)))
            }
        }
    }

    #[cfg(test)]
    #[inline]
    fn into_arc(self) -> Arc<T>
    where
        T: Clone,
    {
        match self.0 {
            SharedGraphRecordInner::Shared(arc) => arc,
            SharedGraphRecordInner::Inline(base) => Arc::new(inline_parts(&base).1.clone()),
            SharedGraphRecordInner::Resident(handle) => Arc::new(handle.deref().clone()),
        }
    }
}

#[inline]
fn make_one_inline_plus1<T>(base: Arc<SlotStorage<T>>, other: Slot<T>) -> Arc<SlotStorage<T>> {
    let inline_index = u8::from(inline_parts(&base).0.as_ref() > other.0.as_ref());
    Arc::new(SlotStorage::OneInlinePlus1 {
        inline_index,
        base,
        extra: [other],
    })
}

#[inline]
fn make_one_inline_plus2<T>(
    base: Arc<SlotStorage<T>>,
    first: Slot<T>,
    second: Slot<T>,
) -> Arc<SlotStorage<T>> {
    let (a, b) = if first.0.as_ref() <= second.0.as_ref() {
        (first, second)
    } else {
        (second, first)
    };
    let inline_key = inline_parts(&base).0.as_ref();
    let inline_index = if inline_key < a.0.as_ref() {
        0
    } else if inline_key < b.0.as_ref() {
        1
    } else {
        2
    };
    Arc::new(SlotStorage::OneInlinePlus2 {
        inline_index,
        base,
        extra: [a, b],
    })
}

#[inline]
fn make_pair_inline_plus1<T>(
    pair: [Arc<SlotStorage<T>>; 2],
    extra: Slot<T>,
) -> Arc<SlotStorage<T>> {
    let k0 = inline_parts(&pair[0]).0.as_ref();
    let k1 = inline_parts(&pair[1]).0.as_ref();
    let extra_index = if extra.0.as_ref() < k0 {
        0
    } else if extra.0.as_ref() < k1 {
        1
    } else {
        2
    };
    Arc::new(SlotStorage::PairInlinePlus1 {
        extra_index,
        pair,
        extra,
    })
}

#[inline]
fn make_pair_inline_plus2<T>(
    pair: [Arc<SlotStorage<T>>; 2],
    first: Slot<T>,
    second: Slot<T>,
) -> Arc<SlotStorage<T>> {
    let (e0, e1) = if first.0.as_ref() <= second.0.as_ref() {
        (first, second)
    } else {
        (second, first)
    };
    let k0 = inline_parts(&pair[0]).0.as_ref();
    let k1 = inline_parts(&pair[1]).0.as_ref();
    let i0 = if e0.0.as_ref() < k0 {
        0
    } else if e0.0.as_ref() < k1 {
        1
    } else {
        2
    };
    let i1 = if e1.0.as_ref() < k0 {
        1
    } else if e1.0.as_ref() < k1 {
        2
    } else {
        3
    };
    Arc::new(SlotStorage::PairInlinePlus2 {
        extra_indices: [i0, i1],
        pair,
        extra: [e0, e1],
    })
}

fn make_one_inline_plus_heap<T>(
    base: Arc<SlotStorage<T>>,
    extra: Vec<Slot<T>>,
) -> Arc<SlotStorage<T>> {
    let inline_key = inline_parts(&base).0.as_ref();
    let inline_index = extra
        .iter()
        .position(|(k, _)| k.as_ref() > inline_key)
        .unwrap_or(extra.len());
    Arc::new(SlotStorage::OneInlinePlusHeap {
        inline_index,
        base,
        extra: extra.into_boxed_slice(),
    })
}

impl<T> SlotStorage<T> {
    #[inline]
    fn is_inline_backed(&self) -> bool {
        matches!(
            self,
            Self::OneInline(..)
                | Self::OneResident(..)
                | Self::PairResident(..)
                | Self::OneResidentPlus1 { .. }
                | Self::OneResidentPlusInline { .. }
                | Self::PairInline(..)
                | Self::OneInlinePlus1 { .. }
                | Self::OneInlinePlus2 { .. }
                | Self::PairInlinePlus1 { .. }
                | Self::PairInlinePlus2 { .. }
                | Self::OneInlinePlusHeap { .. }
        )
    }

    #[inline]
    fn slot_len(&self) -> usize {
        match self {
            Self::OneInline(..) | Self::OneResident(..) | Self::One(_) => 1,
            Self::PairResident(_)
            | Self::OneResidentPlus1 { .. }
            | Self::OneResidentPlusInline { .. }
            | Self::PairInline(_)
            | Self::OneInlinePlus1 { .. }
            | Self::Two(_) => 2,
            Self::OneInlinePlus2 { .. } | Self::PairInlinePlus1 { .. } | Self::Three(_) => 3,
            Self::PairInlinePlus2 { .. } => 4,
            Self::OneInlinePlusHeap { extra, .. } => extra.len() + 1,
            Self::Heap(s) => s.len(),
        }
    }

    #[inline]
    fn entry_ref(&self, index: usize) -> (&Arc<str>, &T) {
        match self {
            Self::OneInline(key, value) => (key, value),
            Self::OneResident(key, handle) => (key, handle.deref()),
            Self::PairResident(pair) => (&pair[index].0, pair[index].1.deref()),
            Self::OneResidentPlus1 {
                resident_index,
                resident,
                extra,
            } => {
                if index == *resident_index as usize {
                    (&resident.0, resident.1.deref())
                } else {
                    (&extra[0].0, extra[0].1.as_ref())
                }
            }
            Self::OneResidentPlusInline {
                resident_index,
                resident,
                inline_base,
            } => {
                if index == *resident_index as usize {
                    (&resident.0, resident.1.deref())
                } else {
                    inline_parts(inline_base)
                }
            }
            Self::PairInline(pair) => inline_parts(&pair[index]),
            Self::OneInlinePlus1 {
                inline_index,
                base,
                extra,
            } => {
                if index == *inline_index as usize {
                    inline_parts(base)
                } else {
                    (&extra[0].0, extra[0].1.as_ref())
                }
            }
            Self::OneInlinePlus2 {
                inline_index,
                base,
                extra,
            } => {
                let inline_idx = *inline_index as usize;
                if index == inline_idx {
                    inline_parts(base)
                } else {
                    let extra_idx = index - usize::from(index > inline_idx);
                    (&extra[extra_idx].0, extra[extra_idx].1.as_ref())
                }
            }
            Self::PairInlinePlus1 {
                extra_index,
                pair,
                extra,
            } => {
                let extra_idx = *extra_index as usize;
                if index == extra_idx {
                    (&extra.0, extra.1.as_ref())
                } else {
                    inline_parts(&pair[index - usize::from(index > extra_idx)])
                }
            }
            Self::PairInlinePlus2 {
                extra_indices,
                pair,
                extra,
            } => {
                let i0 = extra_indices[0] as usize;
                let i1 = extra_indices[1] as usize;
                if index == i0 {
                    (&extra[0].0, extra[0].1.as_ref())
                } else if index == i1 {
                    (&extra[1].0, extra[1].1.as_ref())
                } else {
                    let pair_idx = index - usize::from(index > i0) - usize::from(index > i1);
                    inline_parts(&pair[pair_idx])
                }
            }
            Self::OneInlinePlusHeap {
                inline_index,
                base,
                extra,
            } => {
                if index == *inline_index {
                    inline_parts(base)
                } else {
                    let extra_idx = index - usize::from(index > *inline_index);
                    (&extra[extra_idx].0, extra[extra_idx].1.as_ref())
                }
            }
            Self::One(s) => (&s[index].0, s[index].1.as_ref()),
            Self::Two(s) => (&s[index].0, s[index].1.as_ref()),
            Self::Three(s) => (&s[index].0, s[index].1.as_ref()),
            Self::Heap(s) => (&s[index].0, s[index].1.as_ref()),
        }
    }

    fn slot_record_at(storage: &Arc<Self>, index: usize) -> SharedGraphRecord<T> {
        match storage.as_ref() {
            Self::OneInline(..) => inline_record_at(storage),
            Self::OneResident(_, handle) => {
                SharedGraphRecord(SharedGraphRecordInner::Resident(handle.clone()))
            }
            Self::PairResident(pair) => {
                SharedGraphRecord(SharedGraphRecordInner::Resident(pair[index].1.clone()))
            }
            Self::OneResidentPlus1 {
                resident_index,
                resident,
                extra,
            } => {
                if index == *resident_index as usize {
                    SharedGraphRecord(SharedGraphRecordInner::Resident(resident.1.clone()))
                } else {
                    SharedGraphRecord(SharedGraphRecordInner::Shared(Arc::clone(&extra[0].1)))
                }
            }
            Self::OneResidentPlusInline {
                resident_index,
                resident,
                inline_base,
            } => {
                if index == *resident_index as usize {
                    SharedGraphRecord(SharedGraphRecordInner::Resident(resident.1.clone()))
                } else {
                    inline_record_at(inline_base)
                }
            }
            Self::PairInline(pair) => inline_record_at(&pair[index]),
            Self::OneInlinePlus1 {
                inline_index,
                base,
                extra,
            } => {
                if index == *inline_index as usize {
                    inline_record_at(base)
                } else {
                    SharedGraphRecord(SharedGraphRecordInner::Shared(Arc::clone(&extra[0].1)))
                }
            }
            Self::OneInlinePlus2 {
                inline_index,
                base,
                extra,
            } => {
                let inline_idx = *inline_index as usize;
                if index == inline_idx {
                    inline_record_at(base)
                } else {
                    let extra_idx = index - usize::from(index > inline_idx);
                    SharedGraphRecord(SharedGraphRecordInner::Shared(Arc::clone(
                        &extra[extra_idx].1,
                    )))
                }
            }
            Self::PairInlinePlus1 {
                extra_index,
                pair,
                extra,
            } => {
                let extra_idx = *extra_index as usize;
                if index == extra_idx {
                    SharedGraphRecord(SharedGraphRecordInner::Shared(Arc::clone(&extra.1)))
                } else {
                    inline_record_at(&pair[index - usize::from(index > extra_idx)])
                }
            }
            Self::PairInlinePlus2 {
                extra_indices,
                pair,
                extra,
            } => {
                let i0 = extra_indices[0] as usize;
                let i1 = extra_indices[1] as usize;
                if index == i0 {
                    SharedGraphRecord(SharedGraphRecordInner::Shared(Arc::clone(&extra[0].1)))
                } else if index == i1 {
                    SharedGraphRecord(SharedGraphRecordInner::Shared(Arc::clone(&extra[1].1)))
                } else {
                    let pair_idx = index - usize::from(index > i0) - usize::from(index > i1);
                    inline_record_at(&pair[pair_idx])
                }
            }
            Self::OneInlinePlusHeap {
                inline_index,
                base,
                extra,
            } => {
                if index == *inline_index {
                    inline_record_at(base)
                } else {
                    let extra_idx = index - usize::from(index > *inline_index);
                    SharedGraphRecord(SharedGraphRecordInner::Shared(Arc::clone(
                        &extra[extra_idx].1,
                    )))
                }
            }
            other => SharedGraphRecord(SharedGraphRecordInner::Shared(Arc::clone(
                &other.as_slice()[index].1,
            ))),
        }
    }

    #[inline]
    fn as_slice(&self) -> &[Slot<T>] {
        match self {
            Self::OneInline(..)
            | Self::OneResident(..)
            | Self::PairResident(..)
            | Self::OneResidentPlus1 { .. }
            | Self::OneResidentPlusInline { .. }
            | Self::PairInline(..)
            | Self::OneInlinePlus1 { .. }
            | Self::OneInlinePlus2 { .. }
            | Self::PairInlinePlus1 { .. }
            | Self::PairInlinePlus2 { .. }
            | Self::OneInlinePlusHeap { .. } => &[],
            Self::One(s) => s,
            Self::Two(s) => s,
            Self::Three(s) => s,
            Self::Heap(s) => s,
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [Slot<T>] {
        match self {
            Self::OneInline(..)
            | Self::OneResident(..)
            | Self::PairResident(..)
            | Self::OneResidentPlus1 { .. }
            | Self::OneResidentPlusInline { .. }
            | Self::PairInline(..)
            | Self::OneInlinePlus1 { .. }
            | Self::OneInlinePlus2 { .. }
            | Self::PairInlinePlus1 { .. }
            | Self::PairInlinePlus2 { .. }
            | Self::OneInlinePlusHeap { .. } => &mut [],
            Self::One(s) => s,
            Self::Two(s) => s,
            Self::Three(s) => s,
            Self::Heap(s) => s,
        }
    }

    fn position(&self, name: &str) -> Result<usize, usize> {
        let len = self.slot_len();
        if len <= 6 {
            for i in 0..len {
                match self.entry_ref(i).0.as_ref().cmp(name) {
                    std::cmp::Ordering::Equal => return Ok(i),
                    std::cmp::Ordering::Greater => return Err(i),
                    std::cmp::Ordering::Less => {}
                }
            }
            return Err(len);
        }
        let (mut lo, mut hi) = (0usize, len);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.entry_ref(mid).0.as_ref().cmp(name) {
                std::cmp::Ordering::Equal => return Ok(mid),
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
            }
        }
        Err(lo)
    }

    fn promote_to_slots(&self) -> Vec<Slot<T>>
    where
        T: Clone,
    {
        let len = self.slot_len();
        let mut out = Vec::with_capacity(len);
        match self {
            Self::OneInline(key, value) => out.push((Arc::clone(key), Arc::new(value.clone()))),
            Self::OneResident(key, handle) => {
                out.push((Arc::clone(key), Arc::new(handle.deref().clone())))
            }
            Self::PairResident(pair) => {
                for (key, handle) in pair {
                    out.push((Arc::clone(key), Arc::new(handle.deref().clone())));
                }
            }
            Self::OneResidentPlus1 {
                resident_index,
                resident,
                extra,
            } => {
                let resident_slot = (
                    Arc::clone(&resident.0),
                    Arc::new(resident.1.deref().clone()),
                );
                if *resident_index == 0 {
                    out.push(resident_slot);
                    out.push((Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)));
                } else {
                    out.push((Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)));
                    out.push(resident_slot);
                }
            }
            Self::OneResidentPlusInline {
                resident_index,
                resident,
                inline_base,
            } => {
                let resident_slot = (
                    Arc::clone(&resident.0),
                    Arc::new(resident.1.deref().clone()),
                );
                let (ik, iv) = inline_parts(inline_base);
                let inline_slot = (Arc::clone(ik), Arc::new(iv.clone()));
                if *resident_index == 0 {
                    out.push(resident_slot);
                    out.push(inline_slot);
                } else {
                    out.push(inline_slot);
                    out.push(resident_slot);
                }
            }
            Self::PairInline(pair) => {
                for base in pair {
                    let (key, value) = inline_parts(base);
                    out.push((Arc::clone(key), Arc::new(value.clone())));
                }
            }
            Self::OneInlinePlus1 {
                inline_index,
                base,
                extra,
            } => {
                let (key, value) = inline_parts(base);
                let inline_slot = (Arc::clone(key), Arc::new(value.clone()));
                if *inline_index == 0 {
                    out.push(inline_slot);
                    out.push((Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)));
                } else {
                    out.push((Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)));
                    out.push(inline_slot);
                }
            }
            Self::OneInlinePlus2 {
                inline_index,
                base,
                extra,
            } => {
                let (key, value) = inline_parts(base);
                let inline_slot = (Arc::clone(key), Arc::new(value.clone()));
                let inline_idx = *inline_index as usize;
                let mut extra_iter = extra.iter().map(|(k, v)| (Arc::clone(k), Arc::clone(v)));
                for i in 0..3 {
                    if i == inline_idx {
                        out.push(inline_slot.clone());
                    } else {
                        out.push(extra_iter.next().expect("extra slot present"));
                    }
                }
            }
            Self::PairInlinePlus1 {
                extra_index,
                pair,
                extra,
            } => {
                let extra_idx = *extra_index as usize;
                let mut pair_iter = pair.iter().map(|base| {
                    let (k, v) = inline_parts(base);
                    (Arc::clone(k), Arc::new(v.clone()))
                });
                for i in 0..3 {
                    if i == extra_idx {
                        out.push((Arc::clone(&extra.0), Arc::clone(&extra.1)));
                    } else {
                        out.push(pair_iter.next().expect("pair slot present"));
                    }
                }
            }
            Self::PairInlinePlus2 {
                extra_indices,
                pair,
                extra,
            } => {
                let i0 = extra_indices[0] as usize;
                let i1 = extra_indices[1] as usize;
                let mut pair_iter = pair.iter().map(|base| {
                    let (k, v) = inline_parts(base);
                    (Arc::clone(k), Arc::new(v.clone()))
                });
                for i in 0..4 {
                    if i == i0 {
                        out.push((Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)));
                    } else if i == i1 {
                        out.push((Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)));
                    } else {
                        out.push(pair_iter.next().expect("pair slot present"));
                    }
                }
            }
            Self::OneInlinePlusHeap {
                inline_index,
                base,
                extra,
            } => {
                let (key, value) = inline_parts(base);
                let inline_slot = (Arc::clone(key), Arc::new(value.clone()));
                for (k, v) in &extra[..*inline_index] {
                    out.push((Arc::clone(k), Arc::clone(v)));
                }
                out.push(inline_slot);
                for (k, v) in &extra[*inline_index..] {
                    out.push((Arc::clone(k), Arc::clone(v)));
                }
            }
            other => {
                for (k, v) in other.as_slice() {
                    out.push((Arc::clone(k), Arc::clone(v)));
                }
            }
        }
        out
    }
}

/// Operator-local pool that recycles uniquely owned `PairResident` `Arc`
/// allocations across non-retaining pipeline batches (`#2341`).
///
/// Safety relies strictly on `Arc::get_mut` (`strong_count == 1 && weak_count == 0`):
/// Any handle still referenced by a downstream consumer is dropped from the
/// pool instead of being mutated or overwritten. Reclaimed `PairInline` shells
/// are immediately reset to `SlotStorage::Heap(Box::new([]))` so the idle
/// pool retains zero owned node/relationship payload bytes.
pub(crate) struct GraphSlotPairPool<T> {
    slots: Vec<Arc<SlotStorage<T>>>,
    may_have_pairs: bool,
    disabled: bool,
}

impl<T> GraphSlotPairPool<T> {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            slots: Vec::new(),
            may_have_pairs: false,
            disabled: false,
        }
    }

    #[inline]
    fn acquire_pair(
        &mut self,
        first_k: &Arc<str>,
        first_h: &SharedResident<T>,
        second_k: &Arc<str>,
        second_h: &SharedResident<T>,
    ) -> Arc<SlotStorage<T>> {
        if !self.disabled {
            self.may_have_pairs = true;
            while let Some(mut recycled) = self.slots.pop() {
                if let Some(storage) = Arc::get_mut(&mut recycled) {
                    match storage {
                        SlotStorage::PairResident(pair) => {
                            if !Arc::ptr_eq(&pair[0].0, first_k) {
                                pair[0].0 = Arc::clone(first_k);
                            }
                            pair[0].1 = first_h.clone();
                            if !Arc::ptr_eq(&pair[1].0, second_k) {
                                pair[1].0 = Arc::clone(second_k);
                            }
                            pair[1].1 = second_h.clone();
                        }
                        _ => {
                            *storage = SlotStorage::PairResident([
                                (Arc::clone(first_k), first_h.clone()),
                                (Arc::clone(second_k), second_h.clone()),
                            ]);
                        }
                    }
                    return recycled;
                }
            }
        }
        Arc::new(SlotStorage::PairResident([
            (Arc::clone(first_k), first_h.clone()),
            (Arc::clone(second_k), second_h.clone()),
        ]))
    }

    #[inline]
    fn acquire_pair_inline(
        &mut self,
        first: &Arc<SlotStorage<T>>,
        second: &Arc<SlotStorage<T>>,
    ) -> Arc<SlotStorage<T>> {
        if !self.disabled {
            self.may_have_pairs = true;
            while let Some(mut recycled) = self.slots.pop() {
                if let Some(storage) = Arc::get_mut(&mut recycled) {
                    *storage = SlotStorage::PairInline([Arc::clone(first), Arc::clone(second)]);
                    return recycled;
                }
            }
        }
        Arc::new(SlotStorage::PairInline([
            Arc::clone(first),
            Arc::clone(second),
        ]))
    }

    #[inline]
    fn acquire_one_inline_plus1(
        &mut self,
        base: Arc<SlotStorage<T>>,
        other: Slot<T>,
    ) -> Arc<SlotStorage<T>> {
        let inline_index = u8::from(inline_parts(&base).0.as_ref() > other.0.as_ref());
        if !self.disabled {
            self.may_have_pairs = true;
            while let Some(mut recycled) = self.slots.pop() {
                if let Some(storage) = Arc::get_mut(&mut recycled) {
                    *storage = SlotStorage::OneInlinePlus1 {
                        inline_index,
                        base,
                        extra: [other],
                    };
                    return recycled;
                }
            }
        }
        Arc::new(SlotStorage::OneInlinePlus1 {
            inline_index,
            base,
            extra: [other],
        })
    }

    #[inline]
    fn acquire_one_resident_plus1(
        &mut self,
        resident: (Arc<str>, SharedResident<T>),
        other: Slot<T>,
    ) -> Arc<SlotStorage<T>> {
        let resident_index = u8::from(resident.0.as_ref() > other.0.as_ref());
        if !self.disabled {
            self.may_have_pairs = true;
            while let Some(mut recycled) = self.slots.pop() {
                if let Some(storage) = Arc::get_mut(&mut recycled) {
                    *storage = SlotStorage::OneResidentPlus1 {
                        resident_index,
                        resident,
                        extra: [other],
                    };
                    return recycled;
                }
            }
        }
        Arc::new(SlotStorage::OneResidentPlus1 {
            resident_index,
            resident,
            extra: [other],
        })
    }

    #[inline]
    fn acquire_one_resident_plus_inline(
        &mut self,
        resident: (Arc<str>, SharedResident<T>),
        inline_base: Arc<SlotStorage<T>>,
    ) -> Arc<SlotStorage<T>> {
        let resident_index = u8::from(resident.0.as_ref() > inline_parts(&inline_base).0.as_ref());
        if !self.disabled {
            self.may_have_pairs = true;
            while let Some(mut recycled) = self.slots.pop() {
                if let Some(storage) = Arc::get_mut(&mut recycled) {
                    *storage = SlotStorage::OneResidentPlusInline {
                        resident_index,
                        resident,
                        inline_base,
                    };
                    return recycled;
                }
            }
        }
        Arc::new(SlotStorage::OneResidentPlusInline {
            resident_index,
            resident,
            inline_base,
        })
    }

    pub(crate) fn track_batch<'a>(
        &mut self,
        slots: impl Iterator<Item = &'a GraphSlots<T>>,
    ) -> Option<usize>
    where
        T: 'a,
    {
        if self.disabled || !self.may_have_pairs {
            self.may_have_pairs = false;
            return None;
        }
        self.may_have_pairs = false;
        let pending_start = self.slots.len();
        for slot in slots {
            if let Some(arc) = slot.slots.as_ref()
                && matches!(
                    arc.as_ref(),
                    SlotStorage::PairResident(_)
                        | SlotStorage::PairInline(_)
                        | SlotStorage::OneInlinePlus1 { .. }
                        | SlotStorage::OneResidentPlus1 { .. }
                        | SlotStorage::OneResidentPlusInline { .. }
                )
            {
                self.slots.push(Arc::clone(arc));
            }
        }
        (self.slots.len() > pending_start).then_some(pending_start)
    }

    pub(crate) fn reclaim_batch(&mut self, pending_start: usize) {
        let pushed = self.slots.len().saturating_sub(pending_start);
        let mut reclaimed = 0usize;
        let mut idx = self.slots.len();
        while idx > pending_start {
            idx -= 1;
            if let Some(storage) = Arc::get_mut(&mut self.slots[idx]) {
                // Immediately drop owned slot payloads so the idle pool holds
                // only the 96 B Arc shell with zero retained heap data.
                if matches!(
                    storage,
                    SlotStorage::PairInline(_)
                        | SlotStorage::OneInlinePlus1 { .. }
                        | SlotStorage::OneResidentPlus1 { .. }
                        | SlotStorage::OneResidentPlusInline { .. }
                ) {
                    *storage = SlotStorage::Heap(Box::new([]));
                }
                reclaimed += 1;
            } else {
                self.slots.swap_remove(idx);
            }
        }
        if pushed > 0 && reclaimed == 0 {
            // Downstream retained every pair in this batch; stop pooling and
            // free the side vector so retaining queries pay no further churn.
            self.disabled = true;
            self.slots = Vec::new();
        }
    }

    #[inline]
    pub(crate) fn clear(&mut self) {
        self.may_have_pairs = false;
        self.slots.clear();
    }

    #[cfg(test)]
    pub(crate) fn pooled_len(&self) -> usize {
        self.slots.len()
    }

    #[cfg(test)]
    pub(crate) fn is_disabled(&self) -> bool {
        self.disabled
    }
}

#[derive(Debug, Clone)]
pub struct GraphSlots<T> {
    slots: Option<Arc<SlotStorage<T>>>,
}

// Keep GraphSlots a thin pointer so Binding does not grow (hawdb#2822 R1).
const _: () = assert!(std::mem::size_of::<GraphSlots<()>>() == std::mem::size_of::<usize>());

const fn max_usize(left: usize, right: usize) -> usize {
    if left > right {
        left
    } else {
        right
    }
}

const fn flat_slot_storage_retained_bytes<T>(entries: usize, heap_slots: usize) -> usize {
    let word = std::mem::size_of::<usize>();
    let outer_arc = std::mem::size_of::<SlotStorage<T>>() + 2 * word;
    outer_arc + heap_slots * std::mem::size_of::<Slot<T>>() + entries * (5 * word)
}

const fn nested_inline_slot_storage_retained_bytes<T>(
    entries: usize,
    nested_inline: usize,
    heap_slots: usize,
) -> usize {
    let word = std::mem::size_of::<usize>();
    let outer_arc = std::mem::size_of::<SlotStorage<T>>() + 2 * word;
    let key_overhead = 3 * word;
    let plain_record_overhead = 2 * word;
    let inline_extra =
        std::mem::size_of::<SlotStorage<T>>().saturating_sub(std::mem::size_of::<T>());
    let nested_inline_record_overhead = 2 * word + inline_extra;
    let plain = entries - nested_inline;
    outer_arc
        + heap_slots * std::mem::size_of::<Slot<T>>()
        + entries * key_overhead
        + nested_inline * nested_inline_record_overhead
        + plain * plain_record_overhead
}

const fn resident_slot_storage_retained_bytes<T>(
    resident_entries: usize,
    plain_entries: usize,
) -> usize {
    let word = std::mem::size_of::<usize>();
    let outer_arc = std::mem::size_of::<SlotStorage<T>>() + 2 * word;
    let key_overhead = 3 * word;
    let plain_record_overhead = 2 * word;
    // Resident handles (`OneResident`, `PairResident`, `OneResidentPlus1`) are
    // stored directly inside the outer `SlotStorage<T>` without nesting another
    // `Arc<SlotStorage<T>>`: retain the outer `ArcInner<SlotStorage<T>>`, each
    // `Arc<str>` key header/rounding, each backing `ArcInner<CowData<T>>`
    // overhead beyond `size_of::<T>()`, and any plain `ArcInner<T>` headers.
    outer_arc
        + (resident_entries + plain_entries) * key_overhead
        + resident_entries * MAX_SHARED_NODE_BACKING_OVERHEAD_BYTES
        + plain_entries * plain_record_overhead
}

pub(crate) const fn slot_storage_retained_upper_bound<T>(entries: usize) -> usize {
    match entries {
        0 => 0,
        // `One`, `OneInline`, `OneResident`.
        1 => max_usize(
            flat_slot_storage_retained_bytes::<T>(1, 0),
            resident_slot_storage_retained_bytes::<T>(1, 0),
        ),
        // `Two`, `OneInlinePlus1`, `PairInline`, `PairResident`, `OneResidentPlus1`.
        2 => max_usize(
            flat_slot_storage_retained_bytes::<T>(2, 0),
            max_usize(
                max_usize(
                    nested_inline_slot_storage_retained_bytes::<T>(2, 1, 0),
                    nested_inline_slot_storage_retained_bytes::<T>(2, 2, 0),
                ),
                max_usize(
                    resident_slot_storage_retained_bytes::<T>(2, 0),
                    resident_slot_storage_retained_bytes::<T>(1, 1),
                ),
            ),
        ),
        // `Three`, `OneInlinePlus2`, `PairInlinePlus1` (resident handles never nest).
        3 => max_usize(
            flat_slot_storage_retained_bytes::<T>(3, 0),
            max_usize(
                nested_inline_slot_storage_retained_bytes::<T>(3, 1, 0),
                nested_inline_slot_storage_retained_bytes::<T>(3, 2, 0),
            ),
        ),
        // `Heap(4)`, `PairInlinePlus2`, `OneInlinePlusHeap(1 + 3)`.
        4 => max_usize(
            flat_slot_storage_retained_bytes::<T>(4, 4),
            max_usize(
                nested_inline_slot_storage_retained_bytes::<T>(4, 2, 0),
                nested_inline_slot_storage_retained_bytes::<T>(4, 1, 3),
            ),
        ),
        // `Heap(n)` vs `OneInlinePlusHeap(1 + (n - 1))`.
        n => max_usize(
            flat_slot_storage_retained_bytes::<T>(n, n),
            nested_inline_slot_storage_retained_bytes::<T>(n, 1, n - 1),
        ),
    }
}

// Keep inline single-slot storage zero-bloat vs Three([Slot<T>; 3]) on 64-bit
// targets and strictly within retained `graph_slot_memory_bytes` accounting on
// every target architecture (including 32-bit wasm32) (#2341).
#[cfg(target_pointer_width = "64")]
const _: () = assert!(
    std::mem::size_of::<SlotStorage<hawdb_storage_contracts::NodeRecord>>() == 80
        && std::mem::size_of::<SlotStorage<hawdb_storage_contracts::RelRecord>>() == 80
);
const _: () = {
    let mut entries = 1;
    while entries <= 8 {
        assert!(
            slot_storage_retained_upper_bound::<hawdb_storage_contracts::NodeRecord>(entries)
                <= crate::binding::graph_slot_memory_bytes(entries)
        );
        assert!(
            slot_storage_retained_upper_bound::<hawdb_storage_contracts::RelRecord>(entries)
                <= crate::binding::graph_slot_memory_bytes(entries)
        );
        entries += 1;
    }
};

struct ReplaceSlotIter<'a, T> {
    entries: &'a [Slot<T>],
    index: usize,
    target: usize,
    replacing: bool,
    emitted_new: bool,
    new_slot: Option<Slot<T>>,
}

impl<'a, T> Iterator for ReplaceSlotIter<'a, T> {
    type Item = Slot<T>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.replacing {
            if self.index >= self.entries.len() {
                return None;
            }
            let current = self.index;
            self.index += 1;
            if current == self.target {
                return self.new_slot.take();
            }
            let (k, v) = &self.entries[current];
            return Some((Arc::clone(k), Arc::clone(v)));
        }
        if !self.emitted_new && self.index == self.target {
            self.emitted_new = true;
            return self.new_slot.take();
        }
        if self.index >= self.entries.len() {
            return None;
        }
        let (k, v) = &self.entries[self.index];
        self.index += 1;
        Some((Arc::clone(k), Arc::clone(v)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining =
            self.entries.len() - self.index + usize::from(!self.replacing && !self.emitted_new);
        (remaining, Some(remaining))
    }
}

impl<T> ExactSizeIterator for ReplaceSlotIter<'_, T> {}

struct RemoveSlotIter<'a, T> {
    entries: &'a [Slot<T>],
    index: usize,
    skip: usize,
}

impl<'a, T> Iterator for RemoveSlotIter<'a, T> {
    type Item = Slot<T>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.index == self.skip {
            self.index += 1;
        }
        if self.index >= self.entries.len() {
            return None;
        }
        let (k, v) = &self.entries[self.index];
        self.index += 1;
        Some((Arc::clone(k), Arc::clone(v)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.entries.len() - self.index - usize::from(self.index <= self.skip);
        (remaining, Some(remaining))
    }
}

impl<T> ExactSizeIterator for RemoveSlotIter<'_, T> {}

/// Builds an `Arc<SlotStorage<T>>` as a thin pointer in a single allocation
/// with zero `unsafe` for up to 3 slots (covering typical Cypher fanouts) and
/// exact-sized `Box<[Slot<T>]>` for larger slot sets.
fn collect_slot_storage<T>(
    mut iter: impl ExactSizeIterator<Item = Slot<T>>,
) -> Option<Arc<SlotStorage<T>>> {
    match iter.len() {
        0 => None,
        1 => Some(Arc::new(SlotStorage::One([iter.next().unwrap()]))),
        2 => Some(Arc::new(SlotStorage::Two([
            iter.next().unwrap(),
            iter.next().unwrap(),
        ]))),
        3 => Some(Arc::new(SlotStorage::Three([
            iter.next().unwrap(),
            iter.next().unwrap(),
            iter.next().unwrap(),
        ]))),
        len => {
            let mut out = Vec::with_capacity(len);
            out.extend(iter);
            Some(Arc::new(SlotStorage::Heap(out.into_boxed_slice())))
        }
    }
}

fn build_slot_slice<T>(
    entries: &[Slot<T>],
    position: Result<usize, usize>,
    new_slot: Slot<T>,
) -> Arc<SlotStorage<T>> {
    let (target, replacing) = match position {
        Ok(i) => (i, true),
        Err(i) => (i, false),
    };
    collect_slot_storage(ReplaceSlotIter {
        entries,
        index: 0,
        target,
        replacing,
        emitted_new: false,
        new_slot: Some(new_slot),
    })
    .expect("inserting or replacing a slot yields at least one slot")
}

impl<T: PartialEq> PartialEq for GraphSlots<T> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}
impl<T: Eq> Eq for GraphSlots<T> {}

impl<T> Default for GraphSlots<T> {
    fn default() -> Self {
        Self { slots: None }
    }
}

impl<T> GraphSlots<T> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build one graph slot without staging an intermediate `BTreeMap`.
    ///
    /// Scans and mutation preflight bind exactly one record per row; the
    /// conversion path allocated a map node solely to discard it immediately.
    pub fn singleton(name: &str, value: T) -> Self {
        Self::singleton_shared(Arc::from(name), value)
    }

    /// Build one graph slot reusing a caller-owned `Arc<str>` variable key
    /// in a single `Arc<SlotStorage::OneInline>` allocation (#2341).
    ///
    /// Subsequent fanouts and joins keep the `OneInline` base inside
    /// `PairInline` / `OneInlinePlus1` / `OneInlinePlus2` so `T` is neither
    /// wrapped in a second `Arc<T>` nor cloned across fanout rows.
    pub(crate) fn singleton_shared(name: Arc<str>, value: T) -> Self {
        Self {
            slots: Some(Arc::new(SlotStorage::OneInline(name, value))),
        }
    }

    /// Build one graph slot backed by an immutable external snapshot handle
    /// without cloning `T` or allocating an extra `Arc<T>` (#2341).
    pub(crate) fn singleton_resident(
        name: Arc<str>,
        handle: Arc<dyn SharedRecordBacking<T>>,
    ) -> Self {
        Self {
            slots: Some(Arc::new(SlotStorage::OneResident(
                name,
                SharedResident(handle),
            ))),
        }
    }

    fn entries(&self) -> &[Slot<T>] {
        self.slots.as_deref().map_or(&[], SlotStorage::as_slice)
    }

    fn position(&self, name: &str) -> Result<usize, usize> {
        match self.slots.as_deref() {
            Some(storage) => storage.position(name),
            None => Err(0),
        }
    }

    pub fn len(&self) -> usize {
        self.slots.as_deref().map_or(0, SlotStorage::slot_len)
    }
    pub fn is_empty(&self) -> bool {
        self.slots.is_none()
    }
    pub fn contains_key(&self, name: &str) -> bool {
        self.position(name).is_ok()
    }
    pub fn get(&self, name: &str) -> Option<&T> {
        let storage = self.slots.as_deref()?;
        let index = storage.position(name).ok()?;
        Some(storage.entry_ref(index).1)
    }
    pub fn iter(&self) -> GraphSlotIter<'_, T> {
        GraphSlotIter {
            storage: self.slots.as_deref(),
            index: 0,
            len: self.len(),
        }
    }
    /// Yields cloned `Arc<str>` slot keys alongside entity references so
    /// callers can retain keys without allocating a `String` (#2341).
    pub(crate) fn iter_arc(&self) -> GraphSlotArcIter<'_, T> {
        GraphSlotArcIter {
            storage: self.slots.as_deref(),
            index: 0,
            len: self.len(),
        }
    }
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.iter().map(|(name, _)| name)
    }
    pub fn values(&self) -> impl Iterator<Item = &T> {
        self.iter().map(|(_, value)| value)
    }
    /// Returns a zero-clone shared record handle for `name`, preserving
    /// `OneInline` backing without allocating a separate `Arc<T>`.
    pub(crate) fn get_shared_record(&self, name: &str) -> Option<SharedGraphRecord<T>> {
        let storage = self.slots.as_ref()?;
        let index = storage.position(name).ok()?;
        Some(SlotStorage::slot_record_at(storage, index))
    }
    /// The shared record bound to `name`, for a holder that outlives the row.
    /// Returns `None` for inline-backed slots without an inner `Arc<T>`.
    #[cfg(test)]
    pub(crate) fn get_shared(&self, name: &str) -> Option<&Arc<T>> {
        let storage = self.slots.as_deref()?;
        if storage.is_inline_backed() {
            return None;
        }
        self.position(name).ok().map(|i| &self.entries()[i].1)
    }
    pub fn clear(&mut self) {
        self.slots = None;
    }
}

impl<T: Clone> GraphSlots<T> {
    /// Returns a cloned `Arc<T>` for `name`, promoting an inline-backed
    /// value only when a holder requires an independent `Arc<T>`.
    #[cfg(test)]
    pub(crate) fn get_shared_cloned(&self, name: &str) -> Option<Arc<T>> {
        self.get_shared_record(name)
            .map(SharedGraphRecord::into_arc)
    }

    fn clone_slice_arc(entries: &[Slot<T>]) -> Arc<SlotStorage<T>> {
        collect_slot_storage(entries.iter().map(|(k, v)| (Arc::clone(k), Arc::clone(v))))
            .expect("cloning a non-empty slot slice yields at least one slot")
    }

    fn update_with_slot(
        current: Option<&Arc<SlotStorage<T>>>,
        name: &str,
        key_cache: Option<&mut Option<Arc<str>>>,
        value: Arc<T>,
    ) -> Arc<SlotStorage<T>> {
        Self::update_with_slot_pooled(current, name, key_cache, value, None)
    }

    fn update_with_slot_pooled(
        current: Option<&Arc<SlotStorage<T>>>,
        name: &str,
        key_cache: Option<&mut Option<Arc<str>>>,
        value: Arc<T>,
        pool: Option<&mut GraphSlotPairPool<T>>,
    ) -> Arc<SlotStorage<T>> {
        let Some(storage) = current else {
            let key = match key_cache {
                Some(cache) => Arc::clone(cache.get_or_insert_with(|| Arc::from(name))),
                None => Arc::from(name),
            };
            return Arc::new(SlotStorage::One([(key, value)]));
        };
        let position = storage.position(name);
        let key_for_insert = |cache: Option<&mut Option<Arc<str>>>| match cache {
            Some(c) => Arc::clone(c.get_or_insert_with(|| Arc::from(name))),
            None => Arc::from(name),
        };
        match storage.as_ref() {
            SlotStorage::OneInline(existing_key, _) => match position {
                Ok(_) => Arc::new(SlotStorage::One([(Arc::clone(existing_key), value)])),
                Err(_) => {
                    let other = (key_for_insert(key_cache), value);
                    match pool {
                        Some(pool) => pool.acquire_one_inline_plus1(Arc::clone(storage), other),
                        None => make_one_inline_plus1(Arc::clone(storage), other),
                    }
                }
            },
            SlotStorage::OneResident(existing_key, existing_handle) => match position {
                Ok(_) => Arc::new(SlotStorage::One([(Arc::clone(existing_key), value)])),
                Err(_) => {
                    let resident = (Arc::clone(existing_key), existing_handle.clone());
                    let other = (key_for_insert(key_cache), value);
                    match pool {
                        Some(pool) => pool.acquire_one_resident_plus1(resident, other),
                        None => make_one_resident_plus1(resident, other),
                    }
                }
            },
            SlotStorage::PairResident([left, right]) => match position {
                Ok(0) => {
                    let resident = (Arc::clone(&right.0), right.1.clone());
                    let other = (Arc::clone(&left.0), value);
                    match pool {
                        Some(pool) => pool.acquire_one_resident_plus1(resident, other),
                        None => make_one_resident_plus1(resident, other),
                    }
                }
                Ok(1) => {
                    let resident = (Arc::clone(&left.0), left.1.clone());
                    let other = (Arc::clone(&right.0), value);
                    match pool {
                        Some(pool) => pool.acquire_one_resident_plus1(resident, other),
                        None => make_one_resident_plus1(resident, other),
                    }
                }
                Err(idx) => {
                    let promoted = storage.promote_to_slots();
                    build_slot_slice(&promoted, Err(idx), (key_for_insert(key_cache), value))
                }
                Ok(_) => unreachable!("PairResident has length 2"),
            },
            SlotStorage::OneResidentPlus1 {
                resident_index,
                resident,
                extra,
            } => {
                let resident_idx = *resident_index as usize;
                match position {
                    Ok(i) if i == resident_idx => {
                        Arc::new(SlotStorage::Two(if resident_idx == 0 {
                            [
                                (Arc::clone(&resident.0), value),
                                (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                            ]
                        } else {
                            [
                                (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                                (Arc::clone(&resident.0), value),
                            ]
                        }))
                    }
                    Ok(_) => Arc::new(SlotStorage::OneResidentPlus1 {
                        resident_index: *resident_index,
                        resident: (Arc::clone(&resident.0), resident.1.clone()),
                        extra: [(Arc::clone(&extra[0].0), value)],
                    }),
                    Err(idx) => {
                        let promoted = storage.promote_to_slots();
                        build_slot_slice(&promoted, Err(idx), (key_for_insert(key_cache), value))
                    }
                }
            }
            SlotStorage::OneResidentPlusInline {
                resident_index,
                resident,
                inline_base,
            } => {
                let resident_idx = *resident_index as usize;
                match position {
                    Ok(i) if i == resident_idx => make_one_inline_plus1(
                        Arc::clone(inline_base),
                        (Arc::clone(&resident.0), value),
                    ),
                    Ok(_) => make_one_resident_plus1(
                        (Arc::clone(&resident.0), resident.1.clone()),
                        (Arc::clone(inline_parts(inline_base).0), value),
                    ),
                    Err(idx) => {
                        let promoted = storage.promote_to_slots();
                        build_slot_slice(&promoted, Err(idx), (key_for_insert(key_cache), value))
                    }
                }
            }
            SlotStorage::PairInline([left, right]) => match position {
                Ok(0) => make_one_inline_plus1(
                    Arc::clone(right),
                    (Arc::clone(inline_parts(left).0), value),
                ),
                Ok(1) => make_one_inline_plus1(
                    Arc::clone(left),
                    (Arc::clone(inline_parts(right).0), value),
                ),
                _ => make_pair_inline_plus1(
                    [Arc::clone(left), Arc::clone(right)],
                    (key_for_insert(key_cache), value),
                ),
            },
            SlotStorage::OneInlinePlus1 {
                inline_index,
                base,
                extra,
            } => {
                let inline_idx = *inline_index as usize;
                match position {
                    Ok(i) if i == inline_idx => Arc::new(SlotStorage::Two(if inline_idx == 0 {
                        [
                            (Arc::clone(inline_parts(base).0), value),
                            (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                        ]
                    } else {
                        [
                            (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                            (Arc::clone(inline_parts(base).0), value),
                        ]
                    })),
                    Ok(_) => Arc::new(SlotStorage::OneInlinePlus1 {
                        inline_index: *inline_index,
                        base: Arc::clone(base),
                        extra: [(Arc::clone(&extra[0].0), value)],
                    }),
                    Err(_) => make_one_inline_plus2(
                        Arc::clone(base),
                        (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                        (key_for_insert(key_cache), value),
                    ),
                }
            }
            SlotStorage::OneInlinePlus2 {
                inline_index,
                base,
                extra,
            } => {
                let inline_idx = *inline_index as usize;
                match position {
                    Ok(i) if i == inline_idx => {
                        let inline_slot = (Arc::clone(inline_parts(base).0), value);
                        let e0 = (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1));
                        let e1 = (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1));
                        let arr = match inline_idx {
                            0 => [inline_slot, e0, e1],
                            1 => [e0, inline_slot, e1],
                            _ => [e0, e1, inline_slot],
                        };
                        Arc::new(SlotStorage::Three(arr))
                    }
                    Ok(i) => {
                        let extra_idx = i - usize::from(i > inline_idx);
                        let mut next_extra = [
                            (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                            (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                        ];
                        next_extra[extra_idx].1 = value;
                        Arc::new(SlotStorage::OneInlinePlus2 {
                            inline_index: *inline_index,
                            base: Arc::clone(base),
                            extra: next_extra,
                        })
                    }
                    Err(_) => {
                        let new_slot = (key_for_insert(key_cache), value);
                        let mut next_extra = Vec::with_capacity(3);
                        let extra_pos = extra
                            .iter()
                            .position(|(k, _)| k.as_ref() > new_slot.0.as_ref())
                            .unwrap_or(extra.len());
                        for (k, v) in &extra[..extra_pos] {
                            next_extra.push((Arc::clone(k), Arc::clone(v)));
                        }
                        next_extra.push(new_slot);
                        for (k, v) in &extra[extra_pos..] {
                            next_extra.push((Arc::clone(k), Arc::clone(v)));
                        }
                        make_one_inline_plus_heap(Arc::clone(base), next_extra)
                    }
                }
            }
            SlotStorage::PairInlinePlus1 {
                extra_index,
                pair,
                extra,
            } => {
                let extra_idx = *extra_index as usize;
                match position {
                    Ok(i) if i == extra_idx => Arc::new(SlotStorage::PairInlinePlus1 {
                        extra_index: *extra_index,
                        pair: [Arc::clone(&pair[0]), Arc::clone(&pair[1])],
                        extra: (Arc::clone(&extra.0), value),
                    }),
                    Ok(i) => {
                        let pair_idx = i - usize::from(i > extra_idx);
                        let kept_base = Arc::clone(&pair[1 - pair_idx]);
                        let replaced_key = Arc::clone(inline_parts(&pair[pair_idx]).0);
                        make_one_inline_plus2(
                            kept_base,
                            (replaced_key, value),
                            (Arc::clone(&extra.0), Arc::clone(&extra.1)),
                        )
                    }
                    Err(_) => {
                        let promoted = storage.promote_to_slots();
                        build_slot_slice(&promoted, position, (key_for_insert(key_cache), value))
                    }
                }
            }
            SlotStorage::PairInlinePlus2 {
                extra_indices,
                pair,
                extra,
            } => {
                let i0 = extra_indices[0] as usize;
                let i1 = extra_indices[1] as usize;
                match position {
                    Ok(i) if i == i0 => Arc::new(SlotStorage::PairInlinePlus2 {
                        extra_indices: *extra_indices,
                        pair: [Arc::clone(&pair[0]), Arc::clone(&pair[1])],
                        extra: [
                            (Arc::clone(&extra[0].0), value),
                            (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                        ],
                    }),
                    Ok(i) if i == i1 => Arc::new(SlotStorage::PairInlinePlus2 {
                        extra_indices: *extra_indices,
                        pair: [Arc::clone(&pair[0]), Arc::clone(&pair[1])],
                        extra: [
                            (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                            (Arc::clone(&extra[1].0), value),
                        ],
                    }),
                    Ok(i) => {
                        let pair_idx = i - usize::from(i > i0) - usize::from(i > i1);
                        let kept_base = Arc::clone(&pair[1 - pair_idx]);
                        let replaced_key = Arc::clone(inline_parts(&pair[pair_idx]).0);
                        let mut next_extra = vec![
                            (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                            (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                        ];
                        let pos = next_extra
                            .iter()
                            .position(|(k, _)| k.as_ref() > replaced_key.as_ref())
                            .unwrap_or(next_extra.len());
                        next_extra.insert(pos, (replaced_key, value));
                        make_one_inline_plus_heap(kept_base, next_extra)
                    }
                    Err(_) => {
                        let promoted = storage.promote_to_slots();
                        build_slot_slice(&promoted, position, (key_for_insert(key_cache), value))
                    }
                }
            }
            SlotStorage::OneInlinePlusHeap {
                inline_index,
                base,
                extra,
            } => match position {
                Ok(i) if i == *inline_index => {
                    let inline_slot = (Arc::clone(inline_parts(base).0), value);
                    let mut slots = Vec::with_capacity(extra.len() + 1);
                    for (k, v) in &extra[..*inline_index] {
                        slots.push((Arc::clone(k), Arc::clone(v)));
                    }
                    slots.push(inline_slot);
                    for (k, v) in &extra[*inline_index..] {
                        slots.push((Arc::clone(k), Arc::clone(v)));
                    }
                    Arc::new(SlotStorage::Heap(slots.into_boxed_slice()))
                }
                Ok(i) => {
                    let extra_idx = i - usize::from(i > *inline_index);
                    let mut next_extra = Vec::with_capacity(extra.len());
                    for (idx, (k, v)) in extra.iter().enumerate() {
                        next_extra.push((
                            Arc::clone(k),
                            if idx == extra_idx {
                                Arc::clone(&value)
                            } else {
                                Arc::clone(v)
                            },
                        ));
                    }
                    Arc::new(SlotStorage::OneInlinePlusHeap {
                        inline_index: *inline_index,
                        base: Arc::clone(base),
                        extra: next_extra.into_boxed_slice(),
                    })
                }
                Err(_) => {
                    let new_slot = (key_for_insert(key_cache), value);
                    let extra_pos = extra
                        .iter()
                        .position(|(k, _)| k.as_ref() > new_slot.0.as_ref())
                        .unwrap_or(extra.len());
                    let mut next_extra = Vec::with_capacity(extra.len() + 1);
                    for (k, v) in &extra[..extra_pos] {
                        next_extra.push((Arc::clone(k), Arc::clone(v)));
                    }
                    next_extra.push(new_slot);
                    for (k, v) in &extra[extra_pos..] {
                        next_extra.push((Arc::clone(k), Arc::clone(v)));
                    }
                    make_one_inline_plus_heap(Arc::clone(base), next_extra)
                }
            },
            other => {
                let entries = other.as_slice();
                let key = match position {
                    Ok(i) => Arc::clone(&entries[i].0),
                    Err(_) => key_for_insert(key_cache),
                };
                build_slot_slice(entries, position, (key, value))
            }
        }
    }

    /// Returns a new slot set with `name` bound to `value` in a single slice
    /// allocation, reusing the existing `Arc<str>` key on replace and avoiding
    /// intermediate `String`, `without()`, or `Vec` growth allocations.
    pub(crate) fn with_replaced_shared(
        &self,
        name: &str,
        key_cache: Option<&mut Option<Arc<str>>>,
        value: T,
    ) -> Self {
        self.with_replaced_shared_arc(name, key_cache, Arc::new(value))
    }

    pub(crate) fn with_replaced_shared_pooled(
        &self,
        name: &str,
        key_cache: Option<&mut Option<Arc<str>>>,
        value: T,
        pool: &mut GraphSlotPairPool<T>,
    ) -> Self {
        self.with_replaced_shared_arc_pooled(name, key_cache, Arc::new(value), pool)
    }

    pub(crate) fn with_replaced_shared_arc_pooled(
        &self,
        name: &str,
        key_cache: Option<&mut Option<Arc<str>>>,
        value: Arc<T>,
        pool: &mut GraphSlotPairPool<T>,
    ) -> Self {
        Self {
            slots: Some(Self::update_with_slot_pooled(
                self.slots.as_ref(),
                name,
                key_cache,
                value,
                Some(pool),
            )),
        }
    }

    /// Like [`Self::with_replaced_shared`], reusing an already-allocated `Arc<T>`
    /// so repeated target hits avoid allocating a fresh `ArcInner<T>`.
    pub(crate) fn with_replaced_shared_arc(
        &self,
        name: &str,
        key_cache: Option<&mut Option<Arc<str>>>,
        value: Arc<T>,
    ) -> Self {
        Self {
            slots: Some(Self::update_with_slot(
                self.slots.as_ref(),
                name,
                key_cache,
                value,
            )),
        }
    }

    pub fn insert(&mut self, name: String, value: T) -> Option<T> {
        let position = self.position(&name);
        match position {
            Ok(i) => {
                if let Some(SlotStorage::OneResident(key, existing)) = self.slots.as_deref() {
                    let previous = existing.deref().clone();
                    let key = Arc::clone(key);
                    self.slots = Some(Arc::new(SlotStorage::OneInline(key, value)));
                    return Some(previous);
                }
                if matches!(self.slots.as_deref(), Some(SlotStorage::OneInline(..))) {
                    if let Some(SlotStorage::OneInline(_, existing)) =
                        self.slots.as_mut().and_then(Arc::get_mut)
                    {
                        return Some(std::mem::replace(existing, value));
                    }
                    let Some(SlotStorage::OneInline(key, existing)) = self.slots.as_deref() else {
                        unreachable!("matched OneInline");
                    };
                    let previous = existing.clone();
                    let key = Arc::clone(key);
                    self.slots = Some(Arc::new(SlotStorage::OneInline(key, value)));
                    return Some(previous);
                }
                if let Some(storage) = self.slots.as_ref()
                    && storage.is_inline_backed()
                {
                    let previous = storage.entry_ref(i).1.clone();
                    self.slots = Some(Self::update_with_slot(
                        self.slots.as_ref(),
                        &name,
                        None,
                        Arc::new(value),
                    ));
                    return Some(previous);
                }
                if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
                    return Some(Arc::unwrap_or_clone(std::mem::replace(
                        &mut unique.as_mut_slice()[i].1,
                        Arc::new(value),
                    )));
                }
                let entries = self.entries();
                let previous = Arc::clone(&entries[i].1);
                let key = Arc::clone(&entries[i].0);
                self.slots = Some(build_slot_slice(entries, Ok(i), (key, Arc::new(value))));
                Some(Arc::unwrap_or_clone(previous))
            }
            Err(_) => {
                self.slots = Some(Self::update_with_slot(
                    self.slots.as_ref(),
                    &name,
                    None,
                    Arc::new(value),
                ));
                None
            }
        }
    }
    pub fn remove(&mut self, name: &str) -> Option<T> {
        if let Some(SlotStorage::OneResident(key, handle)) = self.slots.as_deref() {
            if key.as_ref() != name {
                return None;
            }
            let previous = handle.deref().clone();
            self.slots = None;
            return Some(previous);
        }
        if let Some(SlotStorage::OneInline(key, _)) = self.slots.as_deref() {
            if key.as_ref() != name {
                return None;
            }
            let storage = self.slots.take()?;
            return match Arc::try_unwrap(storage) {
                Ok(SlotStorage::OneInline(_, value)) => Some(value),
                Ok(_) => unreachable!("matched OneInline"),
                Err(shared) => match shared.as_ref() {
                    SlotStorage::OneInline(_, value) => Some(value.clone()),
                    _ => unreachable!("matched OneInline"),
                },
            };
        }
        self.remove_shared_record(name)
            .map(|record| match record.try_unwrap() {
                Ok(value) => value,
                Err(shared) => shared.deref().clone(),
            })
    }
    /// Release a temporary binding without materializing a shared record.
    pub(crate) fn discard(&mut self, name: &str) {
        if let Some(SlotStorage::OneInline(key, _) | SlotStorage::OneResident(key, _)) =
            self.slots.as_deref()
        {
            if key.as_ref() == name {
                self.slots = None;
            }
            return;
        }
        drop(self.remove_shared_record(name));
    }
    /// Removes `name` and returns its shared record without bumping the inner
    /// `Arc` count or cloning `T` when backed by `OneInline`.
    pub(crate) fn take_shared_record(&mut self, name: &str) -> Option<SharedGraphRecord<T>> {
        self.remove_shared_record(name)
    }
    fn remove_shared_record(&mut self, name: &str) -> Option<SharedGraphRecord<T>> {
        let storage = self.slots.as_ref()?;
        let i = storage.position(name).ok()?;
        let removed = SlotStorage::slot_record_at(storage, i);
        let next = match storage.as_ref() {
            SlotStorage::OneInline(..) | SlotStorage::OneResident(..) | SlotStorage::One(_) => None,
            SlotStorage::PairResident(pair) => Some(Arc::new(SlotStorage::OneResident(
                Arc::clone(&pair[1 - i].0),
                pair[1 - i].1.clone(),
            ))),
            SlotStorage::OneResidentPlus1 {
                resident_index,
                resident,
                extra,
            } => {
                if i == *resident_index as usize {
                    Some(Arc::new(SlotStorage::One([(
                        Arc::clone(&extra[0].0),
                        Arc::clone(&extra[0].1),
                    )])))
                } else {
                    Some(Arc::new(SlotStorage::OneResident(
                        Arc::clone(&resident.0),
                        resident.1.clone(),
                    )))
                }
            }
            SlotStorage::OneResidentPlusInline {
                resident_index,
                resident,
                inline_base,
            } => {
                if i == *resident_index as usize {
                    Some(Arc::clone(inline_base))
                } else {
                    Some(Arc::new(SlotStorage::OneResident(
                        Arc::clone(&resident.0),
                        resident.1.clone(),
                    )))
                }
            }
            SlotStorage::PairInline(pair) => Some(Arc::clone(&pair[1 - i])),
            SlotStorage::OneInlinePlus1 {
                inline_index,
                base,
                extra,
            } => {
                if i == *inline_index as usize {
                    Some(Arc::new(SlotStorage::One([(
                        Arc::clone(&extra[0].0),
                        Arc::clone(&extra[0].1),
                    )])))
                } else {
                    Some(Arc::clone(base))
                }
            }
            SlotStorage::OneInlinePlus2 {
                inline_index,
                base,
                extra,
            } => {
                let inline_idx = *inline_index as usize;
                if i == inline_idx {
                    Some(Arc::new(SlotStorage::Two([
                        (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                        (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                    ])))
                } else {
                    let remaining = if i == 0 || (i == 1 && inline_idx == 0) {
                        &extra[1]
                    } else {
                        &extra[0]
                    };
                    Some(make_one_inline_plus1(
                        Arc::clone(base),
                        (Arc::clone(&remaining.0), Arc::clone(&remaining.1)),
                    ))
                }
            }
            SlotStorage::PairInlinePlus1 {
                extra_index,
                pair,
                extra,
            } => {
                let extra_idx = *extra_index as usize;
                if i == extra_idx {
                    Some(Arc::new(SlotStorage::PairInline([
                        Arc::clone(&pair[0]),
                        Arc::clone(&pair[1]),
                    ])))
                } else {
                    let pair_idx = i - usize::from(i > extra_idx);
                    Some(make_one_inline_plus1(
                        Arc::clone(&pair[1 - pair_idx]),
                        (Arc::clone(&extra.0), Arc::clone(&extra.1)),
                    ))
                }
            }
            SlotStorage::PairInlinePlus2 {
                extra_indices,
                pair,
                extra,
            } => {
                let i0 = extra_indices[0] as usize;
                let i1 = extra_indices[1] as usize;
                if i == i0 {
                    Some(make_pair_inline_plus1(
                        [Arc::clone(&pair[0]), Arc::clone(&pair[1])],
                        (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                    ))
                } else if i == i1 {
                    Some(make_pair_inline_plus1(
                        [Arc::clone(&pair[0]), Arc::clone(&pair[1])],
                        (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                    ))
                } else {
                    let pair_idx = i - usize::from(i > i0) - usize::from(i > i1);
                    Some(make_one_inline_plus2(
                        Arc::clone(&pair[1 - pair_idx]),
                        (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                        (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                    ))
                }
            }
            SlotStorage::OneInlinePlusHeap {
                inline_index,
                base,
                extra,
            } => {
                if i == *inline_index {
                    collect_slot_storage(extra.iter().map(|(k, v)| (Arc::clone(k), Arc::clone(v))))
                } else {
                    let remove_idx = i - usize::from(i > *inline_index);
                    let remaining: Vec<Slot<T>> = extra
                        .iter()
                        .enumerate()
                        .filter(|(idx, _)| *idx != remove_idx)
                        .map(|(_, (k, v))| (Arc::clone(k), Arc::clone(v)))
                        .collect();
                    if remaining.len() == 2 {
                        let mut it = remaining.into_iter();
                        Some(make_one_inline_plus2(
                            Arc::clone(base),
                            it.next().unwrap(),
                            it.next().unwrap(),
                        ))
                    } else {
                        Some(make_one_inline_plus_heap(Arc::clone(base), remaining))
                    }
                }
            }
            other => collect_slot_storage(RemoveSlotIter {
                entries: other.as_slice(),
                index: 0,
                skip: i,
            }),
        };
        self.slots = next;
        Some(removed)
    }
    pub fn get_mut(&mut self, name: &str) -> Option<&mut T> {
        let i = self.position(name).ok()?;
        if matches!(self.slots.as_deref(), Some(SlotStorage::OneInline(..))) {
            let slots = self.slots.as_mut()?;
            if Arc::get_mut(slots).is_none() {
                let SlotStorage::OneInline(key, value) = slots.as_ref() else {
                    unreachable!("matched OneInline");
                };
                *slots = Arc::new(SlotStorage::OneInline(Arc::clone(key), value.clone()));
            }
            return match Arc::get_mut(slots).expect("unique inline slot") {
                SlotStorage::OneInline(_, value) => Some(value),
                _ => unreachable!("matched OneInline"),
            };
        }
        if let Some(storage) = self.slots.as_ref()
            && storage.is_inline_backed()
        {
            let promoted = storage.promote_to_slots();
            self.slots = collect_slot_storage(promoted.into_iter());
        }
        if let Some(slots) = self.slots.as_mut()
            && Arc::get_mut(slots).is_none()
        {
            *slots = Self::clone_slice_arc(slots.as_slice());
        }
        let entries = Arc::get_mut(self.slots.as_mut()?)
            .expect("unique slot slice")
            .as_mut_slice();
        Some(Arc::make_mut(&mut entries[i].1))
    }
    /// Binds `name` to a shared record without copying it.
    pub(crate) fn insert_arc(&mut self, name: String, value: Arc<T>) {
        if let Ok(i) = self.position(&name)
            && let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut)
            && !unique.is_inline_backed()
        {
            unique.as_mut_slice()[i].1 = value;
            return;
        }
        self.slots = Some(Self::update_with_slot(
            self.slots.as_ref(),
            &name,
            None,
            value,
        ));
    }
    /// Replaces an existing slot's shared record without allocating a `String`
    /// or fresh `Arc<str>` key. Updates in place when uniquely owned and uses
    /// copy-on-write otherwise. Returns `false` if `name` is not bound.
    pub(crate) fn replace_existing_arc(&mut self, name: &str, value: Arc<T>) -> bool {
        let Ok(i) = self.position(name) else {
            return false;
        };
        if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut)
            && !unique.is_inline_backed()
        {
            unique.as_mut_slice()[i].1 = value;
            return true;
        }
        self.slots = Some(Self::update_with_slot(
            self.slots.as_ref(),
            name,
            None,
            value,
        ));
        true
    }

    /// Binds a pre-shared `Arc<str>` key to an owned value using a single
    /// inline `Arc<SlotStorage::OneInline>` allocation when empty, or updating
    /// in place when uniquely owned with the same key. Falls back to
    /// [`Self::insert_arc_shared`] for multi-slot bindings.
    pub(crate) fn insert_inline_shared(&mut self, name: &Arc<str>, value: T) {
        if self.slots.is_none() {
            self.slots = Some(Arc::new(SlotStorage::OneInline(Arc::clone(name), value)));
            return;
        }
        if let Some(SlotStorage::OneInline(key, _)) = self.slots.as_deref()
            && key.as_ref() == name.as_ref()
        {
            if let Some(SlotStorage::OneInline(_, existing)) =
                self.slots.as_mut().and_then(Arc::get_mut)
            {
                *existing = value;
            } else {
                self.slots = Some(Arc::new(SlotStorage::OneInline(Arc::clone(name), value)));
            }
            return;
        }
        self.insert_arc_shared(name, Arc::new(value));
    }

    /// Binds a pre-shared `Arc<str>` key to a shared record handle without
    /// cloning `T` or allocating a wrapper `Arc<T>` for `OneInline` bases.
    pub(crate) fn insert_shared_record(&mut self, name: &Arc<str>, value: SharedGraphRecord<T>) {
        let base = match value.0 {
            SharedGraphRecordInner::Shared(arc) => {
                self.insert_arc_shared(name, arc);
                return;
            }
            SharedGraphRecordInner::Resident(handle) => {
                match self.slots.as_deref() {
                    None => {
                        self.slots =
                            Some(Arc::new(SlotStorage::OneResident(Arc::clone(name), handle)));
                    }
                    Some(SlotStorage::OneResident(existing_key, existing_handle)) => {
                        if existing_key.as_ref() == name.as_ref() {
                            self.slots =
                                Some(Arc::new(SlotStorage::OneResident(Arc::clone(name), handle)));
                        } else {
                            let existing = (Arc::clone(existing_key), existing_handle.clone());
                            let added = (Arc::clone(name), handle);
                            let pair = if existing.0.as_ref() < added.0.as_ref() {
                                [existing, added]
                            } else {
                                [added, existing]
                            };
                            self.slots = Some(Arc::new(SlotStorage::PairResident(pair)));
                        }
                    }
                    Some(SlotStorage::One([existing])) => {
                        if existing.0.as_ref() == name.as_ref() {
                            self.slots =
                                Some(Arc::new(SlotStorage::OneResident(Arc::clone(name), handle)));
                        } else {
                            let other = (Arc::clone(&existing.0), Arc::clone(&existing.1));
                            self.slots =
                                Some(make_one_resident_plus1((Arc::clone(name), handle), other));
                        }
                    }
                    Some(_) => {
                        self.insert_arc_shared(name, Arc::new(handle.deref().clone()));
                    }
                }
                return;
            }
            SharedGraphRecordInner::Inline(base) => base,
        };
        let inline_key = inline_parts(&base).0.as_ref();
        match self.slots.as_deref() {
            None => {
                if inline_key == name.as_ref() {
                    self.slots = Some(base);
                } else {
                    // Fall back to a flat `Arc<T>` slot when aliasing under a
                    // different name so no hidden original `OneInline` key
                    // escapes `graph_binding_parts_bytes` accounting.
                    self.insert_arc_shared(name, Arc::new(inline_parts(&base).1.clone()));
                }
            }
            Some(SlotStorage::OneInline(existing_key, _)) => {
                if existing_key.as_ref() == name.as_ref() {
                    if inline_key == name.as_ref() {
                        self.slots = Some(base);
                    } else {
                        self.insert_arc_shared(name, Arc::new(inline_parts(&base).1.clone()));
                    }
                } else if inline_key == name.as_ref() {
                    let existing_less = existing_key.as_ref() < inline_key;
                    let current = self.slots.take().expect("matched Some");
                    let pair = if existing_less {
                        [current, base]
                    } else {
                        [base, current]
                    };
                    self.slots = Some(Arc::new(SlotStorage::PairInline(pair)));
                } else {
                    self.insert_arc_shared(name, Arc::new(inline_parts(&base).1.clone()));
                }
            }
            Some(_) => {
                self.insert_arc_shared(name, Arc::new(inline_parts(&base).1.clone()));
            }
        }
    }

    /// Binds a pre-shared `Arc<str>` key to a shared record without allocating
    /// a temporary `String` or fresh `Arc<str>` header per row.
    pub(crate) fn insert_arc_shared(&mut self, name: &Arc<str>, value: Arc<T>) {
        if let Ok(i) = self.position(name.as_ref())
            && let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut)
            && !unique.is_inline_backed()
        {
            unique.as_mut_slice()[i].1 = value;
            return;
        }
        let mut cache = Some(Arc::clone(name));
        self.slots = Some(Self::update_with_slot(
            self.slots.as_ref(),
            name.as_ref(),
            Some(&mut cache),
            value,
        ));
    }
    /// Like [`Self::extend_shared`], but recycles uniquely owned
    /// `PairResident` and `PairInline` `Arc` allocations through `pool` on
    /// `(OneResident, OneResident)` and `(OneInline, OneInline)` joins (#2341).
    pub(crate) fn extend_shared_pooled(&mut self, other: &Self, pool: &mut GraphSlotPairPool<T>) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            self.slots = other.slots.clone();
            return;
        }
        if let (Some(left_arc), Some(right_arc)) = (self.slots.as_ref(), other.slots.as_ref()) {
            match (left_arc.as_ref(), right_arc.as_ref()) {
                (SlotStorage::OneResident(lk, lh), SlotStorage::OneResident(rk, rh)) => {
                    match lk.as_ref().cmp(rk.as_ref()) {
                        std::cmp::Ordering::Equal => {
                            self.slots = Some(Arc::clone(right_arc));
                        }
                        std::cmp::Ordering::Less => {
                            self.slots = Some(pool.acquire_pair(lk, lh, rk, rh));
                        }
                        std::cmp::Ordering::Greater => {
                            self.slots = Some(pool.acquire_pair(rk, rh, lk, lh));
                        }
                    }
                    return;
                }
                (SlotStorage::OneInline(lk, _), SlotStorage::OneInline(rk, _)) => {
                    match lk.as_ref().cmp(rk.as_ref()) {
                        std::cmp::Ordering::Equal => {
                            self.slots = Some(Arc::clone(right_arc));
                        }
                        std::cmp::Ordering::Less => {
                            self.slots = Some(pool.acquire_pair_inline(left_arc, right_arc));
                        }
                        std::cmp::Ordering::Greater => {
                            self.slots = Some(pool.acquire_pair_inline(right_arc, left_arc));
                        }
                    }
                    return;
                }
                (SlotStorage::OneResident(lk, lh), SlotStorage::OneInline(rk, _)) => {
                    self.slots = Some(if lk.as_ref() == rk.as_ref() {
                        Arc::clone(right_arc)
                    } else {
                        pool.acquire_one_resident_plus_inline(
                            (Arc::clone(lk), lh.clone()),
                            Arc::clone(right_arc),
                        )
                    });
                    return;
                }
                (SlotStorage::OneInline(lk, _), SlotStorage::OneResident(rk, rh)) => {
                    self.slots = Some(if lk.as_ref() == rk.as_ref() {
                        Arc::clone(right_arc)
                    } else {
                        pool.acquire_one_resident_plus_inline(
                            (Arc::clone(rk), rh.clone()),
                            Arc::clone(left_arc),
                        )
                    });
                    return;
                }
                _ => {}
            }
        }
        self.extend_shared(other);
    }

    /// Join graph slots without converting shared records back to owned values.
    pub(crate) fn extend_shared(&mut self, other: &Self) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            self.slots = other.slots.clone();
            return;
        }
        let (Some(left_arc), Some(right_arc)) = (self.slots.as_ref(), other.slots.as_ref()) else {
            return;
        };
        // Right-wins: when `left` is a single slot whose key is already present
        // in `right`, the merged slot set is identically `right` (0 alloc, 0 clone).
        if left_arc.slot_len() == 1 && right_arc.position(left_arc.entry_ref(0).0.as_ref()).is_ok()
        {
            self.slots = Some(Arc::clone(right_arc));
            return;
        }
        // Fast paths preserving OneInline / OneResident handles with 1 alloc and zero T clone
        // without ever nesting `OneResident` inside `PairInline` / `OneInlinePlus*`.
        match (left_arc.as_ref(), right_arc.as_ref()) {
            (SlotStorage::OneResident(lk, lh), SlotStorage::OneResident(rk, rh)) => {
                match lk.as_ref().cmp(rk.as_ref()) {
                    std::cmp::Ordering::Equal => {
                        self.slots = Some(Arc::clone(right_arc));
                    }
                    std::cmp::Ordering::Less => {
                        self.slots = Some(Arc::new(SlotStorage::PairResident([
                            (Arc::clone(lk), lh.clone()),
                            (Arc::clone(rk), rh.clone()),
                        ])));
                    }
                    std::cmp::Ordering::Greater => {
                        self.slots = Some(Arc::new(SlotStorage::PairResident([
                            (Arc::clone(rk), rh.clone()),
                            (Arc::clone(lk), lh.clone()),
                        ])));
                    }
                }
                return;
            }
            (SlotStorage::OneResident(lk, lh), SlotStorage::One([r])) => {
                self.slots = Some(if lk.as_ref() == r.0.as_ref() {
                    Arc::clone(right_arc)
                } else {
                    make_one_resident_plus1(
                        (Arc::clone(lk), lh.clone()),
                        (Arc::clone(&r.0), Arc::clone(&r.1)),
                    )
                });
                return;
            }
            (SlotStorage::One([l]), SlotStorage::OneResident(rk, rh)) => {
                self.slots = Some(if l.0.as_ref() == rk.as_ref() {
                    Arc::clone(right_arc)
                } else {
                    make_one_resident_plus1(
                        (Arc::clone(rk), rh.clone()),
                        (Arc::clone(&l.0), Arc::clone(&l.1)),
                    )
                });
                return;
            }
            (SlotStorage::OneResident(lk, lh), SlotStorage::OneInline(rk, _)) => {
                self.slots = Some(if lk.as_ref() == rk.as_ref() {
                    Arc::clone(right_arc)
                } else {
                    make_one_resident_plus_inline(
                        (Arc::clone(lk), lh.clone()),
                        Arc::clone(right_arc),
                    )
                });
                return;
            }
            (SlotStorage::OneInline(lk, _), SlotStorage::OneResident(rk, rh)) => {
                self.slots = Some(if lk.as_ref() == rk.as_ref() {
                    Arc::clone(right_arc)
                } else {
                    make_one_resident_plus_inline(
                        (Arc::clone(rk), rh.clone()),
                        Arc::clone(left_arc),
                    )
                });
                return;
            }
            (
                SlotStorage::OneResidentPlus1 {
                    resident_index,
                    resident,
                    extra,
                },
                SlotStorage::One([r]),
            ) if r.0.as_ref() == extra[0].0.as_ref() => {
                self.slots = Some(Arc::new(SlotStorage::OneResidentPlus1 {
                    resident_index: *resident_index,
                    resident: (Arc::clone(&resident.0), resident.1.clone()),
                    extra: [(Arc::clone(&r.0), Arc::clone(&r.1))],
                }));
                return;
            }
            (SlotStorage::OneInline(lk, _), SlotStorage::OneInline(rk, _)) => {
                match lk.as_ref().cmp(rk.as_ref()) {
                    std::cmp::Ordering::Equal => {
                        self.slots = Some(Arc::clone(right_arc));
                    }
                    std::cmp::Ordering::Less => {
                        self.slots = Some(Arc::new(SlotStorage::PairInline([
                            Arc::clone(left_arc),
                            Arc::clone(right_arc),
                        ])));
                    }
                    std::cmp::Ordering::Greater => {
                        self.slots = Some(Arc::new(SlotStorage::PairInline([
                            Arc::clone(right_arc),
                            Arc::clone(left_arc),
                        ])));
                    }
                }
                return;
            }
            (SlotStorage::OneInline(lk, _), SlotStorage::One([r])) => {
                self.slots = Some(if lk.as_ref() == r.0.as_ref() {
                    Arc::clone(right_arc)
                } else {
                    make_one_inline_plus1(
                        Arc::clone(left_arc),
                        (Arc::clone(&r.0), Arc::clone(&r.1)),
                    )
                });
                return;
            }
            (SlotStorage::One([l]), SlotStorage::OneInline(rk, _)) => {
                self.slots = Some(if l.0.as_ref() == rk.as_ref() {
                    Arc::clone(right_arc)
                } else {
                    make_one_inline_plus1(
                        Arc::clone(right_arc),
                        (Arc::clone(&l.0), Arc::clone(&l.1)),
                    )
                });
                return;
            }
            (SlotStorage::OneInline(lk, _), SlotStorage::Two([r0, r1])) => {
                if lk.as_ref() != r0.0.as_ref() && lk.as_ref() != r1.0.as_ref() {
                    self.slots = Some(make_one_inline_plus2(
                        Arc::clone(left_arc),
                        (Arc::clone(&r0.0), Arc::clone(&r0.1)),
                        (Arc::clone(&r1.0), Arc::clone(&r1.1)),
                    ));
                    return;
                }
            }
            (SlotStorage::Two([l0, l1]), SlotStorage::OneInline(rk, _)) => {
                if rk.as_ref() != l0.0.as_ref() && rk.as_ref() != l1.0.as_ref() {
                    self.slots = Some(make_one_inline_plus2(
                        Arc::clone(right_arc),
                        (Arc::clone(&l0.0), Arc::clone(&l0.1)),
                        (Arc::clone(&l1.0), Arc::clone(&l1.1)),
                    ));
                    return;
                }
            }
            (
                SlotStorage::OneInlinePlus1 {
                    inline_index,
                    base,
                    extra,
                },
                SlotStorage::One([r]),
            ) => {
                let ik = inline_parts(base).0.as_ref();
                if r.0.as_ref() != ik && r.0.as_ref() != extra[0].0.as_ref() {
                    self.slots = Some(make_one_inline_plus2(
                        Arc::clone(base),
                        (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                        (Arc::clone(&r.0), Arc::clone(&r.1)),
                    ));
                    return;
                }
                if r.0.as_ref() == extra[0].0.as_ref() {
                    self.slots = Some(Arc::new(SlotStorage::OneInlinePlus1 {
                        inline_index: *inline_index,
                        base: Arc::clone(base),
                        extra: [(Arc::clone(&r.0), Arc::clone(&r.1))],
                    }));
                    return;
                }
            }
            (SlotStorage::One([l]), SlotStorage::OneInlinePlus1 { base, extra, .. }) => {
                let ik = inline_parts(base).0.as_ref();
                if l.0.as_ref() != ik && l.0.as_ref() != extra[0].0.as_ref() {
                    self.slots = Some(make_one_inline_plus2(
                        Arc::clone(base),
                        (Arc::clone(&l.0), Arc::clone(&l.1)),
                        (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                    ));
                    return;
                }
            }
            (SlotStorage::PairInline(pair), SlotStorage::One([r])) => {
                let k0 = inline_parts(&pair[0]).0.as_ref();
                let k1 = inline_parts(&pair[1]).0.as_ref();
                if r.0.as_ref() != k0 && r.0.as_ref() != k1 {
                    self.slots = Some(make_pair_inline_plus1(
                        [Arc::clone(&pair[0]), Arc::clone(&pair[1])],
                        (Arc::clone(&r.0), Arc::clone(&r.1)),
                    ));
                    return;
                }
            }
            (SlotStorage::One([l]), SlotStorage::PairInline(pair)) => {
                let k0 = inline_parts(&pair[0]).0.as_ref();
                let k1 = inline_parts(&pair[1]).0.as_ref();
                if l.0.as_ref() != k0 && l.0.as_ref() != k1 {
                    self.slots = Some(make_pair_inline_plus1(
                        [Arc::clone(&pair[0]), Arc::clone(&pair[1])],
                        (Arc::clone(&l.0), Arc::clone(&l.1)),
                    ));
                    return;
                }
            }
            (SlotStorage::OneInlinePlus1 { base, extra, .. }, SlotStorage::OneInline(rk, _)) => {
                let ik = inline_parts(base).0.as_ref();
                if rk.as_ref() == ik {
                    self.slots = Some(make_one_inline_plus1(
                        Arc::clone(right_arc),
                        (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                    ));
                    return;
                }
                if rk.as_ref() == extra[0].0.as_ref() {
                    let pair = if ik < rk.as_ref() {
                        [Arc::clone(base), Arc::clone(right_arc)]
                    } else {
                        [Arc::clone(right_arc), Arc::clone(base)]
                    };
                    self.slots = Some(Arc::new(SlotStorage::PairInline(pair)));
                    return;
                }
                if rk.as_ref() != ik && rk.as_ref() != extra[0].0.as_ref() {
                    let pair = if ik < rk.as_ref() {
                        [Arc::clone(base), Arc::clone(right_arc)]
                    } else {
                        [Arc::clone(right_arc), Arc::clone(base)]
                    };
                    self.slots = Some(make_pair_inline_plus1(
                        pair,
                        (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                    ));
                    return;
                }
            }
            (SlotStorage::OneInline(lk, _), SlotStorage::OneInlinePlus1 { base, extra, .. }) => {
                let ik = inline_parts(base).0.as_ref();
                if lk.as_ref() == ik || lk.as_ref() == extra[0].0.as_ref() {
                    self.slots = Some(Arc::clone(right_arc));
                    return;
                }
                let pair = if lk.as_ref() < ik {
                    [Arc::clone(left_arc), Arc::clone(base)]
                } else {
                    [Arc::clone(base), Arc::clone(left_arc)]
                };
                self.slots = Some(make_pair_inline_plus1(
                    pair,
                    (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                ));
                return;
            }
            (
                SlotStorage::OneInlinePlus1 {
                    base: lb,
                    extra: le,
                    ..
                },
                SlotStorage::OneInlinePlus1 {
                    base: rb,
                    extra: re,
                    ..
                },
            ) => {
                let lk = inline_parts(lb).0.as_ref();
                let rk = inline_parts(rb).0.as_ref();
                let lek = le[0].0.as_ref();
                let rek = re[0].0.as_ref();
                if (lk == rk && lek == rek) || (lk == rek && lek == rk) {
                    self.slots = Some(Arc::clone(right_arc));
                    return;
                }
                if (lek == rk || lek == rek) && lk != rk && lk != rek {
                    let pair = if lk < rk {
                        [Arc::clone(lb), Arc::clone(rb)]
                    } else {
                        [Arc::clone(rb), Arc::clone(lb)]
                    };
                    self.slots = Some(make_pair_inline_plus1(
                        pair,
                        (Arc::clone(&re[0].0), Arc::clone(&re[0].1)),
                    ));
                    return;
                }
                if (lk == rk || lk == rek) && lek != rk && lek != rek {
                    self.slots = Some(make_one_inline_plus2(
                        Arc::clone(rb),
                        (Arc::clone(&le[0].0), Arc::clone(&le[0].1)),
                        (Arc::clone(&re[0].0), Arc::clone(&re[0].1)),
                    ));
                    return;
                }
                if lk != rk && lk != rek && lek != rk && lek != rek {
                    let pair = if lk < rk {
                        [Arc::clone(lb), Arc::clone(rb)]
                    } else {
                        [Arc::clone(rb), Arc::clone(lb)]
                    };
                    self.slots = Some(make_pair_inline_plus2(
                        pair,
                        (Arc::clone(&le[0].0), Arc::clone(&le[0].1)),
                        (Arc::clone(&re[0].0), Arc::clone(&re[0].1)),
                    ));
                    return;
                }
            }
            _ => {}
        }
        let left_promoted = if left_arc.is_inline_backed() {
            Some(left_arc.promote_to_slots())
        } else {
            None
        };
        let other_promoted = if right_arc.is_inline_backed() {
            Some(right_arc.promote_to_slots())
        } else {
            None
        };
        let left = left_promoted
            .as_deref()
            .unwrap_or_else(|| left_arc.as_slice());
        let other_entries = other_promoted
            .as_deref()
            .unwrap_or_else(|| right_arc.as_slice());
        let mut merged = Vec::with_capacity(left.len() + other_entries.len());
        let (mut i, mut j) = (0usize, 0usize);
        while i < left.len() && j < other_entries.len() {
            match left[i].0.as_ref().cmp(other_entries[j].0.as_ref()) {
                std::cmp::Ordering::Less => {
                    merged.push((Arc::clone(&left[i].0), Arc::clone(&left[i].1)));
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    merged.push((
                        Arc::clone(&other_entries[j].0),
                        Arc::clone(&other_entries[j].1),
                    ));
                    j += 1;
                }
                std::cmp::Ordering::Equal => {
                    merged.push((
                        Arc::clone(&other_entries[j].0),
                        Arc::clone(&other_entries[j].1),
                    ));
                    i += 1;
                    j += 1;
                }
            }
        }
        for (k, v) in &left[i..] {
            merged.push((Arc::clone(k), Arc::clone(v)));
        }
        for (k, v) in &other_entries[j..] {
            merged.push((Arc::clone(k), Arc::clone(v)));
        }
        self.slots = collect_slot_storage(merged.into_iter());
    }
    /// Copies `name`'s slot from `other`, sharing its record. False when
    /// `other` has no such slot.
    pub(crate) fn insert_shared(&mut self, other: &Self, name: &str) -> bool {
        let Some(other_storage) = other.slots.as_ref() else {
            return false;
        };
        let Ok(source) = other_storage.position(name) else {
            return false;
        };
        let key = Arc::clone(other_storage.entry_ref(source).0);
        let record = SlotStorage::slot_record_at(other_storage, source);
        self.insert_shared_record(&key, record);
        true
    }
    /// Remove a replaced variable without copying its record payload.
    #[cfg(test)]
    pub(crate) fn without(&self, name: Option<&str>) -> Self {
        let mut slots = self.clone();
        if let Some(name) = name {
            slots.discard(name);
        }
        slots
    }
    /// Retain only slots whose variable names are in `keep`, preserving `Arc`
    /// sharing for surviving records and releasing the slot array when empty.
    pub(crate) fn retain_keys(&mut self, keep: &std::collections::BTreeSet<String>) {
        if keep.is_empty() {
            self.clear();
            return;
        }
        enum RetainAction<T> {
            Keep,
            Clear,
            ReplaceArc(Arc<SlotStorage<T>>),
            Rewrite(SlotStorage<T>),
        }
        if let Some(current) = self.slots.as_ref()
            && current.is_inline_backed()
        {
            let action = match current.as_ref() {
                SlotStorage::OneInline(name, _) | SlotStorage::OneResident(name, _) => {
                    if keep.contains(name.as_ref()) {
                        RetainAction::Keep
                    } else {
                        RetainAction::Clear
                    }
                }
                SlotStorage::PairResident(pair) => {
                    let k0 = keep.contains(pair[0].0.as_ref());
                    let k1 = keep.contains(pair[1].0.as_ref());
                    match (k0, k1) {
                        (true, true) => RetainAction::Keep,
                        (true, false) => RetainAction::Rewrite(SlotStorage::OneResident(
                            Arc::clone(&pair[0].0),
                            pair[0].1.clone(),
                        )),
                        (false, true) => RetainAction::Rewrite(SlotStorage::OneResident(
                            Arc::clone(&pair[1].0),
                            pair[1].1.clone(),
                        )),
                        (false, false) => RetainAction::Clear,
                    }
                }
                SlotStorage::OneResidentPlus1 {
                    resident, extra, ..
                } => {
                    let keep_resident = keep.contains(resident.0.as_ref());
                    let keep_extra = keep.contains(extra[0].0.as_ref());
                    match (keep_resident, keep_extra) {
                        (true, true) => RetainAction::Keep,
                        (true, false) => RetainAction::Rewrite(SlotStorage::OneResident(
                            Arc::clone(&resident.0),
                            resident.1.clone(),
                        )),
                        (false, true) => RetainAction::Rewrite(SlotStorage::One([(
                            Arc::clone(&extra[0].0),
                            Arc::clone(&extra[0].1),
                        )])),
                        (false, false) => RetainAction::Clear,
                    }
                }
                SlotStorage::OneResidentPlusInline {
                    resident,
                    inline_base,
                    ..
                } => {
                    let keep_resident = keep.contains(resident.0.as_ref());
                    let keep_inline = keep.contains(inline_parts(inline_base).0.as_ref());
                    match (keep_resident, keep_inline) {
                        (true, true) => RetainAction::Keep,
                        (true, false) => RetainAction::Rewrite(SlotStorage::OneResident(
                            Arc::clone(&resident.0),
                            resident.1.clone(),
                        )),
                        (false, true) => RetainAction::ReplaceArc(Arc::clone(inline_base)),
                        (false, false) => RetainAction::Clear,
                    }
                }
                SlotStorage::PairInline(pair) => {
                    let k0 = keep.contains(inline_parts(&pair[0]).0.as_ref());
                    let k1 = keep.contains(inline_parts(&pair[1]).0.as_ref());
                    match (k0, k1) {
                        (true, true) => RetainAction::Keep,
                        (true, false) => RetainAction::ReplaceArc(Arc::clone(&pair[0])),
                        (false, true) => RetainAction::ReplaceArc(Arc::clone(&pair[1])),
                        (false, false) => RetainAction::Clear,
                    }
                }
                SlotStorage::OneInlinePlus1 { base, extra, .. } => {
                    let keep_inline = keep.contains(inline_parts(base).0.as_ref());
                    let keep_extra = keep.contains(extra[0].0.as_ref());
                    match (keep_inline, keep_extra) {
                        (true, true) => RetainAction::Keep,
                        (true, false) => RetainAction::ReplaceArc(Arc::clone(base)),
                        (false, true) => RetainAction::Rewrite(SlotStorage::One([(
                            Arc::clone(&extra[0].0),
                            Arc::clone(&extra[0].1),
                        )])),
                        (false, false) => RetainAction::Clear,
                    }
                }
                SlotStorage::OneInlinePlus2 { base, extra, .. } => {
                    let ki = keep.contains(inline_parts(base).0.as_ref());
                    let k0 = keep.contains(extra[0].0.as_ref());
                    let k1 = keep.contains(extra[1].0.as_ref());
                    match (ki, k0, k1) {
                        (true, true, true) => RetainAction::Keep,
                        (true, true, false) => {
                            let base_arc = Arc::clone(base);
                            let e0 = (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1));
                            let idx = u8::from(inline_parts(&base_arc).0.as_ref() > e0.0.as_ref());
                            RetainAction::Rewrite(SlotStorage::OneInlinePlus1 {
                                inline_index: idx,
                                base: base_arc,
                                extra: [e0],
                            })
                        }
                        (true, false, true) => {
                            let base_arc = Arc::clone(base);
                            let e1 = (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1));
                            let idx = u8::from(inline_parts(&base_arc).0.as_ref() > e1.0.as_ref());
                            RetainAction::Rewrite(SlotStorage::OneInlinePlus1 {
                                inline_index: idx,
                                base: base_arc,
                                extra: [e1],
                            })
                        }
                        (true, false, false) => RetainAction::ReplaceArc(Arc::clone(base)),
                        (false, true, true) => RetainAction::Rewrite(SlotStorage::Two([
                            (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                            (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                        ])),
                        (false, true, false) => RetainAction::Rewrite(SlotStorage::One([(
                            Arc::clone(&extra[0].0),
                            Arc::clone(&extra[0].1),
                        )])),
                        (false, false, true) => RetainAction::Rewrite(SlotStorage::One([(
                            Arc::clone(&extra[1].0),
                            Arc::clone(&extra[1].1),
                        )])),
                        (false, false, false) => RetainAction::Clear,
                    }
                }
                SlotStorage::PairInlinePlus1 { pair, extra, .. } => {
                    let k0 = keep.contains(inline_parts(&pair[0]).0.as_ref());
                    let k1 = keep.contains(inline_parts(&pair[1]).0.as_ref());
                    let ke = keep.contains(extra.0.as_ref());
                    match (k0, k1, ke) {
                        (true, true, true) => RetainAction::Keep,
                        (true, true, false) => RetainAction::Rewrite(SlotStorage::PairInline([
                            Arc::clone(&pair[0]),
                            Arc::clone(&pair[1]),
                        ])),
                        (true, false, true) => {
                            let base_arc = Arc::clone(&pair[0]);
                            let e = (Arc::clone(&extra.0), Arc::clone(&extra.1));
                            let idx = u8::from(inline_parts(&base_arc).0.as_ref() > e.0.as_ref());
                            RetainAction::Rewrite(SlotStorage::OneInlinePlus1 {
                                inline_index: idx,
                                base: base_arc,
                                extra: [e],
                            })
                        }
                        (false, true, true) => {
                            let base_arc = Arc::clone(&pair[1]);
                            let e = (Arc::clone(&extra.0), Arc::clone(&extra.1));
                            let idx = u8::from(inline_parts(&base_arc).0.as_ref() > e.0.as_ref());
                            RetainAction::Rewrite(SlotStorage::OneInlinePlus1 {
                                inline_index: idx,
                                base: base_arc,
                                extra: [e],
                            })
                        }
                        (true, false, false) => RetainAction::ReplaceArc(Arc::clone(&pair[0])),
                        (false, true, false) => RetainAction::ReplaceArc(Arc::clone(&pair[1])),
                        (false, false, true) => RetainAction::Rewrite(SlotStorage::One([(
                            Arc::clone(&extra.0),
                            Arc::clone(&extra.1),
                        )])),
                        (false, false, false) => RetainAction::Clear,
                    }
                }
                SlotStorage::PairInlinePlus2 { pair, extra, .. } => {
                    let k0 = keep.contains(inline_parts(&pair[0]).0.as_ref());
                    let k1 = keep.contains(inline_parts(&pair[1]).0.as_ref());
                    let ke0 = keep.contains(extra[0].0.as_ref());
                    let ke1 = keep.contains(extra[1].0.as_ref());
                    match (k0, k1, ke0, ke1) {
                        (true, true, true, true) => RetainAction::Keep,
                        (true, true, true, false) => {
                            RetainAction::ReplaceArc(make_pair_inline_plus1(
                                [Arc::clone(&pair[0]), Arc::clone(&pair[1])],
                                (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                            ))
                        }
                        (true, true, false, true) => {
                            RetainAction::ReplaceArc(make_pair_inline_plus1(
                                [Arc::clone(&pair[0]), Arc::clone(&pair[1])],
                                (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                            ))
                        }
                        (true, true, false, false) => {
                            RetainAction::Rewrite(SlotStorage::PairInline([
                                Arc::clone(&pair[0]),
                                Arc::clone(&pair[1]),
                            ]))
                        }
                        (true, false, true, true) => {
                            RetainAction::ReplaceArc(make_one_inline_plus2(
                                Arc::clone(&pair[0]),
                                (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                                (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                            ))
                        }
                        (false, true, true, true) => {
                            RetainAction::ReplaceArc(make_one_inline_plus2(
                                Arc::clone(&pair[1]),
                                (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                                (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                            ))
                        }
                        (true, false, true, false) => {
                            RetainAction::ReplaceArc(make_one_inline_plus1(
                                Arc::clone(&pair[0]),
                                (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                            ))
                        }
                        (true, false, false, true) => {
                            RetainAction::ReplaceArc(make_one_inline_plus1(
                                Arc::clone(&pair[0]),
                                (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                            ))
                        }
                        (false, true, true, false) => {
                            RetainAction::ReplaceArc(make_one_inline_plus1(
                                Arc::clone(&pair[1]),
                                (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                            ))
                        }
                        (false, true, false, true) => {
                            RetainAction::ReplaceArc(make_one_inline_plus1(
                                Arc::clone(&pair[1]),
                                (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                            ))
                        }
                        (true, false, false, false) => {
                            RetainAction::ReplaceArc(Arc::clone(&pair[0]))
                        }
                        (false, true, false, false) => {
                            RetainAction::ReplaceArc(Arc::clone(&pair[1]))
                        }
                        (false, false, true, true) => RetainAction::Rewrite(SlotStorage::Two([
                            (Arc::clone(&extra[0].0), Arc::clone(&extra[0].1)),
                            (Arc::clone(&extra[1].0), Arc::clone(&extra[1].1)),
                        ])),
                        (false, false, true, false) => RetainAction::Rewrite(SlotStorage::One([(
                            Arc::clone(&extra[0].0),
                            Arc::clone(&extra[0].1),
                        )])),
                        (false, false, false, true) => RetainAction::Rewrite(SlotStorage::One([(
                            Arc::clone(&extra[1].0),
                            Arc::clone(&extra[1].1),
                        )])),
                        (false, false, false, false) => RetainAction::Clear,
                    }
                }
                SlotStorage::OneInlinePlusHeap { base, extra, .. } => {
                    let keep_inline = keep.contains(inline_parts(base).0.as_ref());
                    if keep_inline && extra.iter().all(|(k, _)| keep.contains(k.as_ref())) {
                        RetainAction::Keep
                    } else {
                        let kept_extra: Vec<Slot<T>> = extra
                            .iter()
                            .filter(|(k, _)| keep.contains(k.as_ref()))
                            .map(|(k, v)| (Arc::clone(k), Arc::clone(v)))
                            .collect();
                        if keep_inline {
                            match kept_extra.len() {
                                0 => RetainAction::ReplaceArc(Arc::clone(base)),
                                1 => {
                                    let e = kept_extra.into_iter().next().unwrap();
                                    let base_arc = Arc::clone(base);
                                    let idx =
                                        u8::from(inline_parts(&base_arc).0.as_ref() > e.0.as_ref());
                                    RetainAction::Rewrite(SlotStorage::OneInlinePlus1 {
                                        inline_index: idx,
                                        base: base_arc,
                                        extra: [e],
                                    })
                                }
                                2 => {
                                    let mut it = kept_extra.into_iter();
                                    RetainAction::ReplaceArc(make_one_inline_plus2(
                                        Arc::clone(base),
                                        it.next().unwrap(),
                                        it.next().unwrap(),
                                    ))
                                }
                                _ => RetainAction::ReplaceArc(make_one_inline_plus_heap(
                                    Arc::clone(base),
                                    kept_extra,
                                )),
                            }
                        } else {
                            match collect_slot_storage(kept_extra.into_iter()) {
                                Some(next) => RetainAction::ReplaceArc(next),
                                None => RetainAction::Clear,
                            }
                        }
                    }
                }
                _ => unreachable!("matched inline-backed storage"),
            };
            match action {
                RetainAction::Keep => {}
                RetainAction::Clear => self.clear(),
                RetainAction::ReplaceArc(next) => self.slots = Some(next),
                RetainAction::Rewrite(next) => {
                    if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
                        *unique = next;
                    } else {
                        self.slots = Some(Arc::new(next));
                    }
                }
            }
            return;
        }
        let is_inline = {
            let Some(current) = self.slots.as_ref() else {
                return;
            };
            let entries = current.as_slice();
            if entries.iter().all(|(name, _)| keep.contains(name.as_ref())) {
                return;
            }
            matches!(
                current.as_ref(),
                SlotStorage::One(_) | SlotStorage::Two(_) | SlotStorage::Three(_)
            )
        };
        if is_inline {
            if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
                let mut kept: [Option<Slot<T>>; 3] = [None, None, None];
                let mut len = 0usize;
                let old = std::mem::replace(unique, SlotStorage::Heap(Box::new([])));
                let mut push = |slot: Slot<T>| {
                    if keep.contains(slot.0.as_ref()) {
                        kept[len] = Some(slot);
                        len += 1;
                    }
                };
                match old {
                    SlotStorage::One([a]) => push(a),
                    SlotStorage::Two([a, b]) => {
                        push(a);
                        push(b);
                    }
                    SlotStorage::Three([a, b, c]) => {
                        push(a);
                        push(b);
                        push(c);
                    }
                    _ => unreachable!("matched inline storage"),
                }
                match len {
                    0 => self.slots = None,
                    1 => {
                        *unique = SlotStorage::One([kept[0].take().expect("slot 0")]);
                    }
                    2 => {
                        *unique = SlotStorage::Two([
                            kept[0].take().expect("slot 0"),
                            kept[1].take().expect("slot 1"),
                        ]);
                    }
                    3 => {
                        *unique = SlotStorage::Three([
                            kept[0].take().expect("slot 0"),
                            kept[1].take().expect("slot 1"),
                            kept[2].take().expect("slot 2"),
                        ]);
                    }
                    _ => unreachable!("at most three inline slots"),
                }
                return;
            }
            let entries = self.entries();
            let mut kept: [Option<Slot<T>>; 3] = [None, None, None];
            let mut len = 0usize;
            for (name, value) in entries {
                if keep.contains(name.as_ref()) {
                    kept[len] = Some((Arc::clone(name), Arc::clone(value)));
                    len += 1;
                }
            }
            self.slots = match len {
                0 => None,
                1 => Some(Arc::new(SlotStorage::One([kept[0]
                    .take()
                    .expect("slot 0")]))),
                2 => Some(Arc::new(SlotStorage::Two([
                    kept[0].take().expect("slot 0"),
                    kept[1].take().expect("slot 1"),
                ]))),
                3 => Some(Arc::new(SlotStorage::Three([
                    kept[0].take().expect("slot 0"),
                    kept[1].take().expect("slot 1"),
                    kept[2].take().expect("slot 2"),
                ]))),
                _ => unreachable!("at most three inline slots"),
            };
            return;
        }
        let retained: Vec<Slot<T>> = self
            .entries()
            .iter()
            .filter(|(name, _)| keep.contains(name.as_ref()))
            .map(|(name, value)| (Arc::clone(name), Arc::clone(value)))
            .collect();
        self.slots = collect_slot_storage(retained.into_iter());
    }
}

pub struct GraphSlotIter<'a, T> {
    storage: Option<&'a SlotStorage<T>>,
    index: usize,
    len: usize,
}
impl<'a, T> Iterator for GraphSlotIter<'a, T> {
    type Item = (&'a str, &'a T);
    fn next(&mut self) -> Option<Self::Item> {
        if self.index >= self.len {
            return None;
        }
        let storage = self.storage?;
        let (name, value) = storage.entry_ref(self.index);
        self.index += 1;
        Some((name.as_ref(), value))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.len.saturating_sub(self.index);
        (remaining, Some(remaining))
    }
}
impl<T> ExactSizeIterator for GraphSlotIter<'_, T> {}

pub(crate) struct GraphSlotArcIter<'a, T> {
    storage: Option<&'a SlotStorage<T>>,
    index: usize,
    len: usize,
}
impl<'a, T> Iterator for GraphSlotArcIter<'a, T> {
    type Item = (Arc<str>, &'a T);
    fn next(&mut self) -> Option<Self::Item> {
        if self.index >= self.len {
            return None;
        }
        let storage = self.storage?;
        let (name, value) = storage.entry_ref(self.index);
        self.index += 1;
        Some((Arc::clone(name), value))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.len.saturating_sub(self.index);
        (remaining, Some(remaining))
    }
}
impl<T> ExactSizeIterator for GraphSlotArcIter<'_, T> {}

impl<'a, T> IntoIterator for &'a GraphSlots<T> {
    type Item = (&'a str, &'a T);
    type IntoIter = GraphSlotIter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
impl<T: Clone> IntoIterator for GraphSlots<T> {
    type Item = (String, T);
    type IntoIter = std::vec::IntoIter<Self::Item>;
    fn into_iter(self) -> Self::IntoIter {
        if let Some(storage) = self.slots {
            if matches!(storage.as_ref(), SlotStorage::OneInline(..)) {
                return match Arc::try_unwrap(storage) {
                    Ok(SlotStorage::OneInline(name, value)) => {
                        vec![(name.as_ref().to_owned(), value)].into_iter()
                    }
                    Ok(_) => unreachable!("matched OneInline"),
                    Err(shared) => match shared.as_ref() {
                        SlotStorage::OneInline(name, value) => {
                            vec![(name.as_ref().to_owned(), value.clone())].into_iter()
                        }
                        _ => unreachable!("matched OneInline"),
                    },
                };
            }
            let len = storage.slot_len();
            return (0..len)
                .map(|i| {
                    let (name, value) = storage.entry_ref(i);
                    (name.as_ref().to_owned(), value.clone())
                })
                .collect::<Vec<_>>()
                .into_iter();
        }
        Vec::new().into_iter()
    }
}
impl<T: Clone> FromIterator<(String, T)> for GraphSlots<T> {
    fn from_iter<I: IntoIterator<Item = (String, T)>>(iter: I) -> Self {
        // BTreeMap keeps last-wins duplicate semantics at the conversion boundary.
        Self::from(iter.into_iter().collect::<BTreeMap<_, _>>())
    }
}
impl<T> From<BTreeMap<String, T>> for GraphSlots<T> {
    fn from(values: BTreeMap<String, T>) -> Self {
        if values.is_empty() {
            return Self::new();
        }
        Self {
            slots: collect_slot_storage(
                values
                    .into_iter()
                    .map(|(name, value)| (Arc::from(name), Arc::new(value))),
            ),
        }
    }
}
impl<T> Index<&str> for GraphSlots<T> {
    type Output = T;
    fn index(&self, name: &str) -> &Self::Output {
        self.get(name).expect("missing graph variable")
    }
}
impl<T> Index<&String> for GraphSlots<T> {
    type Output = T;
    fn index(&self, name: &String) -> &Self::Output {
        &self[name.as_str()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct Tracked {
        payload: String,
        clones: Arc<AtomicUsize>,
    }
    impl Clone for Tracked {
        fn clone(&self) -> Self {
            self.clones.fetch_add(1, Ordering::Relaxed);
            Self {
                payload: self.payload.clone(),
                clones: self.clones.clone(),
            }
        }
    }

    #[test]
    fn discarding_shared_slots_never_clones_records_and_releases_empty_arrays() {
        let clones = Arc::new(AtomicUsize::new(0));
        let original = GraphSlots::from(BTreeMap::from([(
            "seed".into(),
            Tracked {
                payload: "x".repeat(65536),
                clones: clones.clone(),
            },
        )]));
        let mut working = original.clone();
        working.discard("missing");
        working.discard("seed");
        assert_eq!(clones.load(Ordering::Relaxed), 0);
        assert!(working.slots.is_none());
        assert_eq!(original["seed"].payload.len(), 65536);
        let mut returning = original.clone();
        assert_eq!(returning.remove("seed").unwrap().payload.len(), 65536);
        assert_eq!(
            clones.load(Ordering::Relaxed),
            1,
            "owned removal keeps its public contract"
        );
    }

    #[test]
    #[ignore = "manual shared-slot cleanup allocation measurement"]
    fn shared_slot_cleanup_measurement() {
        use std::{hint::black_box, time::Instant};
        for bytes in [64, 4096, 65536] {
            let clones = Arc::new(AtomicUsize::new(0));
            let original = GraphSlots::from(BTreeMap::from([(
                "seed".into(),
                Tracked {
                    payload: "x".repeat(bytes),
                    clones: clones.clone(),
                },
            )]));
            let repeats = 10_000;
            let started = Instant::now();
            for _ in 0..repeats {
                let mut working = original.clone();
                black_box(working.remove(black_box("seed")));
            }
            let owned_ns = started.elapsed().as_nanos();
            assert_eq!(clones.swap(0, Ordering::Relaxed), repeats);
            let started = Instant::now();
            for _ in 0..repeats {
                let mut working = original.clone();
                working.discard(black_box("seed"));
                black_box(working);
            }
            let discard_ns = started.elapsed().as_nanos();
            assert_eq!(clones.load(Ordering::Relaxed), 0);
            println!("payload_bytes={bytes} repeats={repeats} owned_ns={owned_ns} discard_ns={discard_ns} copied_payload_bytes_before={} copied_payload_bytes_after=0", bytes * repeats);
        }
    }

    #[test]
    fn fanout_shares_payload_and_mutation_detaches_only_modified_record() {
        let clones = Arc::new(AtomicUsize::new(0));
        let original = GraphSlots::from(BTreeMap::from([(
            "seed".into(),
            Tracked {
                payload: "x".repeat(65536),
                clones: clones.clone(),
            },
        )]));
        let mut expanded = original.clone();
        for index in 0..512 {
            let mut output = original.without(None);
            output.insert(
                "target".into(),
                Tracked {
                    payload: index.to_string(),
                    clones: clones.clone(),
                },
            );
            assert!(std::ptr::eq(
                original.get("seed").unwrap(),
                output.get("seed").unwrap()
            ));
            expanded = output;
        }
        assert_eq!(clones.load(Ordering::Relaxed), 0);
        expanded.get_mut("seed").unwrap().payload.push('!');
        assert_eq!(clones.load(Ordering::Relaxed), 1);
        assert_eq!(original.get("seed").unwrap().payload.len(), 65536);
        assert_eq!(expanded.get("seed").unwrap().payload.len(), 65537);
        let replaced = original.without(Some("seed"));
        assert!(replaced.is_empty());
        assert!(replaced.slots.is_none());
        assert_eq!(clones.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn singleton_matches_the_map_conversion_contract() {
        let singleton = GraphSlots::singleton("n", 7);
        let converted = GraphSlots::from(BTreeMap::from([("n".to_string(), 7)]));
        assert_eq!(singleton, converted);
        assert_eq!(singleton.get("n"), Some(&7));
        assert_eq!(singleton.len(), 1);
        assert!(!singleton.contains_key("missing"));
    }

    #[test]
    fn order_duplicate_replacement_removal_and_shared_join_match_map_contract() {
        let mut values: GraphSlots<i32> = [("z".into(), 1), ("a".into(), 2), ("z".into(), 3)]
            .into_iter()
            .collect();
        assert_eq!(
            values
                .iter()
                .map(|(key, value)| (key, *value))
                .collect::<Vec<_>>(),
            [("a", 2), ("z", 3)]
        );
        let snapshot = values.clone();
        assert_eq!(values.insert("z".into(), 4), Some(3));
        assert_eq!(values.remove("a"), Some(2));
        assert_eq!(snapshot["a"], 2);
        let mut emptied = GraphSlots::from(BTreeMap::from([("single".into(), 1)]));
        emptied.remove("single");
        assert_eq!(emptied, GraphSlots::new());
        assert!(emptied.slots.is_none());
        values.extend_shared(&snapshot);
        assert_eq!(values, snapshot);
        assert_eq!(
            values.into_iter().collect::<BTreeMap<_, _>>(),
            BTreeMap::from([("a".into(), 2), ("z".into(), 3)])
        );
    }

    #[test]
    fn slot_names_use_shared_arc_str_without_extra_string_indirection() {
        assert_eq!(
            std::mem::size_of::<Slot<()>>(),
            3 * std::mem::size_of::<usize>()
        );
        let original = GraphSlots::singleton("person", 42);
        let mut extended = original.clone();
        extended.insert("friend".into(), 99);
        let mut joined = GraphSlots::new();
        assert!(joined.insert_shared(&extended, "person"));
        let orig_key = original.iter_arc().next().unwrap().0;
        let ext_key = extended.iter_arc().nth(1).unwrap().0;
        let joined_key = joined.iter_arc().next().unwrap().0;
        assert!(Arc::ptr_eq(&orig_key, &ext_key));
        assert!(Arc::ptr_eq(&orig_key, &joined_key));
        assert_eq!(
            extended.keys().collect::<Vec<_>>(),
            vec!["friend", "person"]
        );
    }

    #[test]
    fn with_replaced_shared_handles_all_inline_sizes_and_heap_fallback_plus_key_reuse() {
        let mut key_cache: Option<Arc<str>> = None;
        let mut slots = GraphSlots::new();
        for i in 0..10 {
            let name = format!("v{i:02}");
            let mut local_cache = None;
            slots = slots.with_replaced_shared(&name, Some(&mut local_cache), i);
            assert_eq!(slots.len(), i + 1);
            assert!(local_cache.is_some());
            assert_eq!(slots.get(&name), Some(&i));
        }
        // Replacing an existing slot reuses its Arc<str> key without touching key_cache.
        let before_key = Arc::clone(&slots.entries()[3].0);
        let replaced = slots.with_replaced_shared("v03", Some(&mut key_cache), 99);
        assert!(key_cache.is_none());
        assert!(Arc::ptr_eq(&before_key, &replaced.entries()[3].0));
        assert_eq!(replaced.get("v03"), Some(&99));
        assert_eq!(slots.get("v03"), Some(&3));
        // Inserting a new key populates and reuses key_cache across fanout rows.
        let first = slots.with_replaced_shared("target", Some(&mut key_cache), 1);
        let cached_arc = Arc::clone(key_cache.as_ref().unwrap());
        let second = slots.with_replaced_shared("target", Some(&mut key_cache), 2);
        assert!(Arc::ptr_eq(&cached_arc, &first.entries()[0].0));
        assert!(Arc::ptr_eq(&cached_arc, &second.entries()[0].0));
        assert_eq!(first.get("target"), Some(&1));
        assert_eq!(second.get("target"), Some(&2));
        // Verify sorted order across remove down to empty.
        let mut shrinking = replaced;
        for i in (0..10).rev() {
            let name = format!("v{i:02}");
            let removed = shrinking.remove(&name);
            assert_eq!(removed, Some(if i == 3 { 99 } else { i }));
            assert_eq!(shrinking.len(), i);
        }
        assert!(shrinking.slots.is_none());
    }

    #[test]
    fn with_replaced_shared_arc_reuses_existing_arc_without_new_allocation() {
        let shared = Arc::new(42u64);
        let mut key_cache = None;
        let slots = GraphSlots::default().with_replaced_shared_arc(
            "target",
            Some(&mut key_cache),
            Arc::clone(&shared),
        );
        assert!(Arc::ptr_eq(
            slots.get_shared("target").expect("inserted slot"),
            &shared
        ));
    }

    #[test]
    fn insert_arc_shared_reuses_key_and_value_arcs_across_rows() {
        let key: Arc<str> = Arc::from("f");
        let v1 = Arc::new(10u64);
        let v2 = Arc::new(20u64);
        let mut s1 = GraphSlots::new();
        s1.insert_arc_shared(&key, Arc::clone(&v1));
        let mut s2 = GraphSlots::new();
        s2.insert_arc_shared(&key, Arc::clone(&v2));
        assert!(Arc::ptr_eq(&s1.entries()[0].0, &key));
        assert!(Arc::ptr_eq(&s2.entries()[0].0, &key));
        assert!(Arc::ptr_eq(s1.get_shared("f").expect("s1 f"), &v1));
        assert!(Arc::ptr_eq(s2.get_shared("f").expect("s2 f"), &v2));
        s1.insert_arc_shared(&key, Arc::clone(&v2));
        assert!(Arc::ptr_eq(s1.get_shared("f").expect("replaced f"), &v2));
    }

    #[test]
    fn singleton_shared_reuses_key_arc_and_matches_singleton() {
        let key: Arc<str> = Arc::from("p");
        let shared = GraphSlots::singleton_shared(Arc::clone(&key), 99u64);
        let plain = GraphSlots::singleton("p", 99u64);
        assert_eq!(shared, plain);
        assert!(Arc::ptr_eq(&shared.iter_arc().next().unwrap().0, &key));
        assert!(matches!(
            shared.slots.as_deref(),
            Some(SlotStorage::OneInline(..))
        ));
        assert_eq!(
            std::mem::size_of::<GraphSlots<()>>(),
            std::mem::size_of::<usize>()
        );
    }

    #[test]
    fn inline_backed_fanout_join_alias_and_retain_avoid_cloning_records() {
        use std::collections::BTreeSet;
        let clones = Arc::new(AtomicUsize::new(0));
        let make = |tag: &str| Tracked {
            payload: tag.to_string(),
            clones: clones.clone(),
        };
        let ka: Arc<str> = Arc::from("a");
        let kb: Arc<str> = Arc::from("b");
        let kc: Arc<str> = Arc::from("c");

        let a = GraphSlots::singleton_shared(Arc::clone(&ka), make("va"));
        let b = GraphSlots::singleton_shared(Arc::clone(&kb), make("vb"));
        assert!(matches!(
            a.slots.as_deref(),
            Some(SlotStorage::OneInline(..))
        ));

        // extend_shared(OneInline, OneInline) -> PairInline (zero clone)
        let mut joined = a.clone();
        joined.extend_shared(&b);
        assert!(matches!(
            joined.slots.as_deref(),
            Some(SlotStorage::PairInline(_))
        ));
        assert_eq!(joined.keys().collect::<Vec<_>>(), vec!["a", "b"]);
        assert!(std::ptr::eq(joined.get("a").unwrap(), a.get("a").unwrap()));
        assert!(std::ptr::eq(joined.get("b").unwrap(), b.get("b").unwrap()));
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // 1-hop & 2-hop fanout preserve OneInline base (zero clone)
        let fan1 = a.with_replaced_shared_arc("b", None, Arc::new(make("fb")));
        assert!(matches!(
            fan1.slots.as_deref(),
            Some(SlotStorage::OneInlinePlus1 { .. })
        ));
        let fan2 = fan1.with_replaced_shared_arc("c", None, Arc::new(make("fc")));
        assert!(matches!(
            fan2.slots.as_deref(),
            Some(SlotStorage::OneInlinePlus2 { .. })
        ));
        assert_eq!(fan2.keys().collect::<Vec<_>>(), vec!["a", "b", "c"]);
        assert!(std::ptr::eq(fan2.get("a").unwrap(), a.get("a").unwrap()));
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // Same-name group-key insertion reuses the OneInline Arc with zero clone;
        // aliased insertion under a different key materializes a flat `One` slot
        // so the hidden original key is never retained uncharged.
        let mut same_name = GraphSlots::new();
        same_name.insert_shared_record(&ka, a.get_shared_record("a").unwrap());
        assert!(matches!(
            same_name.slots.as_deref(),
            Some(SlotStorage::OneInline(..))
        ));
        assert!(std::ptr::eq(
            same_name.get("a").unwrap(),
            a.get("a").unwrap()
        ));
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        let mut aliased = GraphSlots::new();
        aliased.insert_shared_record(&kc, a.get_shared_record("a").unwrap());
        assert!(matches!(
            aliased.slots.as_deref(),
            Some(SlotStorage::One(_))
        ));
        assert_eq!(aliased.get("c").unwrap().payload, "va");
        assert_eq!(clones.load(Ordering::Relaxed), 1);
        let clones_after_alias = clones.load(Ordering::Relaxed);

        // retain_keys shrinks PairInline / OneInlinePlus2 with zero clone
        let mut shrink_pair = joined.clone();
        shrink_pair.retain_keys(&BTreeSet::from(["b".to_string()]));
        assert!(matches!(
            shrink_pair.slots.as_deref(),
            Some(SlotStorage::OneInline(..))
        ));
        assert!(std::ptr::eq(
            shrink_pair.get("b").unwrap(),
            b.get("b").unwrap()
        ));
        assert_eq!(clones.load(Ordering::Relaxed), clones_after_alias);

        // extend_shared(OneInlinePlus1, OneInlinePlus1) with right-wins collision -> PairInlinePlus1 (zero clone)
        let mut left_join = a.with_replaced_shared_arc("b", None, Arc::new(make("lb")));
        let right_join = b.with_replaced_shared_arc("c", None, Arc::new(make("rc")));
        let clones_before_join = clones.load(Ordering::Relaxed);
        left_join.extend_shared(&right_join);
        assert!(matches!(
            left_join.slots.as_deref(),
            Some(SlotStorage::PairInlinePlus1 { .. })
        ));
        assert_eq!(left_join.keys().collect::<Vec<_>>(), vec!["a", "b", "c"]);
        assert!(std::ptr::eq(
            left_join.get("a").unwrap(),
            a.get("a").unwrap()
        ));
        assert!(std::ptr::eq(
            left_join.get("b").unwrap(),
            b.get("b").unwrap()
        ));
        assert!(std::ptr::eq(
            left_join.get("c").unwrap(),
            right_join.get("c").unwrap()
        ));
        assert_eq!(clones.load(Ordering::Relaxed), clones_before_join);

        // Single-slot left shadowed by multi-slot right reuses right Arc with zero clone/alloc.
        let mut shadowed = a.clone();
        let right_three = GraphSlots::from(BTreeMap::from([
            ("a".to_string(), make("ra")),
            ("b".to_string(), make("rb")),
            ("c".to_string(), make("rc")),
        ]));
        let clones_before_shadow = clones.load(Ordering::Relaxed);
        shadowed.extend_shared(&right_three);
        assert!(Arc::ptr_eq(
            shadowed.slots.as_ref().unwrap(),
            right_three.slots.as_ref().unwrap()
        ));
        assert_eq!(clones.load(Ordering::Relaxed), clones_before_shadow);

        let mut shrink_fan = fan2.clone();
        shrink_fan.retain_keys(&BTreeSet::from(["a".to_string(), "c".to_string()]));
        assert!(matches!(
            shrink_fan.slots.as_deref(),
            Some(SlotStorage::OneInlinePlus1 { .. })
        ));
        assert_eq!(shrink_fan.keys().collect::<Vec<_>>(), vec!["a", "c"]);
        assert!(std::ptr::eq(
            shrink_fan.get("a").unwrap(),
            a.get("a").unwrap()
        ));
        assert_eq!(clones.load(Ordering::Relaxed), clones_after_alias);
    }

    #[test]
    fn one_inline_single_slot_cow_zero_clone_and_accounting() {
        use std::collections::BTreeSet;

        let clones = Arc::new(AtomicUsize::new(0));
        let key: Arc<str> = Arc::from("r");
        let make_tracked = |tag: &str| Tracked {
            payload: tag.to_string(),
            clones: clones.clone(),
        };

        // insert_inline_shared stores empty -> OneInline, updates unique in place (0 clones).
        let mut slots = GraphSlots::new();
        slots.insert_inline_shared(&key, make_tracked("v1"));
        assert!(matches!(
            slots.slots.as_deref(),
            Some(SlotStorage::OneInline(..))
        ));
        let ptr_before = Arc::as_ptr(slots.slots.as_ref().unwrap());
        slots.insert_inline_shared(&key, make_tracked("v2"));
        assert_eq!(Arc::as_ptr(slots.slots.as_ref().unwrap()), ptr_before);
        assert_eq!(slots.get("r").unwrap().payload, "v2");
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // Shared OneInline performs CoW on replace, leaving sibling intact.
        let sibling = slots.clone();
        slots.insert_inline_shared(&key, make_tracked("v3"));
        assert_ne!(Arc::as_ptr(slots.slots.as_ref().unwrap()), ptr_before);
        assert_eq!(slots.get("r").unwrap().payload, "v3");
        assert_eq!(sibling.get("r").unwrap().payload, "v2");
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // Unique remove moves value out with zero clone; sibling discard leaves sibling intact.
        let removed = slots.remove("r").unwrap();
        assert_eq!(removed.payload, "v3");
        assert!(slots.is_empty());
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // Shared discard clears only caller handle.
        let mut temp = sibling.clone();
        temp.discard("r");
        assert!(temp.is_empty());
        assert_eq!(sibling.get("r").unwrap().payload, "v2");
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // Unique into_iter moves value out with zero clone.
        let mut unique_iter = GraphSlots::new();
        unique_iter.insert_inline_shared(&key, make_tracked("iter"));
        unique_iter.retain_keys(&BTreeSet::from(["r".to_string()]));
        assert!(unique_iter.contains_key("r"));
        let pairs: Vec<_> = unique_iter.into_iter().collect();
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].0, "r");
        assert_eq!(pairs[0].1.payload, "iter");
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // get_shared returns None on OneInline; get_shared_cloned promotes on demand.
        assert!(sibling.get_shared("r").is_none());
        assert_eq!(sibling.get_shared_cloned("r").unwrap().payload, "v2");
        assert_eq!(clones.load(Ordering::Relaxed), 1);

        // retain_keys clears OneInline when unmatched.
        let mut cleared = sibling.clone();
        cleared.retain_keys(&BTreeSet::from(["other".to_string()]));
        assert!(cleared.is_empty());
        assert_eq!(sibling.get("r").unwrap().payload, "v2");

        // Compare backing representation against the pre-OneInline baseline enum
        // for the current target and verify retained accounting across 1..=4 entries.
        enum BaselineSlotStorage<T> {
            One([Slot<T>; 1]),
            Two([Slot<T>; 2]),
            Three([Slot<T>; 3]),
            Heap(Box<[Slot<T>]>),
        }
        fn exercise_baseline_variants() -> usize {
            let slot = || (Arc::<str>::from("k"), Arc::new(0u8));
            let variants = [
                BaselineSlotStorage::One([slot()]),
                BaselineSlotStorage::Two([slot(), slot()]),
                BaselineSlotStorage::Three([slot(), slot(), slot()]),
                BaselineSlotStorage::Heap(vec![slot()].into_boxed_slice()),
            ];
            variants
                .iter()
                .map(|variant| match variant {
                    BaselineSlotStorage::One(s) => s.len(),
                    BaselineSlotStorage::Two(s) => s.len(),
                    BaselineSlotStorage::Three(s) => s.len(),
                    BaselineSlotStorage::Heap(s) => s.len(),
                })
                .sum()
        }
        assert_eq!(exercise_baseline_variants(), 7);

        let node_baseline =
            std::mem::size_of::<BaselineSlotStorage<hawdb_storage_contracts::NodeRecord>>();
        let rel_baseline =
            std::mem::size_of::<BaselineSlotStorage<hawdb_storage_contracts::RelRecord>>();
        let node_actual = std::mem::size_of::<SlotStorage<hawdb_storage_contracts::NodeRecord>>();
        let rel_actual = std::mem::size_of::<SlotStorage<hawdb_storage_contracts::RelRecord>>();
        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(node_actual, node_baseline);
            assert_eq!(rel_actual, rel_baseline);
        }
        #[cfg(not(target_pointer_width = "64"))]
        {
            assert!(node_actual >= node_baseline);
            assert!(rel_actual >= rel_baseline);
        }
        for entries in 1..=8 {
            let accounted = crate::binding::graph_slot_memory_bytes(entries);
            assert!(
                slot_storage_retained_upper_bound::<hawdb_storage_contracts::NodeRecord>(entries)
                    <= accounted,
                "NodeRecord retained bytes exceed graph_slot_memory_bytes({entries})"
            );
            assert!(
                slot_storage_retained_upper_bound::<hawdb_storage_contracts::RelRecord>(entries)
                    <= accounted,
                "RelRecord retained bytes exceed graph_slot_memory_bytes({entries})"
            );
        }
        // Verify PairInline (n=2) and PairInlinePlus1 (n=3) nested OneInline overheads
        // are explicitly accounted for within graph_slot_memory_bytes on all pointer widths.
        assert!(
            nested_inline_slot_storage_retained_bytes::<hawdb_storage_contracts::NodeRecord>(
                2, 2, 0
            ) <= crate::binding::graph_slot_memory_bytes(2)
        );
        assert!(
            nested_inline_slot_storage_retained_bytes::<hawdb_storage_contracts::RelRecord>(
                2, 2, 0
            ) <= crate::binding::graph_slot_memory_bytes(2)
        );
        assert!(
            nested_inline_slot_storage_retained_bytes::<hawdb_storage_contracts::RelRecord>(
                3, 2, 0
            ) <= crate::binding::graph_slot_memory_bytes(3)
        );
        // Verify non-nested OneResident / PairResident / OneResidentPlus1 overheads
        // stay strictly within unchanged graph_slot_memory_bytes on all pointer widths.
        assert!(
            resident_slot_storage_retained_bytes::<hawdb_storage_contracts::NodeRecord>(1, 0)
                <= crate::binding::graph_slot_memory_bytes(1)
        );
        assert!(
            resident_slot_storage_retained_bytes::<hawdb_storage_contracts::NodeRecord>(2, 0)
                <= crate::binding::graph_slot_memory_bytes(2)
        );
        assert!(
            resident_slot_storage_retained_bytes::<hawdb_storage_contracts::NodeRecord>(1, 1)
                <= crate::binding::graph_slot_memory_bytes(2)
        );
        #[cfg(target_pointer_width = "64")]
        assert_eq!(crate::binding::graph_slot_memory_bytes(2), 224);
        assert!(node_actual <= crate::binding::graph_slot_memory_bytes(1));
        assert!(rel_actual <= crate::binding::graph_slot_memory_bytes(1));
    }

    #[test]
    fn retain_keys_rewrites_unique_inline_in_place_and_preserves_shared_cow() {
        use std::collections::BTreeSet;
        let make = |n: usize| {
            let mut slots = GraphSlots::new();
            for i in 0..n {
                slots.insert(format!("v{i}"), i);
            }
            slots
        };
        let keep = |names: &[&str]| {
            names
                .iter()
                .map(|s| (*s).to_string())
                .collect::<BTreeSet<_>>()
        };

        // Unique Two -> One rewrites the same Arc<SlotStorage> in place.
        let mut two = make(2);
        let two_ptr = Arc::as_ptr(two.slots.as_ref().unwrap());
        let two_v1_key = Arc::clone(&two.entries()[1].0);
        let two_v1_val = Arc::clone(&two.entries()[1].1);
        two.retain_keys(&keep(&["v1"]));
        assert_eq!(Arc::as_ptr(two.slots.as_ref().unwrap()), two_ptr);
        assert_eq!(two.keys().collect::<Vec<_>>(), vec!["v1"]);
        assert!(Arc::ptr_eq(&two.entries()[0].0, &two_v1_key));
        assert!(Arc::ptr_eq(&two.entries()[0].1, &two_v1_val));

        // Unique Three -> Two and Three -> One rewrite in place.
        let mut three_to_two = make(3);
        let t2_ptr = Arc::as_ptr(three_to_two.slots.as_ref().unwrap());
        three_to_two.retain_keys(&keep(&["v0", "v2"]));
        assert_eq!(Arc::as_ptr(three_to_two.slots.as_ref().unwrap()), t2_ptr);
        assert_eq!(three_to_two.keys().collect::<Vec<_>>(), vec!["v0", "v2"]);

        let mut three_to_one = make(3);
        let t1_ptr = Arc::as_ptr(three_to_one.slots.as_ref().unwrap());
        three_to_one.retain_keys(&keep(&["v2"]));
        assert_eq!(Arc::as_ptr(three_to_one.slots.as_ref().unwrap()), t1_ptr);
        assert_eq!(three_to_one.keys().collect::<Vec<_>>(), vec!["v2"]);

        // Unique Three -> 0 (non-empty keep set missing all keys) clears to None.
        let mut three_to_none = make(3);
        three_to_none.retain_keys(&keep(&["missing"]));
        assert!(three_to_none.slots.is_none());

        // Unique One -> 0 clears to None; all-kept preserves ptr.
        let mut one = make(1);
        let one_ptr = Arc::as_ptr(one.slots.as_ref().unwrap());
        one.retain_keys(&keep(&["v0"]));
        assert_eq!(Arc::as_ptr(one.slots.as_ref().unwrap()), one_ptr);
        one.retain_keys(&keep(&["missing"]));
        assert!(one.slots.is_none());

        // Shared Three -> One MUST allocate a new Arc and leave sibling untouched (CoW).
        let mut shared = make(3);
        let sibling = shared.clone();
        let orig_ptr = Arc::as_ptr(shared.slots.as_ref().unwrap());
        shared.retain_keys(&keep(&["v1"]));
        assert_ne!(Arc::as_ptr(shared.slots.as_ref().unwrap()), orig_ptr);
        assert_eq!(shared.keys().collect::<Vec<_>>(), vec!["v1"]);
        assert_eq!(sibling.keys().collect::<Vec<_>>(), vec!["v0", "v1", "v2"]);
        assert_eq!(Arc::as_ptr(sibling.slots.as_ref().unwrap()), orig_ptr);

        // Shared Three -> 0 clears only the caller handle.
        let mut shared_clear = make(3);
        let sibling_clear = shared_clear.clone();
        shared_clear.retain_keys(&keep(&["missing"]));
        assert!(shared_clear.slots.is_none());
        assert_eq!(
            sibling_clear.keys().collect::<Vec<_>>(),
            vec!["v0", "v1", "v2"]
        );

        // Heap fallback (4 -> 2 -> 0) stays accurate.
        let mut heap = make(4);
        heap.retain_keys(&keep(&["v1", "v3"]));
        assert_eq!(heap.keys().collect::<Vec<_>>(), vec!["v1", "v3"]);
        heap.retain_keys(&BTreeSet::new());
        assert!(heap.slots.is_none());
    }

    #[test]
    fn replace_existing_arc_updates_in_place_and_cow_reuses_key_arc() {
        let mut slots = GraphSlots::new();
        let v1 = Arc::new(10u64);
        let v2 = Arc::new(20u64);
        let v3 = Arc::new(30u64);
        let key: Arc<str> = Arc::from("f");
        slots.insert_arc_shared(&key, Arc::clone(&v1));
        slots.insert_arc("p".to_string(), Arc::new(99u64));

        // Missing slot returns false without touching existing storage.
        let before_ptr = Arc::as_ptr(slots.slots.as_ref().unwrap());
        assert!(!slots.replace_existing_arc("missing", Arc::clone(&v2)));
        assert_eq!(Arc::as_ptr(slots.slots.as_ref().unwrap()), before_ptr);

        // Unique owner mutates slot in place with zero new SlotStorage or key allocation.
        let orig_key = Arc::clone(&slots.entries()[0].0);
        assert!(slots.replace_existing_arc("f", Arc::clone(&v2)));
        assert_eq!(Arc::as_ptr(slots.slots.as_ref().unwrap()), before_ptr);
        assert!(Arc::ptr_eq(&slots.entries()[0].0, &orig_key));
        assert!(Arc::ptr_eq(slots.get_shared("f").unwrap(), &v2));

        // Shared owner performs CoW while reusing the existing Arc<str> key and leaving sibling intact.
        let sibling = slots.clone();
        assert!(slots.replace_existing_arc("f", Arc::clone(&v3)));
        assert_ne!(Arc::as_ptr(slots.slots.as_ref().unwrap()), before_ptr);
        assert_eq!(Arc::as_ptr(sibling.slots.as_ref().unwrap()), before_ptr);
        assert!(Arc::ptr_eq(&slots.entries()[0].0, &orig_key));
        assert!(Arc::ptr_eq(slots.get_shared("f").unwrap(), &v3));
        assert!(Arc::ptr_eq(sibling.get_shared("f").unwrap(), &v2));
    }

    #[test]
    fn one_resident_preserves_zero_clone_and_cow_semantics() {
        struct WrapU64 {
            value: u64,
            _extra_meta: [usize; 2],
        }
        impl AsRef<u64> for WrapU64 {
            fn as_ref(&self) -> &u64 {
                &self.value
            }
        }
        let external = Arc::new(WrapU64 {
            value: 42,
            _extra_meta: [0; 2],
        });
        let key_a: Arc<str> = Arc::from("a");
        let key_b: Arc<str> = Arc::from("b");
        let mut resident = GraphSlots::singleton_resident(
            Arc::clone(&key_a),
            Arc::clone(&external) as Arc<dyn SharedRecordBacking<u64>>,
        );
        assert!(matches!(
            resident.slots.as_deref(),
            Some(SlotStorage::OneResident(..))
        ));
        assert_eq!(resident.get("a"), Some(&42));
        assert!(std::ptr::eq(resident.get("a").unwrap(), &external.value));

        // Extracting SharedGraphRecord detaches from SlotStorage<T> (keeps only the
        // backing Arc), accounts for ArcInner + wrapper metadata without subtracting
        // size_of::<T>(), and refuses try_unwrap.
        let handle = resident.get_shared_record("a").unwrap();
        assert_eq!(
            Arc::strong_count(resident.slots.as_ref().unwrap()),
            1,
            "SharedGraphRecord::Resident must not retain outer SlotStorage Arc"
        );
        let expected_overhead = 2 * std::mem::size_of::<usize>()
            + (std::mem::size_of::<WrapU64>() - std::mem::size_of::<u64>());
        assert_eq!(handle.retained_overhead_bytes(), expected_overhead);
        assert!(handle.try_unwrap().is_err());

        // extend_shared with another OneResident produces PairResident (non-nested) with zero clone.
        let other_ext = Arc::new(WrapU64 {
            value: 99,
            _extra_meta: [0; 2],
        });
        let other = GraphSlots::singleton_resident(
            Arc::clone(&key_b),
            Arc::clone(&other_ext) as Arc<dyn SharedRecordBacking<u64>>,
        );
        let mut joined = resident.clone();
        joined.extend_shared(&other);
        assert!(matches!(
            joined.slots.as_deref(),
            Some(SlotStorage::PairResident(..))
        ));
        assert!(std::ptr::eq(joined.get("a").unwrap(), &external.value));
        assert!(std::ptr::eq(joined.get("b").unwrap(), &other_ext.value));
        assert_eq!(
            joined
                .get_shared_record("b")
                .unwrap()
                .retained_overhead_bytes(),
            expected_overhead
        );

        // extend_shared with a plain One slot produces OneResidentPlus1 with zero clone.
        let mut with_plain = resident.clone();
        let plain = GraphSlots {
            slots: Some(Arc::new(SlotStorage::One([(
                Arc::clone(&key_b),
                Arc::new(123u64),
            )]))),
        };
        with_plain.extend_shared(&plain);
        assert!(matches!(
            with_plain.slots.as_deref(),
            Some(SlotStorage::OneResidentPlus1 { .. })
        ));
        assert!(std::ptr::eq(with_plain.get("a").unwrap(), &external.value));
        assert_eq!(with_plain.get("b"), Some(&123));

        // retain_keys shrinks PairResident back to OneResident with zero clone.
        let keep_a = std::collections::BTreeSet::from(["a".to_string()]);
        joined.retain_keys(&keep_a);
        assert!(matches!(
            joined.slots.as_deref(),
            Some(SlotStorage::OneResident(..))
        ));
        assert!(std::ptr::eq(joined.get("a").unwrap(), &external.value));

        // Overwrite via insert leaves external handle untouched.
        let prev = resident.insert("a".to_string(), 7);
        assert_eq!(prev, Some(42));
        assert_eq!(resident.get("a"), Some(&7));
        assert_eq!(external.value, 42);

        // remove returns owned clone and clears without touching external handle.
        let mut rem = GraphSlots::singleton_resident(
            Arc::clone(&key_a),
            Arc::clone(&external) as Arc<dyn SharedRecordBacking<u64>>,
        );
        assert_eq!(rem.remove("a"), Some(42));
        assert!(rem.is_empty());
        assert_eq!(external.value, 42);

        // discard clears without cloning; IntoIterator yields owned entry.
        let mut disc = GraphSlots::singleton_resident(
            Arc::clone(&key_a),
            Arc::clone(&external) as Arc<dyn SharedRecordBacking<u64>>,
        );
        disc.discard("b");
        assert_eq!(disc.len(), 1);
        disc.discard("a");
        assert!(disc.is_empty());

        let owned_entries: Vec<_> = GraphSlots::singleton_resident(
            Arc::clone(&key_a),
            Arc::clone(&external) as Arc<dyn SharedRecordBacking<u64>>,
        )
        .into_iter()
        .collect();
        assert_eq!(owned_entries, vec![("a".to_string(), 42)]);
        assert_eq!(external.value, 42);
    }

    #[test]
    fn pair_resident_pool_reuses_unique_arc_and_detaches_retained_handles() {
        #[derive(Debug)]
        struct TestResident(u64);
        impl AsRef<u64> for TestResident {
            fn as_ref(&self) -> &u64 {
                &self.0
            }
        }

        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(
                std::mem::size_of::<GraphSlots<hawdb_storage_contracts::NodeRecord>>(),
                8
            );
            assert_eq!(
                std::mem::size_of::<SlotStorage<hawdb_storage_contracts::NodeRecord>>(),
                80
            );
        }

        let key_a: Arc<str> = Arc::from("a");
        let key_b: Arc<str> = Arc::from("b");
        let key_c: Arc<str> = Arc::from("c");
        let mk = |value: u64| Arc::new(TestResident(value)) as Arc<dyn SharedRecordBacking<u64>>;
        let a1 = GraphSlots::singleton_resident(Arc::clone(&key_a), mk(1));
        let b1 = GraphSlots::singleton_resident(Arc::clone(&key_b), mk(2));
        let a2 = GraphSlots::singleton_resident(Arc::clone(&key_a), mk(10));
        let b2 = GraphSlots::singleton_resident(Arc::clone(&key_b), mk(20));
        let c1 = GraphSlots::singleton_resident(Arc::clone(&key_c), mk(30));

        let mut pool = GraphSlotPairPool::<u64>::new();

        // Batch 1: allocate a fresh PairResident, track it, and drop it (non-retaining).
        let mut pair1 = a1.clone();
        pair1.extend_shared_pooled(&b1, &mut pool);
        let pair1_ptr = Arc::as_ptr(pair1.slots.as_ref().expect("pair1"));
        let pending = pool.track_batch(std::iter::once(&pair1)).expect("tracked");
        drop(pair1);
        pool.reclaim_batch(pending);
        assert_eq!(pool.pooled_len(), 1);
        assert!(!pool.is_disabled());

        // Batch 2 (reversed key order): reuses the exact same PairResident Arc allocation.
        let mut pair2 = b2.clone();
        pair2.extend_shared_pooled(&a2, &mut pool);
        let pair2_ptr = Arc::as_ptr(pair2.slots.as_ref().expect("pair2"));
        assert_eq!(pair1_ptr, pair2_ptr);
        assert_eq!(pair2.get("a"), Some(&10));
        assert_eq!(pair2.get("b"), Some(&20));

        // Retaining consumer keeps a clone of pair2: pool must drop its handle,
        // disable itself (0 reclaimed), and never mutate the retained binding.
        let retained = pair2.clone();
        let pending = pool.track_batch(std::iter::once(&pair2)).expect("tracked");
        drop(pair2);
        pool.reclaim_batch(pending);
        assert_eq!(pool.pooled_len(), 0);
        assert!(pool.is_disabled());

        // Subsequent join allocates an independent PairResident; retained stays untouched.
        let mut pair3 = a1.clone();
        pair3.extend_shared_pooled(&c1, &mut pool);
        let pair3_ptr = Arc::as_ptr(pair3.slots.as_ref().expect("pair3"));
        assert_ne!(pair3_ptr, pair2_ptr);
        assert_eq!(retained.get("a"), Some(&10));
        assert_eq!(retained.get("b"), Some(&20));
        assert_eq!(pair3.get("a"), Some(&1));
        assert_eq!(pair3.get("c"), Some(&30));

        // Weak-ref safety: Arc::get_mut also refuses recycling when a Weak handle exists.
        let mut weak_pool = GraphSlotPairPool::<u64>::new();
        let mut pair_w = a1.clone();
        pair_w.extend_shared_pooled(&b1, &mut weak_pool);
        let weak = Arc::downgrade(pair_w.slots.as_ref().expect("pair_w"));
        let pending_w = weak_pool
            .track_batch(std::iter::once(&pair_w))
            .expect("tracked");
        drop(pair_w);
        weak_pool.reclaim_batch(pending_w);
        assert_eq!(weak_pool.pooled_len(), 0);
        assert!(weak_pool.is_disabled());
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn graph_slot_pair_pool_reuses_pair_inline_drops_payload_and_respects_retainers() {
        let key_a: Arc<str> = Arc::from("a");
        let key_b: Arc<str> = Arc::from("b");
        let key_c: Arc<str> = Arc::from("c");
        let a1 = GraphSlots::singleton_shared(Arc::clone(&key_a), String::from("alpha"));
        let b1 = GraphSlots::singleton_shared(Arc::clone(&key_b), String::from("beta"));
        let a2 = GraphSlots::singleton_shared(Arc::clone(&key_a), String::from("gamma"));
        let b2 = GraphSlots::singleton_shared(Arc::clone(&key_b), String::from("delta"));
        let c1 = GraphSlots::singleton_shared(Arc::clone(&key_c), String::from("epsilon"));

        let mut pool = GraphSlotPairPool::<String>::new();

        // Batch 1: allocate a fresh PairInline, track it, drop inputs and output,
        // and verify reclaim_batch resets the shell so inner OneInline payloads drop immediately.
        let mut pair1 = a1.clone();
        pair1.extend_shared_pooled(&b1, &mut pool);
        let pair1_ptr = Arc::as_ptr(pair1.slots.as_ref().expect("pair1"));
        let (weak_a1, weak_b1) = match pair1.slots.as_ref().expect("pair1").as_ref() {
            SlotStorage::PairInline([left, right]) => (Arc::downgrade(left), Arc::downgrade(right)),
            other => panic!("expected PairInline, got {other:?}"),
        };
        let pending = pool.track_batch(std::iter::once(&pair1)).expect("tracked");
        drop((a1, b1, pair1));
        pool.reclaim_batch(pending);
        assert_eq!(pool.pooled_len(), 1);
        assert!(!pool.is_disabled());
        assert!(
            weak_a1.upgrade().is_none() && weak_b1.upgrade().is_none(),
            "reclaimed PairInline shell must release owned OneInline payloads immediately"
        );

        // Batch 2 (reversed key order): reuses the exact same Arc shell.
        let mut pair2 = b2.clone();
        pair2.extend_shared_pooled(&a2, &mut pool);
        let pair2_ptr = Arc::as_ptr(pair2.slots.as_ref().expect("pair2"));
        assert_eq!(pair1_ptr, pair2_ptr);
        assert_eq!(pair2.get("a").map(String::as_str), Some("gamma"));
        assert_eq!(pair2.get("b").map(String::as_str), Some("delta"));

        // Retaining consumer keeps a clone of pair2: pool drops its handle,
        // disables itself, and subsequent join forks cleanly without mutating retained.
        let retained = pair2.clone();
        let pending = pool.track_batch(std::iter::once(&pair2)).expect("tracked");
        drop(pair2);
        pool.reclaim_batch(pending);
        assert_eq!(pool.pooled_len(), 0);
        assert!(pool.is_disabled());

        let mut pair3 = a2.clone();
        pair3.extend_shared_pooled(&c1, &mut pool);
        let pair3_ptr = Arc::as_ptr(pair3.slots.as_ref().expect("pair3"));
        assert_ne!(pair3_ptr, pair2_ptr);
        assert_eq!(retained.get("a").map(String::as_str), Some("gamma"));
        assert_eq!(retained.get("b").map(String::as_str), Some("delta"));
        assert_eq!(pair3.get("a").map(String::as_str), Some("gamma"));
        assert_eq!(pair3.get("c").map(String::as_str), Some("epsilon"));

        // Weak-ref safety: Arc::get_mut refuses recycling while a Weak handle exists.
        let mut weak_pool = GraphSlotPairPool::<String>::new();
        let mut pair_w = a2.clone();
        pair_w.extend_shared_pooled(&b2, &mut weak_pool);
        let weak = Arc::downgrade(pair_w.slots.as_ref().expect("pair_w"));
        let pending_w = weak_pool
            .track_batch(std::iter::once(&pair_w))
            .expect("tracked");
        drop(pair_w);
        weak_pool.reclaim_batch(pending_w);
        assert_eq!(weak_pool.pooled_len(), 0);
        assert!(weak_pool.is_disabled());
        assert!(weak.upgrade().is_none());

        #[cfg(target_pointer_width = "64")]
        assert_eq!(
            std::mem::size_of::<SlotStorage<hawdb_storage_contracts::NodeRecord>>(),
            80
        );
    }

    #[test]
    fn graph_slot_pair_pool_reuses_expand_plus1_drops_payload_and_respects_retainers() {
        let key_a: Arc<str> = Arc::from("u");
        let mut target_key: Option<Arc<str>> = None;

        // 1. OneInlinePlus1: reuse exact Arc shell, drop payload on reclaim, protect retainers.
        let base_inline = GraphSlots::singleton_shared(Arc::clone(&key_a), String::from("source"));
        let mut pool = GraphSlotPairPool::<String>::new();
        let target1 = Arc::new(String::from("target1"));
        let weak_t1 = Arc::downgrade(&target1);
        let exp1 = base_inline.with_replaced_shared_arc_pooled(
            "v",
            Some(&mut target_key),
            target1,
            &mut pool,
        );
        let ptr1 = Arc::as_ptr(exp1.slots.as_ref().expect("exp1"));
        assert!(matches!(
            exp1.slots.as_ref().expect("exp1").as_ref(),
            SlotStorage::OneInlinePlus1 { .. }
        ));
        let pending = pool.track_batch(std::iter::once(&exp1)).expect("tracked");
        drop(exp1);
        pool.reclaim_batch(pending);
        assert_eq!(pool.pooled_len(), 1);
        assert!(!pool.is_disabled());
        assert!(
            weak_t1.upgrade().is_none(),
            "reclaimed OneInlinePlus1 shell must release extra payload immediately"
        );

        let exp2 = base_inline.with_replaced_shared_arc_pooled(
            "a",
            None,
            Arc::new(String::from("target2")),
            &mut pool,
        );
        assert_eq!(Arc::as_ptr(exp2.slots.as_ref().expect("exp2")), ptr1);
        assert_eq!(exp2.get("a").map(String::as_str), Some("target2"));
        assert_eq!(exp2.get("u").map(String::as_str), Some("source"));

        let retained = exp2.clone();
        let pending = pool.track_batch(std::iter::once(&exp2)).expect("tracked");
        drop(exp2);
        pool.reclaim_batch(pending);
        assert_eq!(pool.pooled_len(), 0);
        assert!(pool.is_disabled());
        let exp3 = base_inline.with_replaced_shared_arc_pooled(
            "v",
            Some(&mut target_key),
            Arc::new(String::from("target3")),
            &mut pool,
        );
        assert_ne!(Arc::as_ptr(exp3.slots.as_ref().expect("exp3")), ptr1);
        assert_eq!(retained.get("a").map(String::as_str), Some("target2"));
        assert_eq!(retained.get("u").map(String::as_str), Some("source"));
        assert_eq!(exp3.get("v").map(String::as_str), Some("target3"));

        // 2. OneResidentPlus1: reuse exact Arc shell, drop extra payload, respect Weak & strong refs.
        #[derive(Debug)]
        struct TestResident(u64);
        impl AsRef<u64> for TestResident {
            fn as_ref(&self) -> &u64 {
                &self.0
            }
        }
        let mk_res = |v: u64| Arc::new(TestResident(v)) as Arc<dyn SharedRecordBacking<u64>>;
        let res_base = GraphSlots::singleton_resident(Arc::clone(&key_a), mk_res(7));
        let mut rpool = GraphSlotPairPool::<u64>::new();
        let rv1 = Arc::new(99u64);
        let weak_rv1 = Arc::downgrade(&rv1);
        let rexp1 = res_base.with_replaced_shared_arc_pooled("v", None, rv1, &mut rpool);
        let rptr1 = Arc::as_ptr(rexp1.slots.as_ref().expect("rexp1"));
        assert!(matches!(
            rexp1.slots.as_ref().expect("rexp1").as_ref(),
            SlotStorage::OneResidentPlus1 { .. }
        ));
        let rpending = rpool.track_batch(std::iter::once(&rexp1)).expect("tracked");
        drop(rexp1);
        rpool.reclaim_batch(rpending);
        assert_eq!(rpool.pooled_len(), 1);
        assert!(!rpool.is_disabled());
        assert!(
            weak_rv1.upgrade().is_none(),
            "reclaimed OneResidentPlus1 shell must release extra payload immediately"
        );

        let rexp2 =
            res_base.with_replaced_shared_arc_pooled("a", None, Arc::new(100u64), &mut rpool);
        assert_eq!(Arc::as_ptr(rexp2.slots.as_ref().expect("rexp2")), rptr1);
        assert_eq!(rexp2.get("a"), Some(&100));
        assert_eq!(rexp2.get("u"), Some(&7));
        let rweak = Arc::downgrade(rexp2.slots.as_ref().expect("rexp2"));
        let rpending = rpool.track_batch(std::iter::once(&rexp2)).expect("tracked");
        drop(rexp2);
        rpool.reclaim_batch(rpending);
        assert_eq!(rpool.pooled_len(), 0);
        assert!(rpool.is_disabled());
        assert!(rweak.upgrade().is_none());

        rpool.clear();
        assert_eq!(rpool.pooled_len(), 0);

        #[cfg(target_pointer_width = "64")]
        assert_eq!(
            std::mem::size_of::<SlotStorage<hawdb_storage_contracts::NodeRecord>>(),
            80
        );
    }

    #[test]
    fn one_resident_plus_inline_preserves_order_overwrite_cow_remove_retain_and_pool_reclaim() {
        #[derive(Debug)]
        struct TestResident(u64);
        impl AsRef<u64> for TestResident {
            fn as_ref(&self) -> &u64 {
                &self.0
            }
        }
        let mk_res = |v: u64| Arc::new(TestResident(v)) as Arc<dyn SharedRecordBacking<u64>>;
        let key_a: Arc<str> = Arc::from("a");
        let key_b: Arc<str> = Arc::from("b");
        let key_c: Arc<str> = Arc::from("c");

        let res_a = GraphSlots::singleton_resident(Arc::clone(&key_a), mk_res(1));
        let res_b = GraphSlots::singleton_resident(Arc::clone(&key_b), mk_res(2));
        let inl_a = GraphSlots::singleton_shared(Arc::clone(&key_a), 10u64);
        let inl_b = GraphSlots::singleton_shared(Arc::clone(&key_b), 20u64);

        // (OneResident, OneInline): lk < rk, lk > rk, and lk == rk (right wins).
        let mut lt = res_a.clone();
        lt.extend_shared(&inl_b);
        assert!(matches!(
            lt.slots.as_deref(),
            Some(SlotStorage::OneResidentPlusInline {
                resident_index: 0,
                ..
            })
        ));
        assert_eq!(
            lt.iter().map(|(k, v)| (k, *v)).collect::<Vec<_>>(),
            vec![("a", 1), ("b", 20)]
        );
        assert_eq!(lt.get("a"), Some(&1));
        assert_eq!(lt.get("b"), Some(&20));

        let mut gt = res_b.clone();
        gt.extend_shared(&inl_a);
        assert!(matches!(
            gt.slots.as_deref(),
            Some(SlotStorage::OneResidentPlusInline {
                resident_index: 1,
                ..
            })
        ));
        assert_eq!(
            gt.iter().map(|(k, v)| (k, *v)).collect::<Vec<_>>(),
            vec![("a", 10), ("b", 2)]
        );

        let mut eq_ri = res_a.clone();
        eq_ri.extend_shared(&inl_a);
        assert!(Arc::ptr_eq(
            eq_ri.slots.as_ref().expect("eq_ri"),
            inl_a.slots.as_ref().expect("inl_a")
        ));
        assert_eq!(eq_ri.get("a"), Some(&10));

        // (OneInline, OneResident): lk < rk, lk > rk, and lk == rk (right wins).
        let mut ir_lt = inl_a.clone();
        ir_lt.extend_shared(&res_b);
        assert!(matches!(
            ir_lt.slots.as_deref(),
            Some(SlotStorage::OneResidentPlusInline {
                resident_index: 1,
                ..
            })
        ));
        assert_eq!(
            ir_lt.iter().map(|(k, v)| (k, *v)).collect::<Vec<_>>(),
            vec![("a", 10), ("b", 2)]
        );

        let mut ir_eq = inl_a.clone();
        ir_eq.extend_shared(&res_a);
        assert!(Arc::ptr_eq(
            ir_eq.slots.as_ref().expect("ir_eq"),
            res_a.slots.as_ref().expect("res_a")
        ));
        assert_eq!(ir_eq.get("a"), Some(&1));

        // get_shared_record preserves Resident + Inline without cloning.
        let rec0 = lt.get_shared_record("a").expect("rec a");
        let rec1 = lt.get_shared_record("b").expect("rec b");
        assert!(matches!(rec0.0, SharedGraphRecordInner::Resident(_)));
        assert!(matches!(rec1.0, SharedGraphRecordInner::Inline(_)));
        assert_eq!(*rec0, 1);
        assert_eq!(*rec1, 20);

        // CoW update: overwrite resident side -> OneInlinePlus1, inline side -> OneResidentPlus1, 3rd key -> Three.
        let mut ow_res = lt.clone();
        ow_res.insert_arc_shared(&key_a, Arc::new(99));
        assert!(matches!(
            ow_res.slots.as_deref(),
            Some(SlotStorage::OneInlinePlus1 { .. })
        ));
        assert_eq!(ow_res.get("a"), Some(&99));
        assert_eq!(ow_res.get("b"), Some(&20));

        let mut ow_inl = lt.clone();
        ow_inl.insert_arc_shared(&key_b, Arc::new(88));
        assert!(matches!(
            ow_inl.slots.as_deref(),
            Some(SlotStorage::OneResidentPlus1 { .. })
        ));
        assert_eq!(ow_inl.get("a"), Some(&1));
        assert_eq!(ow_inl.get("b"), Some(&88));

        let mut ins3 = lt.clone();
        ins3.insert_arc_shared(&key_c, Arc::new(30));
        assert_eq!(
            ins3.iter().map(|(k, v)| (k, *v)).collect::<Vec<_>>(),
            vec![("a", 1), ("b", 20), ("c", 30)]
        );
        assert_eq!(lt.get("a"), Some(&1));
        assert_eq!(lt.get("b"), Some(&20));

        // remove: resident side -> OneInline, inline side -> OneResident.
        let mut rm_res = lt.clone();
        assert!(rm_res.remove("a").is_some());
        assert!(Arc::ptr_eq(
            rm_res.slots.as_ref().expect("rm_res"),
            inl_b.slots.as_ref().expect("inl_b")
        ));
        let mut rm_inl = lt.clone();
        assert!(rm_inl.remove("b").is_some());
        assert!(matches!(
            rm_inl.slots.as_deref(),
            Some(SlotStorage::OneResident(..))
        ));
        assert_eq!(rm_inl.get("a"), Some(&1));

        // retain: keep both, resident only, inline only, neither.
        let mut r_both = lt.clone();
        r_both.retain_keys(&["a".to_string(), "b".to_string()].into_iter().collect());
        assert!(matches!(
            r_both.slots.as_deref(),
            Some(SlotStorage::OneResidentPlusInline { .. })
        ));
        let mut r_res = lt.clone();
        r_res.retain_keys(&["a".to_string()].into_iter().collect());
        assert!(matches!(
            r_res.slots.as_deref(),
            Some(SlotStorage::OneResident(..))
        ));
        let mut r_inl = lt.clone();
        r_inl.retain_keys(&["b".to_string()].into_iter().collect());
        assert!(Arc::ptr_eq(
            r_inl.slots.as_ref().expect("r_inl"),
            inl_b.slots.as_ref().expect("inl_b")
        ));
        let mut r_none = lt.clone();
        r_none.retain_keys(&std::collections::BTreeSet::new());
        assert!(r_none.is_empty());

        // Pool reuse + reclaim drops BOTH resident handle and inline_base Arc immediately.
        let backing = Arc::new(TestResident(77));
        let weak_res = Arc::downgrade(&backing);
        let pooled_res = GraphSlots::singleton_resident(
            Arc::clone(&key_a),
            backing as Arc<dyn SharedRecordBacking<u64>>,
        );
        let pooled_inl = GraphSlots::singleton_shared(Arc::clone(&key_b), 88u64);
        let weak_inl = Arc::downgrade(pooled_inl.slots.as_ref().expect("pooled_inl"));
        let mut pool = GraphSlotPairPool::<u64>::new();
        let mut joined1 = pooled_res.clone();
        joined1.extend_shared_pooled(&pooled_inl, &mut pool);
        let ptr1 = Arc::as_ptr(joined1.slots.as_ref().expect("joined1"));
        assert!(matches!(
            joined1.slots.as_deref(),
            Some(SlotStorage::OneResidentPlusInline {
                resident_index: 0,
                ..
            })
        ));
        let pending = pool
            .track_batch(std::iter::once(&joined1))
            .expect("tracked");
        drop(joined1);
        drop(pooled_res);
        drop(pooled_inl);
        pool.reclaim_batch(pending);
        assert_eq!(pool.pooled_len(), 1);
        assert!(!pool.is_disabled());
        assert!(
            weak_res.upgrade().is_none(),
            "reclaimed OneResidentPlusInline shell must drop resident handle immediately"
        );
        assert!(
            weak_inl.upgrade().is_none(),
            "reclaimed OneResidentPlusInline shell must drop inline_base Arc immediately"
        );

        let mut joined2 = inl_a.clone();
        joined2.extend_shared_pooled(&res_b, &mut pool);
        assert_eq!(Arc::as_ptr(joined2.slots.as_ref().expect("joined2")), ptr1);
        assert_eq!(joined2.get("a"), Some(&10));
        assert_eq!(joined2.get("b"), Some(&2));

        // Retained downstream reference disables pooling cleanly.
        let retained = joined2.clone();
        let pending2 = pool
            .track_batch(std::iter::once(&joined2))
            .expect("tracked");
        drop(joined2);
        pool.reclaim_batch(pending2);
        assert_eq!(pool.pooled_len(), 0);
        assert!(pool.is_disabled());
        assert_eq!(retained.get("a"), Some(&10));
        assert_eq!(retained.get("b"), Some(&2));

        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(
                std::mem::size_of::<SlotStorage<hawdb_storage_contracts::NodeRecord>>(),
                80
            );
            assert_eq!(
                std::mem::size_of::<SlotStorage<hawdb_storage_contracts::RelRecord>>(),
                80
            );
            assert!(
                slot_storage_retained_upper_bound::<hawdb_storage_contracts::NodeRecord>(2)
                    >= nested_inline_slot_storage_retained_bytes::<
                        hawdb_storage_contracts::NodeRecord,
                    >(2, 2, 0)
            );
        }
    }
}
