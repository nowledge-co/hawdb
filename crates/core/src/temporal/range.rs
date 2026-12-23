// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Range algebra for date, local timestamp and zoned timestamp endpoints.

use std::ops::Bound::{self, Excluded, Included, Unbounded};

use super::{Date, OffsetDateTime, PlainDateTime, TemporalError, TemporalResult};

/// Discrete domains return the next value or an overflow error. Continuous
/// domains preserve open and closed endpoints even at adjacent timestamps.
pub trait RangeElement: Copy + Ord {
    fn successor(self) -> TemporalResult<Option<Self>> {
        Ok(None)
    }
}

impl RangeElement for Date {
    fn successor(self) -> TemporalResult<Option<Self>> {
        self.next_day()
            .map(Some)
            .ok_or_else(|| TemporalError::new("date range endpoint overflow"))
    }
}

impl RangeElement for PlainDateTime {}
// OffsetDateTime's native Ord and Eq compare instants, without the Cypher
// offset tie-breaker. Keep the original offset for endpoint display.
impl RangeElement for OffsetDateTime {}

/// A cut just before a value is both an inclusive lower and an exclusive
/// upper boundary. Equal cuts therefore indicate adjacency, not overlap.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Cut<T> {
    NegativeInfinity,
    Finite(T, Side),
    PositiveInfinity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Side {
    Before,
    After,
}

impl<T: RangeElement> Cut<T> {
    fn after(value: T) -> TemporalResult<Self> {
        Ok(match value.successor()? {
            Some(next) => Self::Finite(next, Side::Before),
            None => Self::Finite(value, Side::After),
        })
    }
}

/// Validated interval. Dates use canonical [lower, upper) bounds. Timestamps
/// preserve inclusivity. An empty interval differs from an unbounded one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range<T>(Option<(Cut<T>, Cut<T>)>);

impl<T: RangeElement> Range<T> {
    pub fn empty() -> Self {
        Self(None)
    }

    pub fn new(lower: Bound<T>, upper: Bound<T>) -> TemporalResult<Self> {
        if let (Included(a) | Excluded(a), Included(b) | Excluded(b)) = (lower, upper) {
            if a > b {
                return Err(TemporalError::new("range lower bound exceeds upper bound"));
            }
            // Detect empty ranges before advancing a discrete maximum.
            if a == b && (lower == Excluded(a) || upper == Excluded(b)) {
                return Ok(Self::empty());
            }
        }
        let lo = match lower {
            Unbounded => Cut::NegativeInfinity,
            Included(x) => Cut::Finite(x, Side::Before),
            Excluded(x) => Cut::after(x)?,
        };
        let hi = match upper {
            Unbounded => Cut::PositiveInfinity,
            Included(x) => Cut::after(x)?,
            Excluded(x) => Cut::Finite(x, Side::Before),
        };
        Ok(Self::from_cuts(lo, hi))
    }

    fn from_cuts(lo: Cut<T>, hi: Cut<T>) -> Self {
        Self((lo < hi).then_some((lo, hi)))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// None denotes empty. Unbounded denotes a missing limit.
    pub fn bounds(&self) -> Option<(Bound<T>, Bound<T>)> {
        let (lo, hi) = self.0?;
        let lower = match lo {
            Cut::Finite(x, Side::Before) => Included(x),
            Cut::Finite(x, Side::After) => Excluded(x),
            _ => Unbounded,
        };
        let upper = match hi {
            Cut::Finite(x, Side::Before) => Excluded(x),
            Cut::Finite(x, Side::After) => Included(x),
            _ => Unbounded,
        };
        Some((lower, upper))
    }

    pub fn contains(&self, value: T) -> bool {
        let point = Cut::Finite(value, Side::Before);
        self.0.is_some_and(|(lo, hi)| lo <= point && point < hi)
    }

    pub fn contains_range(&self, other: &Self) -> bool {
        match (self.0, other.0) {
            (_, None) => true,
            (None, _) => false,
            (Some((a, b)), Some((c, d))) => a <= c && d <= b,
        }
    }

    pub fn overlaps(&self, other: &Self) -> bool {
        !self.intersection(other).is_empty()
    }

    pub fn adjacent(&self, other: &Self) -> bool {
        matches!((self.0, other.0), (Some((a, b)), Some((c, d))) if b == c || d == a)
    }

    pub fn intersection(&self, other: &Self) -> Self {
        match (self.0, other.0) {
            (Some((a, b)), Some((c, d))) => Self::from_cuts(a.max(c), b.min(d)),
            _ => Self::empty(),
        }
    }

    /// Smallest enclosing range (PostgreSQL range_merge), including any gap.
    pub fn merge(&self, other: &Self) -> Self {
        match (self.0, other.0) {
            (None, _) => *other,
            (_, None) => *self,
            (Some((a, b)), Some((c, d))) => Self::from_cuts(a.min(c), b.max(d)),
        }
    }

    /// Exact union. A gap requires a multirange and cannot be silently filled.
    pub fn union(&self, other: &Self) -> TemporalResult<Self> {
        if let (Some((a, b)), Some((c, d))) = (self.0, other.0)
            && (b < c || d < a)
        {
            return Err(TemporalError::new("range union would not be contiguous"));
        }
        Ok(self.merge(other))
    }

    /// Exact subtraction. Reject a split rather than losing either remainder.
    pub fn difference(&self, other: &Self) -> TemporalResult<Self> {
        let (Some((a, b)), Some((c, d))) = (self.0, other.0) else {
            return Ok(*self);
        };
        if b <= c || d <= a {
            return Ok(*self);
        }
        match (a < c, d < b) {
            (true, true) => Err(TemporalError::new(
                "range difference would not be contiguous",
            )),
            (true, false) => Ok(Self::from_cuts(a, c)),
            (false, true) => Ok(Self::from_cuts(d, b)),
            (false, false) => Ok(Self::empty()),
        }
    }
}
