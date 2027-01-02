// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Typed scalar, interval-overlap, and bitemporal search predicate IR.

use crate::predicate::SearchFieldRef;
use std::collections::BTreeSet;

/// Typed scalar metadata value for [`TypedSearchPredicate::Scalar`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TypedSearchValue {
    Int64(i64),
    TimestampMillis(i64),
    Bool(bool),
    String(String),
    Enum(String),
}

/// Endpoint inclusivity for interval-overlap and bitemporal validity checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum IntervalBoundMode {
    /// Half-open `[start, end)`.
    #[default]
    HalfOpen,
    /// Closed `[start, end]`.
    Closed,
}

/// Handling of missing or NULL `start_field` values in [`TypedSearchPredicate::IntervalOverlaps`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum MissingStartPolicy {
    /// Documents without `start_field` do not match.
    #[default]
    Exclude,
    /// Missing `start_field` represents `-infinity`.
    Unbounded,
}

/// Typed scalar comparison operators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypedScalarOp {
    Eq(TypedSearchValue),
    Ne(TypedSearchValue),
    In(BTreeSet<TypedSearchValue>),
    NotIn(BTreeSet<TypedSearchValue>),
    Gt(TypedSearchValue),
    Gte(TypedSearchValue),
    Lt(TypedSearchValue),
    Lte(TypedSearchValue),
    IsNull,
    IsNotNull,
}

/// Typed search predicate evaluated before lexical/ANN Top-K truncation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypedSearchPredicate {
    Scalar {
        field: SearchFieldRef,
        op: TypedScalarOp,
    },
    IntervalOverlaps {
        start_field: SearchFieldRef,
        end_field: SearchFieldRef,
        query_start: Option<i64>,
        query_end: Option<i64>,
        mode: IntervalBoundMode,
        missing_start: MissingStartPolicy,
    },
    BitemporalAsOf {
        recorded_field: SearchFieldRef,
        retracted_field: Option<SearchFieldRef>,
        valid_start_field: SearchFieldRef,
        valid_end_field: SearchFieldRef,
        known_at_millis: i64,
        valid_at_millis: i64,
        mode: IntervalBoundMode,
    },
}

impl TypedSearchPredicate {
    pub fn scalar(field: impl Into<String>, op: TypedScalarOp) -> Self {
        Self::Scalar {
            field: SearchFieldRef::new(field),
            op,
        }
    }

    pub fn eq(field: impl Into<String>, value: TypedSearchValue) -> Self {
        Self::scalar(field, TypedScalarOp::Eq(value))
    }

    pub fn ne(field: impl Into<String>, value: TypedSearchValue) -> Self {
        Self::scalar(field, TypedScalarOp::Ne(value))
    }

    pub fn in_list(
        field: impl Into<String>,
        values: impl IntoIterator<Item = TypedSearchValue>,
    ) -> Self {
        Self::scalar(field, TypedScalarOp::In(values.into_iter().collect()))
    }

    pub fn not_in_list(
        field: impl Into<String>,
        values: impl IntoIterator<Item = TypedSearchValue>,
    ) -> Self {
        Self::scalar(field, TypedScalarOp::NotIn(values.into_iter().collect()))
    }

    pub fn gt(field: impl Into<String>, value: TypedSearchValue) -> Self {
        Self::scalar(field, TypedScalarOp::Gt(value))
    }

    pub fn gte(field: impl Into<String>, value: TypedSearchValue) -> Self {
        Self::scalar(field, TypedScalarOp::Gte(value))
    }

    pub fn lt(field: impl Into<String>, value: TypedSearchValue) -> Self {
        Self::scalar(field, TypedScalarOp::Lt(value))
    }

    pub fn lte(field: impl Into<String>, value: TypedSearchValue) -> Self {
        Self::scalar(field, TypedScalarOp::Lte(value))
    }

    pub fn is_null(field: impl Into<String>) -> Self {
        Self::scalar(field, TypedScalarOp::IsNull)
    }

    pub fn is_not_null(field: impl Into<String>) -> Self {
        Self::scalar(field, TypedScalarOp::IsNotNull)
    }

    pub fn interval_overlaps(
        start_field: impl Into<String>,
        end_field: impl Into<String>,
        query_start: Option<i64>,
        query_end: Option<i64>,
        mode: IntervalBoundMode,
        missing_start: MissingStartPolicy,
    ) -> Self {
        Self::IntervalOverlaps {
            start_field: SearchFieldRef::new(start_field),
            end_field: SearchFieldRef::new(end_field),
            query_start,
            query_end,
            mode,
            missing_start,
        }
    }

    pub fn bitemporal_as_of(
        recorded_field: impl Into<String>,
        retracted_field: Option<impl Into<String>>,
        valid_start_field: impl Into<String>,
        valid_end_field: impl Into<String>,
        known_at_millis: i64,
        valid_at_millis: i64,
        mode: IntervalBoundMode,
    ) -> Self {
        Self::BitemporalAsOf {
            recorded_field: SearchFieldRef::new(recorded_field),
            retracted_field: retracted_field.map(SearchFieldRef::new),
            valid_start_field: SearchFieldRef::new(valid_start_field),
            valid_end_field: SearchFieldRef::new(valid_end_field),
            known_at_millis,
            valid_at_millis,
            mode,
        }
    }

    pub fn referenced_fields<'a>(&'a self, out: &mut BTreeSet<&'a str>) {
        match self {
            Self::Scalar { field, .. } => {
                out.insert(field.name());
            }
            Self::IntervalOverlaps {
                start_field,
                end_field,
                ..
            } => {
                out.insert(start_field.name());
                out.insert(end_field.name());
            }
            Self::BitemporalAsOf {
                recorded_field,
                retracted_field,
                valid_start_field,
                valid_end_field,
                ..
            } => {
                out.insert(recorded_field.name());
                if let Some(retracted_field) = retracted_field {
                    out.insert(retracted_field.name());
                }
                out.insert(valid_start_field.name());
                out.insert(valid_end_field.name());
            }
        }
    }

    fn is_trivially_unsatisfiable(&self) -> bool {
        match self {
            Self::Scalar {
                op: TypedScalarOp::In(values),
                ..
            } => values.is_empty(),
            Self::IntervalOverlaps {
                query_start: Some(start),
                query_end: Some(end),
                mode,
                ..
            } => match mode {
                IntervalBoundMode::HalfOpen => start >= end,
                IntervalBoundMode::Closed => start > end,
            },
            Self::Scalar { .. } | Self::IntervalOverlaps { .. } | Self::BitemporalAsOf { .. } => {
                false
            }
        }
    }
}

/// Conjunction of typed search predicates with unsatisfiable normalization.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TypedSearchPredicateSet {
    predicates: Vec<TypedSearchPredicate>,
    unsatisfiable: bool,
}

impl TypedSearchPredicateSet {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn unsatisfiable() -> Self {
        Self {
            predicates: Vec::new(),
            unsatisfiable: true,
        }
    }

    pub fn new(predicates: Vec<TypedSearchPredicate>) -> Self {
        if predicates
            .iter()
            .any(TypedSearchPredicate::is_trivially_unsatisfiable)
        {
            return Self::unsatisfiable();
        }
        Self {
            predicates,
            unsatisfiable: false,
        }
    }

    pub fn with_predicate(mut self, predicate: TypedSearchPredicate) -> Self {
        if self.unsatisfiable || predicate.is_trivially_unsatisfiable() {
            return Self::unsatisfiable();
        }
        self.predicates.push(predicate);
        self
    }

    pub fn predicates(&self) -> &[TypedSearchPredicate] {
        &self.predicates
    }

    pub fn is_empty(&self) -> bool {
        self.predicates.is_empty() && !self.unsatisfiable
    }

    pub fn is_unsatisfiable(&self) -> bool {
        self.unsatisfiable
    }

    pub fn referenced_fields(&self) -> BTreeSet<&str> {
        let mut fields = BTreeSet::new();
        for predicate in &self.predicates {
            predicate.referenced_fields(&mut fields);
        }
        fields
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_empty_in_and_empty_intervals_to_unsatisfiable() {
        let empty_in = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::in_list(
            "priority",
            Vec::<TypedSearchValue>::new(),
        )]);
        assert!(empty_in.is_unsatisfiable());
        assert!(!empty_in.is_empty());
        assert!(empty_in.predicates().is_empty());

        let half_open_empty =
            TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
                "valid_from",
                "valid_to",
                Some(100),
                Some(100),
                IntervalBoundMode::HalfOpen,
                MissingStartPolicy::Exclude,
            )]);
        assert!(half_open_empty.is_unsatisfiable());

        let half_open_inverted =
            TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
                "valid_from",
                "valid_to",
                Some(101),
                Some(100),
                IntervalBoundMode::HalfOpen,
                MissingStartPolicy::Unbounded,
            )]);
        assert!(half_open_inverted.is_unsatisfiable());

        let closed_point =
            TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
                "valid_from",
                "valid_to",
                Some(100),
                Some(100),
                IntervalBoundMode::Closed,
                MissingStartPolicy::Exclude,
            )]);
        assert!(!closed_point.is_unsatisfiable());
        assert_eq!(closed_point.predicates().len(), 1);

        let closed_inverted =
            TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
                "valid_from",
                "valid_to",
                Some(101),
                Some(100),
                IntervalBoundMode::Closed,
                MissingStartPolicy::Exclude,
            )]);
        assert!(closed_inverted.is_unsatisfiable());
    }

    #[test]
    fn referenced_fields_collects_all_predicate_axes() {
        let set = TypedSearchPredicateSet::new(vec![
            TypedSearchPredicate::eq("priority", TypedSearchValue::Int64(5)),
            TypedSearchPredicate::interval_overlaps(
                "valid_from",
                "valid_to",
                Some(10),
                Some(20),
                IntervalBoundMode::HalfOpen,
                MissingStartPolicy::Exclude,
            ),
            TypedSearchPredicate::bitemporal_as_of(
                "recorded_at",
                Some("retracted_at"),
                "fact_start",
                "fact_end",
                50,
                40,
                IntervalBoundMode::Closed,
            ),
        ]);
        let fields = set.referenced_fields();
        assert_eq!(
            fields.into_iter().collect::<Vec<_>>(),
            vec![
                "fact_end",
                "fact_start",
                "priority",
                "recorded_at",
                "retracted_at",
                "valid_from",
                "valid_to",
            ]
        );
    }

    #[test]
    fn with_predicate_preserves_unsatisfiable_state() {
        let set = TypedSearchPredicateSet::unsatisfiable()
            .with_predicate(TypedSearchPredicate::eq("a", TypedSearchValue::Bool(true)));
        assert!(set.is_unsatisfiable());
        assert!(set.predicates().is_empty());
    }
}
