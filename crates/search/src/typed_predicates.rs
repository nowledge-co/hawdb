// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Typed scalar, interval-overlap, and bitemporal search predicate evaluation,
//! optional V5 segment synopses, and additive typed-query wrappers.

use crate::{
    HawDBError, Result, SearchHit, SearchOutOfCoreOutput, SearchQueryOptions, SearchResultSet,
    DEFAULT_SPACE_ID,
};
use hawdb_optimizer_predicate::{
    normalize_search_enum_value, IntervalBoundMode, MissingStartPolicy, TypedScalarOp,
    TypedSearchPredicate, TypedSearchPredicateSet, TypedSearchValue,
};
use std::collections::{BTreeMap, BTreeSet};

/// Opt-in typed predicate bundle paired with ordinary [`SearchQueryOptions`].
#[derive(Debug, Clone, PartialEq)]
pub struct TypedSearchQueryOptions {
    options: SearchQueryOptions,
    typed_predicates: TypedSearchPredicateSet,
}

impl TypedSearchQueryOptions {
    pub fn new(options: SearchQueryOptions, typed_predicates: TypedSearchPredicateSet) -> Self {
        Self {
            options,
            typed_predicates,
        }
    }

    pub fn options(&self) -> &SearchQueryOptions {
        &self.options
    }

    pub fn typed_predicates(&self) -> &TypedSearchPredicateSet {
        &self.typed_predicates
    }

    pub fn into_parts(self) -> (SearchQueryOptions, TypedSearchPredicateSet) {
        (self.options, self.typed_predicates)
    }
}

impl From<SearchQueryOptions> for TypedSearchQueryOptions {
    fn from(options: SearchQueryOptions) -> Self {
        Self::new(options, TypedSearchPredicateSet::empty())
    }
}

/// Execution diagnostics for typed search predicates.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TypedSearchPredicateReport {
    pub typed_predicate_count: usize,
    pub unsatisfiable: bool,
    pub malformed_typed_metadata_count: usize,
    pub typed_pruned_segment_count: usize,
    pub typed_synopsis_used: bool,
}

impl TypedSearchPredicateReport {
    pub(crate) fn for_predicates(predicates: &TypedSearchPredicateSet) -> Self {
        Self {
            typed_predicate_count: predicates.predicates().len(),
            unsatisfiable: predicates.is_unsatisfiable(),
            malformed_typed_metadata_count: 0,
            typed_pruned_segment_count: 0,
            typed_synopsis_used: false,
        }
    }

    pub fn to_json_value(&self) -> serde_json::Value {
        serde_json::json!({
            "typed_predicate_count": self.typed_predicate_count,
            "unsatisfiable": self.unsatisfiable,
            "malformed_typed_metadata_count": self.malformed_typed_metadata_count,
            "typed_pruned_segment_count": self.typed_pruned_segment_count,
            "typed_synopsis_used": self.typed_synopsis_used,
        })
    }
}

/// Result wrapper carrying typed-predicate diagnostics without altering [`SearchResultSet`].
#[derive(Debug, Clone, PartialEq)]
pub struct TypedSearchResultSet<H = SearchHit> {
    result: SearchResultSet<H>,
    typed_predicate_report: TypedSearchPredicateReport,
}

impl<H> TypedSearchResultSet<H> {
    pub(crate) fn new(
        result: SearchResultSet<H>,
        typed_predicate_report: TypedSearchPredicateReport,
    ) -> Self {
        Self {
            result,
            typed_predicate_report,
        }
    }

    pub fn result(&self) -> &SearchResultSet<H> {
        &self.result
    }

    pub fn into_result(self) -> SearchResultSet<H> {
        self.result
    }

    pub fn typed_predicate_report(&self) -> &TypedSearchPredicateReport {
        &self.typed_predicate_report
    }
}

/// Out-of-core search output wrapper carrying typed-predicate and hybrid plan
/// diagnostics.
#[derive(Debug, Clone, PartialEq)]
pub struct TypedSearchOutOfCoreOutput {
    output: SearchOutOfCoreOutput,
    typed_predicate_report: TypedSearchPredicateReport,
    hybrid_vector_plan_decision: Option<crate::HybridVectorPlanDecision>,
}

impl TypedSearchOutOfCoreOutput {
    pub(crate) fn new(
        output: SearchOutOfCoreOutput,
        typed_predicate_report: TypedSearchPredicateReport,
    ) -> Self {
        Self {
            output,
            typed_predicate_report,
            hybrid_vector_plan_decision: None,
        }
    }

    pub(crate) fn with_hybrid_vector_plan_decision(
        mut self,
        decision: Option<crate::HybridVectorPlanDecision>,
    ) -> Self {
        self.hybrid_vector_plan_decision = decision;
        self
    }

    pub fn output(&self) -> &SearchOutOfCoreOutput {
        &self.output
    }

    pub fn into_output(self) -> SearchOutOfCoreOutput {
        self.output
    }

    pub fn typed_predicate_report(&self) -> &TypedSearchPredicateReport {
        &self.typed_predicate_report
    }

    /// Returns the hybrid vector cost-model plan decision when vector
    /// retrieval executed (#2963).
    pub fn hybrid_vector_plan_decision(&self) -> Option<&crate::HybridVectorPlanDecision> {
        self.hybrid_vector_plan_decision.as_ref()
    }
}

/// Exact `i64` min/max synopsis for one typed metadata interpretation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct TypedI64RangeSynopsis {
    pub(crate) min_val: i64,
    pub(crate) max_val: i64,
    pub(crate) valid_count: u32,
    pub(crate) has_malformed: bool,
}

impl TypedI64RangeSynopsis {
    pub(crate) fn observe(&mut self, parsed: Option<i64>) {
        match parsed {
            Some(value) => {
                if self.valid_count == 0 {
                    self.min_val = value;
                    self.max_val = value;
                } else {
                    self.min_val = self.min_val.min(value);
                    self.max_val = self.max_val.max(value);
                }
                self.valid_count = self.valid_count.saturating_add(1);
            }
            None => {
                self.has_malformed = true;
            }
        }
    }

    pub(crate) fn validate(
        self,
        document_count: usize,
        non_null_count: u32,
        has_null: bool,
    ) -> Result<()> {
        let doc_count = u32::try_from(document_count)
            .map_err(|_| HawDBError::Storage("typed synopsis document count exceeds u32".into()))?;
        if non_null_count > doc_count {
            return Err(HawDBError::Storage(
                "typed synopsis non_null_count exceeds segment document_count".into(),
            ));
        }
        if has_null != (non_null_count < doc_count) {
            return Err(HawDBError::Storage(
                "typed synopsis has_null flag disagrees with non_null_count".into(),
            ));
        }
        if self.valid_count > non_null_count {
            return Err(HawDBError::Storage(
                "typed synopsis valid_count exceeds non_null_count".into(),
            ));
        }
        if self.has_malformed != (self.valid_count < non_null_count) {
            return Err(HawDBError::Storage(
                "typed synopsis has_malformed flag disagrees with valid_count".into(),
            ));
        }
        if self.valid_count > 0 && self.min_val > self.max_val {
            return Err(HawDBError::Storage("typed synopsis min exceeds max".into()));
        }
        Ok(())
    }
}

/// Per-field typed metadata synopsis stored in optional V5 segment descriptors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct TypedFieldSynopsis {
    pub(crate) non_null_count: u32,
    pub(crate) has_null: bool,
    pub(crate) int64: Option<TypedI64RangeSynopsis>,
    pub(crate) timestamp_millis: Option<TypedI64RangeSynopsis>,
}

impl TypedFieldSynopsis {
    pub(crate) fn observe_raw(&mut self, raw: &str) {
        self.non_null_count = self.non_null_count.saturating_add(1);
        self.int64
            .get_or_insert_with(TypedI64RangeSynopsis::default)
            .observe(parse_typed_i64(raw));
        self.timestamp_millis
            .get_or_insert_with(TypedI64RangeSynopsis::default)
            .observe(parse_typed_timestamp_millis(raw));
    }

    pub(crate) fn finalize_document_count(&mut self, document_count: usize) {
        self.has_null = (self.non_null_count as usize) < document_count;
    }

    pub(crate) fn validate_for_segment(&self, document_count: usize) -> Result<()> {
        if let Some(range) = self.int64 {
            range.validate(document_count, self.non_null_count, self.has_null)?;
        }
        if let Some(range) = self.timestamp_millis {
            range.validate(document_count, self.non_null_count, self.has_null)?;
        }
        Ok(())
    }
}

pub(crate) fn parse_typed_i64(raw: &str) -> Option<i64> {
    raw.trim().parse::<i64>().ok()
}

pub(crate) fn parse_typed_timestamp_millis(raw: &str) -> Option<i64> {
    hawdb_core::temporal::parse_metadata_millis(raw).or_else(|| raw.trim().parse::<i64>().ok())
}

pub(crate) fn parse_typed_bool(raw: &str) -> Option<bool> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("true") {
        Some(true)
    } else if trimmed.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

fn is_implicit_typed_field(field: &str) -> bool {
    matches!(field, crate::SEARCH_DOCUMENT_ID_FIELD | "space_id")
}

pub(crate) fn extract_typed_field<'a>(
    id: &'a str,
    metadata: &'a BTreeMap<String, String>,
    field: &str,
) -> Option<&'a str> {
    match field {
        crate::SEARCH_DOCUMENT_ID_FIELD => Some(id),
        "space_id" => metadata
            .get("space_id")
            .map(String::as_str)
            .filter(|value| !value.is_empty())
            .or(Some(DEFAULT_SPACE_ID)),
        _ => metadata.get(field).map(String::as_str),
    }
}

pub(crate) fn evaluate_typed_predicates(
    id: &str,
    metadata: &BTreeMap<String, String>,
    predicates: &TypedSearchPredicateSet,
    malformed_count: &mut usize,
) -> bool {
    if predicates.is_unsatisfiable() {
        return false;
    }
    predicates
        .predicates()
        .iter()
        .all(|predicate| evaluate_typed_predicate(id, metadata, predicate, malformed_count))
}

fn evaluate_typed_predicate(
    id: &str,
    metadata: &BTreeMap<String, String>,
    predicate: &TypedSearchPredicate,
    malformed_count: &mut usize,
) -> bool {
    match predicate {
        TypedSearchPredicate::Scalar { field, op } => evaluate_scalar(
            extract_typed_field(id, metadata, field.name()),
            op,
            malformed_count,
        ),
        TypedSearchPredicate::IntervalOverlaps {
            start_field,
            end_field,
            query_start,
            query_end,
            mode,
            missing_start,
        } => evaluate_interval_overlaps(
            extract_typed_field(id, metadata, start_field.name()),
            extract_typed_field(id, metadata, end_field.name()),
            *query_start,
            *query_end,
            *mode,
            *missing_start,
            malformed_count,
        ),
        TypedSearchPredicate::BitemporalAsOf {
            recorded_field,
            retracted_field,
            valid_start_field,
            valid_end_field,
            known_at_millis,
            valid_at_millis,
            mode,
        } => evaluate_bitemporal_as_of(
            extract_typed_field(id, metadata, recorded_field.name()),
            retracted_field
                .as_ref()
                .and_then(|field| extract_typed_field(id, metadata, field.name())),
            retracted_field.is_some(),
            extract_typed_field(id, metadata, valid_start_field.name()),
            extract_typed_field(id, metadata, valid_end_field.name()),
            *known_at_millis,
            *valid_at_millis,
            *mode,
            malformed_count,
        ),
    }
}

fn evaluate_scalar(raw: Option<&str>, op: &TypedScalarOp, malformed_count: &mut usize) -> bool {
    match op {
        TypedScalarOp::IsNull => raw.is_none(),
        TypedScalarOp::IsNotNull => raw.is_some(),
        TypedScalarOp::Eq(expected) => {
            compare_scalar(raw, expected, malformed_count).is_some_and(std::cmp::Ordering::is_eq)
        }
        TypedScalarOp::Ne(expected) => {
            compare_scalar(raw, expected, malformed_count).is_some_and(std::cmp::Ordering::is_ne)
        }
        TypedScalarOp::Gt(expected) => {
            compare_scalar(raw, expected, malformed_count).is_some_and(std::cmp::Ordering::is_gt)
        }
        TypedScalarOp::Gte(expected) => {
            compare_scalar(raw, expected, malformed_count).is_some_and(std::cmp::Ordering::is_ge)
        }
        TypedScalarOp::Lt(expected) => {
            compare_scalar(raw, expected, malformed_count).is_some_and(std::cmp::Ordering::is_lt)
        }
        TypedScalarOp::Lte(expected) => {
            compare_scalar(raw, expected, malformed_count).is_some_and(std::cmp::Ordering::is_le)
        }
        TypedScalarOp::In(values) => {
            if values.is_empty() {
                return false;
            }
            let Some(raw) = raw else {
                return false;
            };
            matches_scalar_set(raw, values, malformed_count).unwrap_or(false)
        }
        TypedScalarOp::NotIn(values) => {
            if values.is_empty() {
                return true;
            }
            let Some(raw) = raw else {
                return false;
            };
            matches_scalar_set(raw, values, malformed_count).is_some_and(|matched| !matched)
        }
    }
}

fn compare_scalar(
    raw: Option<&str>,
    expected: &TypedSearchValue,
    malformed_count: &mut usize,
) -> Option<std::cmp::Ordering> {
    let raw = raw?;
    match expected {
        TypedSearchValue::Int64(expected) => {
            let Some(actual) = parse_typed_i64(raw) else {
                *malformed_count = malformed_count.saturating_add(1);
                return None;
            };
            Some(actual.cmp(expected))
        }
        TypedSearchValue::TimestampMillis(expected) => {
            let Some(actual) = parse_typed_timestamp_millis(raw) else {
                *malformed_count = malformed_count.saturating_add(1);
                return None;
            };
            Some(actual.cmp(expected))
        }
        TypedSearchValue::Bool(expected) => {
            let Some(actual) = parse_typed_bool(raw) else {
                *malformed_count = malformed_count.saturating_add(1);
                return None;
            };
            Some(actual.cmp(expected))
        }
        TypedSearchValue::String(expected) => Some(raw.cmp(expected.as_str())),
        TypedSearchValue::Enum(expected) => {
            let actual = normalize_search_enum_value(raw);
            let expected = normalize_search_enum_value(expected);
            Some(actual.cmp(&expected))
        }
    }
}

fn matches_scalar_set(
    raw: &str,
    values: &BTreeSet<TypedSearchValue>,
    malformed_count: &mut usize,
) -> Option<bool> {
    let has_text = values.iter().any(|value| {
        matches!(
            value,
            TypedSearchValue::String(_) | TypedSearchValue::Enum(_)
        )
    });
    let mut parsed_any = has_text;
    let mut matched = false;
    let mut cached_i64 = None;
    let mut cached_ts = None;
    let mut cached_bool = None;
    let mut cached_enum = None;

    for expected in values {
        match expected {
            TypedSearchValue::Int64(expected) => {
                let actual = *cached_i64.get_or_insert_with(|| parse_typed_i64(raw));
                if let Some(actual) = actual {
                    parsed_any = true;
                    if actual == *expected {
                        matched = true;
                    }
                }
            }
            TypedSearchValue::TimestampMillis(expected) => {
                let actual = *cached_ts.get_or_insert_with(|| parse_typed_timestamp_millis(raw));
                if let Some(actual) = actual {
                    parsed_any = true;
                    if actual == *expected {
                        matched = true;
                    }
                }
            }
            TypedSearchValue::Bool(expected) => {
                let actual = *cached_bool.get_or_insert_with(|| parse_typed_bool(raw));
                if let Some(actual) = actual {
                    parsed_any = true;
                    if actual == *expected {
                        matched = true;
                    }
                }
            }
            TypedSearchValue::String(expected) => {
                if raw == expected.as_str() {
                    matched = true;
                }
            }
            TypedSearchValue::Enum(expected) => {
                let actual = cached_enum.get_or_insert_with(|| normalize_search_enum_value(raw));
                if *actual == normalize_search_enum_value(expected) {
                    matched = true;
                }
            }
        }
    }
    if !parsed_any {
        *malformed_count = malformed_count.saturating_add(1);
        return None;
    }
    Some(matched)
}

fn evaluate_interval_overlaps(
    raw_start: Option<&str>,
    raw_end: Option<&str>,
    query_start: Option<i64>,
    query_end: Option<i64>,
    mode: IntervalBoundMode,
    missing_start: MissingStartPolicy,
    malformed_count: &mut usize,
) -> bool {
    let doc_start = match raw_start {
        Some(raw) => match parse_typed_timestamp_millis(raw) {
            Some(value) => Some(value),
            None => {
                *malformed_count = malformed_count.saturating_add(1);
                return false;
            }
        },
        None => match missing_start {
            MissingStartPolicy::Exclude => return false,
            MissingStartPolicy::Unbounded => None,
        },
    };
    let doc_end = match raw_end {
        Some(raw) => match parse_typed_timestamp_millis(raw) {
            Some(value) => Some(value),
            None => {
                *malformed_count = malformed_count.saturating_add(1);
                return false;
            }
        },
        None => None,
    };

    if let (Some(ds), Some(de)) = (doc_start, doc_end) {
        let degenerate = match mode {
            IntervalBoundMode::HalfOpen => ds >= de,
            IntervalBoundMode::Closed => ds > de,
        };
        if degenerate {
            return false;
        }
    }

    if let (Some(qs), Some(qe)) = (query_start, query_end) {
        let empty_query = match mode {
            IntervalBoundMode::HalfOpen => qs >= qe,
            IntervalBoundMode::Closed => qs > qe,
        };
        if empty_query {
            return false;
        }
    }

    match mode {
        IntervalBoundMode::HalfOpen => {
            query_end.is_none_or(|qe| doc_start.is_none_or(|ds| ds < qe))
                && query_start.is_none_or(|qs| doc_end.is_none_or(|de| de > qs))
        }
        IntervalBoundMode::Closed => {
            query_end.is_none_or(|qe| doc_start.is_none_or(|ds| ds <= qe))
                && query_start.is_none_or(|qs| doc_end.is_none_or(|de| de >= qs))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn evaluate_bitemporal_as_of(
    raw_recorded: Option<&str>,
    raw_retracted: Option<&str>,
    has_retracted_field: bool,
    raw_valid_start: Option<&str>,
    raw_valid_end: Option<&str>,
    known_at_millis: i64,
    valid_at_millis: i64,
    mode: IntervalBoundMode,
    malformed_count: &mut usize,
) -> bool {
    let Some(raw_recorded) = raw_recorded else {
        return false;
    };
    let Some(recorded) = parse_typed_timestamp_millis(raw_recorded) else {
        *malformed_count = malformed_count.saturating_add(1);
        return false;
    };
    if recorded > known_at_millis {
        return false;
    }

    if has_retracted_field && let Some(raw_retracted) = raw_retracted {
        let Some(retracted) = parse_typed_timestamp_millis(raw_retracted) else {
            *malformed_count = malformed_count.saturating_add(1);
            return false;
        };
        if retracted <= known_at_millis {
            return false;
        }
    }

    let Some(raw_valid_start) = raw_valid_start else {
        return false;
    };
    let Some(valid_start) = parse_typed_timestamp_millis(raw_valid_start) else {
        *malformed_count = malformed_count.saturating_add(1);
        return false;
    };
    let valid_end = match raw_valid_end {
        Some(raw) => match parse_typed_timestamp_millis(raw) {
            Some(value) => Some(value),
            None => {
                *malformed_count = malformed_count.saturating_add(1);
                return false;
            }
        },
        None => None,
    };

    if let Some(ve) = valid_end {
        let degenerate = match mode {
            IntervalBoundMode::HalfOpen => valid_start >= ve,
            IntervalBoundMode::Closed => valid_start > ve,
        };
        if degenerate {
            return false;
        }
    }

    match mode {
        IntervalBoundMode::HalfOpen => {
            valid_start <= valid_at_millis && valid_end.is_none_or(|ve| valid_at_millis < ve)
        }
        IntervalBoundMode::Closed => {
            valid_start <= valid_at_millis && valid_end.is_none_or(|ve| valid_at_millis <= ve)
        }
    }
}

pub(crate) fn segment_may_match_typed_predicates(
    document_count: usize,
    synopses: &BTreeMap<String, TypedFieldSynopsis>,
    has_typed_synopsis: bool,
    predicates: &TypedSearchPredicateSet,
) -> bool {
    if predicates.is_unsatisfiable() {
        return false;
    }
    if predicates.is_empty() {
        return true;
    }
    if !has_typed_synopsis {
        return true;
    }
    if document_count == 0 {
        return false;
    }
    predicates
        .predicates()
        .iter()
        .all(|predicate| predicate_may_match_synopsis(synopses, predicate))
}

fn predicate_may_match_synopsis(
    synopses: &BTreeMap<String, TypedFieldSynopsis>,
    predicate: &TypedSearchPredicate,
) -> bool {
    match predicate {
        TypedSearchPredicate::Scalar { field, op } => {
            scalar_may_match_synopsis(field.name(), synopses.get(field.name()), op)
        }
        TypedSearchPredicate::IntervalOverlaps {
            start_field,
            end_field,
            query_start,
            query_end,
            mode,
            missing_start,
        } => interval_may_match_synopsis(
            start_field.name(),
            end_field.name(),
            synopses,
            *query_start,
            *query_end,
            *mode,
            *missing_start,
        ),
        TypedSearchPredicate::BitemporalAsOf {
            recorded_field,
            retracted_field,
            valid_start_field,
            valid_end_field,
            known_at_millis,
            valid_at_millis,
            mode,
        } => bitemporal_may_match_synopsis(
            recorded_field.name(),
            retracted_field.as_ref().map(|field| field.name()),
            valid_start_field.name(),
            valid_end_field.name(),
            synopses,
            *known_at_millis,
            *valid_at_millis,
            *mode,
        ),
    }
}

fn range_for_value<'a>(
    syn: &'a TypedFieldSynopsis,
    value: &TypedSearchValue,
) -> Option<(i64, &'a TypedI64RangeSynopsis)> {
    match value {
        TypedSearchValue::Int64(v) => syn.int64.as_ref().map(|range| (*v, range)),
        TypedSearchValue::TimestampMillis(v) => {
            syn.timestamp_millis.as_ref().map(|range| (*v, range))
        }
        TypedSearchValue::Bool(_) | TypedSearchValue::String(_) | TypedSearchValue::Enum(_) => None,
    }
}

fn scalar_may_match_synopsis(
    field: &str,
    syn: Option<&TypedFieldSynopsis>,
    op: &TypedScalarOp,
) -> bool {
    let implicit = is_implicit_typed_field(field);
    match op {
        TypedScalarOp::IsNull => implicit || syn.is_none_or(|s| s.has_null),
        TypedScalarOp::IsNotNull => implicit || syn.is_some_and(|s| s.non_null_count > 0),
        TypedScalarOp::Eq(expected) => {
            if implicit {
                return true;
            }
            let Some(syn) = syn else {
                return false;
            };
            if let Some((v, range)) = range_for_value(syn, expected) {
                return range.valid_count > 0 && range.min_val <= v && v <= range.max_val;
            }
            true
        }
        TypedScalarOp::Ne(expected) => {
            if implicit {
                return true;
            }
            let Some(syn) = syn else {
                return false;
            };
            if let Some((v, range)) = range_for_value(syn, expected) {
                return range.valid_count > 0 && !(range.min_val == v && range.max_val == v);
            }
            true
        }
        TypedScalarOp::Gt(expected) => {
            if implicit {
                return true;
            }
            let Some(syn) = syn else {
                return false;
            };
            if let Some((v, range)) = range_for_value(syn, expected) {
                return range.valid_count > 0 && range.max_val > v;
            }
            true
        }
        TypedScalarOp::Gte(expected) => {
            if implicit {
                return true;
            }
            let Some(syn) = syn else {
                return false;
            };
            if let Some((v, range)) = range_for_value(syn, expected) {
                return range.valid_count > 0 && range.max_val >= v;
            }
            true
        }
        TypedScalarOp::Lt(expected) => {
            if implicit {
                return true;
            }
            let Some(syn) = syn else {
                return false;
            };
            if let Some((v, range)) = range_for_value(syn, expected) {
                return range.valid_count > 0 && range.min_val < v;
            }
            true
        }
        TypedScalarOp::Lte(expected) => {
            if implicit {
                return true;
            }
            let Some(syn) = syn else {
                return false;
            };
            if let Some((v, range)) = range_for_value(syn, expected) {
                return range.valid_count > 0 && range.min_val <= v;
            }
            true
        }
        TypedScalarOp::In(values) => {
            if values.is_empty() {
                return false;
            }
            if implicit {
                return true;
            }
            let Some(syn) = syn else {
                return false;
            };
            values
                .iter()
                .any(|value| match range_for_value(syn, value) {
                    Some((v, range)) => {
                        range.valid_count > 0 && range.min_val <= v && v <= range.max_val
                    }
                    None => true,
                })
        }
        TypedScalarOp::NotIn(values) => {
            if values.is_empty() {
                return true;
            }
            if implicit {
                return true;
            }
            let Some(syn) = syn else {
                return false;
            };
            let all_i64 = values
                .iter()
                .all(|value| matches!(value, TypedSearchValue::Int64(_)));
            if all_i64 && let Some(range) = syn.int64 {
                if range.valid_count == 0 {
                    return false;
                }
                if range.min_val == range.max_val
                    && values.contains(&TypedSearchValue::Int64(range.min_val))
                {
                    return false;
                }
            }
            let all_ts = values
                .iter()
                .all(|value| matches!(value, TypedSearchValue::TimestampMillis(_)));
            if all_ts && let Some(range) = syn.timestamp_millis {
                if range.valid_count == 0 {
                    return false;
                }
                if range.min_val == range.max_val
                    && values.contains(&TypedSearchValue::TimestampMillis(range.min_val))
                {
                    return false;
                }
            }
            true
        }
    }
}

fn interval_may_match_synopsis(
    start_field: &str,
    end_field: &str,
    synopses: &BTreeMap<String, TypedFieldSynopsis>,
    query_start: Option<i64>,
    query_end: Option<i64>,
    mode: IntervalBoundMode,
    missing_start: MissingStartPolicy,
) -> bool {
    if !is_implicit_typed_field(start_field) {
        match synopses.get(start_field) {
            None if missing_start == MissingStartPolicy::Exclude => return false,
            Some(start_syn) => {
                if let Some(ts) = start_syn.timestamp_millis {
                    let all_must_parse =
                        missing_start == MissingStartPolicy::Exclude || !start_syn.has_null;
                    if all_must_parse && ts.valid_count == 0 {
                        return false;
                    }
                    if all_must_parse && let Some(qe) = query_end {
                        let disjoint = match mode {
                            IntervalBoundMode::HalfOpen => ts.min_val >= qe,
                            IntervalBoundMode::Closed => ts.min_val > qe,
                        };
                        if disjoint {
                            return false;
                        }
                    }
                }
            }
            None => {}
        }
    }

    if !is_implicit_typed_field(end_field)
        && let Some(end_syn) = synopses.get(end_field)
        && !end_syn.has_null
        && let Some(ts) = end_syn.timestamp_millis
    {
        if ts.valid_count == 0 {
            return false;
        }
        if let Some(qs) = query_start {
            let disjoint = match mode {
                IntervalBoundMode::HalfOpen => ts.max_val <= qs,
                IntervalBoundMode::Closed => ts.max_val < qs,
            };
            if disjoint {
                return false;
            }
        }
    }

    true
}

#[allow(clippy::too_many_arguments)]
fn bitemporal_may_match_synopsis(
    recorded_field: &str,
    retracted_field: Option<&str>,
    valid_start_field: &str,
    valid_end_field: &str,
    synopses: &BTreeMap<String, TypedFieldSynopsis>,
    known_at_millis: i64,
    valid_at_millis: i64,
    mode: IntervalBoundMode,
) -> bool {
    if !is_implicit_typed_field(recorded_field) {
        let Some(rec_syn) = synopses.get(recorded_field) else {
            return false;
        };
        if let Some(ts) = rec_syn.timestamp_millis
            && (ts.valid_count == 0 || ts.min_val > known_at_millis)
        {
            return false;
        }
    }

    if let Some(rf) = retracted_field
        && !is_implicit_typed_field(rf)
        && let Some(ret_syn) = synopses.get(rf)
        && !ret_syn.has_null
        && let Some(ts) = ret_syn.timestamp_millis
        && (ts.valid_count == 0 || ts.max_val <= known_at_millis)
    {
        return false;
    }

    if !is_implicit_typed_field(valid_start_field) {
        let Some(vs_syn) = synopses.get(valid_start_field) else {
            return false;
        };
        if let Some(ts) = vs_syn.timestamp_millis
            && (ts.valid_count == 0 || ts.min_val > valid_at_millis)
        {
            return false;
        }
    }

    if !is_implicit_typed_field(valid_end_field)
        && let Some(ve_syn) = synopses.get(valid_end_field)
        && !ve_syn.has_null
        && let Some(ts) = ve_syn.timestamp_millis
    {
        if ts.valid_count == 0 {
            return false;
        }
        let expired = match mode {
            IntervalBoundMode::HalfOpen => ts.max_val <= valid_at_millis,
            IntervalBoundMode::Closed => ts.max_val < valid_at_millis,
        };
        if expired {
            return false;
        }
    }

    true
}

pub(crate) fn build_in_memory_typed_synopses<'a>(
    documents: impl Iterator<Item = (&'a str, &'a BTreeMap<String, String>)>,
    fields: &BTreeSet<&str>,
) -> (usize, BTreeMap<String, TypedFieldSynopsis>) {
    let mut document_count = 0usize;
    let mut synopses = BTreeMap::<String, TypedFieldSynopsis>::new();
    for (id, metadata) in documents {
        document_count = document_count.saturating_add(1);
        for field in fields {
            if let Some(raw) = extract_typed_field(id, metadata, field) {
                synopses
                    .entry((*field).to_string())
                    .or_default()
                    .observe_raw(raw);
            }
        }
    }
    for synopsis in synopses.values_mut() {
        synopsis.finalize_document_count(document_count);
    }
    (document_count, synopses)
}

#[cfg(test)]
mod integration_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_optimizer_predicate::{
        IntervalBoundMode, MissingStartPolicy, TypedSearchPredicate, TypedSearchValue,
    };

    fn meta(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn interval_overlaps_respects_mode_missing_start_degenerate_and_malformed() {
        let half_open =
            TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
                "valid_from",
                "valid_to",
                Some(100),
                Some(200),
                IntervalBoundMode::HalfOpen,
                MissingStartPolicy::Exclude,
            )]);
        let mut malformed = 0;
        assert!(evaluate_typed_predicates(
            "doc:1",
            &meta(&[("valid_from", "150"), ("valid_to", "250")]),
            &half_open,
            &mut malformed
        ));
        assert!(evaluate_typed_predicates(
            "doc:2",
            &meta(&[("valid_from", "150")]),
            &half_open,
            &mut malformed
        ));
        assert!(!evaluate_typed_predicates(
            "doc:3",
            &meta(&[("valid_from", "200"), ("valid_to", "300")]),
            &half_open,
            &mut malformed
        ));
        assert!(!evaluate_typed_predicates(
            "doc:4",
            &meta(&[("valid_from", "50"), ("valid_to", "100")]),
            &half_open,
            &mut malformed
        ));
        assert!(!evaluate_typed_predicates(
            "doc:5",
            &meta(&[("valid_from", "150"), ("valid_to", "150")]),
            &half_open,
            &mut malformed
        ));
        assert!(!evaluate_typed_predicates(
            "doc:6",
            &meta(&[("valid_to", "250")]),
            &half_open,
            &mut malformed
        ));
        assert_eq!(malformed, 0);
        assert!(!evaluate_typed_predicates(
            "doc:7",
            &meta(&[("valid_from", "not-a-timestamp")]),
            &half_open,
            &mut malformed
        ));
        assert_eq!(malformed, 1);

        let unbounded_closed =
            TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
                "valid_from",
                "valid_to",
                Some(100),
                Some(200),
                IntervalBoundMode::Closed,
                MissingStartPolicy::Unbounded,
            )]);
        assert!(evaluate_typed_predicates(
            "doc:8",
            &meta(&[("valid_to", "100")]),
            &unbounded_closed,
            &mut malformed
        ));
        assert!(evaluate_typed_predicates(
            "doc:9",
            &meta(&[("valid_from", "200"), ("valid_to", "200")]),
            &unbounded_closed,
            &mut malformed
        ));
    }

    #[test]
    fn bitemporal_as_of_gates_known_at_before_valid_at_and_fails_closed() {
        let pred = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::bitemporal_as_of(
            "recorded_at",
            Some("retracted_at"),
            "valid_from",
            "valid_to",
            500,
            250,
            IntervalBoundMode::HalfOpen,
        )]);
        let mut malformed = 0;
        assert!(evaluate_typed_predicates(
            "doc:live",
            &meta(&[
                ("recorded_at", "400"),
                ("valid_from", "200"),
                ("valid_to", "300"),
            ]),
            &pred,
            &mut malformed
        ));
        assert!(evaluate_typed_predicates(
            "doc:later-retracted",
            &meta(&[
                ("recorded_at", "400"),
                ("retracted_at", "501"),
                ("valid_from", "200"),
            ]),
            &pred,
            &mut malformed
        ));
        assert!(!evaluate_typed_predicates(
            "doc:retracted-at-known",
            &meta(&[
                ("recorded_at", "400"),
                ("retracted_at", "500"),
                ("valid_from", "200"),
            ]),
            &pred,
            &mut malformed
        ));
        assert!(!evaluate_typed_predicates(
            "doc:not-yet-recorded",
            &meta(&[("recorded_at", "501"), ("valid_from", "200")]),
            &pred,
            &mut malformed
        ));
        assert!(!evaluate_typed_predicates(
            "doc:bad-retracted",
            &meta(&[
                ("recorded_at", "400"),
                ("retracted_at", "oops"),
                ("valid_from", "200"),
            ]),
            &pred,
            &mut malformed
        ));
        assert_eq!(malformed, 1);
    }

    #[test]
    fn synopsis_prunes_disjoint_intervals_and_large_i64_without_false_skips() {
        let large_lo = 9_007_199_254_740_993_i64; // 2^53 + 1
        let large_hi = 9_007_199_254_740_995_i64; // 2^53 + 3
        let syn = BTreeMap::from([
            (
                "big_id".to_string(),
                TypedFieldSynopsis {
                    non_null_count: 2,
                    has_null: false,
                    int64: Some(TypedI64RangeSynopsis {
                        min_val: large_lo,
                        max_val: large_lo + 1,
                        valid_count: 2,
                        has_malformed: false,
                    }),
                    timestamp_millis: None,
                },
            ),
            (
                "valid_from".to_string(),
                TypedFieldSynopsis {
                    non_null_count: 2,
                    has_null: false,
                    int64: None,
                    timestamp_millis: Some(TypedI64RangeSynopsis {
                        min_val: 500,
                        max_val: 700,
                        valid_count: 2,
                        has_malformed: false,
                    }),
                },
            ),
            (
                "valid_to".to_string(),
                TypedFieldSynopsis {
                    non_null_count: 2,
                    has_null: false,
                    int64: None,
                    timestamp_millis: Some(TypedI64RangeSynopsis {
                        min_val: 600,
                        max_val: 800,
                        valid_count: 2,
                        has_malformed: false,
                    }),
                },
            ),
        ]);

        let big_pred = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::eq(
            "big_id",
            TypedSearchValue::Int64(large_hi),
        )]);
        assert!(!segment_may_match_typed_predicates(
            2, &syn, true, &big_pred
        ));
        // V1 fallback (has_typed_synopsis == false) must never prune.
        assert!(segment_may_match_typed_predicates(
            2, &syn, false, &big_pred
        ));

        let disjoint_interval =
            TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
                "valid_from",
                "valid_to",
                Some(100),
                Some(500),
                IntervalBoundMode::HalfOpen,
                MissingStartPolicy::Exclude,
            )]);
        assert!(!segment_may_match_typed_predicates(
            2,
            &syn,
            true,
            &disjoint_interval
        ));
    }

    #[test]
    fn scalar_ops_handle_large_i64_bool_enum_string_and_nulls() {
        let mut malformed = 0;
        let large_a = 9_007_199_254_740_992_i64; // 2^53
        let large_b = 9_007_199_254_740_993_i64; // 2^53 + 1
        let m = meta(&[
            ("big", &large_b.to_string()),
            ("flag", "TRUE"),
            ("state", " Active "),
            ("tag", "Exact"),
        ]);
        assert!(evaluate_typed_predicates(
            "doc:1",
            &m,
            &TypedSearchPredicateSet::new(vec![
                TypedSearchPredicate::gt("big", TypedSearchValue::Int64(large_a)),
                TypedSearchPredicate::eq("flag", TypedSearchValue::Bool(true)),
                TypedSearchPredicate::eq("state", TypedSearchValue::Enum("active".into())),
                TypedSearchPredicate::eq("tag", TypedSearchValue::String("Exact".into())),
                TypedSearchPredicate::is_null("missing"),
                TypedSearchPredicate::is_not_null("big"),
            ]),
            &mut malformed
        ));
        assert_eq!(malformed, 0);
        assert!(!evaluate_typed_predicates(
            "doc:1",
            &m,
            &TypedSearchPredicateSet::new(vec![TypedSearchPredicate::eq(
                "big",
                TypedSearchValue::Int64(large_a),
            )]),
            &mut malformed
        ));
        assert!(!evaluate_typed_predicates(
            "doc:1",
            &m,
            &TypedSearchPredicateSet::new(vec![TypedSearchPredicate::ne(
                "missing",
                TypedSearchValue::Int64(1),
            )]),
            &mut malformed
        ));
        assert!(!evaluate_typed_predicates(
            "doc:1",
            &m,
            &TypedSearchPredicateSet::new(vec![TypedSearchPredicate::not_in_list(
                "missing",
                [TypedSearchValue::Int64(1)],
            )]),
            &mut malformed
        ));
        assert!(evaluate_typed_predicates(
            "doc:1",
            &m,
            &TypedSearchPredicateSet::new(vec![TypedSearchPredicate::not_in_list(
                "big",
                [TypedSearchValue::Int64(large_a)],
            )]),
            &mut malformed
        ));
    }

    #[test]
    fn synopsis_never_prunes_open_end_or_unbounded_null_start_or_implicit_fields() {
        let syn = BTreeMap::from([
            (
                "valid_from".to_string(),
                TypedFieldSynopsis {
                    non_null_count: 1,
                    has_null: true,
                    int64: None,
                    timestamp_millis: Some(TypedI64RangeSynopsis {
                        min_val: 500,
                        max_val: 500,
                        valid_count: 1,
                        has_malformed: false,
                    }),
                },
            ),
            (
                "valid_to".to_string(),
                TypedFieldSynopsis {
                    non_null_count: 1,
                    has_null: true,
                    int64: None,
                    timestamp_millis: Some(TypedI64RangeSynopsis {
                        min_val: 100,
                        max_val: 100,
                        valid_count: 1,
                        has_malformed: false,
                    }),
                },
            ),
        ]);
        let unbounded =
            TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
                "valid_from",
                "valid_to",
                Some(200),
                Some(300),
                IntervalBoundMode::HalfOpen,
                MissingStartPolicy::Unbounded,
            )]);
        assert!(segment_may_match_typed_predicates(
            2, &syn, true, &unbounded
        ));

        let implicit_eq = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::eq(
            "space_id",
            TypedSearchValue::String("default".into()),
        )]);
        assert!(segment_may_match_typed_predicates(
            2,
            &BTreeMap::new(),
            true,
            &implicit_eq
        ));
    }

    #[test]
    fn ne_and_not_in_handle_malformed_and_mixed_types_conservatively() {
        let mut malformed = 0usize;
        let ne_int = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::ne(
            "score",
            TypedSearchValue::Int64(5),
        )]);
        assert!(!evaluate_typed_predicates(
            "doc:bad",
            &meta(&[("score", "not-an-int")]),
            &ne_int,
            &mut malformed
        ));
        assert_eq!(malformed, 1);

        let mixed_not_in = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::not_in_list(
            "tag_or_num",
            vec![
                TypedSearchValue::Int64(5),
                TypedSearchValue::String("bar".into()),
            ],
        )]);
        let mut mixed_malformed = 0usize;
        assert!(evaluate_typed_predicates(
            "doc:text",
            &meta(&[("tag_or_num", "not-an-int")]),
            &mixed_not_in,
            &mut mixed_malformed
        ));
        assert_eq!(mixed_malformed, 0);

        // Malformed values fail closed on Ne/NotIn, so a segment with zero
        // valid values or only excluded values may be safely pruned.
        let malformed_only_syn = BTreeMap::from([(
            "score".to_string(),
            TypedFieldSynopsis {
                non_null_count: 1,
                has_null: false,
                int64: Some(TypedI64RangeSynopsis {
                    min_val: 0,
                    max_val: 0,
                    valid_count: 0,
                    has_malformed: true,
                }),
                timestamp_millis: None,
            },
        )]);
        assert!(!segment_may_match_typed_predicates(
            1,
            &malformed_only_syn,
            true,
            &ne_int
        ));
        let not_in_int = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::not_in_list(
            "score",
            vec![TypedSearchValue::Int64(5)],
        )]);
        assert!(!segment_may_match_typed_predicates(
            1,
            &malformed_only_syn,
            true,
            &not_in_int
        ));
        // When a valid value outside the excluded set exists alongside
        // malformed data, the segment must not be pruned.
        let mixed_valid_malformed_syn = BTreeMap::from([(
            "score".to_string(),
            TypedFieldSynopsis {
                non_null_count: 2,
                has_null: false,
                int64: Some(TypedI64RangeSynopsis {
                    min_val: 6,
                    max_val: 6,
                    valid_count: 1,
                    has_malformed: true,
                }),
                timestamp_millis: None,
            },
        )]);
        assert!(segment_may_match_typed_predicates(
            2,
            &mixed_valid_malformed_syn,
            true,
            &ne_int
        ));
        assert!(segment_may_match_typed_predicates(
            2,
            &mixed_valid_malformed_syn,
            true,
            &not_in_int
        ));
    }
}
