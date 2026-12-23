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

//! Search predicate normalization and pushdown contracts.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

pub mod predicate;
pub mod typed;
pub use predicate::{
    normalize_search_enum_value, push_search_predicates, search_field_is_enum_like, SearchFieldRef,
    SearchPredicate, SearchPredicateConstructionError, SearchPredicateOp,
    SearchPredicateParseError, SearchPredicatePushdown, SearchPredicateSet, SearchScalarValue,
    SearchScanPredicateSupport,
};
pub use typed::{
    IntervalBoundMode, MissingStartPolicy, TypedScalarOp, TypedSearchPredicate,
    TypedSearchPredicateSet, TypedSearchValue,
};
