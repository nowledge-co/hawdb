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

//! Storage-neutral scan pruning and visitor control contracts.

use hawdb_core::{LabelId, RelTypeId, Value};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanPruningStrategy {
    FullLabelScan,
    ExactCount,
    Empty,
    IdEq,
    IdIn,
    IdRange,
    PropertyEq {
        property: String,
    },
    PropertyNotEq {
        property: String,
    },
    PropertyMissingOrNull {
        property: String,
    },
    PropertyExists {
        property: String,
    },
    PropertyDefaultIfNullEq {
        property: String,
    },
    PropertyDefaultIfNullNotEq {
        property: String,
    },
    PropertyIn {
        property: String,
    },
    CompositePropertyEq {
        properties: Vec<String>,
    },
    CompositePropertyRange {
        properties: Vec<String>,
    },
    CompositePropertyOrdered {
        properties: Vec<String>,
        descending: bool,
        continuation: bool,
    },
    PropertyRange {
        property: String,
    },
    FullText {
        property: String,
    },
    OrUnion,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanPruningTargetKind {
    Node,
    Relationship,
}

impl ScanPruningTargetKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Relationship => "relationship",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanPruningReport {
    pub target_kind: ScanPruningTargetKind,
    pub label_id: Option<LabelId>,
    pub rel_type_id: Option<RelTypeId>,
    pub strategy: ScanPruningStrategy,
    pub pruned: bool,
    pub exact_empty: bool,
    pub candidate_count_before_pruning: usize,
    pub pruned_candidate_count: usize,
    pub candidate_count_before_filter: usize,
    pub output_count: usize,
    pub filtered_out_count: usize,
}

/// Control flow a bounded graph scan visitor returns to the scan driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphScanControl {
    Continue,
    Stop,
}

#[doc(hidden)]
pub fn scan_pruning_report_value(report: &ScanPruningReport) -> Value {
    Value::Map(BTreeMap::from([
        (
            "target_kind".to_string(),
            Value::String(report.target_kind.as_str().to_string()),
        ),
        (
            "label_id".to_string(),
            report
                .label_id
                .map(|label_id| Value::Int(i64::from(label_id.0)))
                .unwrap_or(Value::Null),
        ),
        (
            "rel_type_id".to_string(),
            report
                .rel_type_id
                .map(|rel_type_id| Value::Int(i64::from(rel_type_id.0)))
                .unwrap_or(Value::Null),
        ),
        (
            "strategy".to_string(),
            scan_pruning_strategy_value(&report.strategy),
        ),
        ("pruned".to_string(), Value::Bool(report.pruned)),
        ("exact_empty".to_string(), Value::Bool(report.exact_empty)),
        (
            "candidate_count_before_pruning".to_string(),
            usize_value(report.candidate_count_before_pruning),
        ),
        (
            "pruned_candidate_count".to_string(),
            usize_value(report.pruned_candidate_count),
        ),
        (
            "candidate_count_before_filter".to_string(),
            usize_value(report.candidate_count_before_filter),
        ),
        ("output_count".to_string(), usize_value(report.output_count)),
        (
            "filtered_out_count".to_string(),
            usize_value(report.filtered_out_count),
        ),
    ]))
}

fn scan_pruning_strategy_value(strategy: &ScanPruningStrategy) -> Value {
    match strategy {
        ScanPruningStrategy::FullLabelScan => {
            Value::Map(BTreeMap::from([kind_value_pair("full_label_scan")]))
        }
        ScanPruningStrategy::ExactCount => {
            Value::Map(BTreeMap::from([kind_value_pair("exact_count")]))
        }
        ScanPruningStrategy::Empty => Value::Map(BTreeMap::from([kind_value_pair("empty")])),
        ScanPruningStrategy::IdEq => Value::Map(BTreeMap::from([kind_value_pair("id_eq")])),
        ScanPruningStrategy::IdIn => Value::Map(BTreeMap::from([kind_value_pair("id_in")])),
        ScanPruningStrategy::IdRange => Value::Map(BTreeMap::from([kind_value_pair("id_range")])),
        ScanPruningStrategy::PropertyEq { property } => {
            scan_pruning_property_strategy_value("property_eq", property)
        }
        ScanPruningStrategy::PropertyNotEq { property } => {
            scan_pruning_property_strategy_value("property_not_eq", property)
        }
        ScanPruningStrategy::PropertyMissingOrNull { property } => {
            scan_pruning_property_strategy_value("property_missing_or_null", property)
        }
        ScanPruningStrategy::PropertyExists { property } => {
            scan_pruning_property_strategy_value("property_exists", property)
        }
        ScanPruningStrategy::PropertyDefaultIfNullEq { property } => {
            scan_pruning_property_strategy_value("property_default_if_null_eq", property)
        }
        ScanPruningStrategy::PropertyDefaultIfNullNotEq { property } => {
            scan_pruning_property_strategy_value("property_default_if_null_not_eq", property)
        }
        ScanPruningStrategy::PropertyIn { property } => {
            scan_pruning_property_strategy_value("property_in", property)
        }
        ScanPruningStrategy::CompositePropertyEq { properties } => Value::Map(BTreeMap::from([
            kind_value_pair("composite_property_eq"),
            (
                "properties".to_string(),
                Value::List(properties.iter().cloned().map(Value::String).collect()),
            ),
        ])),
        ScanPruningStrategy::CompositePropertyRange { properties } => Value::Map(BTreeMap::from([
            (
                "kind".to_string(),
                Value::String("composite_property_range".to_string()),
            ),
            (
                "properties".to_string(),
                Value::List(properties.iter().cloned().map(Value::String).collect()),
            ),
        ])),
        ScanPruningStrategy::CompositePropertyOrdered {
            properties,
            descending,
            continuation,
        } => Value::Map(BTreeMap::from([
            kind_value_pair("composite_property_ordered"),
            (
                "properties".into(),
                Value::List(properties.iter().cloned().map(Value::String).collect()),
            ),
            ("descending".into(), Value::Bool(*descending)),
            ("continuation".into(), Value::Bool(*continuation)),
        ])),
        ScanPruningStrategy::PropertyRange { property } => {
            scan_pruning_property_strategy_value("property_range", property)
        }
        ScanPruningStrategy::FullText { property } => {
            scan_pruning_property_strategy_value("full_text", property)
        }
        ScanPruningStrategy::OrUnion => Value::Map(BTreeMap::from([kind_value_pair("or_union")])),
    }
}

fn scan_pruning_property_strategy_value(kind: &str, property: &str) -> Value {
    Value::Map(BTreeMap::from([
        kind_value_pair(kind),
        ("property".to_string(), Value::String(property.to_string())),
    ]))
}

fn kind_value_pair(kind: &str) -> (String, Value) {
    ("kind".to_string(), Value::String(kind.to_string()))
}

fn usize_value(value: usize) -> Value {
    Value::Int(i64::try_from(value).unwrap_or(i64::MAX))
}
