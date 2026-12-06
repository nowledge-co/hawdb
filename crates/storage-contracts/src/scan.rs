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

use hawdb_core::{LabelId, RelTypeId};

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
