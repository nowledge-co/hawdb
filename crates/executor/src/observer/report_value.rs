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

//! Value encoding for execution reports exposed through the embedded facade.

pub use hawdb_plan_cypher::execution_reports::report_value::{
    blocking_operator_memory_report_value, graph_expansion_report_value,
    grouped_evidence_report_value, pipeline_memory_report_value, text_seed_execution_report_value,
    vector_execution_report_value,
};
pub use hawdb_storage_contracts::scan::scan_pruning_report_value;

#[cfg(test)]
use crate as report_types;
#[cfg(test)]
mod tests;
