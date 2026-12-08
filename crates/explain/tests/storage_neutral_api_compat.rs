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

//! Downstream compile-compatibility checks for `hawdb-explain` as a standalone
//! storage-neutral crate (without `hawdb-executor` or `hawdb-storage`).

use std::fmt::Display;

#[derive(Debug, Clone, PartialEq, Eq)]
struct CustomExecutionOutput {
    row_count: usize,
}

fn accept_explain_output(_: &hawdb_explain::ExplainOutput) {}

fn accept_explain_analyze_generic<T>(output: &hawdb_explain::ExplainAnalyzeOutput<T>) -> String {
    output.to_string()
}

fn accept_explain_analyze_custom(
    output: &hawdb_explain::ExplainAnalyzeOutput<CustomExecutionOutput>,
) -> usize {
    output.output.row_count
}

fn accept_nowledge_graph_explain(_: &hawdb_explain::NowledgeGraphExplainOutput) {}

fn assert_display_clone_eq<T: Display + Clone + PartialEq>() {}

fn assert_debug_clone_eq<T: std::fmt::Debug + Clone + PartialEq>() {}

#[test]
fn standalone_hawdb_explain_public_paths_compile_without_storage_or_executor() {
    let _ = accept_explain_output as fn(&hawdb_explain::ExplainOutput);
    let _ = accept_explain_analyze_generic::<CustomExecutionOutput>
        as fn(&hawdb_explain::ExplainAnalyzeOutput<CustomExecutionOutput>) -> String;
    let _ = accept_explain_analyze_custom
        as fn(&hawdb_explain::ExplainAnalyzeOutput<CustomExecutionOutput>) -> usize;
    let _ = accept_nowledge_graph_explain as fn(&hawdb_explain::NowledgeGraphExplainOutput);

    assert_display_clone_eq::<hawdb_explain::ExplainOutput>();
    assert_display_clone_eq::<hawdb_explain::ExplainAnalyzeOutput<CustomExecutionOutput>>();
    assert_debug_clone_eq::<hawdb_explain::NowledgeGraphExplainOutput>();
}
