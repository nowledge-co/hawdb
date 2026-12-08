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

//! Downstream compile-compatibility checks across the root `hawdb` facade and
//! the re-exported contracts in `hawdb-explain`, `hawdb-storage`, and
//! `hawdb-executor`.

use hawdb::Database;

fn inspect_root_facade_explain_analyze(output: &hawdb::ExplainAnalyzeOutput) -> String {
    output.to_string()
}

fn inspect_api_facade_explain_analyze(output: &hawdb::api::ExplainAnalyzeOutput) -> usize {
    output.output.rows.len()
}

fn inspect_direct_explain_analyze(
    output: &hawdb_explain::ExplainAnalyzeOutput<hawdb_executor::QueryOutput>,
) -> &'static str {
    output.statement_kind
}

fn inspect_explain_output(_: &hawdb::api::ExplainOutput, _: &hawdb_explain::ExplainOutput) {}

fn inspect_nowledge_graph_explain(
    _: &hawdb::NowledgeGraphExplainOutput,
    _: &hawdb::api::NowledgeGraphExplainOutput,
    _: &hawdb_explain::NowledgeGraphExplainOutput,
) {
}

#[test]
fn facade_and_reexported_contract_paths_remain_source_compatible() {
    let mut db = Database::new();
    db.query("CREATE (:Item {id: 1})")
        .expect("seed node should succeed");
    let analyzed: hawdb::ExplainAnalyzeOutput = db
        .explain_analyze_query("MATCH (n:Item) RETURN n.id AS id")
        .expect("explain analyze should succeed");

    // Concrete facade paths (`hawdb::ExplainAnalyzeOutput` and
    // `hawdb::api::ExplainAnalyzeOutput`) require no generic arguments and are
    // type-identical to `hawdb_explain::ExplainAnalyzeOutput<hawdb_executor::QueryOutput>`.
    let rendered = inspect_root_facade_explain_analyze(&analyzed);
    assert!(!rendered.is_empty());
    assert_eq!(inspect_api_facade_explain_analyze(&analyzed), 1);
    assert!(!inspect_direct_explain_analyze(&analyzed).is_empty());

    let explained: hawdb::api::ExplainOutput = db
        .explain_query("MATCH (n:Item) RETURN n.id AS id")
        .expect("explain should succeed");
    inspect_explain_output(&explained, &explained);
    let _ = inspect_nowledge_graph_explain
        as fn(
            &hawdb::NowledgeGraphExplainOutput,
            &hawdb::api::NowledgeGraphExplainOutput,
            &hawdb_explain::NowledgeGraphExplainOutput,
        );

    // Re-exported storage-contracts paths on `hawdb_storage`.
    let _report: Option<hawdb_storage::scan::ScanPruningReport> = None;
    let _strategy = hawdb_storage::scan::ScanPruningStrategy::FullLabelScan;
    let _target = hawdb_storage::scan::ScanPruningTargetKind::Node;
    let _control = hawdb_storage::scan::GraphScanControl::Continue;

    let payload = b"payload";
    let digest = hawdb_storage::immutable_object::identity_digest(
        hawdb_storage::immutable_object::ObjectKind::CheckpointBlock,
        2,
        payload,
    );
    let mut hasher = hawdb_storage::immutable_object::identity_hasher(
        hawdb_storage::immutable_object::ObjectKind::CheckpointBlock,
        2,
        payload.len() as u64,
    );
    hasher.update(payload);
    assert_eq!(digest, hasher.finish().sha256);
    let obj_ref = hawdb_storage::immutable_object::ObjectReference::for_bytes(
        hawdb_storage::immutable_object::ObjectKind::CheckpointBlock,
        2,
        payload,
    );
    assert_eq!(obj_ref.byte_length, payload.len() as u64);
    assert_eq!(obj_ref.sha256, digest);

    // Re-exported execution-report paths on `hawdb_executor`.
    let _profile: Option<
        hawdb_executor::ReadExecutionProfile<hawdb_storage::scan::ScanPruningReport>,
    > = None;
    let _cardinality: Option<hawdb_executor::OperatorCardinalityProfile> = None;
    let _blocking: Option<hawdb_executor::BlockingOperatorMemoryReport> = None;
    let _pipeline: Option<hawdb_executor::PipelineMemoryReport> = None;
    let _graph_report: Option<hawdb_executor::GraphExpansionExecutionReport> = None;
    let _graph_truncation: Option<hawdb_executor::GraphExpansionTruncationReason> = None;
    let _grouped: Option<hawdb_executor::GroupedEvidenceExecutionReport> = None;
    let _text_seed: Option<hawdb_executor::TextSeedExecutionReport> = None;
    let _text_source: Option<hawdb_executor::TextSeedSourceReport> = None;
    let _vector_report: Option<hawdb_executor::VectorExecutionReport> = None;
    let _vector_backend: Option<hawdb_executor::VectorExecutionBackend> = None;
    let _vector_compression: Option<hawdb_executor::VectorCompressionMode> = None;
    let _vector_fallback: Option<hawdb_executor::VectorFallbackReasonCode> = None;
    let _vector_score: Option<hawdb_executor::VectorScoreSource> = None;
    let _vector_scan: Option<hawdb_executor::VectorCandidateScanMetrics> = None;
}
