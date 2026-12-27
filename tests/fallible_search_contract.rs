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

use hawdb::*;
use std::fmt::Debug;

fn disabled_index() -> SearchIndex {
    let mut index = SearchIndex::in_memory();
    index.set_runtime_capabilities(
        RuntimeCapabilities::default()
            .with(RuntimeCapability::FullTextSearch, false)
            .with(RuntimeCapability::VectorSearch, false),
    );
    index
}

fn required(mode: SearchMode) -> RuntimeCapability {
    match mode {
        SearchMode::Text | SearchMode::Hybrid => RuntimeCapability::FullTextSearch,
        SearchMode::Vector => RuntimeCapability::VectorSearch,
    }
}

fn unavailable<T: Debug>(result: Result<T>, mode: SearchMode) {
    assert_eq!(
        result.unwrap_err(),
        HawDBError::CapabilityUnavailable {
            capability: required(mode)
        }
    );
}

#[test]
fn search_index_capability_unavailable_fails_closed() {
    let index = disabled_index();
    let embedding = [1.0, 0.0];
    let options = SearchQueryOptions {
        limit: 5,
        offset: 0,
        rank_window: None,
        fusion_weights: SearchFusionWeights::default(),
        metadata_filters: Default::default(),
        policy_epoch: None,
    };
    for mode in [SearchMode::Text, SearchMode::Vector, SearchMode::Hybrid] {
        unavailable(
            index.try_search_with_options("graph", Some(&embedding), mode, options.clone()),
            mode,
        );
    }
}

#[cfg(feature = "nowledge-integration")]
#[test]
fn projection_candidate_readiness_and_shadow_methods_fail_closed() {
    let projection = SearchProjection::from_index(disabled_index());
    let readiness = SearchCandidateReadinessOptions::lancedb_replacement_candidate_read();
    for mode in [SearchMode::Text, SearchMode::Vector, SearchMode::Hybrid] {
        let mut request = SearchCandidateRequest::text("graph", 5);
        request.mode = mode;
        request.query_embedding = Some(vec![1.0, 0.0]);
        unavailable(projection.search_candidates(&request), mode);
        unavailable(projection.search_candidates_with_report(&request), mode);
        unavailable(
            projection.search_candidate_readiness(&request, &readiness),
            mode,
        );
        unavailable(
            projection.search_candidate_shadow_evidence(&request, ["memory:first"]),
            mode,
        );
        unavailable(
            projection.search_candidate_shadow_evidence_json(&request, ["memory:first"]),
            mode,
        );
    }
}

#[cfg(feature = "nowledge-integration")]
#[test]
fn embedded_store_and_handle_propagate_errors_and_release_admission() {
    let graph = EmbeddedGraph::from_database(Database::new(), GraphMode::WritableCutover);
    let store = EmbeddedStore::new(graph, Some(SearchProjection::from_index(disabled_index())));
    let readiness = SearchCandidateReadinessOptions::lancedb_replacement_candidate_read();
    for mode in [SearchMode::Text, SearchMode::Vector, SearchMode::Hybrid] {
        let mut candidate = SearchCandidateRequest::text("graph", 5);
        candidate.mode = mode;
        candidate.query_embedding = Some(vec![1.0, 0.0]);
        unavailable(store.search_candidates(&candidate), mode);
        unavailable(
            store.search_candidate_readiness(&candidate, &readiness),
            mode,
        );
        unavailable(
            store.search_candidate_shadow_evidence_json(&candidate, ["memory:first"]),
            mode,
        );
    }
    let handle = EmbeddedStoreHandle::new(store).unwrap();
    for mode in [SearchMode::Text, SearchMode::Vector, SearchMode::Hybrid] {
        let mut candidate = SearchCandidateRequest::text("graph", 5);
        candidate.mode = mode;
        candidate.query_embedding = Some(vec![1.0, 0.0]);
        unavailable(handle.search_candidates(&candidate), mode);
        unavailable(handle.search_candidates_with_report(&candidate), mode);
        unavailable(
            handle.search_candidate_readiness(&candidate, &readiness),
            mode,
        );
        unavailable(
            handle.search_candidate_shadow_evidence_json(&candidate, ["memory:first"]),
            mode,
        );
    }
    let resources = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(resources.admissions, resources.completions);
    assert_eq!(resources.active_foreground_io_slots, 0);
    assert_eq!(resources.admitted_memory_bytes, 0);
}

#[cfg(all(feature = "full-text-search", feature = "nowledge-integration"))]
fn fixture(config: DatabaseConfig) -> (Database, SearchIndex) {
    let mut db = Database::new_with_config(config);
    db.query("CREATE (:Memory {id: 'first', title: 'Graph', content: 'graph evidence', embedding: [1.0, 0.0]})").unwrap();
    let mut index = SearchIndex::in_memory();
    db.rebuild_search_projection(&mut index, SearchRebuildOptions::default())
        .unwrap();
    (db, index)
}

#[cfg(all(feature = "full-text-search", feature = "nowledge-integration"))]
#[test]
fn enabled_facades_preserve_complete_results_and_reports() {
    let (_, index) = fixture(DatabaseConfig::default());
    let readiness = SearchCandidateReadinessOptions::lancedb_replacement_candidate_read();
    let projection = SearchProjection::from_index(index);
    let request = SearchCandidateRequest::text("graph", 5);
    let expected = projection
        .try_search_candidates_with_report(&request)
        .unwrap();
    assert_eq!(
        projection.search_candidates_with_report(&request).unwrap(),
        expected
    );
    let checked: ExhaustiveSearchCandidates<'_> = expected.require_exhaustive().unwrap();
    assert_eq!(checked.hits(), expected.accept_bounded().hits.as_slice());
    assert_eq!(checked.report(), expected.report());
    assert_eq!(projection.search_candidates(&request).unwrap(), expected);
    assert_eq!(
        projection
            .search_candidate_readiness(&request, &readiness)
            .unwrap(),
        expected.readiness_report(&readiness)
    );
    let ids: Vec<_> = expected
        .accept_bounded()
        .hits
        .iter()
        .map(|hit| hit.id.as_str())
        .collect();
    let mut accumulator = SearchCandidateShadowAccumulator::new();
    accumulator.record_search_candidate_output(ids.clone(), &expected);
    let evidence = accumulator.evidence();
    assert_eq!(
        projection
            .search_candidate_shadow_evidence(&request, ids.clone())
            .unwrap(),
        evidence
    );
    assert_eq!(
        projection
            .search_candidate_shadow_evidence_json(&request, ids)
            .unwrap(),
        evidence.json()
    );
}

#[cfg(all(feature = "full-text-search", feature = "nowledge-integration"))]
#[test]
fn checked_candidate_consumption_is_available_through_the_public_facade() {
    let (_, index) = fixture(DatabaseConfig::default());
    let projection = SearchProjection::from_index(index);
    let bounded = projection
        .search_candidates_with_report(&SearchCandidateRequest::text("graph", 0))
        .unwrap();
    assert_eq!(bounded.accept_bounded().hits.len(), 0);
    assert!(matches!(
        bounded.require_exhaustive(),
        Err(SearchCandidateExhaustionError::ResultWindowLimited)
    ));
    let accepted: BoundedSearchCandidateOutput = bounded.into_bounded();
    assert_eq!(accepted.result.hits.len(), 0);
    assert!(accepted.report.truncated);
    assert_eq!(accepted.report.returned_hit_count, 0);
    let absent = projection
        .search_candidates_with_report(&SearchCandidateRequest::text("unmatchedzz", 16))
        .unwrap();
    assert!(absent.require_exhaustive().unwrap().hits().is_empty());
    let ordinary = projection
        .search_candidates(&SearchCandidateRequest::text("graph", 16))
        .unwrap();
    assert_eq!(ordinary.require_exhaustive().unwrap().hits().len(), 1);
}
