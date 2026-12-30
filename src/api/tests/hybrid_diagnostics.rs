// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use crate::{Database, Value};

#[cfg(feature = "nowledge-integration")]
mod ooc_diagnostics {
    use crate::{
        EmbeddedReadSnapshotBudget, EmbeddedStoreHandle, EmbeddedStoreOpenOptions, GraphMode,
        IncrementalSearchMaintenanceOptions, SearchCandidateRequest, SearchDocument, SearchMode,
        SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
        SearchProjectionKind, SearchProjectionRow, TypedSearchPredicate, TypedSearchPredicateSet,
        TypedSearchValue,
    };
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TestTempDir(PathBuf);

    impl TestTempDir {
        fn new(prefix: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path =
                std::env::temp_dir().join(format!("{prefix}-{}-{nanos}", std::process::id()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for TestTempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn make_memory_doc(
        id: &str,
        space: &str,
        importance: i64,
        text: &str,
        embedding: Vec<f32>,
    ) -> SearchDocument {
        let mut metadata = BTreeMap::new();
        metadata.insert("space_id".to_string(), space.to_string());
        metadata.insert("importance".to_string(), importance.to_string());
        SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: id.to_string(),
            title: format!("memory {id}"),
            body: text.to_string(),
            embedding: Some(embedding),
            source_id: None,
            metadata,
        }
        .into_document()
    }

    #[test]
    fn hybrid_execution_diagnostics_expose_paths_work_and_underfill_for_ooc_search() {
        let dir = TestTempDir::new("hawdb-hybrid-diag");
        let search_dir = dir.path().join("search_projection");
        std::fs::create_dir(&search_dir).unwrap();

        let mut docs = Vec::with_capacity(24);
        for i in 0..24usize {
            let space = if i < 6 { "space_hot" } else { "space_cold" };
            let importance = if i % 2 == 0 { 90 } else { 20 };
            let text = if i < 4 {
                format!("memory planner diskann query target doc {i}")
            } else {
                format!("background note archive entry {i}")
            };
            let angle = (i as f32) * 0.12;
            let vec = vec![angle.cos(), angle.sin(), 0.0, 0.0];
            docs.push(make_memory_doc(
                &format!("m{i:03}"),
                space,
                importance,
                &text,
                vec,
            ));
        }
        docs.sort_by(|a, b| a.id.cmp(&b.id));

        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &search_dir,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        for doc in docs {
            writer.push(doc).unwrap();
        }
        writer.finish().unwrap();

        let (handle, _) = EmbeddedStoreHandle::open_with_options(
            EmbeddedStoreOpenOptions::with_search_projection(
                dir.path().join("graph"),
                &search_dir,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default()),
        )
        .unwrap();

        let budget = EmbeddedReadSnapshotBudget {
            max_rows: 1024,
            max_payload_bytes: 16 * 1024 * 1024,
        };

        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                let mut filters = BTreeMap::new();
                filters.insert("kind".to_string(), "memory".to_string());
                filters.insert("space_id".to_string(), "space_hot".to_string());
                let typed = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::gte(
                    "importance",
                    TypedSearchValue::Int64(80),
                )]);

                let req = SearchCandidateRequest::hybrid(
                    "memory planner diskann",
                    vec![1.0, 0.0, 0.0, 0.0],
                    10,
                )
                .with_metadata_filters(filters)
                .with_exact_vector_search()
                .with_typed_predicates(typed);
                let out = snapshot.search_typed_candidates_with_report(&req)?;
                let diag = out.execution_diagnostics();

                assert_eq!(diag.mode, SearchMode::Hybrid);
                assert_eq!(diag.document_count, 24);
                assert_eq!(diag.actual_eligible_rows, 3);
                assert_eq!(diag.requested_limit, 10);
                assert_eq!(diag.actual_returned_rows, 3);
                assert!(diag.underfill);
                assert_eq!(diag.underfill_deficit, 7);
                assert!(diag.exact_vector_search_requested);
                assert!(diag.exact_vector_search_executed);
                assert_eq!(
                    diag.chosen_vector_path.as_deref(),
                    Some("exact_scalar_flat")
                );
                assert_eq!(diag.chosen_text_path.as_deref(), Some("segmented_bm25"));
                assert!(diag.vector_distance_evaluations >= 3);
                assert!(diag.postings_visited >= 1);
                assert!(diag.physical_bytes_read > 0);
                assert!(diag.peak_admitted_memory_bytes > 0);
                assert_eq!(diag.typed_predicate_count, 1);
                assert_eq!(diag.metadata_filters_pushed, 3);

                // Empty eligible set diagnostics stay distinct from truncated pages.
                let mut empty_filters = BTreeMap::new();
                empty_filters.insert("kind".to_string(), "memory".to_string());
                empty_filters.insert("space_id".to_string(), "space_missing".to_string());
                let empty_req = SearchCandidateRequest::vector(vec![1.0, 0.0, 0.0, 0.0], 5)
                    .with_metadata_filters(empty_filters);
                let empty_out = snapshot.search_candidates_with_report(&empty_req)?;
                let empty_diag = empty_out.execution_diagnostics();
                assert_eq!(empty_diag.actual_eligible_rows, 0);
                assert_eq!(empty_diag.actual_returned_rows, 0);
                assert!(empty_diag.underfill);
                assert_eq!(empty_diag.underfill_deficit, 5);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn text_search_explain_analyze_reports_selection_hydration_and_memory_diagnostics() {
    let mut db = Database::new();
    db.query_sql(
        "CREATE TABLE mem_messages (
            id BIGINT PRIMARY KEY,
            thread_id TEXT NOT NULL,
            role TEXT NOT NULL,
            importance BIGINT NOT NULL,
            body TEXT NOT NULL
        )",
    )
    .unwrap();
    db.query_sql(
        "CREATE SEARCH INDEX mem_messages_body ON mem_messages (body) INCLUDE (thread_id)",
    )
    .unwrap();
    for i in 1..=60i64 {
        let thread = if i <= 30 { "t_hot" } else { "t_cold" };
        let role = if i % 5 == 0 { "user" } else { "assistant" };
        let importance = if i % 3 == 0 { 90 } else { 10 };
        db.query_sql(&format!(
            "INSERT INTO mem_messages (id, thread_id, role, importance, body) \
             VALUES ({i}, '{thread}', '{role}', {importance}, 'hybrid planner recall query doc {i}')"
        ))
        .unwrap();
    }

    let explain = db
        .query_sql(
            "EXPLAIN ANALYZE SELECT id, score \
             FROM text_search('mem_messages_body', 'hybrid planner recall', top_k => 5) AS m \
             WHERE m.thread_id = 't_hot' AND m.role = 'user' AND m.importance >= 80",
        )
        .unwrap();

    let find_row = |needle: &str| {
        explain
            .rows
            .iter()
            .find(|row| matches!(&row["id"], Value::String(id) if id.contains(needle)))
            .unwrap_or_else(|| panic!("missing {needle} row in {:?}", explain.rows))
    };

    let selection = find_row("SelectionExec");
    let Value::Int(sel_actual) = selection["actRows"] else {
        panic!("expected SelectionExec actRows: {selection:?}");
    };
    assert_eq!(sel_actual, 2, "{selection:?}");
    let Value::String(sel_exec) = &selection["execution info"] else {
        panic!("expected SelectionExec execution info: {selection:?}");
    };
    assert!(sel_exec.contains("accepted_rows=2"), "{sel_exec}");
    assert!(sel_exec.contains("rejected_rows="), "{sel_exec}");
    assert!(sel_exec.contains("refill_rounds="), "{sel_exec}");

    let hydration = find_row("SearchHydrationExec");
    let Value::String(hyd_exec) = &hydration["execution info"] else {
        panic!("expected SearchHydrationExec execution info: {hydration:?}");
    };
    assert!(hyd_exec.contains("candidates_hydrated="), "{hyd_exec}");
    assert!(hyd_exec.contains("lookup_batches="), "{hyd_exec}");
    assert!(hyd_exec.contains("logical_bytes="), "{hyd_exec}");
    assert!(hyd_exec.contains("peak_memory_bytes="), "{hyd_exec}");

    let scan = find_row("Bm25IndexScan");
    let Value::String(scan_exec) = &scan["execution info"] else {
        panic!("expected Bm25IndexScan execution info: {scan:?}");
    };
    assert!(scan_exec.contains("postings_visited="), "{scan_exec}");
    assert!(scan_exec.contains("pushed_filters=1"), "{scan_exec}");
}
