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

//! Guardrail tests for opt-in batched search-projection publication (`#2418`).

use super::*;
use crate::embedded_store::search_refresh_health::refresh_fault;
use crate::search::projection_recovery::SYNCED_SELECTOR_FILE;
use crate::search::{
    SearchOutOfCoreSegmentCompactionPolicy, SearchProjectionKind, SearchProjectionRow,
};
use crate::{
    EmbeddedReadSnapshotBudget, EmbeddedStoreHandle, EmbeddedStoreOpenOptions, GraphMode,
    HawDBError, IncrementalSearchMaintenanceOptions, RuntimeGovernor, RuntimeGovernorConfig,
    RuntimeTaskContext, SearchCandidateRequest, SearchProjectionBatchPublishOptions,
    SearchProjectionDelta, SearchProjectionDurability, SearchProjectionRelationalDelta,
};
use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn mem_row(ext: &str, title: &str, body: &str, emb: Vec<f32>, space: &str) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: ext.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        embedding: Some(emb),
        source_id: None,
        metadata: BTreeMap::from([("space_id".to_string(), space.to_string())]),
    }
}

fn fixture_dirs(name: &str) -> (PathBuf, PathBuf, PathBuf) {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!(
        "hawdb_search_batch_publish_{name}_{}_{}",
        std::process::id(),
        seq
    ));
    if root.exists() {
        std::fs::remove_dir_all(&root).unwrap();
    }
    std::fs::create_dir_all(&root).unwrap();
    let graph = root.join("graph");
    let search = root.join("search");
    (root, graph, search)
}

fn bootstrap_store(
    graph_path: &Path,
    search_path: &Path,
    initial: Vec<SearchProjectionRow>,
) -> u64 {
    let mut db = Database::open(graph_path).unwrap();
    db.query("CREATE (:Memory {id: 'base0', title: 'base', content: 'base_only'})")
        .unwrap();
    let epoch = db.commit_epoch().unwrap();
    drop(db);

    let mut index = SearchIndex::open(search_path).unwrap();
    for r in initial {
        index.upsert_projection_row(r).unwrap();
    }
    index
        .apply_projection_delta(SearchProjectionDelta {
            source_graph_commit_epoch: Some(epoch),
            ..Default::default()
        })
        .unwrap();
    index.checkpoint().unwrap();
    epoch
}

fn open_handle(
    graph_path: &Path,
    search_path: &Path,
    durability: SearchProjectionDurability,
    batch_publish: Option<SearchProjectionBatchPublishOptions>,
) -> EmbeddedStoreHandle {
    let mut maintenance = IncrementalSearchMaintenanceOptions {
        projection_durability: durability,
        ..Default::default()
    };
    if let Some(bp) = batch_publish {
        maintenance = maintenance.with_batch_publish(bp);
    }
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        graph_path,
        search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(maintenance);
    EmbeddedStoreHandle::open_with_options(options).unwrap().0
}

#[test]
fn per_publish_rejects_batch_publish_and_at_checkpoint_defaults_off() {
    let (root, graph, search) = fixture_dirs("switch_contract");
    let epoch = bootstrap_store(
        &graph,
        &search,
        vec![mem_row(
            "b0",
            "seed",
            "initial seed doc",
            vec![1.0, 0.0, 0.0, 0.0],
            "s1",
        )],
    );

    // 1. PerPublish + batch_publish MUST fail explicitly (never silently ignored).
    let invalid_opts = EmbeddedStoreOpenOptions::with_search_projection(
        &graph,
        &search,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(
        IncrementalSearchMaintenanceOptions::new()
            .with_projection_durability(SearchProjectionDurability::PerPublish)
            .with_batch_publish(SearchProjectionBatchPublishOptions::default()),
    );
    let err = EmbeddedStoreHandle::open_with_options(invalid_opts).unwrap_err();
    assert!(matches!(err, HawDBError::Semantic(_)));

    // 2. AtCheckpoint with default (batch_publish = None) preserves per-call publish.
    let handle = open_handle(
        &graph,
        &search,
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let gen0 = handle.search_projection_generation().unwrap().unwrap();
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row(
                "d1",
                "d1",
                "immediate publish",
                vec![0.0, 1.0, 0.0, 0.0],
                "s1",
            )],
            source_graph_commit_epoch: Some(epoch),
            ..Default::default()
        })
        .unwrap();
    let gen1 = handle.search_projection_generation().unwrap().unwrap();
    assert!(
        gen1 > gen0,
        "default AtCheckpoint must publish immediately per call"
    );
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn triggers_on_op_count_byte_limit_age_and_explicit_flush_with_governor_accounting() {
    let (root, graph, search) = fixture_dirs("triggers");
    let epoch = bootstrap_store(
        &graph,
        &search,
        vec![mem_row(
            "b0",
            "seed",
            "base content",
            vec![1.0, 0.0, 0.0, 0.0],
            "s1",
        )],
    );

    let governor = RuntimeGovernor::detect(
        RuntimeGovernorConfig::default(),
        hawdb_qos::IoConcurrencyBudget::new(2, 1),
    );
    let before_retained = governor.snapshot().admitted_memory_bytes;

    let opts = EmbeddedStoreOpenOptions::with_search_projection(
        &graph,
        &search,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(
        IncrementalSearchMaintenanceOptions::new()
            .with_projection_durability(SearchProjectionDurability::AtCheckpoint)
            .with_batch_publish(
                SearchProjectionBatchPublishOptions::new()
                    .with_max_pending_operations(NonZeroUsize::new(3).unwrap())
                    .with_max_pending_bytes(NonZeroU64::new(4 * 1024 * 1024).unwrap())
                    .with_max_pending_age(std::time::Duration::from_secs(60)),
            ),
    );
    let (handle, _) =
        EmbeddedStoreHandle::open_with_options_and_runtime_governor(opts, governor.clone())
            .unwrap();
    let g0 = handle.search_projection_generation().unwrap().unwrap();

    // Writes 1 and 2 buffer without disk publish, charging retained memory to RuntimeGovernor.
    for i in 1..=2 {
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: vec![mem_row(
                    &format!("op{i}"),
                    "op",
                    "buffered trigger body",
                    vec![0.0, i as f32, 0.0, 0.0],
                    "s1",
                )],
                source_graph_commit_epoch: Some(epoch),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(handle.search_projection_generation().unwrap().unwrap(), g0);
    }
    let mid_retained = governor.snapshot().admitted_memory_bytes;
    assert!(
        mid_retained > before_retained,
        "pending overlay bytes must be accounted to RuntimeGovernor"
    );

    // Write 3 hits max_pending_operations=3 and flushes cleanly!
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row(
                "op3",
                "op",
                "trigger flush",
                vec![0.0, 3.0, 0.0, 0.0],
                "s1",
            )],
            source_graph_commit_epoch: Some(epoch),
            ..Default::default()
        })
        .unwrap();
    let g1 = handle.search_projection_generation().unwrap().unwrap();
    assert!(g1 > g0, "reaching max_pending_operations must flush");
    assert_eq!(governor.snapshot().admitted_memory_bytes, before_retained);

    // Test max_pending_age trigger (set short age = 20ms).
    drop(handle);
    let age_opts = EmbeddedStoreOpenOptions::with_search_projection(
        &graph,
        &search,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(
        IncrementalSearchMaintenanceOptions::new()
            .with_projection_durability(SearchProjectionDurability::AtCheckpoint)
            .with_batch_publish(
                SearchProjectionBatchPublishOptions::new()
                    .with_max_pending_operations(NonZeroUsize::new(64).unwrap())
                    .with_max_pending_bytes(NonZeroU64::new(4 * 1024 * 1024).unwrap())
                    .with_max_pending_age(std::time::Duration::from_millis(20)),
            ),
    );
    let (handle, _) =
        EmbeddedStoreHandle::open_with_options_and_runtime_governor(age_opts, governor).unwrap();
    let g2 = handle.search_projection_generation().unwrap().unwrap();
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row(
                "age1",
                "age1",
                "age buffered",
                vec![1.0, 1.0, 0.0, 0.0],
                "s1",
            )],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(handle.search_projection_generation().unwrap().unwrap(), g2);
    std::thread::sleep(std::time::Duration::from_millis(35));
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row(
                "age2",
                "age2",
                "age flush",
                vec![1.0, 2.0, 0.0, 0.0],
                "s1",
            )],
            ..Default::default()
        })
        .unwrap();
    assert!(
        handle.search_projection_generation().unwrap().unwrap() > g2,
        "exceeding max_pending_age on subsequent write must flush"
    );

    // Explicit flush on empty returns Ok(None).
    assert!(handle.flush_search_projection().unwrap().is_none());

    // Write under byte trigger, then explicit flush_search_projection() publishes.
    let g3 = handle.search_projection_generation().unwrap().unwrap();
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row(
                "exp1",
                "exp1",
                "explicit flush body",
                vec![0.0, 0.0, 1.0, 0.0],
                "s1",
            )],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(handle.search_projection_generation().unwrap().unwrap(), g3);
    assert!(handle.flush_search_projection().unwrap().is_some());
    assert!(handle.search_projection_generation().unwrap().unwrap() > g3);

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn intra_batch_folding_and_parity_before_and_after_flush_and_reopen() {
    let (root, graph, search) = fixture_dirs("folding_parity");
    bootstrap_store(
        &graph,
        &search,
        vec![
            mem_row(
                "base_keep",
                "base keep",
                "shared disk term",
                vec![0.2, 0.8, 0.0, 0.0],
                "s1",
            ),
            mem_row(
                "disk_upd",
                "disk old",
                "shared obsolete text",
                vec![0.1, 0.9, 0.0, 0.0],
                "s1",
            ),
            mem_row(
                "disk_del",
                "disk gone",
                "shared tombstone",
                vec![0.99, 0.01, 0.0, 0.0],
                "s1",
            ),
            mem_row(
                "disk_reins",
                "disk v1",
                "shared v1",
                vec![0.0, 0.0, 1.0, 0.0],
                "s2",
            ),
        ],
    );

    let handle = open_handle(
        &graph,
        &search,
        SearchProjectionDurability::AtCheckpoint,
        Some(SearchProjectionBatchPublishOptions::default()),
    );
    let gen_before = handle.search_projection_generation().unwrap().unwrap();

    // 1. insert ins_upd, insert ins_del, delete disk_del, delete disk_reins
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![
                mem_row(
                    "ins_upd",
                    "v1",
                    "shared draft",
                    vec![0.3, 0.7, 0.0, 0.0],
                    "s1",
                ),
                mem_row(
                    "ins_del",
                    "ephemeral",
                    "shared vanish",
                    vec![0.9, 0.1, 0.0, 0.0],
                    "s1",
                ),
            ],
            deletes: vec!["memory:disk_del".into(), "memory:disk_reins".into()],
            ..Default::default()
        })
        .unwrap();

    // 2. update ins_upd, delete ins_del, update disk_upd, re-insert disk_reins
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![
                mem_row(
                    "ins_upd",
                    "v2",
                    "shared beacon winner_1",
                    vec![0.95, 0.05, 0.0, 0.0],
                    "s1",
                ),
                mem_row(
                    "disk_upd",
                    "disk updated",
                    "shared beacon winner_2",
                    vec![0.9, 0.1, 0.0, 0.0],
                    "s1",
                ),
                mem_row(
                    "disk_reins",
                    "reborn",
                    "shared beacon reborn",
                    vec![0.8, 0.2, 0.0, 0.0],
                    "s2",
                ),
            ],
            deletes: vec!["memory:ins_del".into()],
            ..Default::default()
        })
        .unwrap();

    // Still un-flushed in memory!
    assert_eq!(
        handle.search_projection_generation().unwrap().unwrap(),
        gen_before
    );

    let assert_state = |h: &EmbeddedStoreHandle, phase: &str| {
        let text_out = h
            .search_candidates(&SearchCandidateRequest::text("beacon", 10))
            .unwrap()
            .into_bounded();
        let text_ids: BTreeSet<_> = text_out
            .result
            .hits
            .iter()
            .map(|hit| hit.id.clone())
            .collect();
        assert_eq!(
            text_ids,
            BTreeSet::from([
                "memory:ins_upd".to_string(),
                "memory:disk_upd".to_string(),
                "memory:disk_reins".to_string(),
            ]),
            "phase={phase} text"
        );
        // Deleted doc must NOT resurrect; obsolete body from pre-update must NOT match.
        let obsolete = h
            .search_candidates(&SearchCandidateRequest::text(
                "tombstone obsolete vanish",
                10,
            ))
            .unwrap()
            .into_bounded();
        assert!(
            obsolete.result.hits.is_empty(),
            "phase={phase} resurrected or stale"
        );

        let vec_out = h
            .search_candidates(&SearchCandidateRequest::vector(
                vec![1.0, 0.0, 0.0, 0.0],
                10,
            ))
            .unwrap()
            .into_bounded();
        let vec_ids: Vec<_> = vec_out
            .result
            .hits
            .iter()
            .map(|hit| hit.id.as_str())
            .collect();
        assert_eq!(
            vec_ids,
            vec![
                "memory:ins_upd",
                "memory:disk_upd",
                "memory:disk_reins",
                "memory:base_keep"
            ],
            "phase={phase} vec ordering & total_hits"
        );

        let snap_ids = h
            .with_bounded_read_snapshot(
                EmbeddedReadSnapshotBudget {
                    max_rows: 64,
                    max_payload_bytes: 1024 * 1024,
                },
                |snap| {
                    let mut seen = Vec::new();
                    snap.visit_search_projection(4096, |doc| {
                        seen.push(doc.id.clone());
                        Ok(())
                    })?;
                    seen.sort();
                    Ok(seen)
                },
            )
            .unwrap();
        assert_eq!(
            snap_ids,
            vec![
                "memory:base_keep",
                "memory:disk_reins",
                "memory:disk_upd",
                "memory:ins_upd",
            ],
            "phase={phase} snapshot scan"
        );

        let listed = h
            .list_search_projection_ids(
                &BTreeSet::from([SearchProjectionKind::Memory]),
                None,
                10,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        assert_eq!(listed.ids(), snap_ids, "phase={phase} id page");
    };

    // Assert before flush
    assert_state(&handle, "before_flush");

    // Flush + assert
    let flush_rep = handle.flush_search_projection().unwrap().unwrap();
    assert!(flush_rep.after_document_count == 4);
    assert!(handle.search_projection_generation().unwrap().unwrap() > gen_before);
    assert_state(&handle, "after_flush");

    // Checkpoint, reopen, and assert persistence!
    handle.mark_search_projection_clean_shutdown().unwrap();
    drop(handle);
    let reopened = open_handle(
        &graph,
        &search,
        SearchProjectionDurability::AtCheckpoint,
        Some(SearchProjectionBatchPublishOptions::default()),
    );
    assert_state(&reopened, "after_reopen");

    drop(reopened);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn fail_fast_and_flush_io_failure_preserve_pending_visibility() {
    let (root, graph, search) = fixture_dirs("fail_fast_flush_err");
    bootstrap_store(
        &graph,
        &search,
        vec![mem_row(
            "b0",
            "base",
            "base doc",
            vec![1.0, 0.0, 0.0, 0.0],
            "s1",
        )],
    );

    let handle = open_handle(
        &graph,
        &search,
        SearchProjectionDurability::AtCheckpoint,
        Some(SearchProjectionBatchPublishOptions::default()),
    );
    let g0 = handle.search_projection_generation().unwrap().unwrap();

    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row(
                "p1",
                "pending1",
                "buffered alpha",
                vec![0.0, 1.0, 0.0, 0.0],
                "s1",
            )],
            ..Default::default()
        })
        .unwrap();

    // 1. Fail-fast bad dimension & NaN must NOT corrupt or drop `memory:p1`.
    let bad_dim = handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row("p_bad", "bad", "bad", vec![1.0, 0.0], "s1")],
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(bad_dim, HawDBError::Storage(_)));

    let bad_nan = handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row(
                "p_nan",
                "nan",
                "nan",
                vec![f32::NAN, 1.0, 0.0, 0.0],
                "s1",
            )],
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(bad_nan, HawDBError::Storage(_)));

    let hits = handle
        .search_candidates(&SearchCandidateRequest::text("alpha", 5))
        .unwrap()
        .into_bounded();
    assert_eq!(hits.result.hits.len(), 1);
    assert_eq!(hits.result.hits[0].id, "memory:p1");

    // 2. Flush failure via injected fault keeps (old_reader, Some(pending)) searchable!
    refresh_fault::fail_next_refresh(HawDBError::Storage("injected flush failure".into()));
    let flush_err = handle.flush_search_projection().unwrap_err();
    assert!(matches!(flush_err, HawDBError::Storage(_)));
    assert_eq!(handle.search_projection_generation().unwrap().unwrap(), g0);
    let still_visible = handle
        .search_candidates(&SearchCandidateRequest::text("alpha", 5))
        .unwrap()
        .into_bounded();
    assert_eq!(still_visible.result.hits.len(), 1);
    assert_eq!(still_visible.result.hits[0].id, "memory:p1");

    // 2b. OS-level staging directory write failure preserves pending visibility too.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        struct RestorePerm(PathBuf, std::fs::Permissions);
        impl Drop for RestorePerm {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, self.1.clone());
            }
        }
        let orig = std::fs::metadata(&search).unwrap().permissions();
        let mut ro = orig.clone();
        ro.set_mode(0o555);
        std::fs::set_permissions(&search, ro).unwrap();
        let guard = RestorePerm(search.clone(), orig);
        let probe_blocked = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(search.join(".perm_probe"))
            .is_err();
        if probe_blocked {
            let io_err = handle.flush_search_projection().unwrap_err();
            assert!(!io_err.to_string().is_empty());
            assert_eq!(handle.search_projection_generation().unwrap().unwrap(), g0);
            let still_visible = handle
                .search_candidates(&SearchCandidateRequest::text("alpha", 5))
                .unwrap()
                .into_bounded();
            assert_eq!(still_visible.result.hits.len(), 1);
            assert_eq!(still_visible.result.hits[0].id, "memory:p1");
        }
        drop(guard);
    }

    // 3. Subsequent retry flush succeeds cleanly and persists `memory:p1`.
    assert!(handle.flush_search_projection().unwrap().is_some());
    assert!(handle.search_projection_generation().unwrap().unwrap() > g0);

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

const CRASH_CHILD_ENV: &str = "HAWDB_TEST_BATCH_PUBLISH_CRASH_CHILD";
const CRASH_GRAPH_ENV: &str = "HAWDB_TEST_BATCH_PUBLISH_CRASH_GRAPH";
const CRASH_SEARCH_ENV: &str = "HAWDB_TEST_BATCH_PUBLISH_CRASH_SEARCH";

#[test]
fn batch_publish_crash_child_helper() {
    if std::env::var_os(CRASH_CHILD_ENV).is_none() {
        return;
    }
    let graph = PathBuf::from(std::env::var_os(CRASH_GRAPH_ENV).unwrap());
    let search = PathBuf::from(std::env::var_os(CRASH_SEARCH_ENV).unwrap());
    let handle = open_handle(
        &graph,
        &search,
        SearchProjectionDurability::AtCheckpoint,
        Some(SearchProjectionBatchPublishOptions::default()),
    );
    let durable_before = handle.search_projection_synced_epoch().unwrap().unwrap();
    let gen_before = handle.search_projection_generation().unwrap().unwrap();

    // Commit 2 graph nodes into graph WAL + apply them only into the in-memory pending batch.
    for ext in ["k1", "k2"] {
        handle
            .query_with_report(&format!(
                "CREATE (:Memory {{id: '{ext}', title: 'title {ext}', content: 'crash_token_{ext} shared_crash', embedding: [0.0, 0.9, 0.1, 0.0]}})"
            ))
            .unwrap();
        let epoch = handle.runtime_status().unwrap().graph_commit_epoch;
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: vec![mem_row(
                    ext,
                    &format!("title {ext}"),
                    &format!("crash_token_{ext} shared_crash"),
                    vec![0.0, 0.9, 0.1, 0.0],
                    "s1",
                )],
                source_graph_commit_epoch: Some(epoch),
                ..Default::default()
            })
            .unwrap();
    }

    // Commit a non-projection node and advance epoch ONLY in memory while pending batch is non-empty.
    handle
        .query_with_report("CREATE (:OtherNote {id: 'n1'})")
        .unwrap();
    let latest_epoch = handle.runtime_status().unwrap().graph_commit_epoch;
    handle
        .advance_search_projection_source_epoch(latest_epoch)
        .unwrap();

    // Epoch honesty checks BEFORE crash:
    assert_eq!(
        handle.search_projection_generation().unwrap().unwrap(),
        gen_before
    );
    assert_eq!(
        handle.search_projection_synced_epoch().unwrap().unwrap(),
        durable_before
    );
    let search_out = handle
        .search_candidates(&SearchCandidateRequest::text("shared_crash", 5))
        .unwrap()
        .into_bounded();
    assert_eq!(search_out.result.hits.len(), 2);
    assert_eq!(
        search_out
            .result
            .projection_freshness
            .source_graph_commit_epoch,
        Some(latest_epoch)
    );
    assert_eq!(
        search_out
            .result
            .projection_freshness
            .durable_source_graph_commit_epoch,
        Some(durable_before)
    );
    assert!(
        search_out
            .result
            .projection_freshness
            .has_uncheckpointed_changes
    );
    assert_eq!(
        handle.search_projection_synced_generation().unwrap(),
        Some(gen_before)
    );
    assert!(search.join(SYNCED_SELECTOR_FILE).exists());

    // Simulate sudden process crash before flush/checkpoint!
    std::process::abort();
}

#[test]
fn epoch_honesty_and_crash_recovers_pending_from_graph_wal_without_rebuild() {
    let (root, graph, search) = fixture_dirs("crash_wal_replay");
    let base_epoch = bootstrap_store(
        &graph,
        &search,
        vec![mem_row(
            "b0",
            "base",
            "base_only",
            vec![1.0, 0.0, 0.0, 0.0],
            "s1",
        )],
    );

    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("embedded_store::tests::search_batch_publish_tests::batch_publish_crash_child_helper")
        .arg("--nocapture")
        .env(CRASH_CHILD_ENV, "1")
        .env(CRASH_GRAPH_ENV, &graph)
        .env(CRASH_SEARCH_ENV, &search)
        .output()
        .unwrap();
    assert!(!status.status.success(), "child must terminate via abort()");

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph,
        &search,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(
        IncrementalSearchMaintenanceOptions::new()
            .with_projection_durability(SearchProjectionDurability::AtCheckpoint)
            .with_batch_publish(SearchProjectionBatchPublishOptions::default()),
    );
    let (handle, open_report) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    assert!(open_report.search_projection_opened);
    assert!(handle
        .runtime_status()
        .unwrap()
        .search_projection_refresh_failure
        .is_none());
    assert_eq!(
        handle.search_projection_synced_epoch().unwrap(),
        Some(base_epoch)
    );
    let pre_catch_up = handle
        .search_candidates(&SearchCandidateRequest::text("base_only", 5))
        .unwrap()
        .into_bounded();
    assert!(!pre_catch_up.result.projection_freshness.full_reindex_needed);
    assert_eq!(
        pre_catch_up
            .result
            .projection_freshness
            .durable_source_graph_commit_epoch,
        Some(base_epoch)
    );

    // Replay the K lost buffered docs cleanly from graph WAL via catch_up_search_projection!
    handle
        .catch_up_search_projection_with_batch_hydrator(64, 64, 16, |_, _| {
            Ok(SearchProjectionRelationalDelta::default())
        })
        .unwrap();

    let recovered = handle
        .search_candidates(&SearchCandidateRequest::text("shared_crash", 5))
        .unwrap()
        .into_bounded();
    let rec_ids: BTreeSet<_> = recovered.result.hits.iter().map(|h| h.id.clone()).collect();
    assert_eq!(
        rec_ids,
        BTreeSet::from(["memory:k1".to_string(), "memory:k2".to_string()])
    );

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn auto_flush_on_checkpoint_drop_and_compaction() {
    let (root, graph, search) = fixture_dirs("auto_flush");
    bootstrap_store(
        &graph,
        &search,
        vec![mem_row(
            "b0",
            "base",
            "base token",
            vec![1.0, 0.0, 0.0, 0.0],
            "s1",
        )],
    );

    // 1. Clean Drop auto-flushes buffered writes!
    {
        let handle = open_handle(
            &graph,
            &search,
            SearchProjectionDurability::AtCheckpoint,
            Some(SearchProjectionBatchPublishOptions::default()),
        );
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: vec![mem_row(
                    "drop1",
                    "drop",
                    "survived_clean_drop",
                    vec![0.0, 1.0, 0.0, 0.0],
                    "s1",
                )],
                ..Default::default()
            })
            .unwrap();
    }
    let handle2 = open_handle(
        &graph,
        &search,
        SearchProjectionDurability::AtCheckpoint,
        Some(SearchProjectionBatchPublishOptions::default()),
    );
    let hits = handle2
        .search_candidates(&SearchCandidateRequest::text("survived_clean_drop", 5))
        .unwrap()
        .into_bounded();
    assert_eq!(hits.result.hits.len(), 1);

    // 2. checkpoint_search_projection auto-flushes before syncing.
    let g_ckpt = handle2.search_projection_generation().unwrap().unwrap();
    handle2
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row(
                "ckpt1",
                "ckpt",
                "flushed_by_checkpoint",
                vec![0.0, 0.0, 1.0, 0.0],
                "s1",
            )],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        handle2.search_projection_generation().unwrap().unwrap(),
        g_ckpt
    );
    handle2.checkpoint_search_projection().unwrap();
    assert!(handle2.search_projection_generation().unwrap().unwrap() > g_ckpt);

    // 3. compact_search_projection_segments_with_context auto-flushes before compaction.
    let g_cmp = handle2.search_projection_generation().unwrap().unwrap();
    handle2
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row(
                "cmp1",
                "cmp",
                "flushed_by_compact",
                vec![0.0, 0.0, 0.0, 1.0],
                "s1",
            )],
            ..Default::default()
        })
        .unwrap();
    let policy = SearchOutOfCoreSegmentCompactionPolicy::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroU64::new(64 * 1024 * 1024).unwrap(),
    )
    .unwrap();
    let _ = handle2
        .compact_search_projection_segments_with_context(
            policy,
            Default::default(),
            RuntimeTaskContext::default(),
        )
        .unwrap();
    assert!(handle2.search_projection_generation().unwrap().unwrap() > g_cmp);

    drop(handle2);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn covered_search_epoch_ignores_unflushed_pending_overlay_and_direct_store_respects_batch() {
    let (root, graph, search) = fixture_dirs("covered_epoch_and_direct");
    let base_epoch = bootstrap_store(
        &graph,
        &search,
        vec![mem_row(
            "b0",
            "base",
            "base token",
            vec![1.0, 0.0, 0.0, 0.0],
            "s1",
        )],
    );

    let handle = open_handle(
        &graph,
        &search,
        SearchProjectionDurability::AtCheckpoint,
        Some(SearchProjectionBatchPublishOptions::default()),
    );
    // Establish a durable baseline checkpoint so synced_generation == Some(base_gen).
    handle.checkpoint_search_projection().unwrap();
    let base_gen = handle.search_projection_generation().unwrap().unwrap();
    assert_eq!(
        handle.search_projection_synced_generation().unwrap(),
        Some(base_gen)
    );
    assert_eq!(
        handle.read_store().unwrap().covered_search_epoch(),
        Some((base_epoch, true))
    );

    // Stage an un-flushed write advancing source_graph_commit_epoch in memory only.
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![mem_row(
                "mem1",
                "mem1",
                "zephyrepochonly",
                vec![0.0, 1.0, 0.0, 0.0],
                "s1",
            )],
            source_graph_commit_epoch: Some(base_epoch + 5),
            ..Default::default()
        })
        .unwrap();
    // covered_search_epoch() must report ONLY the on-disk reader epoch, never pending_overlay!
    assert_eq!(
        handle.read_store().unwrap().covered_search_epoch(),
        Some((base_epoch, true))
    );

    // Calling EmbeddedStore::apply_search_projection_delta_and_checkpoint directly must
    // stage into the active pending_batch rather than bypassing it.
    {
        let mut store = handle.write_store().unwrap();
        store
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: vec![mem_row(
                    "direct1",
                    "direct1",
                    "zephyrepochonly directonly",
                    vec![0.0, 0.0, 1.0, 0.0],
                    "s1",
                )],
                source_graph_commit_epoch: Some(base_epoch + 6),
                ..Default::default()
            })
            .unwrap();
    }
    assert_eq!(
        handle.search_projection_generation().unwrap().unwrap(),
        base_gen
    );
    assert!(handle.search_projection_has_unflushed_batch().unwrap());
    assert!(
        !handle
            .search_projection_can_retire_generation(base_gen)
            .unwrap(),
        "retirement must fail closed while volatile batch_publish overlay deltas are unflushed"
    );
    assert_eq!(
        handle.read_store().unwrap().covered_search_epoch(),
        Some((base_epoch, true))
    );
    let buffered = handle
        .search_candidates(&SearchCandidateRequest::text("zephyrepochonly", 5))
        .unwrap()
        .into_bounded();
    let buffered_ids: BTreeSet<_> = buffered.result.hits.iter().map(|h| h.id.clone()).collect();
    assert_eq!(
        buffered_ids,
        BTreeSet::from(["memory:direct1".to_string(), "memory:mem1".to_string()])
    );

    handle.flush_search_projection().unwrap();
    let flushed_gen = handle.search_projection_generation().unwrap().unwrap();
    assert!(flushed_gen > base_gen);
    assert!(!handle.search_projection_has_unflushed_batch().unwrap());
    assert_eq!(
        handle.search_projection_synced_generation().unwrap(),
        Some(base_gen)
    );
    assert!(
        !handle
            .search_projection_can_retire_generation(base_gen)
            .unwrap(),
        "pre-flush observed generation must not retire after flush before checkpoint_search_projection"
    );
    assert!(
        !handle
            .search_projection_can_retire_generation(flushed_gen)
            .unwrap(),
        "flushed AtCheckpoint generation is not durable until checkpoint_search_projection"
    );
    handle.checkpoint_search_projection().unwrap();
    assert!(handle
        .search_projection_can_retire_generation(base_gen)
        .unwrap());
    assert!(handle
        .search_projection_can_retire_generation(flushed_gen)
        .unwrap());
    assert_eq!(
        handle.read_store().unwrap().covered_search_epoch(),
        Some((base_epoch + 6, true))
    );

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}
