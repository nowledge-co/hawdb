// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Pre-ready startup search storage format migration tests:
//! - Default startup preserves `Compatible` format behavior without mutation.
//! - Opt-in authorized startup upgrades (`v3 -> v5/v6`) run under exclusive
//!   graph + search-projection ownership before readiness or serving handles
//!   are exposed, and subsequent restarts are idempotent no-ops.
//! - Missing authorization, downgrades, unsupported/newer formats, and invalid
//!   modes fail startup closed before mutating disk.
//! - Mid-migration failure or interruption fails startup closed, preserves
//!   recoverable evidence, and retries cleanly.
//! - Concurrent openers, external search publishers, and background automatic
//!   checkpointing cannot run before startup migration completes.

use super::*;
#[cfg(feature = "test-support")]
use crate::SearchOutOfCoreReader;
use crate::{
    DatabaseConfig, IncrementalSearchMaintenanceOptions, SearchDocument,
    SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
    SearchOutOfCoreStorageFormat, SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow,
    SearchStorageMigrationOptions,
};
use hawdb_core::StorageFormatError;
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

const SELECTOR_FILE: &str = "search_projection.out_of_core.manifest.hawdb";

struct StartupFixture {
    root: PathBuf,
    graph: PathBuf,
    search: PathBuf,
}

impl StartupFixture {
    fn new(name: &str) -> Self {
        let root = unique_embedded_store_test_dir(name);
        let graph = root.join("graph");
        let search = root.join("search");
        std::fs::create_dir_all(&graph).unwrap();
        std::fs::create_dir_all(&search).unwrap();
        Self {
            root,
            graph,
            search,
        }
    }
}

impl Drop for StartupFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn sample_docs(count: usize) -> Vec<SearchDocument> {
    (0..count)
        .map(|i| {
            let embedding: Vec<f32> = (0..16)
                .map(|d| (((i * 19 + d * 7) as f32) * 0.03).sin() + 0.01)
                .collect();
            SearchDocument {
                id: format!("memory:{i:04}"),
                title: format!("Startup Migration Doc {i:04}"),
                content: format!(
                    "Embedded HawDB startup format migration verification document {i} in alpha."
                ),
                embedding: Some(embedding),
                metadata: BTreeMap::from([
                    ("kind".to_string(), "memory".to_string()),
                    ("external_id".to_string(), format!("{i:04}")),
                    ("space_id".to_string(), "alpha".to_string()),
                ]),
            }
        })
        .collect()
}

fn seed_compatible_projection(path: &Path, docs: &[SearchDocument]) {
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        path,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: None,
            source_graph_commit_epoch: Some(1),
            ..Default::default()
        },
    )
    .unwrap();
    for doc in docs {
        writer.push(doc.clone()).unwrap();
    }
    writer.finish().unwrap();
}

fn seed_graph_with_uncheckpointed_writes(graph_path: &Path) {
    let mut cfg = DatabaseConfig::default();
    cfg.runtime_capabilities.background_maintenance = false;
    let mut db = crate::Database::open_with_config(graph_path, cfg).unwrap();
    for i in 0..8 {
        db.query(&format!("CREATE (:Memory {{id: 'm-{i}', seq: {i}}})"))
            .unwrap();
    }
}

fn incremental_options(
    fixture: &StartupFixture,
    maintenance: IncrementalSearchMaintenanceOptions,
    db_config: Option<DatabaseConfig>,
) -> EmbeddedStoreOpenOptions {
    let mut options = EmbeddedStoreOpenOptions::with_search_projection(
        &fixture.graph,
        &fixture.search,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(maintenance);
    if let Some(config) = db_config {
        options = options.with_database_config(config);
    }
    options
}

fn doc_to_row(doc: &SearchDocument) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: doc
            .metadata
            .get("external_id")
            .cloned()
            .unwrap_or_else(|| doc.id.clone()),
        title: doc.title.clone(),
        body: doc.content.clone(),
        source_id: None,
        embedding: doc.embedding.clone(),
        metadata: doc.metadata.clone(),
    }
}

fn non_lock_entries(dir: &Path) -> Vec<String> {
    let mut entries: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name != ".search_projection.publish.lock")
        .collect();
    entries.sort();
    entries
}

#[test]
fn startup_default_preserves_compatible_format_and_authorized_upgrade_is_idempotent() {
    let fixture = StartupFixture::new("startup_search_mig_default_and_idempotent");
    let docs = sample_docs(16);
    seed_graph_with_uncheckpointed_writes(&fixture.graph);
    seed_compatible_projection(&fixture.search, &docs);

    let selector_path = fixture.search.join(SELECTOR_FILE);
    let initial_selector = std::fs::read(&selector_path).unwrap();
    assert!(
        String::from_utf8_lossy(&initial_selector).contains("\"min_reader_version\":3"),
        "fixture must start as Compatible v3"
    );

    // 1. Default startup (no migration option) preserves Compatible v3 unchanged.
    {
        let (handle, open_report) = EmbeddedStoreHandle::open_with_options(incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        ))
        .unwrap();
        assert!(open_report.graph_opened);
        assert!(open_report.search_projection_opened);
        assert!(handle
            .startup_search_storage_migration_report()
            .unwrap()
            .is_none());
        assert_eq!(std::fs::read(&selector_path).unwrap(), initial_selector);
    }

    // 2. Authorized startup upgrade (`v3 -> v6 CompactDeduplicated`) runs before
    //    the serving handle is returned and exposes the migration report.
    let upgraded_gen = {
        let options = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ));
        let (handle, open_report) = EmbeddedStoreHandle::open_with_options(options).unwrap();
        assert!(open_report.graph_opened);
        assert!(open_report.search_projection_opened);
        let mig = handle
            .startup_search_storage_migration_report()
            .unwrap()
            .expect("startup migration report must be recorded");
        assert!(mig.migrated);
        assert_eq!(mig.previous_min_reader_version, 3);
        assert_eq!(mig.new_min_reader_version, 6);
        assert_eq!(mig.document_count, docs.len());
        assert!(mig.new_generation > mig.previous_generation);

        // Serving reads & writes work after startup completes, and all documents
        // hydrate bit-exact.
        let ids: Vec<String> = docs.iter().map(|doc| doc.id.clone()).collect();
        let hydrated = handle
            .read_store()
            .unwrap()
            .out_of_core_search_projection()
            .unwrap()
            .hydrate_documents(&ids)
            .unwrap();
        assert_eq!(hydrated.documents, docs);

        let graph_rows = handle
            .query_with_report("MATCH (m:Memory) RETURN count(m) AS n")
            .unwrap();
        assert_eq!(graph_rows.output.rows[0].get("n"), Some(&Value::Int(8)));

        mig.new_generation
    };

    // 3. Second startup with the same upgrade request is an idempotent no-op
    //    with zero selector modification.
    let selector_after_upgrade = std::fs::read(&selector_path).unwrap();
    {
        let options = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ));
        let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
        let noop = handle
            .startup_search_storage_migration_report()
            .unwrap()
            .expect("idempotent startup must still report no-op status");
        assert!(!noop.migrated);
        assert_eq!(noop.previous_generation, upgraded_gen);
        assert_eq!(noop.new_generation, upgraded_gen);
        assert_eq!(noop.previous_min_reader_version, 6);
        assert_eq!(noop.new_min_reader_version, 6);
        assert_eq!(
            std::fs::read(&selector_path).unwrap(),
            selector_after_upgrade
        );

        // Ordinary incremental write after startup migration preserves v6.
        let followup = SearchDocument {
            id: "memory:9999".to_string(),
            title: "Post Startup Followup".to_string(),
            content: "written after startup upgrade".to_string(),
            embedding: Some(vec![0.5; 16]),
            metadata: BTreeMap::from([
                ("kind".to_string(), "memory".to_string()),
                ("external_id".to_string(), "9999".to_string()),
                ("space_id".to_string(), "alpha".to_string()),
            ]),
        };
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: vec![doc_to_row(&followup)],
                deletes: Vec::new(),
                max_operations: None,
                source_graph_commit_epoch: None,
            })
            .unwrap();
        let after_delta_selector = std::fs::read_to_string(&selector_path).unwrap();
        assert!(
            after_delta_selector.contains("\"min_reader_version\":6"),
            "ordinary write after startup migration must preserve v6: {after_delta_selector}"
        );
    }
}

#[test]
fn startup_migration_refuses_unauthorized_downgrades_and_invalid_modes() {
    let fixture = StartupFixture::new("startup_search_mig_refusals");
    let docs = sample_docs(12);
    seed_graph_with_uncheckpointed_writes(&fixture.graph);
    seed_compatible_projection(&fixture.search, &docs);

    let selector_path = fixture.search.join(SELECTOR_FILE);
    let before_selector = std::fs::read(&selector_path).unwrap();
    let before_entries = non_lock_entries(&fixture.search);

    // 1. Missing authorization fails startup closed without touching disk.
    let unauth_options = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default(),
        None,
    )
    .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    ));
    let unauth_err = EmbeddedStoreHandle::open_with_options(unauth_options).unwrap_err();
    assert!(
        unauth_err.to_string().contains("authorize_one_way_upgrade"),
        "expected authorization refusal, got: {unauth_err:?}"
    );
    assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
    assert_eq!(non_lock_entries(&fixture.search), before_entries);

    // 2. Invalid store/projection modes fail validation before opening or mutating.
    let ro_options = EmbeddedStoreOpenOptions::with_search_projection(
        &fixture.graph,
        &fixture.search,
        GraphMode::ShadowReadOnly,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        true,
    ));
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(ro_options),
        Err(HawDBError::Semantic(_))
    ));

    let resident_options = EmbeddedStoreOpenOptions::with_search_projection(
        &fixture.graph,
        &fixture.search,
        GraphMode::WritableCutover,
    )
    .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        true,
    ));
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(resident_options),
        Err(HawDBError::Semantic(_))
    ));

    let graph_only_options =
        EmbeddedStoreOpenOptions::graph_only(&fixture.graph, GraphMode::WritableCutover)
            .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
                SearchOutOfCoreStorageFormat::CompactDeduplicated,
                true,
            ));
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(graph_only_options),
        Err(HawDBError::Semantic(_))
    ));

    // 3. Upgrade to v6, then verify startup refuses downgrades to v5 and Compatible.
    {
        let upgrade_options = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ));
        let (handle, _) = EmbeddedStoreHandle::open_with_options(upgrade_options).unwrap();
        assert!(
            handle
                .startup_search_storage_migration_report()
                .unwrap()
                .unwrap()
                .migrated
        );
    }

    let v6_selector = std::fs::read(&selector_path).unwrap();
    let v6_entries = non_lock_entries(&fixture.search);
    for lower_target in [
        SearchOutOfCoreStorageFormat::MetadataBlocks,
        SearchOutOfCoreStorageFormat::Compatible,
    ] {
        let downgrade_options = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            lower_target,
            true,
        ));
        let err = EmbeddedStoreHandle::open_with_options(downgrade_options).unwrap_err();
        assert!(
            err.to_string().contains("cannot downgrade"),
            "expected downgrade refusal for v6 -> {lower_target:?}, got: {err:?}"
        );
        assert_eq!(std::fs::read(&selector_path).unwrap(), v6_selector);
        assert_eq!(non_lock_entries(&fixture.search), v6_entries);
    }
}

#[test]
fn startup_migration_refuses_newer_unsupported_selector_before_mutation() {
    let fixture = StartupFixture::new("startup_search_mig_future_selector");
    let docs = sample_docs(8);
    seed_graph_with_uncheckpointed_writes(&fixture.graph);
    seed_compatible_projection(&fixture.search, &docs);

    // Stamp an intact future selector (`min_reader_version = 99`) with a valid
    // envelope checksum.
    let selector_path = fixture.search.join(SELECTOR_FILE);
    let mut envelope: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&selector_path).unwrap()).unwrap();
    envelope["body"]["min_reader_version"] = serde_json::json!(99);
    envelope["body"]["format_version"] = serde_json::json!(99);
    let body_bytes = serde_json::to_vec(&envelope["body"]).unwrap();
    let checksum = hawdb_integrity::checksum_u64(&body_bytes);
    let future_bytes = format!(
        "{{\"body\":{},\"checksum\":{checksum}}}",
        std::str::from_utf8(&body_bytes).unwrap()
    )
    .into_bytes();
    std::fs::write(&selector_path, &future_bytes).unwrap();

    let options = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default(),
        None,
    )
    .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        true,
    ));
    let err = EmbeddedStoreHandle::open_with_options(options).unwrap_err();
    assert!(
        matches!(
            err,
            HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
                found: 99,
                ..
            })
        ),
        "expected UnsupportedStorageFormat(found=99), got: {err:?}"
    );
    assert_eq!(
        std::fs::read(&selector_path).unwrap(),
        future_bytes,
        "failed startup over future selector must not modify disk"
    );
}

#[test]
fn startup_migration_low_memory_failure_fails_closed_and_retries_cleanly() {
    let fixture = StartupFixture::new("startup_search_mig_low_memory_retry");
    let docs = sample_docs(16);
    seed_graph_with_uncheckpointed_writes(&fixture.graph);
    seed_compatible_projection(&fixture.search, &docs);

    let selector_path = fixture.search.join(SELECTOR_FILE);
    let before_selector = std::fs::read(&selector_path).unwrap();
    let before_entries = non_lock_entries(&fixture.search);

    let tight_maintenance = IncrementalSearchMaintenanceOptions {
        working_memory_bytes: NonZeroU64::new(64 * 1024).unwrap(),
        ..IncrementalSearchMaintenanceOptions::default()
    };
    let tight_options = incremental_options(&fixture, tight_maintenance, None)
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ));
    let err = EmbeddedStoreHandle::open_with_options(tight_options).unwrap_err();
    assert!(
        matches!(
            err,
            HawDBError::ResourceBudgetExceeded(_) | HawDBError::Execution(_)
        ),
        "tight memory budget must fail startup cleanly, got: {err:?}"
    );
    assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
    assert_eq!(non_lock_entries(&fixture.search), before_entries);

    // Retrying with normal working memory succeeds and serves all documents.
    let retry_options = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default(),
        None,
    )
    .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        true,
    ));
    let (handle, _) = EmbeddedStoreHandle::open_with_options(retry_options).unwrap();
    let report = handle
        .startup_search_storage_migration_report()
        .unwrap()
        .unwrap();
    assert!(report.migrated);
    assert_eq!(report.new_min_reader_version, 6);
    let ids: Vec<String> = docs.iter().map(|doc| doc.id.clone()).collect();
    let hydrated = handle
        .read_store()
        .unwrap()
        .out_of_core_search_projection()
        .unwrap()
        .hydrate_documents(&ids)
        .unwrap();
    assert_eq!(hydrated.documents, docs);
}

#[cfg(feature = "test-support")]
#[test]
fn startup_migration_interruption_before_swap_fails_closed_and_retries() {
    let fixture = StartupFixture::new("startup_search_mig_interrupt_retry");
    let docs = sample_docs(16);
    seed_graph_with_uncheckpointed_writes(&fixture.graph);
    seed_compatible_projection(&fixture.search, &docs);

    let selector_path = fixture.search.join(SELECTOR_FILE);
    let before_selector = std::fs::read(&selector_path).unwrap();
    let before_entries = non_lock_entries(&fixture.search);

    crate::search::inject_migration_fail_before_publish_for_tests(true);
    let options = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default(),
        None,
    )
    .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        true,
    ));
    let err = EmbeddedStoreHandle::open_with_options(options.clone()).unwrap_err();
    assert!(
        err.to_string().contains("injected migration"),
        "expected injected interruption failure, got: {err:?}"
    );
    assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
    assert_eq!(non_lock_entries(&fixture.search), before_entries);

    // Retry startup migration succeeds cleanly and exposes the migrated handle.
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    let report = handle
        .startup_search_storage_migration_report()
        .unwrap()
        .unwrap();
    assert!(report.migrated);
    assert_eq!(report.new_min_reader_version, 6);
    assert_eq!(report.document_count, docs.len());
    let ids: Vec<String> = docs.iter().map(|doc| doc.id.clone()).collect();
    let hydrated = handle
        .read_store()
        .unwrap()
        .out_of_core_search_projection()
        .unwrap()
        .hydrate_documents(&ids)
        .unwrap();
    assert_eq!(hydrated.documents, docs);
}

#[cfg(feature = "test-support")]
#[test]
fn startup_migration_blocks_concurrent_openers_publishers_and_background_checkpoint_until_ready() {
    use std::sync::mpsc;
    use std::time::Duration;

    let fixture = StartupFixture::new("startup_search_mig_exclusive_boundary");
    let docs = sample_docs(16);
    seed_graph_with_uncheckpointed_writes(&fixture.graph);
    seed_compatible_projection(&fixture.search, &docs);

    let selector_path = fixture.search.join(SELECTOR_FILE);
    let initial_selector = std::fs::read(&selector_path).unwrap();

    // Configure aggressive background automatic checkpointing so any unsuspended
    // background worker would immediately attempt a checkpoint on the
    // uncheckpointed WAL written by `seed_graph_with_uncheckpointed_writes`.
    let mut bg_config = DatabaseConfig::default();
    bg_config.runtime_capabilities.background_maintenance = true;
    bg_config.automatic_checkpoint_max_age = Duration::ZERO;

    let options = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default(),
        Some(bg_config.clone()),
    )
    .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        true,
    ));

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let graph_path = fixture.graph.clone();
    let search_path = fixture.search.clone();

    let startup_thread = std::thread::spawn(move || {
        crate::search::set_migration_before_publish_hook_for_tests(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(20)).unwrap();
            Ok(())
        });
        EmbeddedStoreHandle::open_with_options(options)
    });

    // Wait until startup migration is actively inside the exclusive pre-ready
    // boundary (holding graph lock, suspended automatic checkpoint, and search
    // publish lease).
    entered_rx
        .recv_timeout(Duration::from_secs(20))
        .expect("startup migration must reach before-publish hook");

    // 1. A concurrent second writable open on the same store cannot obtain
    //    ownership or expose a serving handle while migration is in progress.
    let concurrent_open_options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_database_config(bg_config);
    let concurrent_open_err = EmbeddedStoreHandle::open_with_options(concurrent_open_options)
        .expect_err("concurrent writable open must fail while startup migration holds ownership");
    assert!(
        !concurrent_open_err.to_string().is_empty(),
        "concurrent writable open returned error: {concurrent_open_err:?}"
    );

    // 2. External search publishers / background compaction targeting the
    //    search directory are excluded immediately with `ProjectionBusy`.
    let pinned_reader = SearchOutOfCoreReader::open(&search_path).unwrap();
    let blocked_doc = SearchDocument {
        id: "memory:8888".to_string(),
        title: "Blocked Concurrent Delta".to_string(),
        content: "must not commit during startup migration".to_string(),
        embedding: Some(vec![0.25; 16]),
        metadata: BTreeMap::from([
            ("kind".to_string(), "memory".to_string()),
            ("external_id".to_string(), "8888".to_string()),
            ("space_id".to_string(), "alpha".to_string()),
        ]),
    };
    let delta_err = SearchOutOfCoreGenerationWriter::prepare_delta(
        &pinned_reader,
        SearchProjectionDelta {
            upserts: vec![doc_to_row(&blocked_doc)],
            deletes: Vec::new(),
            max_operations: None,
            source_graph_commit_epoch: Some(2),
        },
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: None,
            ..Default::default()
        },
    )
    .unwrap()
    .finish()
    .unwrap_err();
    assert!(
        matches!(delta_err, HawDBError::ProjectionBusy),
        "external publisher during startup migration must fail with ProjectionBusy, got: {delta_err:?}"
    );

    // 3. Give the suspended automatic checkpoint worker a window to prove it
    //    does NOT run while startup migration is in flight, and verify the
    //    search selector on disk is still untouched at v3.
    std::thread::sleep(Duration::from_millis(120));
    assert_eq!(
        std::fs::read(&selector_path).unwrap(),
        initial_selector,
        "v6 selector must not become visible before migration completes"
    );

    // Check graph checkpoint count before releasing migration (none should have
    // completed while suspended; we inspect the completed count right after
    // startup returns, and also verify the graph directory did not advance
    // checkpoint generations during the pause).
    let graph_entries_during_pause: Vec<String> = std::fs::read_dir(&graph_path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    std::thread::sleep(Duration::from_millis(80));
    let graph_entries_still_paused: Vec<String> = std::fs::read_dir(&graph_path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        graph_entries_still_paused, graph_entries_during_pause,
        "automatic background checkpoint must stay suspended until startup migration completes"
    );

    // Release migration so startup completes and exposes the ready handle.
    release_tx.send(()).unwrap();
    let (handle, open_report) = startup_thread
        .join()
        .expect("startup thread must not panic")
        .expect("startup migration must succeed once released");
    assert!(open_report.graph_opened);
    assert!(open_report.search_projection_opened);
    let report = handle
        .startup_search_storage_migration_report()
        .unwrap()
        .unwrap();
    assert!(report.migrated);
    assert_eq!(report.new_min_reader_version, 6);

    // After startup returns the ready handle, foreground requests work cleanly.
    let ids: Vec<String> = docs.iter().map(|doc| doc.id.clone()).collect();
    let hydrated = handle
        .read_store()
        .unwrap()
        .out_of_core_search_projection()
        .unwrap()
        .hydrate_documents(&ids)
        .unwrap();
    assert_eq!(hydrated.documents, docs);
    let rows = handle
        .query_with_report("MATCH (m:Memory) RETURN count(m) AS n")
        .unwrap();
    assert_eq!(rows.output.rows[0].get("n"), Some(&Value::Int(8)));
}
