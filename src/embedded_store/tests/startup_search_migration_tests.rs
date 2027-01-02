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
use crate::{
    DatabaseConfig, IncrementalSearchMaintenanceOptions, SchemaMigration, SchemaMigrationRegistry,
    SearchDocument, SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
    SearchOutOfCoreReader, SearchOutOfCoreStorageFormat, SearchProjectionDelta,
    SearchProjectionKind, SearchProjectionRow, SearchStorageMigrationOptions,
};
use hawdb_core::StorageFormatError;
use hawdb_qos::{
    IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
    RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
};
use std::collections::BTreeMap;
use std::num::{NonZeroU64, NonZeroUsize};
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
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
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

fn bind_fixture_projection(fixture: &StartupFixture) {
    let mut cfg = DatabaseConfig::default();
    cfg.runtime_capabilities.background_maintenance = false;
    let db = crate::Database::open_with_config(&fixture.graph, cfg).unwrap();
    let _ = db.commit_epoch().unwrap();
    let lease = db.exclusive_directory_lease().unwrap();
    let binding = lease
        .graph_binding_identity()
        .unwrap()
        .expect("initialized graph fixture must expose a durable binding identity");
    crate::search::projection_ownership::record_graph_binding_if_absent(&fixture.search, &binding)
        .unwrap();
}

fn seed_bound_fixture(fixture: &StartupFixture, docs: &[SearchDocument]) {
    seed_graph_with_uncheckpointed_writes(&fixture.graph);
    seed_compatible_projection(&fixture.search, docs);
    bind_fixture_projection(fixture);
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
        .filter(|name| {
            name != ".search_projection.publish.lock"
                && name != ".search_projection.access.lock"
                && name != crate::search::projection_ownership::GRAPH_BINDING_MARKER
        })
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

    // 1. Default startup (no migration option) preserves Compatible v3 unchanged
    //    and does NOT silently claim an unbound legacy projection.
    let binding_marker = fixture
        .search
        .join(crate::search::projection_ownership::GRAPH_BINDING_MARKER);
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
        assert!(
            !binding_marker.exists(),
            "ordinary writable open must not silently mint .search_projection.graph_binding"
        );

        // Explicit host-authorized legacy adoption binds the projection once
        // and is idempotent on repeat calls.
        assert!(handle.adopt_legacy_search_projection_binding().unwrap());
        assert!(!handle.adopt_legacy_search_projection_binding().unwrap());
        assert!(binding_marker.exists());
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
    seed_bound_fixture(&fixture, &docs);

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
        Err(HawDBError::ReadOnly {
            operation: "migrate_search_storage_format"
        })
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
    seed_bound_fixture(&fixture, &docs);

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
fn startup_migration_succeeds_under_tiny_host_governor_and_working_memory_budget_and_reports_peak_memory(
) {
    let fixture = StartupFixture::new("startup_search_mig_uncapped_tiny_budget");
    let docs = sample_docs(24);
    seed_bound_fixture(&fixture, &docs);

    // Configure a shared host governor whose total memory budget (4 MiB) is
    // far smaller than the default 256 MiB maintenance setting, occupy its sole
    // background slot with another database's task, AND configure a tiny
    // `working_memory_bytes` (64 KiB) that is smaller than the rewrite's
    // working set. Pre-ready startup migration must still succeed without
    // imposing a migration memory cap, while reporting representative peak
    // working memory so streaming/spilling optimization remains observable.
    let shared_governor = constrained_governor(4 * 1024 * 1024, 1);
    let _other_db_permit = shared_governor
        .try_admit(
            RuntimeWorkRequest::background_maintenance(1024 * 1024)
                .with_io_slots(1)
                .with_label("other_database_maintenance"),
        )
        .unwrap();

    let tiny_maintenance = IncrementalSearchMaintenanceOptions {
        working_memory_bytes: NonZeroU64::new(64 * 1024).unwrap(),
        ..IncrementalSearchMaintenanceOptions::default()
    };
    let options = incremental_options(&fixture, tiny_maintenance, None)
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ));
    let (handle, _) = EmbeddedStoreHandle::open_with_options_and_runtime_governor(
        options,
        shared_governor.clone(),
    )
    .expect("startup migration must not be rejected for a small host governor or working_memory_bytes budget");

    let report = handle
        .startup_search_storage_migration_report()
        .unwrap()
        .unwrap();
    assert!(report.migrated);
    assert_eq!(report.new_min_reader_version, 6);
    assert_eq!(report.document_count, docs.len());
    assert!(
        report.peak_working_memory_bytes > 64 * 1024,
        "peak_working_memory_bytes ({}) must reflect the actual working set exceeding the 64 KiB configured maintenance hint",
        report.peak_working_memory_bytes
    );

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
    seed_bound_fixture(&fixture, &docs);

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
    assert!(report.peak_working_memory_bytes > 0);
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

fn constrained_governor(memory_budget_bytes: u64, background_slots: usize) -> RuntimeGovernor {
    RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(memory_budget_bytes),
            background_task_limit: Some(NonZeroUsize::new(background_slots).unwrap()),
            result_budget_bytes: 64 * 1024 * 1024,
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(
                NonZeroUsize::new(background_slots.max(2)).unwrap(),
                None,
                None,
            ),
            RuntimeMemorySnapshot::from_limits(
                Some(memory_budget_bytes.saturating_mul(8).max(4 << 30)),
                Some(memory_budget_bytes.saturating_mul(8).max(4 << 30)),
                None,
                None,
                None,
            ),
        ),
        IoConcurrencyBudget::new(2, 1),
    )
}

#[cfg(feature = "test-support")]
#[test]
fn startup_schema_commit_then_post_preflight_search_failure_recovers_on_retry() {
    let fixture = StartupFixture::new("startup_search_mig_schema_then_search_fail");
    let docs = sample_docs(14);
    seed_bound_fixture(&fixture, &docs);

    let selector_path = fixture.search.join(SELECTOR_FILE);
    let before_selector = std::fs::read(&selector_path).unwrap();
    let before_entries = non_lock_entries(&fixture.search);

    let schema_registry = || {
        SchemaMigrationRegistry::new(
            "nowledge.post_preflight_recovery",
            [SchemaMigration::new(
                1,
                "create_post_preflight_guard",
                ["CREATE TABLE post_preflight_guard (id TEXT PRIMARY KEY)"],
            )],
        )
    };
    let table_exists = |graph: &Path| -> bool {
        let mut cfg = DatabaseConfig::default();
        cfg.runtime_capabilities.background_maintenance = false;
        let mut db = crate::Database::open_with_config(graph, cfg).unwrap();
        db.query_sql("SELECT COUNT(*) FROM post_preflight_guard")
            .is_ok()
    };

    // 1. Both pending schema migration and authorized v3 -> v6 search upgrade
    //    pass read-only preflight; schema commits, then search rewrite fails
    //    before selector swap. Startup must fail closed without returning a
    //    handle, leaving the upgraded schema durable and the v3 search
    //    generation untouched with no stray staging directories.
    let mig_options = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default(),
        None,
    )
    .with_schema_migration_registry(schema_registry())
    .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        true,
    ));
    crate::search::inject_migration_fail_before_publish_for_tests(true);
    let err = EmbeddedStoreHandle::open_with_options(mig_options.clone()).unwrap_err();
    assert!(
        err.to_string().contains("injected migration"),
        "expected injected post-preflight failure, got: {err:?}"
    );
    assert!(
        table_exists(&fixture.graph),
        "durable graph schema commit from phase 2 remains committed after post-preflight search failure"
    );
    assert_eq!(
        std::fs::read(&selector_path).unwrap(),
        before_selector,
        "failed search rewrite must leave the original v3 selector untouched"
    );
    assert_eq!(non_lock_entries(&fixture.search), before_entries);

    // 2. The partially advanced durable state (schema v1 + search v3) remains
    //    fully compatible: reopening WITHOUT search format migration succeeds
    //    and serves both the new graph schema and the original v3 search index.
    {
        let plain_options = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_schema_migration_registry(schema_registry());
        let (handle, open_report) = EmbeddedStoreHandle::open_with_options(plain_options).unwrap();
        assert_eq!(open_report.system_schema_upgrades.len(), 1);
        assert!(
            open_report.system_schema_upgrades[0]
                .applied_versions
                .is_empty(),
            "already-committed schema must be an idempotent no-op on reopen"
        );
        assert!(handle
            .startup_search_storage_migration_report()
            .unwrap()
            .is_none());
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

    // 3. Retrying startup WITH the same options skips already-applied schema
    //    migrations idempotently and completes the v3 -> v6 search upgrade.
    let (handle, open_report) = EmbeddedStoreHandle::open_with_options(mig_options).unwrap();
    assert_eq!(open_report.system_schema_upgrades.len(), 1);
    assert!(
        open_report.system_schema_upgrades[0]
            .applied_versions
            .is_empty(),
        "already-committed schema must remain an idempotent no-op on migration retry"
    );
    let report = handle
        .startup_search_storage_migration_report()
        .unwrap()
        .unwrap();
    assert!(report.migrated);
    assert_eq!(report.previous_min_reader_version, 3);
    assert_eq!(report.new_min_reader_version, 6);
    assert!(report.peak_working_memory_bytes > 0);
    let ids: Vec<String> = docs.iter().map(|doc| doc.id.clone()).collect();
    let hydrated = handle
        .read_store()
        .unwrap()
        .out_of_core_search_projection()
        .unwrap()
        .hydrate_documents(&ids)
        .unwrap();
    assert_eq!(hydrated.documents, docs);
    drop(handle);
    assert!(table_exists(&fixture.graph));
}

const CHILD_MODE_ENV: &str = "HAWDB_TEST_STARTUP_MIG_CHILD_MODE";
const CHILD_GRAPH_ENV: &str = "HAWDB_TEST_STARTUP_MIG_CHILD_GRAPH";
const CHILD_SEARCH_ENV: &str = "HAWDB_TEST_STARTUP_MIG_CHILD_SEARCH";

fn run_cross_process_child(mode: &str, graph_path: &Path, search_path: &Path) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("embedded_store::tests::startup_search_migration_tests::startup_migration_cross_process_child_helper")
        .arg("--nocapture")
        .env(CHILD_MODE_ENV, mode)
        .env(CHILD_GRAPH_ENV, graph_path)
        .env(CHILD_SEARCH_ENV, search_path)
        .output()
        .expect("spawn cross-process migration test child");
    assert!(
        output.status.success(),
        "cross-process child mode={mode} failed (status={}):\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn startup_migration_cross_process_child_helper() {
    let Some(mode) = std::env::var_os(CHILD_MODE_ENV) else {
        return;
    };
    let mode = mode.to_string_lossy();
    let graph_path = PathBuf::from(std::env::var_os(CHILD_GRAPH_ENV).unwrap());
    let search_path = PathBuf::from(std::env::var_os(CHILD_SEARCH_ENV).unwrap());
    let mig_options =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true);

    match mode.as_ref() {
        "assert_live_db_blocks_low_level_and_startup" => {
            // 1. Acquiring the live database's active branch directory lease
            //    from a second process fails with AlreadyOpen.
            let branch_dir = std::fs::read_dir(graph_path.join("branches"))
                .expect("project branches directory must exist")
                .filter_map(|entry| entry.ok().map(|e| e.path()))
                .find(|path| {
                    path.join(hawdb_storage::ownership::DATABASE_DIRECTORY_LOCK_FILE)
                        .exists()
                })
                .expect("active branch directory with owner.hawdb.lock must exist");
            let lease_err =
                hawdb_storage::ownership::DatabaseDirectoryLease::acquire(&branch_dir).unwrap_err();
            assert!(
                matches!(
                    lease_err,
                    hawdb_storage::ownership::DatabaseDirectoryLeaseError::AlreadyOpen
                ),
                "second process must not acquire live database branch lease, got: {lease_err:?}"
            );

            // 2. Even if a second process opens an unrelated database and
            //    invokes the hidden cross-crate preflight entry point directly
            //    against the live search directory, durable graph-binding
            //    verification refuses it before creating any stage or mutating
            //    disk.
            let dummy = StartupFixture::new("startup_mig_child_unrelated_db");
            seed_graph_with_uncheckpointed_writes(&dummy.graph);
            let mut dummy_cfg = DatabaseConfig::default();
            dummy_cfg.runtime_capabilities.background_maintenance = false;
            let dummy_db = crate::Database::open_with_config(&dummy.graph, dummy_cfg).unwrap();
            let _ = dummy_db.commit_epoch().unwrap();
            let dummy_lease = dummy_db.exclusive_directory_lease().unwrap();
            let ownership =
                crate::search::__startup_migration_internal::StartupMigrationOwnership::from_database_lease(
                    &dummy_lease,
                )
                .unwrap();
            let low_level_err =
                crate::search::__startup_migration_internal::preflight_startup_storage_migration(
                    &search_path,
                    crate::search::SearchOutOfCoreConfig::default(),
                    crate::search::SearchAnalyzerLexicon::default(),
                    crate::search::SearchLexicalSourcePolicy::default(),
                    &mig_options,
                    ownership,
                )
                .err()
                .expect("second-process low-level migration against live database must fail");
            assert!(
                matches!(low_level_err, HawDBError::ProjectionBusy)
                    || low_level_err.to_string().contains("unrelated graph lease"),
                "expected ProjectionBusy or unrelated graph lease refusal, got: {low_level_err:?}"
            );
            drop(dummy_lease);
            drop(dummy_db);

            // 3. Full EmbeddedStoreHandle startup migration from a second
            //    process also fails closed.
            let store_options = EmbeddedStoreOpenOptions::with_search_projection(
                &graph_path,
                &search_path,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
            .with_search_storage_format_migration(mig_options);
            let store_err = EmbeddedStoreHandle::open_with_options(store_options)
                .expect_err("second-process startup migration against live database must fail");
            assert!(!store_err.to_string().is_empty());
        }
        "assert_paused_migration_blocks_cross_process_reader_and_publisher" => {
            let reader_err = SearchOutOfCoreReader::open(&search_path).unwrap_err();
            assert!(
                matches!(reader_err, HawDBError::ProjectionBusy),
                "second-process serving reader during active startup migration must fail with ProjectionBusy, got: {reader_err:?}"
            );
            let mut writer = SearchOutOfCoreGenerationWriter::create(
                &search_path,
                SearchOutOfCoreGenerationBuildOptions {
                    vector_backend: None,
                    source_graph_commit_epoch: Some(9),
                    ..Default::default()
                },
            )
            .unwrap();
            writer
                .push(SearchDocument {
                    id: "memory:cross-proc".to_string(),
                    title: "Cross Proc Blocked".to_string(),
                    content: "must not publish during startup migration".to_string(),
                    embedding: Some(vec![0.5; 16]),
                    metadata: BTreeMap::from([("kind".to_string(), "memory".to_string())]),
                })
                .unwrap();
            let publish_err = writer.finish().unwrap_err();
            assert!(
                matches!(publish_err, HawDBError::ProjectionBusy),
                "second-process publisher during active startup migration must fail with ProjectionBusy, got: {publish_err:?}"
            );
        }
        "run_startup_migration" => {
            let mut cfg = DatabaseConfig::default();
            cfg.runtime_capabilities.background_maintenance = false;
            let store_options = EmbeddedStoreOpenOptions::with_search_projection(
                &graph_path,
                &search_path,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
            .with_database_config(cfg)
            .with_search_storage_format_migration(mig_options);
            let (handle, _) = EmbeddedStoreHandle::open_with_options(store_options)
                .expect("second-process startup migration must succeed after owner closes");
            let report = handle
                .startup_search_storage_migration_report()
                .unwrap()
                .unwrap();
            assert!(report.migrated);
            assert_eq!(report.new_min_reader_version, 6);
            assert!(report.peak_working_memory_bytes > 0);
        }
        other => panic!("unexpected child test mode: {other}"),
    }
}

#[test]
fn startup_migration_and_low_level_entry_reject_cross_process_live_database() {
    use std::time::Duration;

    let fixture = StartupFixture::new("startup_search_mig_cross_process");
    let docs = sample_docs(12);
    seed_bound_fixture(&fixture, &docs);

    let selector_path = fixture.search.join(SELECTOR_FILE);
    let before_selector = std::fs::read(&selector_path).unwrap();
    let before_entries = non_lock_entries(&fixture.search);

    // 1. Open a live database with active serving readers AND enabled
    //    background automatic checkpointing, then spawn a second OS process
    //    attempting both low-level and full startup migration against it.
    {
        let mut bg_config = DatabaseConfig::default();
        bg_config.runtime_capabilities.background_maintenance = true;
        bg_config.automatic_checkpoint_max_age = Duration::ZERO;

        let live_options = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            Some(bg_config),
        );
        let (handle, _) = EmbeddedStoreHandle::open_with_options(live_options).unwrap();
        let extra_reader = SearchOutOfCoreReader::open(&fixture.search).unwrap();

        // Trigger a live write so background checkpointing has work to run
        // concurrently with the second process's rejected migration attempt.
        handle
            .query_with_report("CREATE (:Memory {id: 'mem-live-cross-proc', text: 'live write'})")
            .unwrap();

        run_cross_process_child(
            "assert_live_db_blocks_low_level_and_startup",
            &fixture.graph,
            &fixture.search,
        );

        // Live database, serving readers, and search directory remain intact.
        assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
        assert_eq!(non_lock_entries(&fixture.search), before_entries);
        let ids: Vec<String> = docs.iter().map(|doc| doc.id.clone()).collect();
        assert_eq!(
            extra_reader.hydrate_documents(&ids).unwrap().documents,
            docs
        );
        let rows = handle
            .query_with_report("MATCH (m:Memory) RETURN count(m) AS n")
            .unwrap();
        assert_eq!(rows.output.rows[0].get("n"), Some(&Value::Int(9)));
    }

    // 2. Once the live database and serving readers close, the second OS
    //    process can execute startup migration cleanly to v6.
    run_cross_process_child("run_startup_migration", &fixture.graph, &fixture.search);
    let migrated_selector = std::fs::read(&selector_path).unwrap();
    assert!(
        String::from_utf8_lossy(&migrated_selector).contains("\"min_reader_version\":6"),
        "expected v6 selector after cross-process startup migration"
    );
}

#[test]
fn startup_migration_rejects_unrelated_and_unverified_legacy_pairings() {
    let fixture_b = StartupFixture::new("startup_search_mig_pairing_b");
    let docs = sample_docs(12);
    seed_graph_with_uncheckpointed_writes(&fixture_b.graph);
    // Intentionally start as a legacy external projection WITHOUT
    // `.search_projection.graph_binding`.
    seed_compatible_projection(&fixture_b.search, &docs);

    let selector_path = fixture_b.search.join(SELECTOR_FILE);
    let binding_marker_path = fixture_b
        .search
        .join(crate::search::projection_ownership::GRAPH_BINDING_MARKER);
    let before_selector = std::fs::read(&selector_path).unwrap();
    let before_entries = non_lock_entries(&fixture_b.search);
    assert!(
        !binding_marker_path.exists(),
        "legacy fixture must start without .search_projection.graph_binding"
    );

    let fixture_a = StartupFixture::new("startup_search_mig_pairing_a");
    seed_graph_with_uncheckpointed_writes(&fixture_a.graph);

    let mig_options =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true);

    // 1. Hold graph B open in graph-only mode while projection B is an
    //    unverified legacy external projection (no `.search_projection.graph_binding`).
    //    Submitting unrelated lease A with projection B — directly, OR via the
    //    two-open sequence (ordinary writable open without migration followed
    //    by retrying with migration) — must never silently mint graph A's
    //    binding and must be refused before staging or modifying the selector.
    {
        let mut cfg_b = DatabaseConfig::default();
        cfg_b.runtime_capabilities.background_maintenance = false;
        let (graph_only_b, _) = EmbeddedStoreHandle::open_with_options(
            EmbeddedStoreOpenOptions::graph_only(&fixture_b.graph, GraphMode::WritableCutover)
                .with_database_config(cfg_b),
        )
        .unwrap();
        // Graph-only handle cannot adopt a search projection binding.
        assert!(matches!(
            graph_only_b.adopt_legacy_search_projection_binding(),
            Err(HawDBError::Semantic(_))
        ));

        let mut cfg_a = DatabaseConfig::default();
        cfg_a.runtime_capabilities.background_maintenance = false;
        let db_a = crate::Database::open_with_config(&fixture_a.graph, cfg_a.clone()).unwrap();
        let _ = db_a.commit_epoch().unwrap();
        let lease_a = db_a.exclusive_directory_lease().unwrap();
        let ownership_a =
            crate::search::__startup_migration_internal::StartupMigrationOwnership::from_database_lease(
                &lease_a,
            )
            .unwrap();
        let low_level_err =
            crate::search::__startup_migration_internal::preflight_startup_storage_migration(
                &fixture_b.search,
                crate::search::SearchOutOfCoreConfig::default(),
                crate::search::SearchAnalyzerLexicon::default(),
                crate::search::SearchLexicalSourcePolicy::default(),
                &mig_options,
                ownership_a,
            )
            .err()
            .expect("unverified legacy external projection with lease A must be refused");
        assert!(
            low_level_err
                .to_string()
                .contains("no verified graph binding"),
            "expected unverified graph binding refusal, got: {low_level_err:?}"
        );
        drop(lease_a);
        drop(db_a);

        let mismatched_store_options = EmbeddedStoreOpenOptions::with_search_projection(
            &fixture_a.graph,
            &fixture_b.search,
            GraphMode::WritableCutover,
        )
        .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
        .with_database_config(cfg_a.clone())
        .with_search_storage_format_migration(mig_options.clone());
        let store_err = EmbeddedStoreHandle::open_with_options(mismatched_store_options.clone())
            .expect_err("EmbeddedStore startup migration on unverified legacy external projection must be refused");
        assert!(
            store_err.to_string().contains("no verified graph binding"),
            "expected unverified graph binding refusal, got: {store_err:?}"
        );
        assert!(!binding_marker_path.exists());
        assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
        assert_eq!(non_lock_entries(&fixture_b.search), before_entries);

        // Two-open sequence while graph B stays open graph-only:
        // Open graph A with legacy projection B using ordinary incremental
        // options WITHOUT migration, close it, then retry A+B WITH migration.
        // The ordinary open must NOT mint graph A's binding, and the retry
        // must still be refused with marker absent and selector unchanged.
        {
            let plain_a_b = EmbeddedStoreOpenOptions::with_search_projection(
                &fixture_a.graph,
                &fixture_b.search,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
            .with_database_config(cfg_a);
            let (plain_handle, _) = EmbeddedStoreHandle::open_with_options(plain_a_b).unwrap();
            drop(plain_handle);
        }
        assert!(
            !binding_marker_path.exists(),
            "ordinary writable open on (graph A, legacy projection B) must NOT write .search_projection.graph_binding"
        );
        let retry_err = EmbeddedStoreHandle::open_with_options(mismatched_store_options)
            .expect_err("retrying A+B with migration after ordinary open must still be refused");
        assert!(
            retry_err.to_string().contains("no verified graph binding"),
            "expected unverified graph binding refusal after two-open sequence, got: {retry_err:?}"
        );
        assert!(
            !binding_marker_path.exists(),
            "marker must remain absent after refused two-open sequence"
        );
        assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
        assert_eq!(non_lock_entries(&fixture_b.search), before_entries);

        let rows = graph_only_b
            .query_with_report("MATCH (m:Memory) RETURN count(m) AS n")
            .unwrap();
        assert_eq!(rows.output.rows[0].get("n"), Some(&Value::Int(8)));
    }

    // 2. Explicit host-authorized legacy adoption on the true (graph B,
    //    projection B) pair durably records `.search_projection.graph_binding`
    //    for graph B (ordinary open alone still leaves it absent).
    let bound_marker_bytes = {
        let (handle_b, _) = EmbeddedStoreHandle::open_with_options(incremental_options(
            &fixture_b,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        ))
        .unwrap();
        assert!(!binding_marker_path.exists());
        assert!(handle_b.adopt_legacy_search_projection_binding().unwrap());
        assert!(!handle_b.adopt_legacy_search_projection_binding().unwrap());
        std::fs::read(&binding_marker_path).unwrap()
    };

    // 3. Hold graph B open in graph-only mode again; submitting unrelated
    //    lease A against now-bound projection B must be refused before staging
    //    or selector changes via low-level preflight, EmbeddedStore migration,
    //    AND attempted adoption from graph A.
    {
        let mut cfg_b = DatabaseConfig::default();
        cfg_b.runtime_capabilities.background_maintenance = false;
        let (graph_only_b, _) = EmbeddedStoreHandle::open_with_options(
            EmbeddedStoreOpenOptions::graph_only(&fixture_b.graph, GraphMode::WritableCutover)
                .with_database_config(cfg_b),
        )
        .unwrap();

        let mut cfg_a = DatabaseConfig::default();
        cfg_a.runtime_capabilities.background_maintenance = false;
        let db_a = crate::Database::open_with_config(&fixture_a.graph, cfg_a.clone()).unwrap();
        let _ = db_a.commit_epoch().unwrap();
        let lease_a = db_a.exclusive_directory_lease().unwrap();
        let ownership_a =
            crate::search::__startup_migration_internal::StartupMigrationOwnership::from_database_lease(
                &lease_a,
            )
            .unwrap();
        let unrelated_err =
            crate::search::__startup_migration_internal::preflight_startup_storage_migration(
                &fixture_b.search,
                crate::search::SearchOutOfCoreConfig::default(),
                crate::search::SearchAnalyzerLexicon::default(),
                crate::search::SearchLexicalSourcePolicy::default(),
                &mig_options,
                ownership_a,
            )
            .err()
            .expect("unrelated lease A must be refused against bound projection B");
        assert!(
            unrelated_err.to_string().contains("unrelated graph lease"),
            "expected unrelated graph lease refusal, got: {unrelated_err:?}"
        );
        drop(lease_a);
        drop(db_a);

        let mismatched_store_options = EmbeddedStoreOpenOptions::with_search_projection(
            &fixture_a.graph,
            &fixture_b.search,
            GraphMode::WritableCutover,
        )
        .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
        .with_database_config(cfg_a.clone())
        .with_search_storage_format_migration(mig_options.clone());
        let store_err = EmbeddedStoreHandle::open_with_options(mismatched_store_options)
            .expect_err("EmbeddedStore with graph A must be refused against bound projection B");
        assert!(
            store_err.to_string().contains("unrelated graph lease"),
            "expected unrelated graph lease refusal, got: {store_err:?}"
        );

        // Even explicit adoption from unrelated graph A must refuse without
        // modifying graph B's binding marker or selector.
        {
            let plain_a_b = EmbeddedStoreOpenOptions::with_search_projection(
                &fixture_a.graph,
                &fixture_b.search,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
            .with_database_config(cfg_a);
            let (plain_handle, _) = EmbeddedStoreHandle::open_with_options(plain_a_b).unwrap();
            let adopt_err = plain_handle
                .adopt_legacy_search_projection_binding()
                .expect_err("adoption from unrelated graph A must fail");
            assert!(
                adopt_err.to_string().contains("unrelated graph lease"),
                "expected unrelated graph lease refusal on adoption, got: {adopt_err:?}"
            );
        }

        assert_eq!(
            std::fs::read(&binding_marker_path).unwrap(),
            bound_marker_bytes,
            "bound marker must remain byte-identical after all refused A+B attempts"
        );
        assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
        assert_eq!(non_lock_entries(&fixture_b.search), before_entries);

        let rows = graph_only_b
            .query_with_report("MATCH (m:Memory) RETURN count(m) AS n")
            .unwrap();
        assert_eq!(rows.output.rows[0].get("n"), Some(&Value::Int(8)));
    }

    // 4. Closing graph B and running authorized startup migration on the true
    //    verified (graph B, projection B) pair succeeds cleanly to v6.
    let (handle_b, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture_b,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(mig_options),
    )
    .unwrap();
    let report = handle_b
        .startup_search_storage_migration_report()
        .unwrap()
        .unwrap();
    assert!(report.migrated);
    assert_eq!(report.new_min_reader_version, 6);
    assert!(report.peak_working_memory_bytes > 0);
}

#[test]
fn startup_migration_rejects_already_open_serving_reader_and_recovers_after_close() {
    let fixture = StartupFixture::new("startup_search_mig_existing_reader_exclusion");
    let docs = sample_docs(12);
    seed_bound_fixture(&fixture, &docs);

    let selector_path = fixture.search.join(SELECTOR_FILE);
    let before_selector = std::fs::read(&selector_path).unwrap();
    let before_entries = non_lock_entries(&fixture.search);

    let options = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default(),
        None,
    )
    .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        true,
    ));

    // Holding an already-open serving SearchOutOfCoreReader must cause startup
    // migration to refuse with `ProjectionBusy` before mutating disk.
    {
        let _open_reader = SearchOutOfCoreReader::open(&fixture.search).unwrap();
        let err = EmbeddedStoreHandle::open_with_options(options.clone()).unwrap_err();
        assert!(
            matches!(err, HawDBError::ProjectionBusy),
            "already-open serving reader must block startup migration with ProjectionBusy, got: {err:?}"
        );
        assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
        assert_eq!(non_lock_entries(&fixture.search), before_entries);
    }

    // Closing the serving reader allows startup migration to succeed cleanly.
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    let report = handle
        .startup_search_storage_migration_report()
        .unwrap()
        .unwrap();
    assert!(report.migrated);
    assert_eq!(report.new_min_reader_version, 6);
}

#[test]
fn startup_preflights_search_and_ownership_before_durable_schema_or_format_mutations() {
    let schema_registry = || {
        SchemaMigrationRegistry::new(
            "nowledge.startup_preflight",
            [SchemaMigration::new(
                1,
                "create_preflight_guard",
                ["CREATE TABLE preflight_guard (id TEXT PRIMARY KEY)"],
            )],
        )
    };
    let table_exists = |graph: &Path| -> bool {
        let mut cfg = DatabaseConfig::default();
        cfg.runtime_capabilities.background_maintenance = false;
        let mut db = crate::Database::open_with_config(graph, cfg).unwrap();
        db.query_sql("SELECT COUNT(*) FROM preflight_guard").is_ok()
    };

    // Case A: Pending schema migration + unauthorized search upgrade -> fails
    // BEFORE committing the schema migration or mutating search; retrying with
    // authorization commits both cleanly.
    {
        let fixture = StartupFixture::new("startup_preflight_schema_unauth");
        let docs = sample_docs(10);
        seed_bound_fixture(&fixture, &docs);
        let selector_path = fixture.search.join(SELECTOR_FILE);
        let before_selector = std::fs::read(&selector_path).unwrap();

        let unauth = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_schema_migration_registry(schema_registry())
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            false,
        ));
        let err = EmbeddedStoreHandle::open_with_options(unauth).unwrap_err();
        assert!(err.to_string().contains("authorize_one_way_upgrade"));
        assert!(
            !table_exists(&fixture.graph),
            "pending schema migration must NOT commit when search migration fails preflight"
        );
        assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);

        // Retry with authorization commits both schema and v6 search upgrade.
        let authorized = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_schema_migration_registry(schema_registry())
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ));
        let (handle, open_report) = EmbeddedStoreHandle::open_with_options(authorized).unwrap();
        assert_eq!(open_report.system_schema_upgrades.len(), 1);
        assert_eq!(
            open_report.system_schema_upgrades[0].applied_versions,
            vec![1]
        );
        let mig = handle
            .startup_search_storage_migration_report()
            .unwrap()
            .unwrap();
        assert!(mig.migrated);
        assert_eq!(mig.new_min_reader_version, 6);
        drop(handle);
        assert!(table_exists(&fixture.graph));
    }

    // Case B: Pending schema migration + newer/unsupported search selector (v99)
    // -> fails with UnsupportedStorageFormat BEFORE committing schema migration.
    {
        let fixture = StartupFixture::new("startup_preflight_schema_future_search");
        let docs = sample_docs(8);
        seed_bound_fixture(&fixture, &docs);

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
        .with_schema_migration_registry(schema_registry())
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ));
        let err = EmbeddedStoreHandle::open_with_options(options).unwrap_err();
        assert!(matches!(
            err,
            HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
                found: 99,
                ..
            })
        ));
        assert!(
            !table_exists(&fixture.graph),
            "pending schema migration must NOT commit when search selector is unsupported"
        );
        assert_eq!(std::fs::read(&selector_path).unwrap(), future_bytes);
    }

    // Case C: Incompatible externally-owned search kinds marker + requested
    // authorized search upgrade + pending schema migration -> fails with
    // SearchProjectionOwnershipMismatch BEFORE committing either the schema
    // migration OR the one-way v3 -> v6 search upgrade; retrying with matching
    // ownership succeeds cleanly.
    {
        let fixture = StartupFixture::new("startup_preflight_ownership_mismatch");
        let docs = sample_docs(10);
        seed_bound_fixture(&fixture, &docs);

        // First open records `externally_owned_search_kinds = [Memory]` on the
        // v3 Compatible projection without migrating format.
        {
            let seed_ownership = incremental_options(
                &fixture,
                IncrementalSearchMaintenanceOptions::default(),
                None,
            )
            .with_externally_owned_search_kinds([SearchProjectionKind::Memory]);
            let (_handle, _) = EmbeddedStoreHandle::open_with_options(seed_ownership).unwrap();
        }
        let selector_path = fixture.search.join(SELECTOR_FILE);
        let v3_selector = std::fs::read(&selector_path).unwrap();
        assert!(String::from_utf8_lossy(&v3_selector).contains("\"min_reader_version\":3"));

        // Mismatched ownership (empty set vs recorded [Memory]) alongside
        // authorized v3 -> v6 migration + pending schema migration must fail
        // BEFORE mutating either graph schema or search format.
        let mismatched = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_schema_migration_registry(schema_registry())
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ));
        let err = EmbeddedStoreHandle::open_with_options(mismatched).unwrap_err();
        assert!(
            matches!(err, HawDBError::SearchProjectionOwnershipMismatch { .. }),
            "expected SearchProjectionOwnershipMismatch, got: {err:?}"
        );
        assert!(
            !table_exists(&fixture.graph),
            "schema migration must NOT commit when ownership marker mismatches"
        );
        assert_eq!(
            std::fs::read(&selector_path).unwrap(),
            v3_selector,
            "one-way search format upgrade must NOT commit when ownership marker mismatches"
        );

        // Retry with matching ownership succeeds and commits both schema & v6.
        let matched = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_externally_owned_search_kinds([SearchProjectionKind::Memory])
        .with_schema_migration_registry(schema_registry())
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ));
        let (handle, open_report) = EmbeddedStoreHandle::open_with_options(matched).unwrap();
        assert_eq!(open_report.system_schema_upgrades.len(), 1);
        let mig = handle
            .startup_search_storage_migration_report()
            .unwrap()
            .unwrap();
        assert!(mig.migrated);
        assert_eq!(mig.new_min_reader_version, 6);
        drop(handle);
        assert!(table_exists(&fixture.graph));
    }
}

#[cfg(feature = "test-support")]
#[test]
fn startup_migration_blocks_concurrent_openers_publishers_and_background_checkpoint_until_ready() {
    use std::sync::mpsc;
    use std::time::Duration;

    let fixture = StartupFixture::new("startup_search_mig_exclusive_boundary");
    let docs = sample_docs(16);
    seed_bound_fixture(&fixture, &docs);

    let selector_path = fixture.search.join(SELECTOR_FILE);
    let initial_selector = std::fs::read(&selector_path).unwrap();

    // Configure aggressive background automatic checkpointing so any unsuspended
    // background worker would immediately attempt a checkpoint on the
    // uncheckpointed WAL written by `seed_graph_with_uncheckpointed_writes`.
    let mut bg_config = DatabaseConfig::default();
    bg_config.runtime_capabilities.background_maintenance = true;
    bg_config.automatic_checkpoint_max_age = Duration::ZERO;

    let shared_governor = constrained_governor(1024 * 1024 * 1024, 2);
    let maintenance = IncrementalSearchMaintenanceOptions {
        working_memory_bytes: NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        ..IncrementalSearchMaintenanceOptions::default()
    };
    let options = incremental_options(&fixture, maintenance.clone(), Some(bg_config.clone()))
        .with_search_storage_format_migration(SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ));

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let graph_path = fixture.graph.clone();
    let search_path = fixture.search.clone();
    let startup_governor = shared_governor.clone();

    let startup_thread = std::thread::spawn(move || {
        crate::search::set_migration_before_publish_hook_for_tests(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(20)).unwrap();
            Ok(())
        });
        EmbeddedStoreHandle::open_with_options_and_runtime_governor(options, startup_governor)
    });

    // Wait until startup migration is actively inside the exclusive pre-ready
    // boundary (holding graph lock, suspended automatic checkpoint, exclusive
    // cross-process reader guard, and search publish lease).
    entered_rx
        .recv_timeout(Duration::from_secs(20))
        .expect("startup migration must reach before-publish hook");

    // 0. Cross-process serving reader opens and external publishers are also
    //    blocked with `ProjectionBusy` while startup migration is paused.
    run_cross_process_child(
        "assert_paused_migration_blocks_cross_process_reader_and_publisher",
        &graph_path,
        &search_path,
    );

    // 1. A concurrent second writable open on the same store cannot obtain
    //    ownership or expose a serving handle while migration is in progress.
    let concurrent_open_options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(maintenance)
    .with_database_config(bg_config);
    let concurrent_open_err = EmbeddedStoreHandle::open_with_options(concurrent_open_options)
        .expect_err("concurrent writable open must fail while startup migration holds ownership");
    assert!(
        !concurrent_open_err.to_string().is_empty(),
        "concurrent writable open returned error: {concurrent_open_err:?}"
    );

    // 2. New serving reader opens AND external search publishers targeting the
    //    search directory are excluded immediately with `ProjectionBusy`.
    let new_reader_err = SearchOutOfCoreReader::open(&search_path).unwrap_err();
    assert!(
        matches!(new_reader_err, HawDBError::ProjectionBusy),
        "new serving reader during startup migration must fail with ProjectionBusy, got: {new_reader_err:?}"
    );

    let blocked_doc = SearchDocument {
        id: "memory:8888".to_string(),
        title: "Blocked Concurrent Write".to_string(),
        content: "must not commit during startup migration".to_string(),
        embedding: Some(vec![0.25; 16]),
        metadata: BTreeMap::from([
            ("kind".to_string(), "memory".to_string()),
            ("external_id".to_string(), "8888".to_string()),
            ("space_id".to_string(), "alpha".to_string()),
        ]),
    };
    let mut blocked_writer = SearchOutOfCoreGenerationWriter::create(
        &search_path,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: None,
            source_graph_commit_epoch: Some(2),
            ..Default::default()
        },
    )
    .unwrap();
    blocked_writer.push(blocked_doc).unwrap();
    let writer_err = blocked_writer.finish().unwrap_err();
    assert!(
        matches!(writer_err, HawDBError::ProjectionBusy),
        "external publisher during startup migration must fail with ProjectionBusy, got: {writer_err:?}"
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
    assert!(report.peak_working_memory_bytes > 0);

    // After startup returns the ready handle, foreground requests and new
    // readers work cleanly.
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

#[test]
fn startup_migration_refuses_legacy_without_branch_head_and_same_directory_graph_replacement() {
    use hawdb_storage::file_io::SourceDirectory;
    use hawdb_storage::ownership::DatabaseDirectoryLease;

    fn seed_legacy_single_root_graph(dir: &Path, marker_id: &str) {
        std::fs::create_dir_all(dir).unwrap();
        let mut catalog = hawdb_core::Catalog::default();
        let _files = hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire(
            dir,
            hawdb_storage::file_descriptors::DEFAULT_MAX_OPEN_FILES,
        )
        .unwrap();
        let mut store = crate::store::GraphStore::open_with_durability_and_replay_config(
            dir,
            &mut catalog,
            hawdb_storage::config::DurabilityPolicy::SyncOnEveryWrite,
            hawdb_storage::config::WalReplayConfig::default(),
        )
        .unwrap();
        store
            .create_node(
                &mut catalog,
                "Memory",
                BTreeMap::from([("id".to_string(), Value::String(marker_id.to_string()))]),
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
    }

    fn copy_dir_contents_recursive(src: &Path, dst: &Path) {
        for entry in std::fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let src_path = entry.path();
            let dst_path = dst.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                std::fs::create_dir_all(&dst_path).unwrap();
                copy_dir_contents_recursive(&src_path, &dst_path);
            } else {
                std::fs::copy(&src_path, &dst_path).unwrap();
            }
        }
    }

    fn clear_dir_contents_retaining_dir(dir: &Path) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                std::fs::remove_dir_all(&path).unwrap();
            } else {
                std::fs::remove_file(&path).unwrap();
            }
        }
    }

    let schema_registry = || {
        SchemaMigrationRegistry::new(
            "nowledge.same_dir_replacement",
            [SchemaMigration::new(
                1,
                "create_same_dir_guard",
                ["CREATE TABLE same_dir_guard (id TEXT PRIMARY KEY)"],
            )],
        )
    };
    let table_exists = |graph: &Path| -> bool {
        let mut cfg = DatabaseConfig::default();
        cfg.runtime_capabilities.background_maintenance = false;
        let mut db = crate::Database::open_with_config(graph, cfg).unwrap();
        db.query_sql("SELECT COUNT(*) FROM same_dir_guard").is_ok()
    };

    let fixture = StartupFixture::new("same_dir_legacy_replacement");
    let legacy_b_source = StartupFixture::new("same_dir_legacy_b_source");
    let branch_b_source = StartupFixture::new("same_dir_branch_b_source");
    let original_a_backup = StartupFixture::new("same_dir_original_a_backup");

    let docs = sample_docs(8);
    seed_legacy_single_root_graph(&fixture.graph, "legacy-a");
    seed_legacy_single_root_graph(&legacy_b_source.graph, "legacy-b");
    seed_graph_with_uncheckpointed_writes(&branch_b_source.graph);
    seed_compatible_projection(&fixture.search, &docs);

    let selector_path = fixture.search.join(SELECTOR_FILE);
    let binding_marker_path = fixture
        .search
        .join(crate::search::projection_ownership::GRAPH_BINDING_MARKER);
    let initial_legacy_manifest = std::fs::read(fixture.graph.join("manifest.hawdb")).unwrap();
    let initial_selector = std::fs::read(&selector_path).unwrap();
    let mig_options =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true);

    // 1. Before branch initialization, a legacy single-root graph has no
    //    durable `branch.head` identity and startup migration refuses BEFORE
    //    converting the legacy graph, running schema migrations, or touching
    //    the search projection.
    {
        let lease = DatabaseDirectoryLease::acquire(&fixture.graph).unwrap();
        assert_eq!(lease.graph_binding_identity().unwrap(), None);
    }
    let mut cfg = DatabaseConfig::default();
    cfg.runtime_capabilities.background_maintenance = false;
    let legacy_mig_err = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            Some(cfg.clone()),
        )
        .with_schema_migration_registry(schema_registry())
        .with_search_storage_format_migration(mig_options.clone()),
    )
    .expect_err("legacy single-root graph without durable branch identity must be refused");
    assert!(
        matches!(legacy_mig_err, HawDBError::Semantic(_)),
        "expected Semantic refusal for legacy single-root graph, got {legacy_mig_err:?}"
    );
    assert_eq!(
        std::fs::read(fixture.graph.join("manifest.hawdb")).unwrap(),
        initial_legacy_manifest,
        "refused startup migration must not convert legacy graph layout"
    );
    assert_eq!(std::fs::read(&selector_path).unwrap(), initial_selector);
    assert!(!binding_marker_path.exists());

    // 2. Explicit initialization + adoption path: ordinary writable open
    //    without migration initializes durable branch metadata, then explicit
    //    `adopt_legacy_search_projection_binding` durably binds the projection.
    {
        let (handle_a, _) = EmbeddedStoreHandle::open_with_options(incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            Some(cfg.clone()),
        ))
        .unwrap();
        assert!(handle_a.adopt_legacy_search_projection_binding().unwrap());
    }
    let bound_marker_bytes = std::fs::read(&binding_marker_path).unwrap();
    let bound_marker_text = String::from_utf8(bound_marker_bytes.clone()).unwrap();
    assert!(
        bound_marker_text.contains("owner branch:"),
        "durable graph binding must use branch UUIDs, got {bound_marker_text:?}"
    );
    assert_eq!(std::fs::read(&selector_path).unwrap(), initial_selector);

    // Snapshot original graph A's files and record the directory inode.
    std::fs::create_dir_all(&original_a_backup.graph).unwrap();
    copy_dir_contents_recursive(&fixture.graph, &original_a_backup.graph);
    let retained_dir_identity = SourceDirectory::capture_for_path(&fixture.graph)
        .unwrap()
        .identity();

    // 3. Same-directory replacement with legacy graph B's files while retaining
    //    the exact directory inode: must refuse BEFORE modifying legacy graph
    //    B's manifest, committing schema migrations, or mutating the search
    //    binding/selector.
    clear_dir_contents_retaining_dir(&fixture.graph);
    copy_dir_contents_recursive(&legacy_b_source.graph, &fixture.graph);
    assert_eq!(
        SourceDirectory::capture_for_path(&fixture.graph)
            .unwrap()
            .identity(),
        retained_dir_identity,
        "directory inode must stay identical across same-directory replacement"
    );
    let legacy_b_manifest = std::fs::read(fixture.graph.join("manifest.hawdb")).unwrap();
    let err_legacy_b = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            Some(cfg.clone()),
        )
        .with_schema_migration_registry(schema_registry())
        .with_search_storage_format_migration(mig_options.clone()),
    )
    .expect_err("same-directory legacy graph B must be refused");
    assert!(
        matches!(err_legacy_b, HawDBError::Semantic(_)),
        "{err_legacy_b:?}"
    );
    assert_eq!(
        std::fs::read(fixture.graph.join("manifest.hawdb")).unwrap(),
        legacy_b_manifest,
        "legacy graph B manifest must stay untouched on refusal"
    );
    assert_eq!(
        std::fs::read(&binding_marker_path).unwrap(),
        bound_marker_bytes
    );
    assert_eq!(std::fs::read(&selector_path).unwrap(), initial_selector);

    // 4. Same-directory replacement with initialized branch graph B's files
    //    while retaining the exact directory inode: must refuse with unrelated
    //    graph lease BEFORE committing pending schema migrations or mutating
    //    the search binding/selector.
    clear_dir_contents_retaining_dir(&fixture.graph);
    copy_dir_contents_recursive(&branch_b_source.graph, &fixture.graph);
    assert_eq!(
        SourceDirectory::capture_for_path(&fixture.graph)
            .unwrap()
            .identity(),
        retained_dir_identity
    );
    let err_branch_b = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            Some(cfg.clone()),
        )
        .with_schema_migration_registry(schema_registry())
        .with_search_storage_format_migration(mig_options.clone()),
    )
    .expect_err("same-directory branch graph B must be refused against graph A's projection");
    assert!(
        err_branch_b.to_string().contains("unrelated graph lease"),
        "expected unrelated graph lease refusal, got {err_branch_b:?}"
    );
    assert!(
        !table_exists(&fixture.graph),
        "pending schema migration must NOT commit on same-directory graph replacement refusal"
    );
    assert_eq!(
        std::fs::read(&binding_marker_path).unwrap(),
        bound_marker_bytes
    );
    assert_eq!(std::fs::read(&selector_path).unwrap(), initial_selector);

    // 5. Restoring original graph A into the directory and reopening with
    //    pending schema + authorized search migration succeeds cleanly.
    clear_dir_contents_retaining_dir(&fixture.graph);
    copy_dir_contents_recursive(&original_a_backup.graph, &fixture.graph);
    assert_eq!(
        SourceDirectory::capture_for_path(&fixture.graph)
            .unwrap()
            .identity(),
        retained_dir_identity
    );
    let (handle_a, open_report) = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            Some(cfg),
        )
        .with_schema_migration_registry(schema_registry())
        .with_search_storage_format_migration(mig_options),
    )
    .unwrap();
    assert_eq!(open_report.system_schema_upgrades.len(), 1);
    let report = handle_a
        .startup_search_storage_migration_report()
        .unwrap()
        .unwrap();
    assert!(report.migrated);
    assert_eq!(report.new_min_reader_version, 6);
    drop(handle_a);
    assert!(table_exists(&fixture.graph));
}

#[test]
fn startup_migration_retires_legacy_resident_snapshot_and_reclaims_files() {
    let fixture = StartupFixture::new("startup_search_mig_retire_resident_snapshot");
    let docs = sample_docs(24);
    seed_graph_with_uncheckpointed_writes(&fixture.graph);
    {
        let mut index = crate::SearchIndex::open(&fixture.search).unwrap();
        for doc in &docs {
            index.upsert(doc.clone()).unwrap();
        }
        index.checkpoint().unwrap();
    }
    bind_fixture_projection(&fixture);

    let before_reader = SearchOutOfCoreReader::open(&fixture.search).unwrap();
    let before_selector =
        std::fs::read_to_string(fixture.search.join(SELECTOR_FILE)).expect("selector exists");
    assert!(before_selector.contains("\"resident_snapshot\":{"));
    assert!(!before_selector.contains("\"resident_snapshot_absent\":true"));
    let snapshot_alias = fixture.search.join("search_projection.hawdb");
    let snapshot_gen = fixture.search.join(format!(
        "search_projection.{}.hawdb",
        before_reader.generation()
    ));
    assert!(snapshot_alias.exists());
    assert!(snapshot_gen.exists());
    drop(before_reader);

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
    let report = handle
        .startup_search_storage_migration_report()
        .unwrap()
        .expect("startup migration must run");
    assert!(report.migrated);
    assert_eq!(report.new_min_reader_version, 6);
    assert_eq!(report.document_count, docs.len());

    assert!(!snapshot_alias.exists());
    assert!(!snapshot_gen.exists());
    let selector_text =
        std::fs::read_to_string(fixture.search.join(SELECTOR_FILE)).expect("selector exists");
    assert!(selector_text.contains("\"resident_snapshot_absent\":true"));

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

#[test]
fn startup_quantized_v7_v8_open_mode_precision_guards_and_fail_closed() {
    let fixture = StartupFixture::new("startup_quantized_modes");
    let docs = sample_docs(24);
    seed_bound_fixture(&fixture, &docs);
    let selector_path = fixture.search.join(SELECTOR_FILE);
    let query_vec = docs[3].embedding.clone().unwrap();

    // 0. FullResidencyMaintenance refuses non-default quantization and mismatched options fail closed.
    let full_residency_reject = EmbeddedStoreOpenOptions::with_search_projection(
        &fixture.graph,
        &fixture.search,
        crate::GraphMode::WritableCutover,
    )
    .with_search_vector_quantization(crate::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ);
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(full_residency_reject),
        Err(crate::HawDBError::Semantic(_))
    ));

    let conflicting_opts = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default()
            .with_vector_quantization(crate::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ),
        None,
    )
    .with_search_vector_quantization(crate::SearchVectorQuantizationMode::RaBitQ4BitOnly);
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(conflicting_opts),
        Err(crate::HawDBError::Semantic(_))
    ));

    // 1. Migrate Compatible -> CompactDeduplicated + Float16DiskAnnRaBitQ (v7).
    {
        let opts = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(
            SearchStorageMigrationOptions::new(
                SearchOutOfCoreStorageFormat::CompactDeduplicated,
                true,
            )
            .with_vector_quantization(crate::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ),
        );
        let (handle, _) = EmbeddedStoreHandle::open_with_options(opts).unwrap();
        let selector_text = std::fs::read_to_string(&selector_path).unwrap();
        assert!(selector_text.contains("\"min_reader_version\":7"));
        assert!(selector_text.contains("\"vector_quantization\":\"float16_diskann_rabitq\""));
        let hits = handle
            .search_candidates(&crate::SearchCandidateRequest::vector(query_vec.clone(), 5))
            .unwrap()
            .into_bounded();
        assert!(!hits.result.hits.is_empty());
    }

    // 2. Mismatched precision or FullResidencyMaintenance on v7 fails closed; matching v7 succeeds.
    let v7_default_full = EmbeddedStoreOpenOptions::with_search_projection(
        &fixture.graph,
        &fixture.search,
        crate::GraphMode::WritableCutover,
    );
    assert!(EmbeddedStoreHandle::open_with_options(v7_default_full).is_err());

    let mismatch_inc_flag = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default(),
        None,
    )
    .with_search_vector_quantization(crate::SearchVectorQuantizationMode::Float32);
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(mismatch_inc_flag),
        Err(crate::HawDBError::Semantic(_))
    ));

    let mismatch_inc_opt = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default()
            .with_vector_quantization(crate::SearchVectorQuantizationMode::RaBitQ4BitOnly),
        None,
    );
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(mismatch_inc_opt),
        Err(crate::HawDBError::Semantic(_))
    ));

    {
        let match_inc = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default().with_vector_quantization(
                crate::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ,
            ),
            None,
        )
        .with_search_vector_quantization(crate::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ);
        let (handle, _) = EmbeddedStoreHandle::open_with_options(match_inc).unwrap();
        let hits = handle
            .search_candidates(&crate::SearchCandidateRequest::vector(query_vec.clone(), 5))
            .unwrap()
            .into_bounded();
        assert!(!hits.result.hits.is_empty());
    }

    // 3. Migrate v7 -> v8 (RaBitQ4BitOnly) requires authorize_lossy_vector_drop, then enforces v8 guard.
    {
        let missing_drop_auth = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(
            SearchStorageMigrationOptions::new(
                SearchOutOfCoreStorageFormat::CompactDeduplicated,
                true,
            )
            .with_vector_quantization(crate::SearchVectorQuantizationMode::RaBitQ4BitOnly),
        );
        assert!(matches!(
            EmbeddedStoreHandle::open_with_options(missing_drop_auth),
            Err(crate::HawDBError::Semantic(_))
        ));

        let v8_opts = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default()
                .with_vector_quantization(crate::SearchVectorQuantizationMode::RaBitQ4BitOnly),
            None,
        )
        .with_search_storage_format_migration(
            SearchStorageMigrationOptions::new(
                SearchOutOfCoreStorageFormat::CompactDeduplicated,
                true,
            )
            .with_vector_quantization(crate::SearchVectorQuantizationMode::RaBitQ4BitOnly)
            .with_authorize_lossy_vector_drop(true),
        );
        let (handle, _) = EmbeddedStoreHandle::open_with_options(v8_opts).unwrap();
        let selector_text = std::fs::read_to_string(&selector_path).unwrap();
        assert!(selector_text.contains("\"min_reader_version\":8"));
        assert!(selector_text.contains("\"vector_quantization\":\"rabitq_4bit_only\""));
        let hits = handle
            .search_candidates(&crate::SearchCandidateRequest::vector(query_vec.clone(), 5))
            .unwrap()
            .into_bounded();
        assert!(!hits.result.hits.is_empty());
    }

    let mismatch_v8_inc = incremental_options(
        &fixture,
        IncrementalSearchMaintenanceOptions::default(),
        None,
    )
    .with_search_vector_quantization(crate::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ);
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(mismatch_v8_inc),
        Err(crate::HawDBError::Semantic(_))
    ));
}

#[test]
fn startup_quantized_ryow_overlay_batch_publish_flush_and_reopen() {
    for mode in [
        crate::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ,
        crate::SearchVectorQuantizationMode::RaBitQ4BitOnly,
    ] {
        let fixture = StartupFixture::new("startup_quant_ryow");
        let docs = sample_docs(24);
        seed_bound_fixture(&fixture, &docs);

        let maintenance = IncrementalSearchMaintenanceOptions::default()
            .with_projection_durability(crate::SearchProjectionDurability::AtCheckpoint)
            .with_vector_quantization(mode)
            .with_batch_publish(
                crate::SearchProjectionBatchPublishOptions::new()
                    .with_max_pending_operations(NonZeroUsize::new(16).unwrap())
                    .with_max_pending_bytes(NonZeroU64::new(4 * 1024 * 1024).unwrap())
                    .with_max_pending_age(std::time::Duration::from_secs(60)),
            );
        let mig = SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        )
        .with_vector_quantization(mode)
        .with_authorize_lossy_vector_drop(mode.drops_raw_vectors());
        let opts = incremental_options(&fixture, maintenance.clone(), None)
            .with_search_storage_format_migration(mig);
        let (handle, _) = EmbeddedStoreHandle::open_with_options(opts).unwrap();
        let gen_before = handle.search_projection_generation().unwrap().unwrap();

        let ryow_doc = SearchDocument {
            id: "memory:8888".to_string(),
            title: "RYOW Quantized Hit".to_string(),
            content: "quantized_ryow_unique_token buffered body".to_string(),
            embedding: Some(vec![
                1.0, 0.25, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
            ]),
            metadata: BTreeMap::from([
                ("kind".to_string(), "memory".to_string()),
                ("external_id".to_string(), "8888".to_string()),
                ("space_id".to_string(), "alpha".to_string()),
            ]),
        };
        let deleted_id = docs[0].id.clone();
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: vec![doc_to_row(&ryow_doc)],
                deletes: vec![deleted_id.clone()],
                max_operations: None,
                source_graph_commit_epoch: None,
            })
            .unwrap();
        assert_eq!(
            handle.search_projection_generation().unwrap().unwrap(),
            gen_before
        );

        let ryow_q = vec![
            1.0, 0.25, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
        ];
        let assert_visible = |h: &EmbeddedStoreHandle| {
            let vec_hits = h
                .search_candidates(&crate::SearchCandidateRequest::vector(ryow_q.clone(), 10))
                .unwrap()
                .into_bounded();
            assert!(vec_hits.result.hits.iter().any(|hit| hit.id == ryow_doc.id));
            assert!(!vec_hits.result.hits.iter().any(|hit| hit.id == deleted_id));

            let hybrid_hits = h
                .search_candidates(&crate::SearchCandidateRequest::hybrid(
                    "quantized_ryow_unique_token",
                    ryow_q.clone(),
                    10,
                ))
                .unwrap()
                .into_bounded();
            assert!(hybrid_hits
                .result
                .hits
                .iter()
                .any(|hit| hit.id == ryow_doc.id));
            assert!(!hybrid_hits
                .result
                .hits
                .iter()
                .any(|hit| hit.id == deleted_id));
        };
        assert_visible(&handle);

        let flushed = handle.flush_search_projection().unwrap();
        assert!(flushed.is_some());
        assert!(handle.search_projection_generation().unwrap().unwrap() > gen_before);
        assert_visible(&handle);
        drop(handle);

        let reopen_opts =
            incremental_options(&fixture, maintenance, None).with_search_vector_quantization(mode);
        let (reopened, _) = EmbeddedStoreHandle::open_with_options(reopen_opts).unwrap();
        assert_visible(&reopened);
    }
}

#[test]
fn startup_v3_to_v4_unicode_fold_migration_and_side_by_side_rebuild() {
    use crate::{SearchAnalyzerLexicon, SearchLexicalAnalyzerMode};

    let fixture = StartupFixture::new("startup_v3_to_v4_fold");
    let docs = vec![
        SearchDocument {
            id: "memory:0001".into(),
            title: "Vertrag verlängern".into(),
            content: "Berliner Straße".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "0001".into()),
            ]),
        },
        SearchDocument {
            id: "memory:0002".into(),
            title: "Frist verla\u{0308}ngern".into(),
            content: "Hauptstrasse".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "0002".into()),
            ]),
        },
        SearchDocument {
            id: "memory:0003".into(),
            title: "Zurückziehen".into(),
            content: "deleted in v3 mutation run".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "0003".into()),
            ]),
        },
    ];
    seed_bound_fixture(&fixture, &docs);
    // Publish a v3 mutation run retracting memory:0003 and adding memory:0004.
    {
        let mut cfg = DatabaseConfig::default();
        cfg.runtime_capabilities.background_maintenance = false;
        let v3_open = incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            Some(cfg),
        );
        let (handle, _) = EmbeddedStoreHandle::open_with_options(v3_open).unwrap();
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: vec![SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: "0004".into(),
                    title: "Café öffnen".into(),
                    body: "added in v3 mutation".into(),
                    source_id: None,
                    embedding: None,
                    metadata: BTreeMap::from([
                        ("kind".into(), "memory".into()),
                        ("external_id".into(), "0004".into()),
                    ]),
                }],
                deletes: vec!["memory:0003".into()],
                max_operations: None,
                source_graph_commit_epoch: None,
            })
            .unwrap();
        drop(handle);
    }

    let v3_selector = std::fs::read(fixture.search.join(SELECTOR_FILE)).unwrap();

    // Side-by-side rebuild into a new v4 directory leaves the original v3 directory intact.
    let rebuild_target = fixture.root.join("search_v4_rebuild");
    {
        let mut cfg = DatabaseConfig::default();
        cfg.runtime_capabilities.background_maintenance = false;
        let (handle, _) = EmbeddedStoreHandle::open_with_options(incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            Some(cfg),
        ))
        .unwrap();
        let mut rebuild_opts = crate::SearchProjectionRebuildOptions::default();
        rebuild_opts.maintenance.build_options.analyzer_lexicon =
            SearchAnalyzerLexicon::default().with_unicode_folding(true);
        handle
            .rebuild_out_of_core_search_projection(
                &rebuild_target,
                rebuild_opts,
                &mut crate::GraphOnlySearchProjectionRebuild,
                hawdb_core::RuntimeTaskContext::default(),
            )
            .unwrap();
        drop(handle);
    }
    let rebuilt_reader = SearchOutOfCoreReader::open_with_config_and_analyzer(
        &rebuild_target,
        Default::default(),
        SearchAnalyzerLexicon::default().with_unicode_folding(true),
    )
    .unwrap();
    assert_eq!(
        rebuilt_reader.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    drop(rebuilt_reader);
    assert_eq!(
        std::fs::read(fixture.search.join(SELECTOR_FILE)).unwrap(),
        v3_selector
    );

    // Unauthorized v3 -> v4 startup migration fails closed and preserves v3.
    let unauth_mig = SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    )
    .with_unicode_folding(true);
    assert!(EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None
        )
        .with_search_storage_format_migration(unauth_mig),
    )
    .is_err());
    assert_eq!(
        std::fs::read(fixture.search.join(SELECTOR_FILE)).unwrap(),
        v3_selector
    );

    // Authorized v3 -> v4 startup migration succeeds, supports subsequent v4 writes,
    // and is an idempotent no-op on restart.
    let mut v4_maintenance = IncrementalSearchMaintenanceOptions::default();
    v4_maintenance.build_options.analyzer_lexicon =
        SearchAnalyzerLexicon::default().with_unicode_folding(true);
    let auth_mig =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_unicode_folding(true);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(auth_mig.clone()),
    )
    .unwrap();
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: "0005".into(),
                title: "Größe prüfen".into(),
                body: "post-migration v4 write".into(),
                source_id: None,
                embedding: None,
                metadata: BTreeMap::from([
                    ("kind".into(), "memory".into()),
                    ("external_id".into(), "0005".into()),
                ]),
            }],
            deletes: Vec::new(),
            max_operations: None,
            source_graph_commit_epoch: None,
        })
        .unwrap();
    #[cfg(feature = "full-text-search")]
    for (query, expected_id) in [
        ("verlangern", "memory:0001"),
        ("strasse", "memory:0001"),
        ("cafe", "memory:0004"),
        ("grosse", "memory:0005"),
    ] {
        let hits = handle
            .search_candidates(&crate::SearchCandidateRequest::text(query, 10))
            .unwrap()
            .into_bounded();
        assert!(
            hits.result.hits.iter().any(|hit| hit.id == expected_id),
            "query={query:?} hits={:?}",
            hits.result.hits
        );
        assert!(!hits.result.hits.iter().any(|hit| hit.id == "memory:0003"));
    }
    drop(handle);

    // Conflicting non-default maintenance lexicon vs migration target is rejected.
    let bad_mig =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_lexical_analyzer_mode(SearchLexicalAnalyzerMode::Legacy);
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(
            incremental_options(&fixture, v4_maintenance.clone(), None)
                .with_search_storage_format_migration(bad_mig),
        ),
        Err(crate::HawDBError::Semantic(_))
    ));

    // Restart with matching v4 maintenance options + migration option succeeds idempotently.
    let (reopened, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(&fixture, v4_maintenance, None)
            .with_search_storage_format_migration(auth_mig),
    )
    .unwrap();
    drop(reopened);
}

#[test]
fn startup_v3_to_v12_german_language_migration_and_side_by_side_rebuild() {
    use crate::{SearchAnalyzerLexicon, SearchLanguage, SearchLexicalAnalyzerMode};

    let fixture = StartupFixture::new("startup_v3_to_v12_de");
    let docs = vec![
        SearchDocument {
            id: "memory:0001".into(),
            title: "Rechnungen verlängern".into(),
            content: "Berliner Straße".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "0001".into()),
            ]),
        },
        SearchDocument {
            id: "memory:0002".into(),
            title: "Frist verla\u{0308}ngern".into(),
            content: "Hauptstrasse".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "0002".into()),
            ]),
        },
    ];
    seed_bound_fixture(&fixture, &docs);
    let v3_selector = std::fs::read(fixture.search.join(SELECTOR_FILE)).unwrap();

    // Side-by-side rebuild into a v12 German directory leaves v3 untouched.
    let rebuild_target = fixture.root.join("search_v12_rebuild");
    {
        let mut cfg = DatabaseConfig::default();
        cfg.runtime_capabilities.background_maintenance = false;
        let (handle, _) = EmbeddedStoreHandle::open_with_options(incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            Some(cfg),
        ))
        .unwrap();
        let mut rebuild_opts = crate::SearchProjectionRebuildOptions::default();
        rebuild_opts.maintenance.build_options.analyzer_lexicon =
            SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::German);
        handle
            .rebuild_out_of_core_search_projection(
                &rebuild_target,
                rebuild_opts,
                &mut crate::GraphOnlySearchProjectionRebuild,
                hawdb_core::RuntimeTaskContext::default(),
            )
            .unwrap();
        drop(handle);
    }
    let rebuilt_reader = SearchOutOfCoreReader::open_with_config_and_analyzer(
        &rebuild_target,
        Default::default(),
        SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::German),
    )
    .unwrap();
    assert_eq!(
        rebuilt_reader.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert_eq!(
        rebuilt_reader.analyzer_language(),
        Some(SearchLanguage::German)
    );
    drop(rebuilt_reader);
    assert_eq!(
        std::fs::read(fixture.search.join(SELECTOR_FILE)).unwrap(),
        v3_selector
    );

    // Conflicting Legacy + Some(German) migration is rejected before opening.
    let mut conflict =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true);
    conflict.lexical_analyzer_mode = Some(SearchLexicalAnalyzerMode::Legacy);
    conflict.analyzer_language = Some(SearchLanguage::German);
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(
            incremental_options(
                &fixture,
                IncrementalSearchMaintenanceOptions::default(),
                None
            )
            .with_search_storage_format_migration(conflict),
        ),
        Err(crate::HawDBError::Semantic(_))
    ));

    // Authorized v3 -> v12 German migration succeeds and preserves stemming on writes.
    let mut de_maintenance = IncrementalSearchMaintenanceOptions::default();
    de_maintenance.build_options.analyzer_lexicon =
        SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::German);
    let auth_mig =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_analyzer_language(SearchLanguage::German);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(auth_mig.clone()),
    )
    .unwrap();
    #[cfg(feature = "full-text-search")]
    for (query, expected_id) in [
        ("Rechnung", "memory:0001"),
        ("verlaengern", "memory:0001"),
        ("strasse", "memory:0001"),
    ] {
        let hits = handle
            .search_candidates(&crate::SearchCandidateRequest::text(query, 10))
            .unwrap()
            .into_bounded();
        assert!(
            hits.result.hits.iter().any(|hit| hit.id == expected_id),
            "query={query:?} hits={:?}",
            hits.result.hits
        );
    }
    drop(handle);

    // Conflicting language between maintenance options and migration target fails closed.
    let en_mig =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_analyzer_language(SearchLanguage::English);
    assert!(matches!(
        EmbeddedStoreHandle::open_with_options(
            incremental_options(&fixture, de_maintenance.clone(), None)
                .with_search_storage_format_migration(en_mig),
        ),
        Err(crate::HawDBError::Semantic(_))
    ));

    // Restart with matching German maintenance options succeeds idempotently.
    let (reopened, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(&fixture, de_maintenance, None)
            .with_search_storage_format_migration(auth_mig),
    )
    .unwrap();
    drop(reopened);
}

#[test]
fn startup_v3_to_v14_cjk_language_migration_and_reopen() {
    use hawdb_search::{SearchAnalyzerLexicon, SearchLanguage};

    let fixture = StartupFixture::new("startup-v3-to-v14-cjk");
    let docs = vec![
        SearchDocument {
            id: "memory:ja".into(),
            title: "ｻｰﾊﾞｰ か\u{3099}っこう".into(),
            content: "検索".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "ja".into()),
            ]),
        },
        SearchDocument {
            id: "memory:ko".into(),
            title: "한국어를".into(),
            content: "집에서".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "ko".into()),
            ]),
        },
        SearchDocument {
            id: "memory:zh".into(),
            title: "資料庫 廣東話".into(),
            content: "講嘢".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "zh".into()),
            ]),
        },
    ];
    seed_bound_fixture(&fixture, &docs);

    let auth_zh =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_analyzer_language(SearchLanguage::Chinese);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(auth_zh.clone()),
    )
    .unwrap();
    #[cfg(feature = "full-text-search")]
    {
        let hits = handle
            .search_candidates(&crate::SearchCandidateRequest::text("资料库", 10))
            .unwrap()
            .into_bounded();
        assert!(
            hits.result.hits.iter().any(|hit| hit.id == "memory:zh"),
            "hits={:?}",
            hits.result.hits
        );
    }
    drop(handle);

    let mut zh_maintenance = IncrementalSearchMaintenanceOptions::default();
    zh_maintenance.build_options.analyzer_lexicon =
        SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::Chinese);
    let (reopened, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(&fixture, zh_maintenance, None)
            .with_search_storage_format_migration(auth_zh),
    )
    .unwrap();
    drop(reopened);
}

#[test]
fn startup_v3_to_v15_indic_language_migration_and_reopen() {
    use hawdb_search::{SearchAnalyzerLexicon, SearchLanguage};

    let fixture = StartupFixture::new("startup-v3-to-v15-indic");
    let docs = vec![
        SearchDocument {
            id: "memory:ml".into(),
            title: "കേരളം അവന\u{0D4D}\u{200D}".into(),
            content: "കൊച്ചി വിഷയങ്ങൾ".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "ml".into()),
            ]),
        },
        SearchDocument {
            id: "memory:ta".into(),
            title: "தமிழ்நாடு ஶ்ரீ".into(),
            content: "புத்தகங்கள்".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "ta".into()),
            ]),
        },
    ];
    seed_bound_fixture(&fixture, &docs);

    let auth_ml =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_analyzer_language(SearchLanguage::Malayalam);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(auth_ml.clone()),
    )
    .unwrap();
    let mig = handle
        .startup_search_storage_migration_report()
        .unwrap()
        .expect("startup migration report must be recorded");
    assert!(mig.migrated);
    assert_eq!(mig.previous_min_reader_version, 3);
    assert_eq!(mig.new_min_reader_version, 15);
    #[cfg(feature = "full-text-search")]
    {
        let hits = handle
            .search_candidates(&crate::SearchCandidateRequest::text("കേരളത്തിൽ", 10))
            .unwrap()
            .into_bounded();
        assert!(
            hits.result.hits.iter().any(|hit| hit.id == "memory:ml"),
            "hits={:?}",
            hits.result.hits
        );
    }
    drop(handle);

    let mut ml_maintenance = IncrementalSearchMaintenanceOptions::default();
    ml_maintenance.build_options.analyzer_lexicon =
        SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::Malayalam);
    let (reopened, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(&fixture, ml_maintenance, None)
            .with_search_storage_format_migration(auth_ml),
    )
    .unwrap();
    drop(reopened);

    // Lateral switch Malayalam v15 -> Tamil v15 and reopen.
    let auth_ta =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_analyzer_language(SearchLanguage::Tamil);
    let (ta_handle, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(auth_ta.clone()),
    )
    .unwrap();
    let ta_mig = ta_handle
        .startup_search_storage_migration_report()
        .unwrap()
        .expect("lateral migration report must be recorded");
    assert!(ta_mig.migrated);
    assert_eq!(ta_mig.previous_min_reader_version, 15);
    assert_eq!(ta_mig.new_min_reader_version, 15);
    #[cfg(feature = "full-text-search")]
    {
        let hits = ta_handle
            .search_candidates(&crate::SearchCandidateRequest::text("புத்தகங்களில்", 10))
            .unwrap()
            .into_bounded();
        assert!(
            hits.result.hits.iter().any(|hit| hit.id == "memory:ta"),
            "hits={:?}",
            hits.result.hits
        );
    }
    drop(ta_handle);

    let mut ta_maintenance = IncrementalSearchMaintenanceOptions::default();
    ta_maintenance.build_options.analyzer_lexicon =
        SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::Tamil);
    let (ta_reopened, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(&fixture, ta_maintenance, None)
            .with_search_storage_format_migration(auth_ta),
    )
    .unwrap();
    drop(ta_reopened);
}

#[test]
fn startup_v3_to_v16_hindi_language_migration_and_reopen() {
    use hawdb_search::{SearchAnalyzerLexicon, SearchLanguage};

    let fixture = StartupFixture::new("startup-v3-to-v16-hindi");
    let docs = vec![
        SearchDocument {
            id: "memory:hi".into(),
            title: "किताबें फ़ाइल".into(),
            content: "चाँद विद्यार्थी डॉक्टरों".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "hi".into()),
            ]),
        },
        SearchDocument {
            id: "memory:ta".into(),
            title: "தமிழ்நாடு ஶ்ரீ".into(),
            content: "புத்தகங்கள்".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("external_id".into(), "ta".into()),
            ]),
        },
    ];
    seed_bound_fixture(&fixture, &docs);

    // First upgrade v3 -> v15 Tamil, then v15 Tamil -> v16 Hindi with explicit authorization.
    let auth_ta =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_analyzer_language(SearchLanguage::Tamil);
    let (ta_handle, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(auth_ta),
    )
    .unwrap();
    let ta_mig = ta_handle
        .startup_search_storage_migration_report()
        .unwrap()
        .expect("v15 startup migration report must be recorded");
    assert!(ta_mig.migrated);
    assert_eq!(ta_mig.previous_min_reader_version, 3);
    assert_eq!(ta_mig.new_min_reader_version, 15);
    drop(ta_handle);

    let auth_hi =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_analyzer_language(SearchLanguage::Hindi);
    let (hi_handle, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(
            &fixture,
            IncrementalSearchMaintenanceOptions::default(),
            None,
        )
        .with_search_storage_format_migration(auth_hi.clone()),
    )
    .unwrap();
    let hi_mig = hi_handle
        .startup_search_storage_migration_report()
        .unwrap()
        .expect("v16 startup migration report must be recorded");
    assert!(hi_mig.migrated);
    assert_eq!(hi_mig.previous_min_reader_version, 15);
    assert_eq!(hi_mig.new_min_reader_version, 16);
    #[cfg(feature = "full-text-search")]
    {
        for query in ["किताब", "फाइल", "चांद", "विद्यार्थियों"]
        {
            let hits = hi_handle
                .search_candidates(&crate::SearchCandidateRequest::text(query, 10))
                .unwrap()
                .into_bounded();
            assert!(
                hits.result.hits.iter().any(|hit| hit.id == "memory:hi"),
                "query={query} hits={:?}",
                hits.result.hits
            );
        }
    }
    drop(hi_handle);

    let mut hi_maintenance = IncrementalSearchMaintenanceOptions::default();
    hi_maintenance.build_options.analyzer_lexicon =
        SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::Hindi);
    let (hi_reopened, _) = EmbeddedStoreHandle::open_with_options(
        incremental_options(&fixture, hi_maintenance, None)
            .with_search_storage_format_migration(auth_hi),
    )
    .unwrap();
    drop(hi_reopened);
}
