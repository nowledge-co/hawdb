// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{
    GraphMode, IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
    RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest, SearchDocument,
    SearchOutOfCoreGenerationWriter,
};
use std::collections::BTreeMap;
use std::num::NonZeroU64;

const MANIFEST: &str = "search_projection.out_of_core.manifest.hawdb";

struct Fixture {
    root: PathBuf,
    options: EmbeddedStoreOpenOptions,
    governor: RuntimeGovernor,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "metadata-inspection-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let search = root.join("search");
        let mut writer =
            SearchOutOfCoreGenerationWriter::create(&search, Default::default()).unwrap();
        for id in ["a", "b", "c"] {
            writer
                .push(SearchDocument {
                    id: id.into(),
                    title: id.into(),
                    content: "graph text".into(),
                    embedding: None,
                    metadata: BTreeMap::new(),
                })
                .unwrap();
        }
        writer.finish().unwrap();
        let mut options =
            EmbeddedStoreOpenOptions::graph_only(root.join("graph"), GraphMode::ShadowReadOnly);
        options.search_projection_path = Some(search);
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(128 << 20),
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
                RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
            ),
            IoConcurrencyBudget::new(2, 1),
        );
        Self {
            root,
            options,
            governor,
        }
    }
    fn permit(&self) -> Arc<RuntimePermit> {
        Arc::new(
            self.governor
                .try_admit(RuntimeWorkRequest::foreground_query(8 << 20, 0).with_io_wave_slots(1))
                .unwrap(),
        )
    }
    fn resources(&self) -> SearchMetadataInspectionResources {
        SearchMetadataInspectionResources::acquire(
            &self.options,
            self.permit(),
            RuntimeTaskContext::default(),
        )
        .unwrap()
    }
    fn inspect(
        &self,
        resources: &SearchMetadataInspectionResources,
        limits: SearchMetadataInspectionLimits,
    ) -> Result<SearchMetadataInspection> {
        resources.inspect(
            SearchGenerationAdmission::from_permit(self.permit()),
            limits,
            RuntimeTaskContext::default(),
        )
    }
    fn search(&self) -> &std::path::Path {
        self.options.search_projection_path.as_deref().unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.root).unwrap();
    }
}
fn limits() -> SearchMetadataInspectionLimits {
    SearchMetadataInspectionLimits {
        max_manifest_bytes: NonZeroU64::new(1 << 20).unwrap(),
        max_decoded_bytes: NonZeroUsize::new(4 << 20).unwrap(),
        max_manifest_entries: NonZeroUsize::new(32).unwrap(),
    }
}

#[test]
fn metadata_inspection_never_opens_graph_or_payloads_and_releases_execution() {
    let fixture = Fixture::new();
    // A selector observation must work without hydrating its artifact closure.
    for entry in std::fs::read_dir(fixture.search()).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name() != MANIFEST {
            std::fs::remove_file(entry.path()).unwrap();
        }
    }
    let before = std::fs::read(fixture.search().join(MANIFEST)).unwrap();
    let resources = fixture.resources();
    assert_eq!(fixture.governor.snapshot().active_foreground_tasks, 0);
    let observed = fixture.inspect(&resources, limits()).unwrap();
    assert_eq!(observed.report().document_count, 3);
    assert_eq!(observed.report().segment_count, 1);
    assert_eq!(observed.report().mutation_run_count, 0);
    assert_eq!(observed.report().manifest_bytes, before.len() as u64);
    assert_eq!(fixture.governor.snapshot().active_foreground_tasks, 0);
    let fresh = fixture.permit();
    drop(fresh);
    assert!(
        !fixture.options.graph_path.exists(),
        "inspection must not open Graph"
    );
    assert_eq!(
        std::fs::read_dir(fixture.search()).unwrap().count(),
        1,
        "inspection must not write a lock or projection file"
    );
    assert_eq!(
        std::fs::read(fixture.search().join(MANIFEST)).unwrap(),
        before
    );
    drop(observed);
    drop(resources);
    assert_eq!(fixture.governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn metadata_inspection_enforces_encoded_and_decode_limits_and_refunds() {
    let fixture = Fixture::new();
    let resources = fixture.resources();
    for option in ["encoded", "decoded"] {
        let mut cap = limits();
        if option == "encoded" {
            cap.max_manifest_bytes = NonZeroU64::MIN;
        } else {
            cap.max_decoded_bytes = NonZeroUsize::MIN;
        }
        let before = fixture.governor.snapshot().admitted_memory_bytes;
        let error = fixture.inspect(&resources, cap).unwrap_err();
        assert!(
            matches!(error, HawDBError::ResourceBudgetExceeded(_)),
            "{error:?}"
        );
        assert_eq!(fixture.governor.snapshot().active_foreground_tasks, 0);
        assert_eq!(fixture.governor.snapshot().admitted_memory_bytes, before);
    }
}

#[test]
fn metadata_inspection_rejects_foreign_governor_and_expired_context() {
    let fixture = Fixture::new();
    let other = Fixture::new();
    let resources = fixture.resources();
    let error = resources
        .inspect(
            SearchGenerationAdmission::from_permit(other.permit()),
            limits(),
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    assert!(matches!(error, HawDBError::Execution(_)), "{error:?}");
    let expired = RuntimeTaskContext::new(
        crate::RuntimeCancellationToken::new(),
        Some(crate::time::Instant::now()),
    );
    let error = resources
        .inspect(
            SearchGenerationAdmission::from_permit(fixture.permit()),
            limits(),
            expired,
        )
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::RuntimeTaskStopped(_)),
        "{error:?}"
    );
    assert_eq!(fixture.governor.snapshot().active_foreground_tasks, 0);
    assert_eq!(other.governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn metadata_resources_preserve_nested_graph_descriptor_policy_before_search() {
    let mut fixture = Fixture::new();
    fixture.options.graph_path = fixture.root.clone();
    fixture.options.database_config = Some(crate::DatabaseConfig {
        max_open_files: 5,
        strict_capacity_limit: true,
        ..Default::default()
    });
    let resources = fixture.resources();
    assert_eq!(
        resources.project.metrics().limit,
        5,
        "nested Search must inherit the intended Graph domain before inspection"
    );
}

#[test]
fn metadata_observation_keeps_domain_funding_after_resources_drop() {
    let fixture = Fixture::new();
    let resources = fixture.resources();
    let funded = fixture.governor.snapshot().admitted_memory_bytes;
    let observed = fixture.inspect(&resources, limits()).unwrap();
    drop(resources);
    assert_eq!(fixture.governor.snapshot().active_foreground_tasks, 0);
    assert!(
        fixture.governor.snapshot().admitted_memory_bytes >= funded,
        "the captured domain must retain its resource funding until the observation closes"
    );
    assert_eq!(observed.report().document_count, 3);
    drop(observed);
    assert_eq!(fixture.governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn metadata_resources_keep_sibling_search_policy_independent() {
    let mut fixture = Fixture::new();
    std::fs::create_dir(&fixture.options.graph_path).unwrap();
    fixture.options.database_config = Some(crate::DatabaseConfig {
        max_open_files: 5,
        strict_capacity_limit: true,
        ..Default::default()
    });
    // An existing sibling domain keeps its own policy. The host may clamp
    // configured FD limits, so compare the actual admitted domain, not a
    // platform-independent default constant.
    let existing =
        ProjectFileDescriptors::acquire_existing_with_capacity_limit(fixture.search(), 17, true)
            .unwrap();
    let expected = existing.metrics().limit;
    assert_ne!(expected, 5, "fixture must distinguish the two policies");
    let resources = fixture.resources();
    assert!(resources._graph_domain.is_none());
    assert_eq!(resources.project.metrics().limit, expected);
    assert_eq!(
        fixture
            .inspect(&resources, limits())
            .unwrap()
            .report()
            .document_count,
        3
    );
}

#[test]
fn metadata_inspection_entry_cap_refuses_real_delta_and_keeps_it_readable() {
    let fixture = Fixture::new();
    let reader = crate::SearchOutOfCoreReader::open(fixture.search()).unwrap();
    let update = SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        crate::SearchProjectionDelta {
            upserts: vec![crate::SearchProjectionRow {
                kind: crate::SearchProjectionKind::Memory,
                external_id: "d".into(),
                title: "delta".into(),
                body: "new text".into(),
                embedding: None,
                source_id: None,
                metadata: BTreeMap::new(),
            }],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    update.finish().unwrap();
    drop(reader);
    let before = std::fs::read(fixture.search().join(MANIFEST)).unwrap();
    let resources = fixture.resources();
    let mut cap = limits();
    cap.max_manifest_entries = NonZeroUsize::MIN;
    let error = fixture.inspect(&resources, cap).unwrap_err();
    assert!(
        matches!(error,HawDBError::ResourceBudgetExceeded(ref error) if error.resource==crate::ResourceBudgetKind::MetadataEntries && error.budget==1),
        "{error:?}"
    );
    let observed = fixture.inspect(&resources, limits()).unwrap();
    assert_eq!(observed.report().segment_count, 2);
    assert_eq!(observed.report().document_count, 4);
    assert_eq!(
        std::fs::read(fixture.search().join(MANIFEST)).unwrap(),
        before
    );
    assert_eq!(
        crate::SearchOutOfCoreReader::open(fixture.search())
            .unwrap()
            .document_count(),
        4
    );
}

#[test]
fn metadata_inspection_retains_original_capture_across_path_replacement() {
    let fixture = Fixture::new();
    let replacement = Fixture::new();
    let resources = fixture.resources();
    let observed = fixture.inspect(&resources, limits()).unwrap();
    let original = observed.report().clone();
    std::fs::rename(fixture.search(), fixture.root.join("retired-search")).unwrap();
    std::fs::rename(replacement.search(), fixture.search()).unwrap();
    let current = fixture.inspect(&resources, limits()).unwrap();
    assert!(
        !observed.same_directory(&current),
        "equal names or generations cannot replace the captured native directory"
    );
    assert_eq!(observed.report(), &original);
    assert_eq!(current.report().document_count, 3);
}

#[test]
fn metadata_inspection_preserves_checksum_and_unsupported_version_refusals() {
    let fixture = Fixture::new();
    let resources = fixture.resources();
    let path = fixture.search().join(MANIFEST);
    let original = std::fs::read(&path).unwrap();
    let mut corrupt: serde_json::Value = serde_json::from_slice(&original).unwrap();
    corrupt["body"]["document_count"] = serde_json::json!(999);
    std::fs::write(&path, serde_json::to_vec(&corrupt).unwrap()).unwrap();
    let error = fixture.inspect(&resources, limits()).unwrap_err();
    assert!(matches!(error, HawDBError::Storage(_)), "{error:?}");
    let mut future: serde_json::Value = serde_json::from_slice(&original).unwrap();
    future["body"]["format_version"] = serde_json::json!(999);
    future["body"]["min_reader_version"] = serde_json::json!(999);
    future["checksum"] = serde_json::json!(hawdb_integrity::checksum_u64(
        &serde_json::to_vec(&future["body"]).unwrap()
    ));
    std::fs::write(&path, serde_json::to_vec(&future).unwrap()).unwrap();
    let error = fixture.inspect(&resources, limits()).unwrap_err();
    assert!(
        matches!(error, HawDBError::UnsupportedStorageFormat(_)),
        "{error:?}"
    );
    assert_eq!(fixture.governor.snapshot().active_foreground_tasks, 0);
    std::fs::write(&path, original).unwrap();
    assert_eq!(
        fixture
            .inspect(&resources, limits())
            .unwrap()
            .report()
            .document_count,
        3
    );
}

#[test]
fn metadata_resources_preserve_preexisting_more_specific_nested_domain() {
    let mut fixture = Fixture::new();
    fixture.options.graph_path = fixture.root.clone();
    fixture.options.database_config = Some(crate::DatabaseConfig {
        max_open_files: 5,
        strict_capacity_limit: true,
        ..Default::default()
    });
    let existing =
        ProjectFileDescriptors::acquire_existing_with_capacity_limit(fixture.search(), 17, true)
            .unwrap();
    let expected = existing.metrics().limit;
    assert_ne!(expected, 5, "fixture must distinguish the two policies");
    let resources = fixture.resources();
    assert_eq!(resources._graph_domain.as_ref().unwrap().metrics().limit, 5);
    assert_eq!(resources.project.metrics().limit, expected);
}
