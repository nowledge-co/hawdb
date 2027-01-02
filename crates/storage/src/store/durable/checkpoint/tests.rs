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

use super::*;
use crate::file_descriptors::ProjectFileDescriptors;
use crate::schema::{Catalog, LabelId};
use crate::store::{encode_projected_graph_artifacts, GraphStore};
use crate::{NodeId, NodeRecord, Value};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[test]
fn checkpoint_units_projected_graph_publication_cancels_at_every_io_and_retries() {
    use crate::background::CheckpointWorkProbe;
    use crate::projection::{ProjectedGraphArtifactData, ProjectedGraphDefinition};
    use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};

    let scheduler = || {
        LocalQosScheduler::new(LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(4),
            ..LocalQosPolicy::default()
        })
    };
    let data = ProjectedGraphArtifactData {
        nodes: (0..4096).map(NodeId).collect(),
        csr_offsets: (0..=4096).collect(),
        csr_targets: (0..4096).collect(),
        csc_offsets: (0..=4096).collect(),
        csc_sources: (0..4096).collect(),
    };
    let definition = ProjectedGraphDefinition {
        node_labels: vec!["Memory".into()],
        rel_types: vec!["LINKS".into()],
        relationship_predicates: Default::default(),
    };
    let body = crate::projection::artifact::encode_projected_graph_artifacts(
        41,
        43,
        [("graph", &definition, data.clone())],
    );
    let baseline = Fixture::new();
    let baseline_path = baseline.staging.join("controlled_projection.hawdb");
    let local = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    baseline
        .durable()
        .write_projected_graph_artifacts_to_with_work_context(
            &baseline_path,
            &body,
            &probe.context(local.clone()),
        )
        .unwrap();
    let waves = probe.io_waves.load(Ordering::SeqCst);
    assert!(waves >= 4);
    probe.assert_released(&local);
    let expected = std::fs::read(&baseline_path).unwrap();
    for wave in 1..=waves {
        let fixture = Fixture::new();
        let path = fixture.staging.join("controlled_projection.hawdb");
        let temporary = path.with_extension("hawdb.tmp");
        if wave == 1 {
            std::fs::write(&temporary, b"previous writer evidence").unwrap();
        }
        let local = scheduler();
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_on_io_wave.store(wave, Ordering::SeqCst);
        let error = fixture
            .durable()
            .write_projected_graph_artifacts_to_with_work_context(
                &path,
                &body,
                &probe.context(local.clone()),
            )
            .unwrap_err();
        assert_eq!(
            error,
            hawdb_core::HawDBError::RuntimeTaskStopped(
                hawdb_core::RuntimeCancellationReason::Cancelled
            )
        );
        assert_eq!(probe.io_waves.load(Ordering::SeqCst), wave);
        probe.assert_released(&local);
        if wave == 1 {
            assert_eq!(
                std::fs::read(&temporary).unwrap(),
                b"previous writer evidence"
            );
            let conflict = Arc::new(CheckpointWorkProbe::default());
            assert!(fixture
                .durable()
                .write_projected_graph_artifacts_to_with_work_context(
                    &path,
                    &body,
                    &conflict.context(local.clone()),
                )
                .is_err());
            conflict.assert_released(&local);
            assert_eq!(
                std::fs::read(&temporary).unwrap(),
                b"previous writer evidence"
            );
            // This fixture owns the evidence and removes it before a clean retry.
            std::fs::remove_file(&temporary).unwrap();
        } else {
            assert!(!temporary.exists());
        }
        assert!(!path.exists());
        assert_eq!(read_sidecars(&fixture.root), fixture.old);
        assert_eq!(
            std::fs::read(fixture.durable().manifest_path()).unwrap(),
            fixture.manifest
        );
        let retry = Arc::new(CheckpointWorkProbe::default());
        fixture
            .durable()
            .write_projected_graph_artifacts_to_with_work_context(
                &path,
                &body,
                &retry.context(local.clone()),
            )
            .unwrap();
        retry.assert_released(&local);
        assert!(!temporary.exists());
        assert_eq!(std::fs::read(&path).unwrap(), expected);
        let text = crate::store::read_durable_text(&path, "projection retry").unwrap();
        let (decoded, _) =
            crate::projection::artifact::split_projected_graph_artifact_checksum(&text).unwrap();
        let (epoch, mut recovered) =
            crate::projection::artifact::decode_projected_graph_artifacts(decoded).unwrap();
        assert_eq!(epoch, 43);
        assert_eq!(recovered.remove("graph").unwrap().data, data);
        assert!(recovered.is_empty());
        assert_eq!(fixture.project.metrics().reserved, 0);
        assert!(fixture.project.metrics().high_water <= 8);
    }
}

thread_local! {
    static AFTER_FIRST_PUBLICATION: RefCell<Option<Box<dyn FnOnce()>>> =
        const { RefCell::new(None) };
}

pub(super) fn after_first_publication() {
    if let Some(callback) = AFTER_FIRST_PUBLICATION.with_borrow_mut(Option::take) {
        callback();
    }
}

struct Fixture {
    store: Option<GraphStore>,
    project: ProjectFileDescriptors,
    root: PathBuf,
    staging: PathBuf,
    source_scan_publication: source_scan::SourceScanPublication,
    old: Vec<Vec<u8>>,
    new: Vec<Vec<u8>>,
    manifest: Vec<u8>,
}

impl Fixture {
    fn new() -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "hawdb-sidecar-admission-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        let project = ProjectFileDescriptors::acquire_with_capacity_limit(&root, 8, true).unwrap();
        let mut catalog = Catalog::default();
        let store = GraphStore::open_with_durability_and_replay_config(
            &root,
            &mut catalog,
            crate::config::DurabilityPolicy::default(),
            crate::config::WalReplayConfig {
                max_open_files: 8,
                strict_capacity_limit: true,
                ..Default::default()
            },
        )
        .unwrap();
        let durable = store.durable.as_ref().unwrap();
        durable
            .write_projected_graph_artifacts(&encode_projected_graph_artifacts(&catalog, &store, 1))
            .unwrap();
        write_source_scan(&root, 1);
        let old = read_sidecars(&root);
        let manifest = std::fs::read(durable.manifest_path()).unwrap();
        let staging = durable.prepare_checkpoint_staging(7).unwrap();
        durable
            .write_projected_graph_artifacts_to(
                &staging.join(PROJECTED_GRAPHS_FILE),
                &encode_projected_graph_artifacts(&catalog, &store, 2),
            )
            .unwrap();
        let source_scan_publication = write_source_scan(&staging, 2);
        let new = read_sidecars(&staging);
        assert!(old.iter().zip(&new).all(|(old, new)| old != new));
        Self {
            store: Some(store),
            project,
            root,
            staging,
            source_scan_publication,
            old,
            new,
            manifest,
        }
    }

    fn durable(&self) -> &DurableStore {
        self.store.as_ref().unwrap().durable.as_ref().unwrap()
    }

    fn publish(&self) -> Result<()> {
        self.durable().publish_checkpoint_sidecars(
            &self.staging,
            true,
            Some(self.source_scan_publication),
        )
    }

    fn assert_published(&self) {
        assert_eq!(read_sidecars(&self.root), self.new);
        assert!(!self.staging.exists());
        assert_eq!(
            std::fs::read(self.durable().manifest_path()).unwrap(),
            self.manifest
        );
        assert!(source_scan::load(
            &self.root,
            self.source_scan_publication.graph_epoch(),
            self.source_scan_publication.descriptor_checksum(),
        )
        .unwrap()
        .is_some());
        assert_eq!(self.project.metrics().reserved, 0);
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        drop(self.store.take());
        assert_eq!(self.project.metrics().open, 0);
        std::fs::remove_dir_all(&self.root).unwrap();
    }
}

fn write_source_scan(root: &Path, epoch: u64) -> source_scan::SourceScanPublication {
    let node = NodeRecord {
        id: NodeId(epoch),
        labels: BTreeSet::from([LabelId(1)]),
        properties: BTreeMap::from([("id".into(), Value::String(format!("source-{epoch}")))]),
    };
    let mut projection = source_scan::build(epoch, Some(LabelId(1)), std::iter::once(&node));
    source_scan::write(root, &mut projection).unwrap()
}

fn read_sidecars(root: &Path) -> Vec<Vec<u8>> {
    [
        PROJECTED_GRAPHS_FILE,
        source_scan::SOURCE_SCAN_PAYLOAD_FILE,
        source_scan::SOURCE_SCAN_DESCRIPTOR_FILE,
    ]
    .map(|file| std::fs::read(root.join(file)).unwrap())
    .into()
}

#[test]
fn checkpoint_sidecar_internal_admission_progresses_at_strict_capacity() {
    let fixture = Fixture::new();
    let baseline = fixture.project.metrics().open;
    let held_count = 8 - baseline - (SIDECAR_PUBLICATION_DESCRIPTORS - 1);
    let held = (0..held_count)
        .map(|_| File::open(fixture.durable().manifest_path()).unwrap())
        .collect::<Vec<_>>();
    fixture.publish().unwrap();
    assert!(fixture.project.metrics().high_water > fixture.project.metrics().limit);
    assert_eq!(fixture.project.metrics().budget_rejections, 0);
    assert_eq!(
        std::fs::read(fixture.durable().manifest_path()).unwrap(),
        fixture.manifest
    );
    assert_eq!(fixture.project.metrics().reserved, 0);
    assert_eq!(fixture.project.metrics().open, baseline + held_count);
    drop(held);
    fixture.assert_published();
    assert_eq!(fixture.project.metrics().open, baseline);
}

#[test]
fn checkpoint_sidecar_reservation_survives_competing_owner_after_first_replacement() {
    let fixture = Fixture::new();
    let baseline = fixture.project.metrics().open;
    let held = Arc::new(Mutex::new(Vec::new()));
    let owner = held.clone();
    let project = fixture.project.clone();
    let path = fixture.durable().manifest_path().to_path_buf();
    AFTER_FIRST_PUBLICATION.with_borrow_mut(|callback| {
        assert!(callback.is_none());
        *callback = Some(Box::new(move || {
            // A separate thread has no inherited quota. Occupy every slot that
            // remains available to an independent owner after the first rename.
            let files = std::thread::spawn(move || {
                let metrics = project.metrics();
                let files = (0..metrics.limit - metrics.open - metrics.reserved)
                    .map(|_| File::open(&path).unwrap())
                    .collect::<Vec<_>>();
                let metrics = project.metrics();
                assert_eq!(metrics.open + metrics.reserved, 8);
                files
            })
            .join()
            .unwrap();
            *owner.lock().unwrap() = files;
        }));
    });
    let result = fixture.publish();
    assert!(
        result.is_ok(),
        "sidecar publication failed: {result:?}; projected replaced={}, source payload retained={}",
        std::fs::read(fixture.root.join(PROJECTED_GRAPHS_FILE)).unwrap() == fixture.new[0],
        std::fs::read(fixture.root.join(source_scan::SOURCE_SCAN_PAYLOAD_FILE)).unwrap()
            == fixture.old[1],
    );
    fixture.assert_published();
    assert!(fixture.project.metrics().high_water <= 8);
    assert_eq!(
        fixture.project.metrics().open,
        baseline + held.lock().unwrap().len()
    );
    held.lock().unwrap().clear();
    assert_eq!(fixture.project.metrics().open, baseline);
}

#[test]
fn checkpoint_units_metadata_publication_cancels_every_io_preserves_evidence_and_retries() {
    use crate::background::CheckpointWorkProbe;
    use hawdb_core::{BasicGraphStatistics, GraphStatistics};
    use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};
    let scheduler = || {
        LocalQosScheduler::new(LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(4),
            ..LocalQosPolicy::default()
        })
    };
    let mut random = 31u64;
    let fingerprint = (0..131073)
        .map(|_| {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            char::from(b'!' + ((random >> 32) % 90) as u8)
        })
        .collect::<String>();
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Memory");
    let statistics = crate::statistics::graph_statistics_from_basic(
        BasicGraphStatistics {
            computed_at_commit_epoch: 41,
            node_count: 31,
            label_counts: BTreeMap::from([(label, 31)]),
            ..BasicGraphStatistics::default()
        },
        false,
    );
    let projected = BTreeMap::new();
    let changes = Vec::new();
    let image = || CheckpointImage {
        catalog: &catalog,
        commit_epoch: 41,
        next_node_id: 31,
        next_rel_id: 0,
        search_projection_change_log_start_epoch: 41,
        search_projection_graph_changes: &changes,
        capture_relationship_search_changes: false,
        search_projection_relationship_change_log_start_epoch: 0,
        search_projection_relationship_changes: &[],
        statistics: &statistics,
        projected_graphs: &projected,
        initial_import_source_fingerprint: Some(&fingerprint),
        search_projection_database_identity: None,
        relational_checkpoint: None,
    };
    let ordinary = crate::checkpoint::encode_checkpoint_body(&image(), 17).unwrap();
    let expected_text = format!(
        "{ordinary}checksum\t{}\n",
        crate::store::checksum_bytes(ordinary.as_bytes())
    );
    let baseline = Fixture::new();
    let local = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let metadata = baseline
        .durable()
        .write_checkpoint(image(), 17, changes.iter(), &probe.context(local.clone()))
        .unwrap();
    let path = baseline.root.join(checkpoint_generation_file(17));
    let expected = std::fs::read(&path).unwrap();
    assert_eq!(metadata, DurableArtifactMetadata::for_bytes(&expected));
    assert_eq!(
        crate::store::read_durable_text(&path, "controlled checkpoint").unwrap(),
        expected_text
    );
    let waves = probe.io_waves.load(Ordering::SeqCst);
    let units = probe.completed.load(Ordering::SeqCst);
    assert!(waves >= 5);
    probe.assert_released(&local);
    for wave in 1..=waves {
        let fixture = Fixture::new();
        let path = fixture.root.join(checkpoint_generation_file(17));
        let temporary = path.with_extension("hawdb.tmp");
        if wave == 1 {
            std::fs::write(&temporary, b"previous checkpoint evidence").unwrap();
        }
        let local = scheduler();
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_on_io_wave.store(wave, Ordering::SeqCst);
        let error = fixture
            .durable()
            .write_checkpoint(image(), 17, changes.iter(), &probe.context(local.clone()))
            .unwrap_err();
        assert_eq!(
            error,
            hawdb_core::HawDBError::RuntimeTaskStopped(
                hawdb_core::RuntimeCancellationReason::Cancelled
            )
        );
        assert_eq!(probe.io_waves.load(Ordering::SeqCst), wave);
        probe.assert_released(&local);
        assert_eq!(
            std::fs::read(fixture.durable().manifest_path()).unwrap(),
            fixture.manifest
        );
        assert_eq!(read_sidecars(&fixture.root), fixture.old);
        assert!(!path.exists());
        if wave == 1 {
            assert_eq!(
                std::fs::read(&temporary).unwrap(),
                b"previous checkpoint evidence"
            );
            let conflict = Arc::new(CheckpointWorkProbe::default());
            assert!(fixture
                .durable()
                .write_checkpoint(
                    image(),
                    17,
                    changes.iter(),
                    &conflict.context(local.clone())
                )
                .is_err());
            conflict.assert_released(&local);
            assert_eq!(
                std::fs::read(&temporary).unwrap(),
                b"previous checkpoint evidence"
            );
            std::fs::remove_file(&temporary).unwrap();
        } else {
            assert!(!temporary.exists());
        }
        let retry = Arc::new(CheckpointWorkProbe::default());
        let actual = fixture
            .durable()
            .write_checkpoint(image(), 17, changes.iter(), &retry.context(local.clone()))
            .unwrap();
        retry.assert_released(&local);
        assert!(!temporary.exists());
        assert_eq!(actual, metadata);
        assert_eq!(std::fs::read(&path).unwrap(), expected);
        assert_eq!(
            crate::store::read_durable_text(&path, "checkpoint retry").unwrap(),
            expected_text
        );
        let mut recovered_catalog = Catalog::default();
        let mut decoded = crate::checkpoint::DecodedCheckpoint::default();
        crate::checkpoint::parse_checkpoint(&ordinary, &mut recovered_catalog, &mut decoded)
            .unwrap();
        assert_eq!(
            decoded.initial_import_source_fingerprint.as_deref(),
            Some(fingerprint.as_str())
        );
        assert_eq!(
            decoded.checkpoint_statistics,
            GraphStatistics {
                advanced_statistics_complete: false,
                ..statistics.clone()
            }
        );
        assert_eq!(fixture.project.metrics().reserved, 0);
    }
    // Cancellation after the complete rename is a lost response, not rollback.
    let fixture = Fixture::new();
    let local = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    probe.cancel_after.store(units, Ordering::SeqCst);
    let error = fixture
        .durable()
        .write_checkpoint(image(), 17, changes.iter(), &probe.context(local.clone()))
        .unwrap_err();
    assert_eq!(
        error,
        hawdb_core::HawDBError::RuntimeTaskStopped(
            hawdb_core::RuntimeCancellationReason::Cancelled
        )
    );
    probe.assert_released(&local);
    let path = fixture.root.join(checkpoint_generation_file(17));
    assert_eq!(std::fs::read(&path).unwrap(), expected);
    assert_eq!(
        std::fs::read(fixture.durable().manifest_path()).unwrap(),
        fixture.manifest
    );
    let retry = Arc::new(CheckpointWorkProbe::default());
    assert_eq!(
        fixture
            .durable()
            .write_checkpoint(image(), 17, changes.iter(), &retry.context(local.clone()))
            .unwrap(),
        metadata
    );
    retry.assert_released(&local);
    assert_eq!(std::fs::read(&path).unwrap(), expected);
}

#[test]
fn checkpoint_units_relational_publication_cancels_every_io_preserves_evidence_and_reopens() {
    use crate::background::CheckpointWorkProbe;
    use crate::relational::{
        decode_relational_checkpoint_file, encode_relational_checkpoint, RelationalColumnSchema,
        RelationalHydrationBudget, RelationalInsertMode, RelationalKey, RelationalMutationLimits,
        RelationalOverflowConfig, RelationalRow, RelationalScalarType, RelationalStore,
        RelationalTableSchema, RelationalTransaction, RelationalValue, RelationalWrite,
    };
    use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};

    let scheduler = || {
        LocalQosScheduler::new(LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(4),
            ..LocalQosPolicy::default()
        })
    };
    let store = RelationalStore::with_overflow_config(
        RelationalMutationLimits::default(),
        RelationalOverflowConfig {
            threshold_bytes: 512,
            ..RelationalOverflowConfig::default()
        },
    );
    let schema = RelationalTableSchema {
        materialized_view: None,
        name: "messages".into(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".into(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "text".into(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "bytes".into(),
                scalar_type: RelationalScalarType::Bytea,
                nullable: false,
                default: None,
            },
        ],
        primary_key: vec!["id".into()],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    };
    let mut random = 101u64;
    let bytes = (0..131073)
        .map(|_| {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            (random >> 32) as u8
        })
        .collect();
    let rows = vec![
        RelationalRow::new(vec![
            RelationalValue::BigInt(1),
            RelationalValue::Text("界".repeat(25000)),
            RelationalValue::Bytea(bytes),
        ]),
        RelationalRow::new(vec![
            RelationalValue::BigInt(2),
            RelationalValue::Text("complete second row".into()),
            RelationalValue::Bytea(vec![97; 257]),
        ]),
    ];
    store
        .commit(
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema),
                    RelationalWrite::Insert {
                        table: "messages".into(),
                        rows: rows.clone(),
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
            |_, _| Ok(()),
        )
        .unwrap();
    let snapshot = store.snapshot().unwrap();
    let expected = encode_relational_checkpoint(41, snapshot.value()).unwrap();
    let baseline = Fixture::new();
    let source = baseline.staging.join("relational-source.hawdb");
    std::fs::write(&source, &expected).unwrap();
    let state = decode_relational_checkpoint_file(&source, RelationalDecodeLimits::checkpoint())
        .unwrap()
        .state;
    assert_eq!(state.file_backed_overflow_segment_count(), 2);
    let local = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let metadata = baseline
        .durable()
        .write_relational_checkpoint(&state, 41, 17, &probe.context(local.clone()))
        .unwrap()
        .unwrap();
    let path = baseline
        .root
        .join(relational_checkpoint_generation_file(17));
    assert!(
        std::fs::read(&path).unwrap() == expected,
        "complete ordinary bytes differ"
    );
    assert_eq!(metadata, DurableArtifactMetadata::for_bytes(&expected));
    let waves = probe.io_waves.load(Ordering::SeqCst);
    let units = probe.completed.load(Ordering::SeqCst);
    // Enumerate every actual wave, including chunked writes, reads and hashes.
    assert!(waves > 2 * expected.len().div_ceil(64 * 1024));
    eprintln!("relational publication: {waves} actual I/O waves, {units} completed work units");
    probe.assert_released(&local);
    let denied_fixture = Fixture::new();
    let denied_path = denied_fixture
        .root
        .join(relational_checkpoint_generation_file(17));
    let temporary = denied_path.with_extension("hawdb.tmp");
    std::fs::write(&temporary, b"unowned admission evidence").unwrap();
    let denied = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(4),
        max_background_operations_by_class: [Some(1); hawdb_qos::WORK_CLASS_COUNT],
        ..LocalQosPolicy::default()
    });
    let probe = Arc::new(CheckpointWorkProbe::default());
    let work = probe.context(denied.clone());
    let held = denied
        .try_start(hawdb_qos::WorkRequest::background(
            hawdb_qos::WorkClass::Mutation,
            1,
        ))
        .unwrap();
    let error = denied_fixture
        .durable()
        .write_relational_checkpoint(&state, 41, 17, &work)
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::Storage(ref text) if text.contains("admission deferred")),
        "{error:?}"
    );
    assert_eq!(probe.completed.load(Ordering::SeqCst), 0);
    assert_eq!(probe.io_waves.load(Ordering::SeqCst), 0);
    assert!(!denied_path.exists());
    assert_eq!(
        std::fs::read(&temporary).unwrap(),
        b"unowned admission evidence"
    );
    assert_eq!(
        std::fs::read(denied_fixture.durable().manifest_path()).unwrap(),
        denied_fixture.manifest
    );
    assert_eq!(read_sidecars(&denied_fixture.root), denied_fixture.old);
    drop(held);
    probe.assert_released(&denied);
    let assert_recovered = |path: &Path| {
        let recovered =
            decode_relational_checkpoint_file(path, RelationalDecodeLimits::checkpoint()).unwrap();
        assert_eq!(recovered.epoch, 41);
        assert_eq!(recovered.state.row_count("messages"), 2);
        for (index, expected) in rows.iter().enumerate() {
            let actual = recovered
                .state
                .hydrate_row(
                    "messages",
                    &RelationalKey(vec![RelationalValue::BigInt(index as i64 + 1)]),
                    &mut RelationalHydrationBudget::default(),
                )
                .unwrap()
                .unwrap();
            assert!(
                actual == *expected,
                "complete reopened row differs: {index}"
            );
        }
    };
    for wave in 1..=waves {
        // Recapture the source so cold I/O waves match the measured baseline.
        let state =
            decode_relational_checkpoint_file(&source, RelationalDecodeLimits::checkpoint())
                .unwrap()
                .state;
        let fixture = Fixture::new();
        let path = fixture.root.join(relational_checkpoint_generation_file(17));
        let temporary = path.with_extension("hawdb.tmp");
        if wave == 1 {
            std::fs::write(&temporary, b"unowned relational evidence").unwrap();
        }
        let local = scheduler();
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_on_io_wave.store(wave, Ordering::SeqCst);
        let error = fixture
            .durable()
            .write_relational_checkpoint(&state, 41, 17, &probe.context(local.clone()))
            .unwrap_err();
        // Writer I/O waves stop typed; a wave inside the relational encoder
        // still arrives through its admission text (#1850 remaining stops).
        assert!(
            matches!(error, HawDBError::RuntimeTaskStopped(_))
                || matches!(error, HawDBError::Storage(ref text) if text.contains("cancelled")),
            "{error:?}"
        );
        assert_eq!(probe.io_waves.load(Ordering::SeqCst), wave);
        probe.assert_released(&local);
        assert!(!path.exists());
        if wave == 1 {
            assert_eq!(
                std::fs::read(&temporary).unwrap(),
                b"unowned relational evidence"
            );
            let conflict = Arc::new(CheckpointWorkProbe::default());
            assert!(fixture
                .durable()
                .write_relational_checkpoint(&state, 41, 17, &conflict.context(local.clone()))
                .is_err());
            conflict.assert_released(&local);
            assert_eq!(
                std::fs::read(&temporary).unwrap(),
                b"unowned relational evidence"
            );
            // Only this fixture owns the pre-existing evidence.
            std::fs::remove_file(&temporary).unwrap();
        } else {
            assert!(!temporary.exists());
        }
        assert_eq!(
            std::fs::read(fixture.durable().manifest_path()).unwrap(),
            fixture.manifest
        );
        assert_eq!(read_sidecars(&fixture.root), fixture.old);
        assert!(std::fs::read(&source).unwrap() == expected);
        let retry = Arc::new(CheckpointWorkProbe::default());
        assert_eq!(
            fixture
                .durable()
                .write_relational_checkpoint(&state, 41, 17, &retry.context(local.clone()))
                .unwrap(),
            Some(metadata)
        );
        retry.assert_released(&local);
        assert!(!temporary.exists());
        assert!(std::fs::read(&path).unwrap() == expected);
        assert_recovered(&path);
        assert_eq!(fixture.project.metrics().reserved, 0);
    }
    for limit in [1, 7, units / 2, units - 1] {
        // Recapture the source so cold I/O waves match the measured baseline.
        let state =
            decode_relational_checkpoint_file(&source, RelationalDecodeLimits::checkpoint())
                .unwrap()
                .state;
        let fixture = Fixture::new();
        let path = fixture.root.join(relational_checkpoint_generation_file(17));
        let local = scheduler();
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_after.store(limit, Ordering::SeqCst);
        let error = fixture
            .durable()
            .write_relational_checkpoint(&state, 41, 17, &probe.context(local.clone()))
            .unwrap_err();
        assert!(
            matches!(error, HawDBError::RuntimeTaskStopped(_))
                || matches!(error, HawDBError::Storage(ref text) if text.contains("cancelled")),
            "{error:?}"
        );
        assert_eq!(probe.completed.load(Ordering::SeqCst), limit);
        probe.assert_released(&local);
        assert!(!path.exists());
        assert!(!path.with_extension("hawdb.tmp").exists());
        assert_eq!(
            std::fs::read(fixture.durable().manifest_path()).unwrap(),
            fixture.manifest
        );
        assert_eq!(read_sidecars(&fixture.root), fixture.old);
        let retry = Arc::new(CheckpointWorkProbe::default());
        assert_eq!(
            fixture
                .durable()
                .write_relational_checkpoint(&state, 41, 17, &retry.context(local.clone()))
                .unwrap(),
            Some(metadata)
        );
        retry.assert_released(&local);
        assert_recovered(&path);
    }
    // The final lost-response cut uses the same cold source cost as the baseline.
    let state = decode_relational_checkpoint_file(&source, RelationalDecodeLimits::checkpoint())
        .unwrap()
        .state;
    let fixture = Fixture::new();
    let path = fixture.root.join(relational_checkpoint_generation_file(17));
    let local = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    probe.cancel_after.store(units, Ordering::SeqCst);
    let error = fixture
        .durable()
        .write_relational_checkpoint(&state, 41, 17, &probe.context(local.clone()))
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::RuntimeTaskStopped(_))
            || matches!(error, HawDBError::Storage(ref text) if text.contains("cancelled")),
        "{error:?}"
    );
    probe.assert_released(&local);
    assert!(
        std::fs::read(&path).unwrap() == expected,
        "lost response must retain the complete renamed private artifact"
    );
    assert!(!path.with_extension("hawdb.tmp").exists());
    assert_recovered(&path);
    assert_eq!(
        std::fs::read(fixture.durable().manifest_path()).unwrap(),
        fixture.manifest
    );
    assert_eq!(read_sidecars(&fixture.root), fixture.old);
    let retry = Arc::new(CheckpointWorkProbe::default());
    assert_eq!(
        fixture
            .durable()
            .write_relational_checkpoint(&state, 41, 17, &retry.context(local.clone()))
            .unwrap(),
        Some(metadata)
    );
    retry.assert_released(&local);
    assert_recovered(&path);
}

// ---------------------------------------------------------------------------
// Partial checkpoint sidecar publication followed by reopen (#2217 question).
//
// A second checkpoint fails inside `publish_checkpoint_sidecars` after some
// sidecars were already replaced but before the manifest was published. The
// test compares the failed store, after drop + reopen, with a control store
// that ran the identical operations with a successful second checkpoint.
// ---------------------------------------------------------------------------

mod partial_sidecar_reopen {
    use super::*;
    use crate::projection::ProjectedGraphDefinition;
    use crate::store::SourceScanCandidateRead;
    use crate::RelRecord;
    use hawdb_storage::scan::{ScanPredicate, ScanSegmentAccessPlan};
    use std::num::{NonZeroU64, NonZeroUsize};

    #[derive(Clone, Copy, Debug)]
    enum Failure {
        None,
        SourceScanPayload,
        SourceScanDescriptor,
    }

    fn props(entries: &[(&str, Value)]) -> BTreeMap<String, Value> {
        entries
            .iter()
            .map(|(key, value)| ((*key).to_string(), value.clone()))
            .collect()
    }

    fn definition(labels: &[&str], rel_types: &[&str]) -> ProjectedGraphDefinition {
        ProjectedGraphDefinition {
            node_labels: labels.iter().map(|value| (*value).to_string()).collect(),
            rel_types: rel_types.iter().map(|value| (*value).to_string()).collect(),
            relationship_predicates: Default::default(),
        }
    }

    fn sidecar_bytes(root: &Path) -> Vec<Option<Vec<u8>>> {
        [
            PROJECTED_GRAPHS_FILE,
            source_scan::SOURCE_SCAN_PAYLOAD_FILE,
            source_scan::SOURCE_SCAN_DESCRIPTOR_FILE,
        ]
        .map(|file| std::fs::read(root.join(file)).ok())
        .into()
    }

    /// Everything logically observable: records, commit epoch, projected
    /// graph definitions and the projection each definition denotes.
    fn logical_state(store: &GraphStore, catalog: &Catalog) -> String {
        let nodes = store
            .nodes
            .iter()
            .map(|(id, record)| (*id, record.clone()))
            .collect::<Vec<(NodeId, NodeRecord)>>();
        let relationships = store
            .relationships
            .iter()
            .map(|(id, record)| (*id, record.clone()))
            .collect::<Vec<(crate::RelId, RelRecord)>>();
        let definitions = store
            .projected_graphs
            .iter()
            .map(|(name, definition)| {
                let reference =
                    crate::store::projected_graph_from_definition(catalog, store, definition);
                (name.clone(), definition.clone(), format!("{reference:?}"))
            })
            .collect::<Vec<_>>();
        format!(
            "commit_epoch={}\nnodes={nodes:?}\nrelationships={relationships:?}\nprojections={definitions:?}",
            store.commit_epoch()
        )
    }

    /// Any served projected artifact must equal the projection recomputed
    /// from the recovered records. Returns the names that were served.
    fn assert_served_projected_artifacts_match(
        store: &GraphStore,
        catalog: &Catalog,
        label: &str,
    ) -> Vec<String> {
        let mut served = Vec::new();
        for (name, definition) in store.projected_graphs.iter() {
            if let Some(artifact) = store.projected_graph_artifact(name, definition) {
                let reference =
                    crate::store::projected_graph_from_definition(catalog, store, definition);
                assert_eq!(
                    format!("{artifact:?}"),
                    format!("{reference:?}"),
                    "{label}: served projected artifact {name} diverges from recovered records"
                );
                served.push(name.clone());
            }
        }
        served
    }

    /// Returns `Some(rows)` when the Source sidecar is served; asserts that
    /// served rows equal the recovered Source nodes.
    fn source_scan_read(store: &GraphStore, catalog: &Catalog, label: &str) -> String {
        let plan = store.plan_published_source_scan(&ScanPredicate::True);
        let plan_text = match &plan {
            ScanSegmentAccessPlan::Read(_) => "Read".to_string(),
            ScanSegmentAccessPlan::Fallback(reason) => format!("Fallback({reason:?})"),
        };
        let read = store.read_published_source_scan_candidates(
            &ScanPredicate::True,
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(1024 * 1024).unwrap(),
            NonZeroU64::new(1024 * 1024).unwrap(),
        );
        match read {
            Ok(SourceScanCandidateRead::Rows {
                rows, graph_epoch, ..
            }) => {
                let source = catalog.label_id("Source").unwrap();
                let expected = store
                    .nodes
                    .iter()
                    .filter(|(_, node)| node.labels.contains(&source))
                    .map(|(id, node)| (id.0, node.properties.clone()))
                    .collect::<Vec<_>>();
                let actual = rows
                    .iter()
                    .map(|row| (row.node_id, row.properties.clone()))
                    .collect::<Vec<_>>();
                assert_eq!(actual, expected, "{label}: source scan served wrong rows");
                format!(
                    "plan={plan_text} rows={} graph_epoch={graph_epoch}",
                    rows.len()
                )
            }
            Ok(SourceScanCandidateRead::Fallback(reason)) => {
                format!("plan={plan_text} fallback={reason:?}")
            }
            Err(error) => format!("plan={plan_text} error={error}"),
        }
    }

    fn statuses(store: &GraphStore) -> String {
        store
            .projected_graph_statuses()
            .iter()
            .map(|status| {
                format!(
                    "{}:reusable={},projection_epoch={:?},commit_epoch={:?}",
                    status.name, status.reusable, status.projection_epoch, status.commit_epoch
                )
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    struct Outcome {
        root: PathBuf,
        logical_after_reopen: String,
        logical_after_recheckpoint: String,
    }

    fn run(label: &str, failure: Failure, write_after_failure: bool) -> Outcome {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "hawdb-partial-sidecar-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&root, &mut catalog).unwrap();
        let mut people = Vec::new();
        for id in 0..4 {
            store
                .create_node(
                    &mut catalog,
                    "Source",
                    props(&[("id", Value::String(format!("source-{id}")))]),
                )
                .unwrap();
            people.push(
                store
                    .create_node(&mut catalog, "Person", props(&[("n", Value::Int(id))]))
                    .unwrap(),
            );
        }
        for pair in people.windows(2) {
            store
                .create_relationship(&mut catalog, pair[0], pair[1], "KNOWS", BTreeMap::new())
                .unwrap();
        }
        store
            .register_projected_graph("g", definition(&["Person"], &["KNOWS"]))
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        let first = sidecar_bytes(&root);
        assert!(
            first.iter().all(Option::is_some),
            "{label}: first checkpoint published all sidecars"
        );
        let first_manifest = std::fs::read(root.join("manifest.hawdb")).ok();
        let first_epoch = store.commit_epoch();

        // Changes between the checkpoints: more Source rows, a changed Source
        // property, more relationships, a new projection and a redefinition.
        for id in 4..7 {
            store
                .create_node(
                    &mut catalog,
                    "Source",
                    props(&[("id", Value::String(format!("source-{id}")))]),
                )
                .unwrap();
        }
        store
            .set_node_property(&mut catalog, "Source", None, "touched", Value::Int(1))
            .unwrap();
        store
            .create_relationship(&mut catalog, people[3], people[0], "LIKES", BTreeMap::new())
            .unwrap();
        store
            .create_relationship(&mut catalog, people[0], people[2], "KNOWS", BTreeMap::new())
            .unwrap();
        store
            .register_projected_graph("h", definition(&["Person"], &["LIKES"]))
            .unwrap();
        store
            .register_projected_graph("g", definition(&["Person"], &["KNOWS", "LIKES"]))
            .unwrap();
        let second_epoch = store.commit_epoch();

        // Arm the replace failure only once publication has replaced the
        // projected graphs sidecar: the staging writes of preparation use the
        // same file names and must succeed.
        let destination = match failure {
            Failure::None => None,
            Failure::SourceScanPayload => Some(source_scan::SOURCE_SCAN_PAYLOAD_FILE),
            Failure::SourceScanDescriptor => Some(source_scan::SOURCE_SCAN_DESCRIPTOR_FILE),
        };
        let guard = std::rc::Rc::new(RefCell::new(None));
        if let Some(destination) = destination {
            let armed = guard.clone();
            AFTER_FIRST_PUBLICATION.with_borrow_mut(|callback| {
                assert!(callback.is_none());
                *callback = Some(Box::new(move || {
                    *armed.borrow_mut() = Some(
                        crate::durability::fail_durable_replace_for_destination(destination),
                    );
                }));
            });
        }
        let result = store.checkpoint(&catalog);
        assert_eq!(
            guard.borrow().is_some(),
            destination.is_some(),
            "{label}: failpoint armed during publication"
        );
        drop(guard.borrow_mut().take());
        AFTER_FIRST_PUBLICATION.with_borrow_mut(|callback| *callback = None);
        let after = sidecar_bytes(&root);
        let manifest_after = std::fs::read(root.join("manifest.hawdb")).ok();
        let changed = after
            .iter()
            .zip(&first)
            .map(|(after, first)| after != first)
            .collect::<Vec<_>>();
        eprintln!(
            "[{label}] epochs first={first_epoch} second={second_epoch}; checkpoint#2 result={:?}",
            result.as_ref().map_err(ToString::to_string)
        );
        eprintln!(
            "[{label}] sidecar changed vs first checkpoint [projected, payload, descriptor]={changed:?}; manifest changed={}",
            manifest_after != first_manifest
        );
        match failure {
            Failure::None => assert!(result.is_ok()),
            Failure::SourceScanPayload => {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("injected durable replace"));
                assert_eq!(changed, vec![true, false, false], "{label}");
                assert_eq!(
                    manifest_after, first_manifest,
                    "{label}: manifest still old"
                );
            }
            Failure::SourceScanDescriptor => {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("injected durable replace"));
                assert_eq!(changed, vec![true, true, false], "{label}");
                assert_eq!(
                    manifest_after, first_manifest,
                    "{label}: manifest still old"
                );
            }
        }

        // Same, non-reopened handle.
        let usable = store.ensure_usable().map_err(|error| error.to_string());
        let served = assert_served_projected_artifacts_match(&store, &catalog, label);
        eprintln!(
            "[{label}] same handle: ensure_usable={usable:?} statuses=[{}] served_projected={served:?} source_scan={}",
            statuses(&store),
            source_scan_read(&store, &catalog, label)
        );
        // A partly replaced sidecar fences this handle's writes (#2217);
        // reads above still work. A control run is not fenced.
        if !matches!(failure, Failure::None) {
            assert!(usable.is_ok(), "{label}: reads stay available");
            assert_eq!(
                store.writes_fenced(),
                Some(hawdb_core::error::StorageWritesFencedReason::SidecarPublishFailed),
                "{label}"
            );
            let refused = store
                .create_node(
                    &mut catalog,
                    "Source",
                    props(&[("id", Value::String("after-failure".into()))]),
                )
                .unwrap_err();
            assert!(
                matches!(
                    refused,
                    HawDBError::StorageWritesFenced {
                        reason: hawdb_core::error::StorageWritesFencedReason::SidecarPublishFailed,
                        ..
                    }
                ),
                "{label}: {refused:?}"
            );
            assert!(store.checkpoint(&catalog).is_err(), "{label}");
        } else {
            assert_eq!(store.writes_fenced(), None, "{label}");
        }
        drop(store);
        // The write moves to the first reopen: the commit epoch then passes
        // the epoch the partly published projected graphs file was built at,
        // so the next reopen must ignore that file (see the filter in
        // `GraphStore::load_projected_graph_artifacts`).
        if write_after_failure {
            let mut catalog = Catalog::default();
            let mut store = GraphStore::open(&root, &mut catalog).unwrap();
            assert_eq!(
                store.writes_fenced(),
                None,
                "{label}: a reopen clears the fence"
            );
            // Change what the projected graphs cover, so a stale artifact
            // served after the next reopen would differ from the recompute.
            let person = catalog.label_id("Person").unwrap();
            let people = store
                .scan_nodes(Some(person))
                .map(|node| node.id)
                .collect::<Vec<_>>();
            store
                .create_relationship(&mut catalog, people[1], people[3], "KNOWS", BTreeMap::new())
                .unwrap();
            drop(store);
        }

        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&root, &mut catalog).unwrap();
        let logical_after_reopen = logical_state(&store, &catalog);
        let served = assert_served_projected_artifacts_match(&store, &catalog, label);
        eprintln!(
            "[{label}] reopen: commit_epoch={} statuses=[{}] served_projected={served:?} source_scan={} sidecars present={:?}",
            store.commit_epoch(),
            statuses(&store),
            source_scan_read(&store, &catalog, label),
            sidecar_bytes(&root).iter().map(Option::is_some).collect::<Vec<_>>()
        );
        store.checkpoint(&catalog).unwrap();
        drop(store);
        let mut catalog = Catalog::default();
        let store = GraphStore::open(&root, &mut catalog).unwrap();
        let logical_after_recheckpoint = logical_state(&store, &catalog);
        let served = assert_served_projected_artifacts_match(&store, &catalog, label);
        eprintln!(
            "[{label}] reopen after re-checkpoint: statuses=[{}] served_projected={served:?} source_scan={}",
            statuses(&store),
            source_scan_read(&store, &catalog, label)
        );
        drop(store);
        Outcome {
            root,
            logical_after_reopen,
            logical_after_recheckpoint,
        }
    }

    fn compare(failure: Failure, write_after_failure: bool) {
        let control = run(
            &format!("control/{failure:?}/write={write_after_failure}"),
            Failure::None,
            write_after_failure,
        );
        let failed = run(
            &format!("failed/{failure:?}/write={write_after_failure}"),
            failure,
            write_after_failure,
        );
        assert_eq!(
            failed.logical_after_reopen, control.logical_after_reopen,
            "reopened logical state diverges from control"
        );
        assert_eq!(
            failed.logical_after_recheckpoint, control.logical_after_recheckpoint,
            "re-checkpointed logical state diverges from control"
        );
        std::fs::remove_dir_all(control.root).unwrap();
        std::fs::remove_dir_all(failed.root).unwrap();
    }

    #[test]
    fn partial_sidecar_publication_descriptor_failure_reopens_like_control() {
        compare(Failure::SourceScanDescriptor, false);
    }

    #[test]
    fn partial_sidecar_publication_payload_failure_reopens_like_control() {
        compare(Failure::SourceScanPayload, false);
    }

    #[test]
    fn partial_sidecar_publication_descriptor_failure_then_write_reopens_like_control() {
        compare(Failure::SourceScanDescriptor, true);
    }

    #[test]
    fn partial_sidecar_publication_payload_failure_then_write_reopens_like_control() {
        compare(Failure::SourceScanPayload, true);
    }
}
