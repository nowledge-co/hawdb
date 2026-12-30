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
use hawdb_core::{RuntimeCancellationToken, Value};
use hawdb_storage::{
    projection_generation::ProjectionGenerationReadReport,
    relational::{
        RelationalRowPageDemandReadReport, RelationalRowPageSnapshotReader, RelationalValue,
    },
};
use std::cell::Cell;

pub(crate) mod fixtures;
mod inflight_budget;
mod mixed_budget;
mod query_cost_contexts;
mod unused_budget;
use fixtures::{apply, fields, key, state, Fixture};

const SHAPES: [(&str, &[usize], &[usize]); 6] = [
    ("SELECT * FROM docs", &[0, 1, 2], &[0, 1, 2]),
    ("SELECT id FROM docs", &[0], &[0]),
    ("SELECT body FROM docs WHERE bucket >= 0", &[1, 2], &[1, 2]),
    ("SELECT body FROM docs ORDER BY bucket", &[1], &[1, 2]),
    ("SELECT count(body) FROM docs", &[2], &[2]),
    ("SELECT count(*) FROM docs", &[], &[]),
];

#[derive(Default)]
struct SnapshotlessStore {
    snapshot_opens: Cell<usize>,
    transaction_opens: Cell<usize>,
}

impl RelationalRowStoreReader for SnapshotlessStore {
    type TransactionRows = ();

    fn open_relational_row_snapshot_reader(
        &self,
    ) -> Result<Option<RelationalRowPageSnapshotReader>> {
        self.snapshot_opens.set(self.snapshot_opens.get() + 1);
        Ok(None)
    }

    fn open_relational_transaction_row_snapshot_reader(
        &self,
        _rows: &Self::TransactionRows,
    ) -> Result<RelationalRowPageSnapshotReader> {
        self.transaction_opens.set(self.transaction_opens.get() + 1);
        Err(HawDBError::Storage(
            "transaction snapshot sentinel".to_string(),
        ))
    }
}

#[test]
fn row_read_mode_delegates_host_snapshots_and_preserves_projection_selection() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    let store = SnapshotlessStore::default();

    let canonical = RelationalRowReadMode::<SnapshotlessStore>::CanonicalMemory;
    assert!(!canonical.is_projection_table("docs"));
    assert_eq!(canonical.projection_estimated_rows("docs"), None);
    let canonical_runtime = canonical
        .open_runtime(
            &fixture.state,
            fields("SELECT * FROM docs", &fixture.state),
            Default::default(),
            Default::default(),
            &task,
        )
        .unwrap();
    assert_eq!(
        canonical_runtime.evidence().runtime_path,
        "canonical_memory"
    );

    let store_mode = RelationalRowReadMode::Store(&store);
    let store_runtime = store_mode
        .open_runtime(
            &fixture.state,
            fields("SELECT * FROM docs", &fixture.state),
            Default::default(),
            Default::default(),
            &task,
        )
        .unwrap();
    assert_eq!(store.snapshot_opens.get(), 1);
    assert_eq!(store_runtime.evidence().runtime_path, "canonical_memory");

    let projection = RelationalRowReadMode::ProjectionGeneration {
        store: &store,
        reader: &fixture.projection,
        tables: &fixture.tables,
    };
    assert!(projection.is_projection_table("docs"));
    assert_eq!(
        projection.projection_estimated_rows("docs"),
        Some(usize::try_from(fixture.projection.manifest().member_count).unwrap())
    );
    let projection_runtime = projection
        .open_runtime(
            &fixture.state,
            fields("SELECT * FROM docs", &fixture.state),
            Default::default(),
            Default::default(),
            &task,
        )
        .unwrap();
    assert_eq!(store.snapshot_opens.get(), 2);
    assert_eq!(
        projection_runtime.evidence().runtime_path,
        "projection_generation"
    );

    let transaction = RelationalRowReadMode::Transaction {
        store: &store,
        rows: &(),
    };
    let error = transaction
        .open_runtime(
            &fixture.state,
            fields("SELECT * FROM docs", &fixture.state),
            Default::default(),
            Default::default(),
            &task,
        )
        .err()
        .expect("transaction mode must preserve the host reader error");
    assert!(error.to_string().contains("transaction snapshot sentinel"));
    assert_eq!(store.transaction_opens.get(), 1);
    drop((canonical_runtime, store_runtime, projection_runtime));
    fixture.remove();
}

fn values(row: &RelationalReadRow, ordinals: &[usize]) -> Vec<RelationalValue> {
    for ordinal in 0..3 {
        assert_eq!(row.value(ordinal).is_ok(), ordinals.contains(&ordinal));
    }
    ordinals
        .iter()
        .map(|ordinal| row.value(*ordinal).unwrap().clone())
        .collect()
}

fn expected(
    state: &RelationalState,
    key: &RelationalKey,
    ordinals: &[usize],
) -> Option<Vec<RelationalValue>> {
    state.row_entry("docs", key).map(|(_, row)| {
        ordinals
            .iter()
            .map(|ordinal| row.values()[*ordinal].clone())
            .collect()
    })
}

#[test]
fn pinned_sources_preserve_point_batch_and_owned_and_borrowed_scan_projections() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    for mode in 0..3 {
        for (sql, scanned, output) in SHAPES {
            let runtime = fixture.runtime(mode, sql, &task);
            for id in [-1, 0, 2, 7, 8] {
                let point = runtime.read_point("docs", &key(id)).unwrap();
                assert_eq!(
                    point.as_ref().map(|row| values(row, scanned)),
                    expected(&fixture.state, &key(id), scanned)
                );
                if let Some(point) = point {
                    assert_eq!(point.primary_key(), &key(id));
                    assert!(point.resident_bytes() >= std::mem::size_of::<RelationalReadRow>());
                }
                let point = runtime.read_output_point("docs", &key(id)).unwrap();
                assert_eq!(
                    point.as_ref().map(|row| values(row, output)),
                    expected(&fixture.state, &key(id), output)
                );
            }
            let keys = [key(7), key(2), key(2), key(0), key(9)];
            let points = runtime.read_points("docs", &keys).unwrap();
            assert_eq!(
                points.keys().cloned().collect::<Vec<_>>(),
                vec![key(0), key(2), key(7)]
            );
            for (key, row) in points {
                assert_eq!(
                    Some(values(&row, scanned)),
                    expected(&fixture.state, &key, scanned)
                );
            }
            let expected_rows = fixture
                .state
                .rows("docs")
                .map(|(key, _)| expected(&fixture.state, key, scanned).unwrap())
                .collect::<Vec<_>>();
            let mut owned = Vec::new();
            assert!(runtime
                .visit_all("docs", |row| {
                    owned.push(values(&row, scanned));
                    Ok(true)
                })
                .unwrap());
            assert_eq!(owned, expected_rows, "owned: mode={mode}, sql={sql}");
            let mut borrowed = Vec::new();
            assert!(runtime
                .visit_all_ref("docs", |row| {
                    borrowed.push(
                        scanned
                            .iter()
                            .map(|ordinal| row.value(*ordinal).unwrap().to_owned_value())
                            .collect::<Vec<_>>(),
                    );
                    Ok(true)
                })
                .unwrap());
            assert_eq!(borrowed, expected_rows, "borrowed: mode={mode}, sql={sql}");
            assert_eq!(
                runtime.evidence().runtime_path,
                ["canonical_memory", "snapshot_rows", "projection_generation"][mode]
            );
            if mode == 1 {
                assert!(runtime.evidence().borrowed_rows_visited > 0);
            }
        }
    }
    fixture.remove();
}

#[test]
fn duplicate_points_charge_each_distinct_key_once() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    for mode in 0..3 {
        let runtime = fixture.runtime(mode, "SELECT * FROM docs", &task);
        let single = fixture.runtime(mode, "SELECT * FROM docs", &task);
        let rows = runtime
            .read_points("docs", &[key(1), key(1), key(1)])
            .unwrap();
        single.read_points("docs", &[key(1)]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(runtime.evidence(), single.evidence());
        assert_eq!(runtime.hydration(), single.hydration());
    }
    fixture.remove();
}

#[test]
fn scan_stop_and_callback_errors_are_preserved() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    for mode in 0..3 {
        for borrowed in [false, true] {
            for fail in [false, true] {
                let runtime = fixture.runtime(mode, "SELECT * FROM docs", &task);
                let mut calls = 0;
                let mut callback = || {
                    calls += 1;
                    if fail {
                        Err(HawDBError::Semantic("callback sentinel".into()))
                    } else {
                        Ok(false)
                    }
                };
                let result = if borrowed {
                    runtime.visit_all_ref("docs", |_| callback())
                } else {
                    runtime.visit_all("docs", |_| callback())
                };
                assert_eq!(calls, 1);
                if fail {
                    assert!(
                        matches!(result, Err(HawDBError::Semantic(message)) if message == "callback sentinel")
                    );
                } else {
                    assert!(!result.unwrap());
                }
                assert!(runtime.evidence().rows_visited >= 1);
            }
        }
    }
    fixture.remove();
}

#[test]
fn cancelled_scans_do_not_invoke_callbacks() {
    let fixture = Fixture::new();
    let token = RuntimeCancellationToken::new();
    token.cancel();
    let task = RuntimeTaskContext::new(token, None);
    for mode in 0..3 {
        let runtime = fixture.runtime(mode, "SELECT * FROM docs", &task);
        assert!(matches!(
            runtime.visit_all_ref("docs", |_| panic!("cancelled callback")),
            Err(HawDBError::RuntimeTaskStopped(_))
        ));
        assert!(matches!(
            runtime.visit_all("docs", |_| panic!("cancelled callback")),
            Err(HawDBError::RuntimeTaskStopped(_))
        ));
        assert_eq!(runtime.evidence().rows_visited, 0);
    }
    fixture.remove();
}

#[test]
fn cumulative_row_budget_applies_across_calls() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    for mode in 0..3 {
        let mut runtime = fixture.runtime(mode, "SELECT * FROM docs", &task);
        runtime.limits.demand.max_rows = NonZeroUsize::new(1).unwrap();
        assert!(runtime.read_point("docs", &key(0)).unwrap().is_some());
        assert!(matches!(
            runtime.read_point("docs", &key(1)),
            Err(HawDBError::Execution(_))
        ));
        assert_eq!(runtime.evidence().rows_visited, 1);
    }
    fixture.remove();
}

#[test]
fn metadata_reads_preserve_overflow_until_output_hydration() {
    let mut state = state();
    let body = "overflow".repeat(2048);
    apply(
        &mut state,
        "UPDATE docs SET body = $1 WHERE id = 0",
        &[Value::String(body.clone())],
    );
    let task = RuntimeTaskContext::default();
    let mut runtime = RelationalRowRuntime::new(
        &state,
        None,
        None,
        fields("SELECT count(body) FROM docs", &state),
        Default::default(),
        Default::default(),
        &task,
    );
    runtime.hydration.get_mut().max_decompressed_bytes = 1;
    let scanned = runtime.read_point("docs", &key(0)).unwrap().unwrap();
    assert!(matches!(
        scanned.value(2).unwrap(),
        RelationalValue::Overflow(_)
    ));
    assert_eq!(runtime.hydration().hydrated_rows, 0);
    assert!(matches!(
        runtime.read_output_point("docs", &key(0)),
        Err(HawDBError::Execution(_))
    ));
    let runtime = RelationalRowRuntime::new(
        &state,
        None,
        None,
        fields("SELECT count(body) FROM docs", &state),
        Default::default(),
        Default::default(),
        &task,
    );
    assert_eq!(
        runtime
            .read_output_point("docs", &key(0))
            .unwrap()
            .unwrap()
            .value(2)
            .unwrap(),
        &RelationalValue::Text(body.clone())
    );
    assert_eq!(runtime.hydration().decompressed_bytes, body.len());
    assert_eq!(runtime.hydration().hydrated_rows, 1);
}

#[test]
fn index_coverage_binds_snapshot_without_reading_row_pages() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    let runtime = fixture.runtime(1, "SELECT id, bucket FROM docs", &task);
    let row = runtime
        .read_index_covered("docs", "bucket_idx", &["bucket".into()], &key(1), &key(4))
        .unwrap()
        .unwrap();
    assert_eq!(
        values(&row, &[0, 1]),
        vec![RelationalValue::BigInt(4), RelationalValue::BigInt(1)]
    );
    let evidence = runtime.evidence();
    assert_eq!(evidence.base_generation, Some(1));
    assert_eq!(evidence.visible_commit_epoch, Some(10));
    assert_eq!(evidence.index_covered_rows, 1);
    assert_eq!(evidence.rows_visited, 0);
    assert_eq!(evidence.logical_pages, 0);
    assert!(matches!(
        runtime.read_index_covered(
            "docs",
            "bucket_idx",
            &["bucket".into()],
            &RelationalKey(vec![]),
            &key(4)
        ),
        Err(HawDBError::StorageIntegrity(_))
    ));
    assert!(matches!(
        runtime.read_index_covered(
            "docs",
            "bucket_idx",
            &["bucket".into()],
            &key(1),
            &RelationalKey(vec![])
        ),
        Err(HawDBError::StorageIntegrity(_))
    ));
    let uncovered = fixture.runtime(1, "SELECT body FROM docs", &task);
    assert!(uncovered
        .read_index_covered("docs", "bucket_idx", &["bucket".into()], &key(1), &key(4))
        .unwrap()
        .is_none());
    assert_eq!(uncovered.evidence().base_generation, None);
    drop((runtime, uncovered));
    fixture.remove();
}

#[test]
fn covering_index_payload_corruption_fails_closed_without_row_fallback() {
    let mut state = state();
    apply(
        &mut state,
        "CREATE INDEX bucket_covering_idx ON docs (bucket) INCLUDE (body)",
        &[],
    );
    let fixture = Fixture::with_state(state);
    let task = RuntimeTaskContext::default();
    let runtime = fixture.runtime(1, "SELECT id, body FROM docs", &task);
    for payload in [
        RelationalValue::Text("not-an-encoded-payload".into()),
        RelationalValue::Bytea(vec![0xff]),
    ] {
        let error = runtime
            .read_index_covered(
                "docs",
                "bucket_covering_idx",
                &["bucket".into()],
                &RelationalKey(vec![RelationalValue::BigInt(1), payload]),
                &key(4),
            )
            .unwrap_err();
        assert!(matches!(error, HawDBError::StorageIntegrity(_)), "{error}");
    }
    assert_eq!(runtime.evidence().rows_visited, 0);
    fixture.remove();
}

#[test]
fn recovery_and_live_layers_preserve_precedence_and_tombstones() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    let mut oracle = fixture
        .state
        .rows("docs")
        .map(|(key, row)| (key.clone(), row.values().to_vec()))
        .collect::<BTreeMap<_, _>>();
    oracle.remove(&key(2));
    oracle.remove(&key(3));
    for (id, body) in [(1, "live-one"), (5, "recovery-five"), (8, "live-eight")] {
        oracle.insert(
            key(id),
            vec![
                RelationalValue::BigInt(id),
                RelationalValue::BigInt(id % 3),
                RelationalValue::Text(body.into()),
            ],
        );
    }
    let runtime = RelationalRowRuntime::new(
        &fixture.state,
        Some(fixture.recovered_snapshot()),
        None,
        fields("SELECT * FROM docs", &fixture.state),
        Default::default(),
        Default::default(),
        &task,
    );
    for id in -1..10 {
        assert_eq!(
            runtime
                .read_point("docs", &key(id))
                .unwrap()
                .map(|row| values(&row, &[0, 1, 2])),
            oracle.get(&key(id)).cloned()
        );
    }
    let keys = (-1..10)
        .map(key)
        .chain([key(1), key(2)])
        .collect::<Vec<_>>();
    let batch = runtime
        .read_points("docs", &keys)
        .unwrap()
        .into_iter()
        .map(|(key, row)| (key, values(&row, &[0, 1, 2])))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(batch, oracle);
    let mut owned = BTreeMap::new();
    runtime
        .visit_all("docs", |row| {
            owned.insert(row.primary_key().clone(), values(&row, &[0, 1, 2]));
            Ok(true)
        })
        .unwrap();
    assert_eq!(owned, oracle);
    let mut borrowed = Vec::new();
    runtime
        .visit_all_ref("docs", |row| {
            borrowed.push(
                (0..3)
                    .map(|ordinal| row.value(ordinal).unwrap().to_owned_value())
                    .collect::<Vec<_>>(),
            );
            Ok(true)
        })
        .unwrap();
    assert_eq!(borrowed, oracle.into_values().collect::<Vec<_>>());
    let evidence = runtime.evidence();
    assert_eq!(evidence.base_generation, Some(1));
    assert_eq!(evidence.delta_generation, Some(1));
    assert_eq!(evidence.visible_commit_epoch, Some(12));
    assert!(evidence.overlay_entries > 0);
    assert!(evidence.overlay_resident_bytes > 0);
    drop(runtime);
    fixture.remove();
}

#[test]
fn nested_output_hydration_shares_scan_budget_even_on_callback_error() {
    let fixture = Fixture::new();
    let mut state = fixture.state.clone();
    let body = "nested-overflow".repeat(2048);
    let changes = fixtures::capture(
        &mut state,
        &[
            (
                "UPDATE docs SET body = $1 WHERE id = 0",
                &[Value::String(body.clone())],
            ),
            (
                "UPDATE docs SET body = $1 WHERE id = 1",
                &[Value::String(body.clone())],
            ),
        ],
    );
    let task = RuntimeTaskContext::default();
    for snapshot in [false, true] {
        for borrowed in [false, true] {
            let runtime = RelationalRowRuntime::new(
                &state,
                snapshot.then(|| fixture.live_snapshot(changes.clone())),
                None,
                fields("SELECT count(body) FROM docs", &state),
                Default::default(),
                RelationalHydrationBudget {
                    max_rows: 1,
                    ..Default::default()
                },
                &task,
            );
            let mut calls = 0;
            let mut callback = || {
                let id = calls;
                calls += 1;
                runtime.read_output_point("docs", &key(id))?;
                Ok(true)
            };
            let result = if borrowed {
                runtime.visit_all_ref("docs", |_| callback())
            } else {
                runtime.visit_all("docs", |_| callback())
            };
            assert!(matches!(result, Err(HawDBError::Execution(_))));
            assert_eq!(calls, 2);
            assert_eq!(runtime.hydration().hydrated_rows, 1);
            assert_eq!(runtime.hydration().decompressed_bytes, body.len());
        }
    }
    fixture.remove();
}

#[test]
fn snapshot_identity_and_all_cumulative_counters_are_preserved() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    let runtime = fixture.runtime(1, "SELECT * FROM docs", &task);
    let identity = fixture.snapshot().identity();
    let report = RelationalRowPageDemandReadReport {
        descriptor_reads: 1,
        pages_read: 2,
        bytes_read: 3,
        file_pages_read: 4,
        file_bytes_read: 5,
        cache_hits: 6,
        cache_misses: 7,
        cache_admission_rejections: 8,
        rows_emitted: 9,
        borrowed_rows_emitted: 4,
        owned_rows_emitted: 5,
        ..Default::default()
    };
    for _ in 0..2 {
        runtime.record(identity, &report, 10, 11).unwrap();
    }
    let evidence = runtime.evidence();
    assert_eq!(
        (
            evidence.descriptor_reads,
            evidence.logical_pages,
            evidence.logical_bytes
        ),
        (2, 4, 6)
    );
    assert_eq!(
        (
            evidence.file_pages,
            evidence.file_bytes,
            evidence.cache_hits,
            evidence.cache_misses,
            evidence.cache_admission_rejections
        ),
        (8, 10, 12, 14, 16)
    );
    assert_eq!(
        (
            evidence.rows_visited,
            evidence.borrowed_rows_visited,
            evidence.owned_rows_visited
        ),
        (18, 8, 10)
    );
    assert_eq!(
        (evidence.overlay_entries, evidence.overlay_resident_bytes),
        (20, 22)
    );
    let remaining = runtime.remaining_limits().unwrap();
    assert_eq!(
        remaining.demand.max_pages.get(),
        runtime.limits.demand.max_pages.get() - 4
    );
    assert_eq!(
        remaining.demand.max_rows.get(),
        runtime.limits.demand.max_rows.get() - 18
    );
    assert_eq!(
        remaining.demand.max_bytes.get(),
        runtime.limits.demand.max_bytes.get() - 6
    );
    assert_eq!(
        remaining.max_overlay_entries.get(),
        runtime.limits.max_overlay_entries.get() - 20
    );
    assert_eq!(
        remaining.max_overlay_bytes.get(),
        runtime.limits.max_overlay_bytes.get() - 22
    );
    assert_eq!(remaining.demand.max_pins, runtime.limits.demand.max_pins);
    assert_eq!(
        remaining.demand.max_tree_height,
        runtime.limits.demand.max_tree_height
    );
    for field in 0..5 {
        let mut changed = identity;
        match field {
            0 => changed.base_generation += 1,
            1 => changed.delta_generation = Some(1),
            2 => changed.base_commit_epoch += 1,
            3 => changed.visible_commit_epoch += 1,
            _ => changed.root_set_digest = "00".repeat(32).parse().unwrap(),
        }
        assert_ne!(changed, identity);
        assert!(matches!(
            runtime.record(changed, &report, 10, 11),
            Err(HawDBError::StorageIntegrity(_))
        ));
        assert_eq!(runtime.evidence(), evidence);
    }
    drop(runtime);
    fixture.remove();
}

#[test]
fn exhausted_resource_limits_and_counter_overflow_fail_closed() {
    let state = state();
    let task = RuntimeTaskContext::default();
    for resource in 0..5 {
        let mut runtime = RelationalRowRuntime::new(
            &state,
            None,
            None,
            fields("SELECT * FROM docs", &state),
            Default::default(),
            Default::default(),
            &task,
        );
        let evidence = runtime.evidence.get_mut();
        match resource {
            0 => evidence.logical_pages = runtime.limits.demand.max_pages.get(),
            1 => evidence.rows_visited = runtime.limits.demand.max_rows.get(),
            2 => evidence.logical_bytes = runtime.limits.demand.max_bytes.get(),
            3 => evidence.overlay_entries = runtime.limits.max_overlay_entries.get(),
            _ => evidence.overlay_resident_bytes = runtime.limits.max_overlay_bytes.get(),
        }
        assert!(matches!(
            runtime.remaining_limits(),
            Err(HawDBError::Execution(_))
        ));
    }
    let mut counter = usize::MAX;
    assert!(matches!(
        add_counter(&mut counter, 1, "test"),
        Err(HawDBError::StorageIntegrity(_))
    ));
    assert_eq!(counter, usize::MAX);
}

#[test]
fn projection_publication_does_not_replace_a_pinned_reader() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    let old = fixture.runtime(2, "SELECT * FROM docs", &task);
    let reader = fixture.replace_projection();
    let new = RelationalRowRuntime::new(
        &fixture.state,
        None,
        Some((&reader, &fixture.tables)),
        fields("SELECT * FROM docs", &fixture.state),
        Default::default(),
        Default::default(),
        &task,
    );
    assert_eq!(
        values(
            &old.read_point("docs", &key(4)).unwrap().unwrap(),
            &[0, 1, 2]
        ),
        expected(&fixture.state, &key(4), &[0, 1, 2]).unwrap()
    );
    assert_eq!(
        new.read_point("docs", &key(4))
            .unwrap()
            .unwrap()
            .value(2)
            .unwrap(),
        &RelationalValue::Text("replacement".into())
    );
    assert_eq!(
        old.evidence().projection_generation.as_deref(),
        Some("fixture-v1")
    );
    assert_eq!(
        new.evidence().projection_generation.as_deref(),
        Some("fixture-next")
    );
    assert!(old.read_point("docs", &key(1)).unwrap().is_some());
    assert!(new.read_point("docs", &key(1)).unwrap().is_none());
    drop((old, new));
    drop(reader);
    fixture.remove();
}

#[test]
fn projection_identity_and_table_selection_are_fail_closed() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    let runtime = fixture.runtime(2, "SELECT * FROM docs", &task);
    let report = ProjectionGenerationReadReport {
        generation: "fixture-v1".into(),
        source_watermark: 10,
        projection_version: 1,
        publication_commit_epoch: fixture.projection.publication_commit_epoch(),
        rows_returned: 2,
        payload_bytes: 3,
        complete: false,
    };
    runtime.record_projection_page(&report).unwrap();
    let evidence = runtime.evidence();
    assert_eq!(
        (
            evidence.logical_pages,
            evidence.logical_bytes,
            evidence.rows_visited,
            evidence.owned_rows_visited
        ),
        (1, 3, 2, 2)
    );
    for field in 0..4 {
        let mut changed = report.clone();
        match field {
            0 => changed.generation.push('x'),
            1 => changed.source_watermark += 1,
            2 => changed.projection_version += 1,
            _ => changed.publication_commit_epoch += 1,
        }
        assert!(matches!(
            runtime.record_projection_page(&changed),
            Err(HawDBError::StorageIntegrity(_))
        ));
        assert_eq!(runtime.evidence(), evidence);
    }
    let unrelated = BTreeSet::from(["unrelated".into()]);
    let fallback = RelationalRowRuntime::new(
        &fixture.state,
        Some(fixture.snapshot()),
        Some((&fixture.projection, &unrelated)),
        fields("SELECT * FROM docs", &fixture.state),
        Default::default(),
        Default::default(),
        &task,
    );
    assert_eq!(fallback.evidence().runtime_path, "snapshot_rows");
    assert_eq!(fallback.evidence().projection_generation, None);
    assert!(fallback.read_point("docs", &key(4)).unwrap().is_some());
    drop((runtime, fallback));
    fixture.remove();
}

fn differential_campaign(seeds: u64, cases: usize) {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    // Every seed only reads the shared fixture/task and builds its own
    // runtime per case, so seeds are independent and safe to run concurrently.
    let workers = std::thread::available_parallelism()
        .map_or(1, |count| count.get() as u64)
        .min(seeds.max(1));
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|worker| {
                let fixture = &fixture;
                let task = &task;
                scope.spawn(move || {
                    let mut seed = worker;
                    while seed < seeds {
                        run_seed(fixture, task, seed, cases);
                        seed += workers;
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
    });
    fixture.remove();
}

fn run_seed(fixture: &Fixture, task: &RuntimeTaskContext, seed: u64, cases: usize) {
    let mut random = seed.wrapping_add(1);
    for case in 0..cases {
        random = random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let (sql, scanned, output) = SHAPES[(random as usize) % SHAPES.len()];
        let ids = [
            ((random >> 8) % 12) as i64 - 2,
            ((random >> 16) % 12) as i64 - 2,
            ((random >> 24) % 12) as i64 - 2,
        ];
        let keys = [key(ids[0]), key(ids[1]), key(ids[2]), key(ids[0])];
        let expected_batch = keys
            .iter()
            .filter_map(|key| expected(&fixture.state, key, scanned).map(|row| (key.clone(), row)))
            .collect::<BTreeMap<_, _>>();
        for mode in 0..3 {
            let runtime = fixture.runtime(mode, sql, task);
            let actual = runtime
                .read_points("docs", &keys)
                .unwrap()
                .into_iter()
                .map(|(key, row)| (key, values(&row, scanned)))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(
                actual, expected_batch,
                "seed={seed}, case={case}, mode={mode}, sql={sql}"
            );
            for key in &keys {
                let actual = runtime
                    .read_output_point("docs", key)
                    .unwrap()
                    .map(|row| values(&row, output));
                assert_eq!(
                    actual,
                    expected(&fixture.state, key, output),
                    "seed={seed}, case={case}, mode={mode}, sql={sql}"
                );
            }
        }
    }
}

#[test]
fn row_runtime_differential_smoke() {
    differential_campaign(4, 16);
}

#[test]
#[ignore = "explicit local differential campaign"]
fn row_runtime_differential_campaign() {
    differential_campaign(128, 64);
}

#[test]
fn nested_snapshot_point_reads_include_in_flight_parent_range_pages() {
    let fixture = Fixture::new();
    let task = RuntimeTaskContext::default();
    for borrowed in [false, true] {
        let mut runtime = fixture.runtime(1, "SELECT id FROM docs", &task);
        runtime.limits.demand.max_pages = NonZeroUsize::new(8).unwrap();
        let mut attempts = 0;
        let mut completed = 0;
        let mut callback = || {
            let id = attempts;
            attempts += 1;
            assert!(runtime.read_point("docs", &key(id))?.is_some());
            completed += 1;
            Ok(true)
        };
        let result = if borrowed {
            runtime.visit_all_ref("docs", |_| callback())
        } else {
            runtime.visit_all("docs", |_| callback())
        };
        assert!(
            matches!(&result, Err(HawDBError::Execution(message)) if message.contains("page")),
            "one parent page plus eight point pages must refuse the eighth nested read: {result:?}",
        );
        assert_eq!(attempts, 8);
        assert_eq!(completed, 7);
        assert_eq!(runtime.evidence().logical_pages, 8);
    }
    fixture.remove();
}

#[test]
fn memory_row_zero_copy_preserves_projection_isolation_overflow_methods_and_evidence() {
    assert_eq!(
        std::mem::size_of::<RelationalReadRow>(),
        std::mem::size_of::<Arc<RelationalProjectedRow>>()
    );
    let mut state = state();
    let body = "overflow".repeat(2048);
    apply(
        &mut state,
        "UPDATE docs SET body = $1 WHERE id = 0",
        &[Value::String(body.clone())],
    );
    let task = RuntimeTaskContext::default();
    let runtime = RelationalRowRuntime::new(
        &state,
        None,
        None,
        fields("SELECT id, bucket FROM docs", &state),
        Default::default(),
        Default::default(),
        &task,
    );

    // 1. Strict unprojected-field isolation across Prefix, Sorted, and Unsorted field sets
    //    on both RelationalReadRow and RelationalReadRowRef.
    for (proj, missing) in [
        (&[0, 1][..], 2usize),
        (&[0, 2][..], 1usize),
        (&[2, 0][..], 1usize),
    ] {
        let row = runtime
            .read_point_with_fields("docs", &key(1), proj, &[])
            .unwrap()
            .unwrap();
        assert!(matches!(
            row.inner.as_ref(),
            RelationalReadRowInner::Memory { .. }
        ));
        let expected_err = format!(
            "storage integrity error: relational row projection omitted required field {missing}"
        );
        assert_eq!(row.value(missing).unwrap_err().to_string(), expected_err);
        assert_eq!(
            row.as_ref().value(missing).unwrap_err().to_string(),
            expected_err
        );
        for &ord in proj {
            assert_eq!(
                row.as_ref().value(ord).unwrap(),
                row.value(ord).unwrap().as_ref()
            );
        }

        // Byte-accounting parity with materialized Projected representation.
        let projected = runtime
            .project_memory_row_projected(
                "docs",
                &key(1),
                state.row("docs", &key(1)).unwrap(),
                proj,
                &[],
            )
            .unwrap();
        assert_eq!(
            row.estimated_memory_bytes(),
            projected.estimated_memory_bytes()
        );
        assert_eq!(row.resident_bytes(), projected.resident_bytes());
    }

    // 2. Out-of-bounds ordinal still reports the shape error even when an earlier field is Overflow.
    let oob_err = runtime
        .read_point_with_fields("docs", &key(0), &[2, 99], &[2])
        .unwrap_err()
        .to_string();
    assert_eq!(
        oob_err,
        "storage integrity error: relational field 99 is outside row shape for table docs"
    );

    // 3. Overflow row falls back to Projected and completes hydration across point and visit_all_ref.
    let overflow_row = runtime
        .read_point_with_fields("docs", &key(0), &[0, 2], &[2])
        .unwrap()
        .unwrap();
    assert!(matches!(
        overflow_row.inner.as_ref(),
        RelationalReadRowInner::Projected(_)
    ));
    assert_eq!(
        overflow_row.value(2).unwrap(),
        &RelationalValue::Text(body.clone())
    );

    let ref_runtime = RelationalRowRuntime::new(
        &state,
        None,
        None,
        fields("SELECT id, body FROM docs", &state),
        Default::default(),
        Default::default(),
        &task,
    );
    let mut saw_overflow = false;
    let mut visited = 0usize;
    assert!(ref_runtime
        .visit_all_ref("docs", |row| {
            visited += 1;
            let err = row.value(1).unwrap_err().to_string();
            assert_eq!(
                err,
                "storage integrity error: relational row projection omitted required field 1"
            );
            if row.value(0)? == RelationalValueRef::BigInt(0) {
                assert_eq!(row.value(2)?, RelationalValueRef::Text(body.as_str()));
                saw_overflow = true;
            }
            Ok(true)
        })
        .unwrap());
    assert!(saw_overflow);
    assert_eq!(visited, 8);
    let evidence = ref_runtime.evidence();
    assert_eq!(evidence.rows_visited, 8);
    assert_eq!(evidence.owned_rows_visited, 8);
    assert_eq!(evidence.borrowed_rows_visited, 0);

    // 4. with_vector_distance and into_relational_row parity on Memory variant.
    let full = runtime
        .read_point_with_fields("docs", &key(1), &[0, 1, 2], &[])
        .unwrap()
        .unwrap();
    assert!(matches!(
        full.inner.as_ref(),
        RelationalReadRowInner::Memory { .. }
    ));
    let converted = full.clone().into_relational_row(3).unwrap();
    assert_eq!(
        converted.values(),
        state.row("docs", &key(1)).unwrap().values()
    );
    let wrong_len = full.clone().into_relational_row(2).unwrap_err().to_string();
    assert_eq!(
        wrong_len,
        "storage integrity error: relational row projection expected 2 fields, found 3"
    );
    let sparse = runtime
        .read_point_with_fields("docs", &key(1), &[0, 2], &[])
        .unwrap()
        .unwrap();
    let missing_ord = sparse.into_relational_row(2).unwrap_err().to_string();
    assert_eq!(
        missing_ord,
        "storage integrity error: relational row projection omitted required field 1"
    );
    let unsorted = runtime
        .read_point_with_fields("docs", &key(1), &[2, 0, 1], &[])
        .unwrap()
        .unwrap();
    let unsorted_err = unsorted.into_relational_row(3).unwrap_err().to_string();
    assert_eq!(
        unsorted_err,
        "storage integrity error: relational row projection omitted required field 0"
    );
    let with_dist = runtime
        .read_point_with_fields("docs", &key(1), &[0, 1], &[])
        .unwrap()
        .unwrap()
        .with_vector_distance(2, 0.25);
    assert_eq!(
        with_dist.value(2).unwrap(),
        &RelationalValue::DoublePrecision(0.25)
    );
    assert_eq!(with_dist.value(0).unwrap(), &RelationalValue::BigInt(1));
}

#[test]
fn visit_source_borrows_resident_rows_with_exact_parity_and_hydrates_overflow() {
    let mut state = state();
    let body = "overflow".repeat(2048);
    apply(
        &mut state,
        "UPDATE docs SET body = $1 WHERE id = 0",
        &[Value::String(body.clone())],
    );
    let task = RuntimeTaskContext::default();
    let runtime = RelationalRowRuntime::new(
        &state,
        None,
        None,
        fields("SELECT id, body FROM docs", &state),
        Default::default(),
        Default::default(),
        &task,
    );

    let mut borrowed_count = 0usize;
    let mut owned_overflow_count = 0usize;
    assert!(runtime
        .visit_all_source("docs", |source| {
            let pk = source.primary_key().clone();
            let projected = runtime
                .project_memory_row_projected(
                    "docs",
                    &pk,
                    state.row("docs", &pk).unwrap(),
                    &[0, 2],
                    &[2],
                )
                .unwrap();
            assert_eq!(
                source.estimated_memory_bytes(),
                projected.estimated_memory_bytes()
            );
            assert_eq!(source.resident_bytes(), projected.resident_bytes());
            assert_eq!(source.value(0).unwrap(), projected.value(0).unwrap());
            assert_eq!(source.value(2).unwrap(), projected.value(2).unwrap());
            assert_eq!(
                source.as_ref().value(2).unwrap(),
                projected.value(2).unwrap().as_ref()
            );
            let missing_err =
                "storage integrity error: relational row projection omitted required field 1";
            assert_eq!(source.value(1).unwrap_err().to_string(), missing_err);
            assert_eq!(
                source.as_ref().value(1).unwrap_err().to_string(),
                missing_err
            );

            if pk == key(0) {
                assert!(!source.is_borrowed_memory());
                assert_eq!(
                    source.value(2).unwrap(),
                    &RelationalValue::Text(body.clone())
                );
                owned_overflow_count += 1;
            } else {
                assert!(source.is_borrowed_memory());
                borrowed_count += 1;
            }
            let owned = source.into_owned();
            assert_eq!(owned.primary_key(), &pk);
            assert_eq!(owned.resident_bytes(), projected.resident_bytes());
            assert_eq!(
                owned.estimated_memory_bytes(),
                projected.estimated_memory_bytes()
            );
            Ok(true)
        })
        .unwrap());
    assert_eq!(borrowed_count, 7);
    assert_eq!(owned_overflow_count, 1);

    let range = hawdb_storage::relational::RelationalPrimaryKeyRange {
        lower: Bound::Included(key(1)),
        upper: Bound::Included(key(3)),
    };
    let mut range_ids = Vec::new();
    let completed = runtime
        .visit_primary_key_range_source("docs", &range, |source| {
            assert!(source.is_borrowed_memory());
            if let RelationalValue::BigInt(id) = source.value(0).unwrap() {
                range_ids.push(*id);
            }
            Ok(range_ids.len() < 2)
        })
        .unwrap();
    assert!(!completed);
    assert_eq!(range_ids, vec![1, 2]);
}
