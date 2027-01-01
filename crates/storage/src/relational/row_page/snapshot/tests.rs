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
use crate::relational::{
    estimated_row_change_encoding_bytes, ImmutableRelationalRowPage,
    RelationalOverflowPublicationConfig, RelationalOverflowPublisher, RelationalOverflowRef,
    RelationalRow, RelationalRowChange, RelationalRowChangeCapture,
    RelationalRowChangeCaptureLimits, RelationalRowDeltaBuilder, RelationalRowDeltaConfig,
    RelationalRowDeltaReader, RelationalRowDeltaTableMetadata, RelationalRowPageEntry,
    RelationalRowPageId, RelationalRowPagePublicationConfig, RelationalRowPagePublisher,
    RelationalRowPageRootReader, RelationalRowPageTableDelta, RelationalValue,
};
use hawdb_core::{RuntimeCancellationToken, RuntimeTaskContext};
use hawdb_integrity::{integrity_digest, Sha256Digest};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(1);

#[test]
fn checkpoint_layout_metadata_is_bounded_and_rejects_cancellation_and_known_poison() {
    let fixture = SnapshotFixture::new("checkpoint-layout-metadata");
    let base = RelationalRowPageSnapshotReader::new(
        Arc::new(RelationalRowPageReadView::from_base(
            fixture.view.pinned_base(),
        )),
        Arc::clone(&fixture.overflow_root),
        None,
        Arc::new(SegmentCache::new(64 * 1024)),
        StoreId(906),
    )
    .unwrap();
    let task = RuntimeTaskContext::default();
    let root = base
        .checkpoint_table_root("documents", &task)
        .unwrap()
        .unwrap();
    assert_eq!((root.row_count, root.page_count), (4, 1));
    // Unknown data-page corruption does not require a data read to obtain the
    // already checked root metadata. Once a point observes it, metadata fails.
    flip_byte(
        &fixture
            .directory
            .join(crate::relational::relational_row_page_artifact_file(1)),
        0,
    );
    assert_eq!(
        base.checkpoint_table_root("documents", &task)
            .unwrap()
            .unwrap(),
        root
    );
    let mut hydration = RelationalHydrationBudget::default();
    assert!(matches!(
        base.point_projected(
            "documents",
            &key(0),
            &[1],
            Default::default(),
            &mut hydration,
            &task,
        ),
        Err(RelationalRowPageSnapshotReadError::Corrupt(_))
    ));
    assert!(matches!(base.checkpoint_table_root("documents", &task),
        Err(RelationalRowPageSnapshotReadError::Corrupt(message)) if message.contains("poisoned")));
    let cancellation = RuntimeCancellationToken::new();
    cancellation.cancel();
    assert!(matches!(
        fixture.reader.checkpoint_table_root(
            "documents",
            &RuntimeTaskContext::without_deadline(cancellation),
        ),
        Err(RelationalRowPageSnapshotReadError::Stopped(_))
    ));
    drop(base);
    fixture.remove();
}

#[test]
fn checkpoint_layout_metadata_declines_recovery_and_live_views_independently() {
    let fixture = SnapshotFixture::new("overlay-layout-metadata");
    let root = fixture.view.pinned_base();
    let config = RelationalRowDeltaConfig {
        max_dirty_entries: NonZeroUsize::MIN,
        ..RelationalRowDeltaConfig::default()
    };
    let delta = Arc::new(
        RelationalRowDeltaReader::open_latest(&fixture.directory, &root, 13, config)
            .unwrap()
            .unwrap(),
    );
    let recovered =
        RelationalRowPageReadView::from_recovery_delta(Arc::clone(&root), delta).unwrap();
    let live = RelationalRowPageReadView::from_base(root)
        .advance(
            11,
            Some(capture(vec![change(1, Some("live"))])),
            Default::default(),
        )
        .unwrap();
    for view in [recovered, live] {
        let reader = RelationalRowPageSnapshotReader::new(
            Arc::new(view),
            Arc::clone(&fixture.overflow_root),
            None,
            Arc::new(SegmentCache::new(64 * 1024)),
            StoreId(907),
        )
        .unwrap();
        assert!(reader
            .checkpoint_table_root("documents", &RuntimeTaskContext::default())
            .unwrap()
            .is_none());
    }
    assert!(fixture
        .reader
        .checkpoint_table_root("documents", &RuntimeTaskContext::default())
        .unwrap()
        .is_none());
    fixture.remove();
}

#[test]
fn descriptor_exhaustion_preserves_snapshot_reader_for_retry() {
    use crate::file_descriptors::ProjectFileDescriptors;
    use hawdb_core::error::{file_descriptor_error, FileDescriptorError, HawDBError};

    let fixture = SnapshotFixture::new("descriptor-retry");
    let project =
        ProjectFileDescriptors::acquire_with_capacity_limit(&fixture.directory, 16, true).unwrap();
    let path = fixture.directory.join("held-descriptor");
    fs::write(&path, b"held").unwrap();
    let held = (0..16)
        .map(|_| crate::file_io::File::open(&path).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(project.metrics().open, 16);
    let initial = RelationalHydrationBudget::default();
    let mut hydration = initial;
    let error = fixture
        .reader
        .point_projected(
            "documents",
            &key(0),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .unwrap_err();
    let expected = FileDescriptorError::BudgetExceeded {
        requested: 1,
        available: 0,
        limit: 16,
    };
    assert_eq!(file_descriptor_error(&error), Some(expected.clone()));
    assert_eq!(
        HawDBError::from_storage_error(error),
        HawDBError::FileDescriptors(expected)
    );
    assert!(!fixture.reader.is_poisoned());
    assert_eq!(hydration, initial);
    assert_eq!(project.metrics().open, 16);
    assert_eq!(project.metrics().reserved, 0);
    drop(held);
    let (row, report) = fixture
        .reader
        .point_projected(
            "documents",
            &key(0),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    assert_eq!(projected_body(row.as_ref()), Some("zero"));
    assert_eq!(report.identity.visible_commit_epoch, 15);
    assert!(!fixture.reader.is_poisoned());
    assert_eq!(project.metrics().open, 0);
    fixture.remove();
}

#[test]
fn point_reads_select_live_recovery_checkpoint_and_tombstones() {
    let fixture = SnapshotFixture::new("point-precedence");
    let expected = [
        (
            1,
            Some("one-recovery"),
            RelationalRowPageSnapshotRowSource::Recovery,
        ),
        (
            2,
            Some("two-live"),
            RelationalRowPageSnapshotRowSource::Live,
        ),
        (3, None, RelationalRowPageSnapshotRowSource::Deleted),
        (
            4,
            Some("four-live"),
            RelationalRowPageSnapshotRowSource::Live,
        ),
        (5, None, RelationalRowPageSnapshotRowSource::Deleted),
        (
            6,
            Some("six-live"),
            RelationalRowPageSnapshotRowSource::Live,
        ),
        (9, None, RelationalRowPageSnapshotRowSource::Missing),
    ];

    for (id, body, source) in expected {
        let mut hydration = RelationalHydrationBudget::default();
        let (row, report) = fixture
            .reader
            .point_projected(
                "documents",
                &key(id),
                &[1],
                RelationalRowPageSnapshotReadLimits::default(),
                &mut hydration,
                &RuntimeTaskContext::default(),
            )
            .expect("read snapshot point");
        assert_eq!(projected_body(row.as_ref()), body);
        assert_eq!(report.source, source);
        assert_eq!(report.identity.visible_commit_epoch, 15);
    }
    assert!(!fixture.reader.is_poisoned());
    fixture.remove();
}

#[test]
fn multi_point_reads_preserve_snapshot_precedence_and_share_checkpoint_pages() {
    let fixture = SnapshotFixture::new("multi-point-precedence");
    let mut hydration = RelationalHydrationBudget::default();
    let (rows, report) = fixture
        .reader
        .points_projected_fields(
            "documents",
            &[
                key(0),
                key(0),
                key(1),
                key(2),
                key(3),
                key(4),
                key(5),
                key(6),
                key(9),
            ],
            RelationalRowPageProjectedFields {
                requested_fields: &[1],
                hydration_fields: &[1],
            },
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .expect("read snapshot points");

    let bodies = rows
        .iter()
        .map(|(primary_key, row)| {
            (
                primary_key.clone(),
                projected_body(Some(row))
                    .expect("projected body")
                    .to_string(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        bodies,
        vec![
            (key(0), "zero".to_string()),
            (key(1), "one-recovery".to_string()),
            (key(2), "two-live".to_string()),
            (key(4), "four-live".to_string()),
            (key(6), "six-live".to_string()),
        ]
    );
    assert_eq!(report.identity.visible_commit_epoch, 15);
    assert_eq!(report.overlay_entries, 6);
    assert_eq!(report.demand.pages_read, 1);
    assert_eq!(report.demand.rows_emitted, 5);
    assert!(report.live_batches_examined > 0);
    fixture.remove();
}

#[test]
fn range_reads_merge_ordered_rows_and_keep_overlay_after_the_base_tail() {
    let fixture = SnapshotFixture::new("range-merge");
    let mut hydration = RelationalHydrationBudget::default();
    let mut rows = Vec::new();
    let report = fixture
        .reader
        .visit_projected_range(
            projected_range(Bound::Included(&key(1)), Bound::Included(&key(6))),
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
            |row| {
                let body = projected_body(Some(&row)).unwrap().to_string();
                rows.push((row.primary_key, body));
                true
            },
        )
        .expect("merge snapshot range");
    assert_eq!(
        rows,
        vec![
            (key(1), "one-recovery".to_string()),
            (key(2), "two-live".to_string()),
            (key(4), "four-live".to_string()),
            (key(6), "six-live".to_string()),
        ]
    );
    assert_eq!(report.overlay_entries, 6);
    assert_eq!(report.overlay_replacements, 1);
    // 3 recovery-delta runs + 1 COW live overlay source (#2204).
    assert_eq!(report.overlay_merge_sources, 4);
    assert_eq!(report.recovery.peak_open_files, 3);
    assert_eq!(report.recovery.range_file_opens, 3);
    assert_eq!(report.recovery.range_file_pool_misses, 3);
    assert_eq!(report.recovery.range_file_pool_hits, 0);
    assert!(report.overlay_peak_buffered_entries <= report.overlay_merge_sources + 1);
    assert_eq!(report.demand.rows_emitted, 4);
    assert_eq!(report.demand.borrowed_rows_emitted, 0);
    assert_eq!(report.demand.owned_rows_emitted, 4);

    let mut hydration = RelationalHydrationBudget::default();
    let mut tail = Vec::new();
    fixture
        .reader
        .visit_projected_range(
            projected_range(Bound::Excluded(&key(5)), Bound::Unbounded),
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
            |row| {
                tail.push(row.primary_key);
                true
            },
        )
        .expect("read overlay beyond base tail");
    assert_eq!(tail, vec![key(6)]);
    fixture.remove();
}

#[test]
fn live_range_borrows_wide_lookahead_until_requested() {
    let fixture = SnapshotFixture::new("borrow-live-lookahead");
    let body = "x".repeat(128 * 1024);
    let view = fixture
        .view
        .advance(
            16,
            Some(capture(vec![change(7, Some(&body))])),
            RelationalRowChangeCaptureLimits {
                max_entries: NonZeroUsize::new(64).unwrap(),
                max_bytes: NonZeroUsize::new(1024 * 1024).unwrap(),
            },
        )
        .unwrap();
    let reader = RelationalRowPageSnapshotReader::new(
        Arc::new(view),
        Arc::clone(&fixture.overflow_root),
        None,
        Arc::new(SegmentCache::new(64 * 1024)),
        StoreId(904),
    )
    .unwrap();
    let task = RuntimeTaskContext::default();
    let start = key(6);
    let mut cursor = StreamingOverlayCursor::new(
        &reader,
        projected_range(Bound::Included(&start), Bound::Unbounded),
        RelationalRowPageSnapshotReadLimits::default(),
        &task,
    )
    .unwrap();
    let observation = crate::test_allocator::AllocationObservation::start_all();
    assert_eq!(cursor.next_projected().unwrap().unwrap().0, key(6));
    assert_eq!(cursor.peek_key().unwrap(), Some(&key(7)));
    assert!(observation.finish_stats().allocated_bytes < 64 * 1024);
    assert!(cursor.report().unwrap().overlay_resident_bytes >= body.len());
    let (last, value) = cursor.next_projected().unwrap().unwrap();
    assert_eq!(last, key(7));
    let RelationalRowPageProjectedOverlayValue::Present { fields, .. } = value else {
        panic!("live value expected")
    };
    assert_eq!(fields[0].value, RelationalValue::Text(body));
    drop(reader);
    fixture.remove();
}

#[test]
fn single_overlay_keeps_one_lookahead_and_honors_limits() {
    let fixture = SnapshotFixture::new("single-overlay");
    let task = RuntimeTaskContext::default();
    let start = key(4);
    let range = projected_range(Bound::Included(&start), Bound::Unbounded);
    let limits = RelationalRowPageSnapshotReadLimits::default();
    let mut cursor = StreamingOverlayCursor::new(&fixture.reader, range, limits, &task).unwrap();
    assert_eq!(cursor.sources.len(), 1);
    assert!(matches!(cursor.frontier, OverlayFrontier::Direct(None)));
    assert_eq!(cursor.next_projected().unwrap().unwrap().0, key(4));
    let report = cursor.report().unwrap();
    assert_eq!(report.live_entries_visited, 2);
    assert_eq!(report.overlay_peak_buffered_entries, 2);
    assert_eq!(cursor.next_projected().unwrap().unwrap().0, key(5));
    assert_eq!(cursor.next_projected().unwrap().unwrap().0, key(6));
    assert!(cursor.next_projected().unwrap().is_none());
    let tight = RelationalRowPageSnapshotReadLimits {
        max_overlay_bytes: NonZeroUsize::new(report.overlay_resident_bytes - 1).unwrap(),
        ..limits
    };
    let mut denied = StreamingOverlayCursor::new(&fixture.reader, range, tight, &task).unwrap();
    assert!(matches!(
        denied.next_projected(),
        Err(RelationalRowPageSnapshotReadError::Admission(_))
    ));
    assert!(!fixture.reader.is_poisoned());
    let mut rows = Vec::new();
    fixture
        .reader
        .visit_projected_range(
            range,
            limits,
            &mut RelationalHydrationBudget::default(),
            &task,
            |row| {
                rows.push(row.primary_key);
                true
            },
        )
        .unwrap();
    assert_eq!(rows, [key(4), key(6)]);
    fixture.remove();
}

#[test]
fn owned_range_moves_resolved_live_rows_through_snapshot_merge() {
    let fixture = SnapshotFixture::new("move-snapshot-row");
    let mut resolved = Vec::new();
    let mut retained = Vec::new();
    let report = fixture
        .reader
        .visit_projected_range_resolving(
            projected_range(Bound::Included(&key(2)), Bound::Unbounded),
            RelationalRowPageSnapshotReadLimits::default(),
            &mut RelationalHydrationBudget::default(),
            &RuntimeTaskContext::default(),
            |row, _, _| {
                resolved.push((row.primary_key.0.as_ptr(), row.fields.as_ptr()));
                Ok(())
            },
            |row, _| {
                retained.push(row);
                true
            },
        )
        .unwrap();
    assert_eq!(report.demand.owned_rows_emitted, 3);
    assert_eq!(report.demand.borrowed_rows_emitted, 0);
    assert_eq!(resolved.len(), 3);
    assert_eq!(retained.len(), 3);
    for (row, pointers) in retained.iter().zip(resolved) {
        assert_eq!((row.primary_key.0.as_ptr(), row.fields.as_ptr()), pointers);
    }
    assert_eq!(projected_body(retained.last()), Some("six-live"));
    fixture.remove();
}

#[test]
fn range_callback_starts_before_the_complete_overlay_is_consumed() {
    let fixture = SnapshotFixture::new("range-streaming-start");
    let mut hydration = RelationalHydrationBudget::default();
    let mut rows = Vec::new();
    let report = fixture
        .reader
        .visit_projected_range(
            projected_range(Bound::Unbounded, Bound::Unbounded),
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
            |row| {
                rows.push(row.primary_key);
                false
            },
        )
        .expect("stop the streaming merge after its first row");

    assert_eq!(rows, vec![key(0)]);
    assert_eq!(report.overlay_entries, 0);
    // 3 recovery-delta runs + 1 COW live overlay source (#2204).
    assert_eq!(report.overlay_merge_sources, 4);
    assert_eq!(report.live_entries_visited, 1);
    assert!(report.recovery.stopped_early);
    assert!(report.overlay_peak_buffered_entries <= report.overlay_merge_sources + 1);
    fixture.remove();
}

#[test]
fn overlay_admission_and_cancellation_do_not_poison_the_reader() {
    let fixture = SnapshotFixture::new("admission-cancellation");
    let point_limits = RelationalRowPageSnapshotReadLimits {
        max_overlay_bytes: NonZeroUsize::new(1).unwrap(),
        ..RelationalRowPageSnapshotReadLimits::default()
    };
    let mut hydration = RelationalHydrationBudget::default();
    assert!(matches!(
        fixture.reader.point_projected(
            "documents",
            &key(2),
            &[1],
            point_limits,
            &mut hydration,
            &RuntimeTaskContext::default(),
        ),
        Err(RelationalRowPageSnapshotReadError::Admission(message))
            if message.contains("overlay point")
    ));
    assert!(!fixture.reader.is_poisoned());

    let limits = RelationalRowPageSnapshotReadLimits {
        max_overlay_entries: NonZeroUsize::new(1).unwrap(),
        ..RelationalRowPageSnapshotReadLimits::default()
    };
    let mut hydration = RelationalHydrationBudget::default();
    assert!(matches!(
        fixture.reader.visit_projected_range(
            projected_range(Bound::Unbounded, Bound::Unbounded),
            limits,
            &mut hydration,
            &RuntimeTaskContext::default(),
            |_| true,
        ),
        Err(RelationalRowPageSnapshotReadError::Admission(_))
    ));
    assert!(!fixture.reader.is_poisoned());

    let cancellation = RuntimeCancellationToken::new();
    cancellation.cancel();
    let task = RuntimeTaskContext::new(cancellation, None);
    let mut hydration = RelationalHydrationBudget::default();
    assert!(matches!(
        fixture.reader.point_projected(
            "documents",
            &key(0),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &task,
        ),
        Err(RelationalRowPageSnapshotReadError::Stopped(_))
    ));
    assert!(!fixture.reader.is_poisoned());

    let mut hydration = RelationalHydrationBudget::default();
    assert!(fixture
        .reader
        .point_projected(
            "documents",
            &key(1),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .is_ok());
    fixture.remove();
}

#[test]
fn snapshot_projection_moves_exclusive_payloads_and_preserves_shared_versions() {
    let body = "a".repeat(8192);
    for shared in [false, true] {
        let source = row(1, &body);
        let RelationalValue::Text(text) = &source.values()[1] else {
            panic!("text expected")
        };
        let original = text.as_ptr();
        let pin = shared.then(|| source.clone());
        let projected = project_owned_overlay_value(
            RelationalRowPageRecoveredValue::Present(source),
            &[1],
            false,
            None,
        )
        .unwrap();
        let RelationalRowPageProjectedOverlayValue::Present { fields, .. } = projected else {
            panic!("row expected")
        };
        let RelationalValue::Text(value) = &fields[0].value else {
            panic!("text expected")
        };
        assert_eq!(value, &body);
        if let Some(pin) = pin {
            assert_eq!(pin, row(1, &body));
            assert_ne!(value.as_ptr(), original);
        } else {
            assert_eq!(value.as_ptr(), original);
        }
    }
}

#[test]
fn overlay_projection_drops_unrequested_large_values_before_residency() {
    let large = vec![7u8; 1024 * 1024];
    let value = RelationalRowPageRecoveredValue::Present(RelationalRow::new(vec![
        RelationalValue::BigInt(1),
        RelationalValue::Text("selected".to_string()),
        RelationalValue::Bytea(large),
    ]));
    validate_overlay_row(recovered_row(&value), 3).unwrap();
    let resident_bytes = projected_overlay_resident_bytes(recovered_row(&value), &[1]).unwrap();
    assert!(resident_bytes < 1024);
    let projected = project_overlay_value(&value, &[1], true, None).unwrap();
    let RelationalRowPageProjectedOverlayValue::Present {
        fields,
        binds_overlay_overflow,
    } = projected
    else {
        panic!("present overlay row must remain present");
    };
    assert!(binds_overlay_overflow);
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].ordinal, 1);
    assert_eq!(
        fields[0].value,
        RelationalValue::Text("selected".to_string())
    );
}

#[test]
fn live_overflow_stays_unresolved_until_the_pinned_state_resolves_it() {
    let fixture = SnapshotFixture::new("live-overflow");
    let reference = RelationalOverflowRef {
        digest: integrity_digest(b"live-overflow").sha256,
        scalar_type: crate::relational::RelationalScalarType::Text,
        compressed_bytes: 128,
        uncompressed_bytes: 1024,
    };
    let change = RelationalRowChange {
        table: "documents".to_string(),
        primary_key: key(7),
        row: Some(RelationalRow::new(vec![
            RelationalValue::BigInt(7),
            RelationalValue::Overflow(reference),
        ])),
    };
    let encoded_bytes = estimated_row_change_encoding_bytes(&change).unwrap();
    let view = Arc::new(
        fixture
            .view
            .advance(
                16,
                Some(RelationalRowChangeCapture::Captured {
                    changes: vec![change],
                    encoded_bytes,
                }),
                RelationalRowChangeCaptureLimits::default(),
            )
            .expect("advance live view with an overflow reference"),
    );
    let reader = RelationalRowPageSnapshotReader::new(
        view,
        Arc::clone(&fixture.overflow_root),
        None,
        Arc::new(SegmentCache::new(64 * 1024)),
        StoreId(905),
    )
    .expect("open snapshot reader without an overlay overflow root");
    let mut hydration = RelationalHydrationBudget::default();
    let (row, report) = reader
        .point_projected(
            "documents",
            &key(7),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .expect("read unresolved live overflow reference");
    let row = row.expect("live row");
    assert_eq!(row.fields[0].value, RelationalValue::Overflow(reference));
    assert_eq!(report.source, RelationalRowPageSnapshotRowSource::Live);
    assert_eq!(report.demand.hydrated_values, 0);
    assert_eq!(hydration.hydrated_rows, 0);
    assert!(!reader.is_poisoned());
    fixture.remove();
}

#[test]
fn pinned_reader_does_not_observe_a_later_live_view() {
    let fixture = SnapshotFixture::new_at_epoch("pinned-reader", 14);
    let pinned_identity = fixture.reader.identity();
    assert_eq!(pinned_identity.visible_commit_epoch, 14);
    let mut hydration = RelationalHydrationBudget::default();
    let (row, report) = fixture
        .reader
        .point_projected(
            "documents",
            &key(5),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .expect("read pinned base row");
    assert_eq!(projected_body(row.as_ref()), Some("five"));
    assert_eq!(
        report.source,
        RelationalRowPageSnapshotRowSource::Checkpoint
    );
    fixture.remove();
}

#[test]
fn checkpoint_corruption_poison_is_sticky_at_the_composite_reader() {
    let fixture = SnapshotFixture::new("sticky-corruption");
    flip_byte(
        &fixture
            .directory
            .join(crate::relational::relational_row_page_artifact_file(1)),
        // A payload byte of the first page, past its 140-byte header.
        145,
    );
    let cold = RelationalRowPageSnapshotReader::new(
        Arc::clone(&fixture.view),
        Arc::clone(&fixture.overflow_root),
        None,
        Arc::new(SegmentCache::new(64 * 1024)),
        StoreId(904),
    )
    .expect("open cold snapshot reader");
    let mut hydration = RelationalHydrationBudget::default();
    assert!(matches!(
        cold.point_projected(
            "documents",
            &key(0),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        ),
        Err(RelationalRowPageSnapshotReadError::Corrupt(message))
            if message.contains("checksum mismatch")
    ));
    assert!(cold.is_poisoned());
    assert!(matches!(
        cold.point_projected(
            "documents",
            &key(2),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        ),
        Err(RelationalRowPageSnapshotReadError::Corrupt(message))
            if message.contains("poisoned")
    ));
    fixture.remove();
}

struct SnapshotFixture {
    directory: PathBuf,
    view: Arc<RelationalRowPageReadView>,
    overflow_root: Arc<RelationalOverflowRootReader>,
    reader: RelationalRowPageSnapshotReader,
}

impl SnapshotFixture {
    fn new(label: &str) -> Self {
        Self::new_at_epoch(label, 15)
    }

    fn new_at_epoch(label: &str, visible_epoch: u64) -> Self {
        let directory = unique_test_dir(label);
        let overflow_config = RelationalOverflowPublicationConfig::default();
        RelationalOverflowPublisher::new(overflow_config)
            .publish(&directory, 1, 10, None, Vec::new())
            .expect("publish empty overflow root");
        let overflow_root = Arc::new(
            RelationalOverflowRootReader::open_latest(&directory, overflow_config)
                .expect("open overflow root")
                .expect("overflow root exists"),
        );
        let row_config = RelationalRowPagePublicationConfig::default();
        RelationalRowPagePublisher::new(row_config)
            .publish_with_overflow_root(
                &directory,
                1,
                10,
                None,
                vec![RelationalRowPageTableDelta {
                    replaces_base: false,
                    last_row_id: 0,
                    table: "documents".to_string(),
                    schema: Some(crate::relational::row_page::test_row_page_schema(
                        "documents",
                        2,
                    )),
                    schema_digest: schema_digest(),
                    column_count: NonZeroU32::new(2).unwrap(),
                    next_page_id: NonZeroU64::new(2).unwrap(),
                    dirty_pages: vec![ImmutableRelationalRowPage {
                        generation: 1,
                        source_commit_epoch: 10,
                        page_id: RelationalRowPageId::new(NonZeroU64::new(1).unwrap()),
                        schema_digest: schema_digest(),
                        column_count: 2,
                        rows: vec![
                            entry(0, "zero"),
                            entry(1, "one"),
                            entry(3, "three"),
                            entry(5, "five"),
                        ],
                    }],
                    deleted_page_ids: Vec::new(),
                }],
                &overflow_root,
            )
            .expect("publish row root");
        let row_root = Arc::new(
            RelationalRowPageRootReader::open_latest(&directory, row_config)
                .expect("open row root")
                .expect("row root exists"),
        );
        let delta_config = RelationalRowDeltaConfig {
            max_dirty_entries: NonZeroUsize::new(1).unwrap(),
            ..RelationalRowDeltaConfig::default()
        };
        let mut builder = RelationalRowDeltaBuilder::new(
            &directory,
            &row_root,
            1,
            None,
            vec![RelationalRowDeltaTableMetadata {
                last_row_id: 0,
                table: "documents".to_string(),
                schema_digest: schema_digest(),
                column_count: NonZeroU32::new(2).unwrap(),
                row_count: 3,
            }],
            delta_config,
        )
        .expect("create recovery delta");
        builder
            .record(11, capture(vec![change(1, Some("one-recovery"))]))
            .unwrap();
        builder
            .record(12, capture(vec![change(2, Some("two-recovery"))]))
            .unwrap();
        builder.record(13, capture(vec![change(3, None)])).unwrap();
        builder.finish(13, None).expect("publish recovery delta");
        let delta = Arc::new(
            RelationalRowDeltaReader::open_latest(&directory, &row_root, 13, delta_config)
                .expect("open recovery delta")
                .expect("recovery delta exists"),
        );
        let recovered =
            RelationalRowPageReadView::from_recovery_delta(Arc::clone(&row_root), delta)
                .expect("bind recovery view");
        let live_limits = RelationalRowChangeCaptureLimits {
            max_entries: NonZeroUsize::new(32).unwrap(),
            max_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
        };
        let epoch_14 = recovered
            .advance(
                14,
                Some(capture(vec![
                    change(2, Some("two-live")),
                    change(4, Some("four-live")),
                ])),
                live_limits,
            )
            .expect("publish first live view");
        let selected = if visible_epoch == 14 {
            epoch_14
        } else {
            assert_eq!(visible_epoch, 15);
            epoch_14
                .advance(
                    15,
                    Some(capture(vec![change(5, None), change(6, Some("six-live"))])),
                    live_limits,
                )
                .expect("publish second live view")
        };
        let view = Arc::new(selected);
        let reader = RelationalRowPageSnapshotReader::new(
            Arc::clone(&view),
            Arc::clone(&overflow_root),
            None,
            Arc::new(SegmentCache::new(64 * 1024)),
            StoreId(903),
        )
        .expect("open snapshot reader");
        Self {
            directory,
            view,
            overflow_root,
            reader,
        }
    }

    fn remove(self) {
        let directory = self.directory.clone();
        drop(self);
        fs::remove_dir_all(directory).expect("remove snapshot fixture");
    }
}

fn entry(id: i64, body: &str) -> RelationalRowPageEntry {
    RelationalRowPageEntry {
        primary_key: key(id),
        row: row(id, body),
    }
}

fn change(id: i64, body: Option<&str>) -> RelationalRowChange {
    RelationalRowChange {
        table: "documents".to_string(),
        primary_key: key(id),
        row: body.map(|body| row(id, body)),
    }
}

fn capture(changes: Vec<RelationalRowChange>) -> RelationalRowChangeCapture {
    let encoded_bytes = changes
        .iter()
        .map(|change| estimated_row_change_encoding_bytes(change).unwrap())
        .sum();
    RelationalRowChangeCapture::Captured {
        changes,
        encoded_bytes,
    }
}

fn row(id: i64, body: &str) -> RelationalRow {
    RelationalRow::new(vec![
        RelationalValue::BigInt(id),
        RelationalValue::Text(body.to_string()),
    ])
}

fn key(id: i64) -> RelationalKey {
    RelationalKey(vec![RelationalValue::BigInt(id)])
}

fn projected_range<'a>(
    lower: Bound<&'a RelationalKey>,
    upper: Bound<&'a RelationalKey>,
) -> RelationalRowPageProjectedRange<'a> {
    RelationalRowPageProjectedRange {
        table: "documents",
        lower,
        upper,
        requested_fields: &[1],
    }
}

fn projected_body(row: Option<&RelationalProjectedRow>) -> Option<&str> {
    match row?.fields.first()?.value {
        RelationalValue::Text(ref body) => Some(body),
        _ => None,
    }
}

fn schema_digest() -> Sha256Digest {
    crate::relational::row_page::test_row_page_schema_digest("documents", 2)
}

fn flip_byte(path: &std::path::Path, offset: u64) {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open row-page artifact");
    file.seek(SeekFrom::Start(offset))
        .expect("seek row-page artifact");
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).expect("read row-page byte");
    byte[0] ^= 0xff;
    file.seek(SeekFrom::Start(offset))
        .expect("rewind row-page artifact");
    file.write_all(&byte)
        .expect("write corrupted row-page byte");
    file.sync_all().expect("sync corrupted row-page artifact");
}

fn unique_test_dir(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "hawdb-row-snapshot-{label}-{}-{}",
        std::process::id(),
        TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ))
}

#[test]
fn controlled_snapshot_points_preserve_canonical_live_recovery_and_deleted_sources() {
    use crate::background::{
        CheckpointDecodeContext, CheckpointOperationError, CheckpointWorkContext,
        CheckpointWorkError,
    };
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeWorkRequest,
    };
    let fixture = SnapshotFixture::new("controlled-source-precedence");
    for id in [0, 1, 2, 3, 9] {
        let target = key(id);
        let mut expected_budget = RelationalHydrationBudget::default();
        let expected = fixture
            .reader
            .point_projected(
                "documents",
                &target,
                &[1],
                RelationalRowPageSnapshotReadLimits::default(),
                &mut expected_budget,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        let budgets = if id == 0 {
            // Below one exact v2 page, then ample.
            vec![(256, false), (16 * 1024 * 1024, true)]
        } else {
            vec![(16 * 1024 * 1024, true)]
        };
        for (ceiling, succeeds) in budgets {
            let governor = RuntimeGovernor::detect(
                RuntimeGovernorConfig {
                    memory_budget_bytes: Some(ceiling),
                    ..RuntimeGovernorConfig::shared_host()
                },
                IoConcurrencyBudget::new(2, 1),
            );
            governor.pin_resources();
            let permit = governor
                .try_admit(
                    RuntimeWorkRequest::background_maintenance(ceiling).with_io_wave_slots(1),
                )
                .unwrap();
            let work =
                CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
            let mut budget = RelationalHydrationBudget::default();
            let initial = budget;
            let result = work.classify(|scoped| {
                let context = CheckpointDecodeContext {
                    work: scoped.clone(),
                    memory: Default::default(),
                };
                let output = fixture.reader.point_projected_with_hydration_mode(
                    ProjectedPointReadRequest {
                        table: "documents",
                        primary_key: &target,
                        requested_fields: &[1],
                        limits: RelationalRowPageSnapshotReadLimits::default(),
                        hydration: &mut budget,
                        task: scoped.task_context(),
                        hydration_fields: Some(&[1]),
                        allocations: Some(&context),
                        cache_use: super::super::demand::ReadCacheUse::Serving,
                    },
                )?;
                Ok::<_, RelationalRowPageSnapshotReadError>((output, context.memory.into_inner()))
            });
            if succeeds {
                let ((row, report), memory) = result.unwrap();
                assert_eq!(row, expected.0);
                assert_eq!(report.source, expected.1.source);
                assert_eq!(report.identity, expected.1.identity);
                assert_eq!(
                    report.live_batches_examined,
                    expected.1.live_batches_examined
                );
                assert_eq!(report.demand.rows_decoded, expected.1.demand.rows_decoded);
                assert_eq!(budget, expected_budget);
                assert!(
                    matches!(work.task_context().reserve_working_memory(ceiling),
                    Err(hawdb_core::RuntimeMemoryError::ReservationExceeded { available_bytes, .. })
                        if available_bytes > ceiling - 64 * 1024)
                );
                drop(row);
                drop(memory);
            } else {
                assert!(
                    matches!(
                        result,
                        Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(
                            _
                        )))
                    ),
                    "{result:?}"
                );
                assert_eq!(budget, initial);
            }
            assert!(!fixture.reader.is_poisoned());
            assert!(
                matches!(work.task_context().reserve_working_memory(ceiling),
                Err(hawdb_core::RuntimeMemoryError::ReservationExceeded { available_bytes, .. }) if available_bytes == ceiling)
            );
            drop(work);
            drop(permit);
            assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        }
    }
    fixture.remove();
}

#[test]
fn controlled_snapshot_live_projection_denies_before_copy_and_releases_scratch() {
    use crate::background::{
        CheckpointDecodeContext, CheckpointOperationError, CheckpointWorkContext,
        CheckpointWorkError,
    };
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeWorkRequest,
    };
    let fixture = SnapshotFixture::new("controlled-wide-live");
    let payload = "v".repeat(128 * 1024);
    let view = Arc::new(
        fixture
            .view
            .advance(
                16,
                Some(capture(vec![change(2, Some(&payload))])),
                Default::default(),
            )
            .unwrap(),
    );
    let reader = RelationalRowPageSnapshotReader::new(
        view,
        Arc::clone(&fixture.overflow_root),
        None,
        Arc::new(SegmentCache::new(64 * 1024)),
        StoreId(919),
    )
    .unwrap();
    let target = key(2);
    let mut ordinary_budget = RelationalHydrationBudget::default();
    let ordinary = reader
        .point_projected(
            "documents",
            &target,
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut ordinary_budget,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    for (ceiling, succeeds) in [(4096, false), (16 * 1024 * 1024, true)] {
        let governor = RuntimeGovernor::detect(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(ceiling),
                ..RuntimeGovernorConfig::shared_host()
            },
            IoConcurrencyBudget::new(2, 1),
        );
        governor.pin_resources();
        let permit = governor
            .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
            .unwrap();
        let work =
            CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
        let mut budget = RelationalHydrationBudget::default();
        let initial = budget;
        let observation = crate::test_allocator::AllocationObservation::start();
        let result = work.classify(|scoped| {
            let context = CheckpointDecodeContext {
                work: scoped.clone(),
                memory: Default::default(),
            };
            let output = reader.point_projected_with_hydration_mode(ProjectedPointReadRequest {
                table: "documents",
                primary_key: &target,
                requested_fields: &[1],
                limits: RelationalRowPageSnapshotReadLimits::default(),
                hydration: &mut budget,
                task: scoped.task_context(),
                hydration_fields: Some(&[1]),
                allocations: Some(&context),
                cache_use: super::super::demand::ReadCacheUse::Serving,
            })?;
            Ok::<_, RelationalRowPageSnapshotReadError>((output, context.memory.into_inner()))
        });
        let wide_allocations = observation.finish();
        if succeeds {
            let ((row, report), memory) = result.unwrap();
            assert_eq!(row, ordinary.0);
            assert_eq!(report.source, RelationalRowPageSnapshotRowSource::Live);
            assert!(
                matches!(work.task_context().reserve_working_memory(ceiling),
                Err(hawdb_core::RuntimeMemoryError::ReservationExceeded { available_bytes, .. })
                    if available_bytes <= ceiling - 128 * 1024 && available_bytes > ceiling - 256 * 1024)
            );
            drop(row);
            drop(memory);
        } else {
            assert!(
                matches!(
                    result,
                    Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(
                        _
                    )))
                ),
                "{result:?}"
            );
            assert_eq!(wide_allocations, 0);
        }
        assert_eq!(budget, initial);
        assert!(!reader.is_poisoned());
        assert!(
            matches!(work.task_context().reserve_working_memory(ceiling),
            Err(hawdb_core::RuntimeMemoryError::ReservationExceeded { available_bytes, .. }) if available_bytes == ceiling)
        );
        drop(work);
        drop(permit);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }
    drop(reader);
    fixture.remove();
}

/// Live admission charges the pinned recovery delta with the live overlay:
/// the next checkpoint captures both, so a commit is admitted only while
/// they fit one envelope together (#2065). Before, the overlay alone was
/// charged and the delta plus a full overlay could exceed every capture.
#[test]
fn live_admission_charges_the_recovery_delta_with_the_overlay() {
    const DELTA_BYTES: usize = 1_000;
    let fixture = SnapshotFixture::new("live-admission-recovery-delta");
    // Epoch 15: three recorded delta versions under four live entries.
    let view = (*fixture.view).clone();
    assert_eq!(
        (view.recovery_delta_entries(), view.live_entry_count()),
        (3, 4)
    );
    let commit = || Some(capture(vec![change(7, Some("seven-live"))]));
    let limits = |max_entries: usize, max_bytes: usize| RelationalRowChangeCaptureLimits {
        max_entries: NonZeroUsize::new(max_entries).unwrap(),
        max_bytes: NonZeroUsize::new(max_bytes).unwrap(),
    };
    let generous = limits(32, 64 * 1024);
    let next = view.advance(16, commit(), generous).unwrap();
    let live_bytes = next.live_resident_bytes();
    let commit_bytes = live_bytes - view.live_resident_bytes();
    let charged = view.clone().with_recovery_delta_resident_bytes(DELTA_BYTES);
    // The delta's bytes count: one byte short of the overlay, the commit and
    // the delta together refuses with a shortfall a drain can clear.
    let error = charged
        .advance(16, commit(), limits(32, live_bytes + DELTA_BYTES - 1))
        .unwrap_err();
    let crate::relational::RelationalRowPageLiveError::Headroom(shortfall) = error else {
        panic!("expected a headroom shortfall: {error:?}");
    };
    assert_eq!(
        (shortfall.retained_entries, shortfall.retained_bytes),
        (4 + 3, view.live_resident_bytes() + DELTA_BYTES)
    );
    assert_eq!(
        (shortfall.commit_entries, shortfall.commit_bytes),
        (1, commit_bytes)
    );
    charged
        .advance(16, commit(), limits(32, live_bytes + DELTA_BYTES))
        .unwrap();
    // So do its recorded versions.
    assert!(matches!(
        charged.advance(16, commit(), limits(4 + 3, 64 * 1024)),
        Err(crate::relational::RelationalRowPageLiveError::Headroom(_))
    ));
    charged
        .advance(16, commit(), limits(4 + 3 + 1, 64 * 1024))
        .unwrap();
    // A commit without row changes adds no debt, even beside a delta that
    // alone exceeds the envelope.
    let over = view.clone().with_recovery_delta_resident_bytes(1 << 40);
    over.advance(16, None, generous).unwrap();
    over.advance(16, Some(capture(Vec::new())), generous)
        .unwrap();
    assert!(over.advance(16, commit(), generous).is_err());
    // Without a recovery delta, only the overlay is charged.
    let base = RelationalRowPageReadView::from_base(view.pinned_base());
    base.advance(11, commit(), limits(1, commit_bytes + 64))
        .unwrap();
    fixture.remove();
}

#[test]
fn multi_point_reads_dedup_unsorted_keys_before_row_limit() {
    let fixture = SnapshotFixture::new("multi-point-dedup-limit");
    let mut hydration = RelationalHydrationBudget::default();
    let mut limits = RelationalRowPageSnapshotReadLimits::default();
    limits.demand.max_rows = NonZeroUsize::new(3).unwrap();

    // Six raw inputs collapse to three unique keys in ascending order.
    let (rows, _report) = fixture
        .reader
        .points_projected_fields(
            "documents",
            &[key(2), key(0), key(2), key(0), key(1), key(1)],
            RelationalRowPageProjectedFields {
                requested_fields: &[1],
                hydration_fields: &[1],
            },
            limits,
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .expect("three unique keys fit max_rows=3");
    let got_keys: Vec<_> = rows.keys().cloned().collect();
    assert_eq!(got_keys, vec![key(0), key(1), key(2)]);

    // Four unique keys exceed max_rows=3.
    let err = fixture
        .reader
        .points_projected_fields(
            "documents",
            &[key(3), key(1), key(2), key(0), key(1)],
            RelationalRowPageProjectedFields {
                requested_fields: &[1],
                hydration_fields: &[1],
            },
            limits,
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        RelationalRowPageSnapshotReadError::Admission(message)
            if message.contains("needs 4 keys, exceeding row limit 3")
    ));
    fixture.remove();
}

#[test]
fn multi_point_reads_skip_cloning_missing_base_keys_and_deleted_overlays() {
    let fixture = SnapshotFixture::new("multi-point-borrowed-keys");
    let task = RuntimeTaskContext::default();
    let limits = RelationalRowPageSnapshotReadLimits::default();
    let fields = RelationalRowPageProjectedFields {
        requested_fields: &[1],
        hydration_fields: &[1],
    };

    // Mixed batch: hit (0), recovery (1), live (2, 4, 6), deleted (3, 5),
    // duplicate (0, 3), and missing base key (999).
    let mut mixed_hydration = RelationalHydrationBudget::default();
    let (rows, report) = fixture
        .reader
        .points_projected_fields(
            "documents",
            &[
                key(999),
                key(3),
                key(0),
                key(5),
                key(3),
                key(0),
                key(1),
                key(2),
                key(4),
                key(6),
            ],
            fields,
            limits,
            &mut mixed_hydration,
            &task,
        )
        .expect("mixed multi-point read");
    assert_eq!(
        rows.keys().cloned().collect::<Vec<_>>(),
        vec![key(0), key(1), key(2), key(4), key(6)]
    );
    assert_eq!(report.overlay_entries, 6);
    assert_eq!(report.demand.rows_emitted, 5);
    assert!(report.unbound_overlay_keys.contains(&key(2)));
    assert!(!report.unbound_overlay_keys.contains(&key(0)));

    // A missing 40 KiB base key (below the 64 KiB delta-lookup limit) must not
    // trigger RelationalKey::clone() in snapshot.rs or demand.rs: total bytes
    // allocated beyond overlay lookup + ordered-key encoding must stay tiny.
    let key_len = 40 * 1024;
    let missing_key = RelationalKey(vec![RelationalValue::Text("m".repeat(key_len))]);
    let overlay_obs = crate::test_allocator::AllocationObservation::start_all();
    let (overlay, _, _, _) = fixture
        .reader
        .view
        .overlay_value_accounted("documents", &missing_key)
        .expect("overlay lookup");
    let overlay_bytes = overlay_obs.finish_stats().allocated_bytes;
    assert!(overlay.is_none());

    let encode_obs = crate::test_allocator::AllocationObservation::start_all();
    let encoded = crate::relational::ordered_key::encode_ordered_relational_key(&missing_key)
        .expect("encode missing key");
    let encode_bytes = encode_obs.finish_stats().allocated_bytes;
    assert!(!encoded.is_empty());

    let mut miss_hydration = RelationalHydrationBudget::default();
    let observation = crate::test_allocator::AllocationObservation::start_all();
    let (miss_rows, miss_report) = fixture
        .reader
        .points_projected_fields(
            "documents",
            &[missing_key],
            fields,
            limits,
            &mut miss_hydration,
            &task,
        )
        .expect("missing 40 KiB key read");
    let miss_stats = observation.finish_stats();
    assert!(miss_rows.is_empty());
    assert_eq!(miss_report.overlay_entries, 0);
    let extra_bytes = miss_stats
        .allocated_bytes
        .saturating_sub(overlay_bytes.saturating_add(encode_bytes));
    assert!(
        extra_bytes < key_len,
        "missing base key allocated {extra_bytes} extra bytes beyond overlay ({overlay_bytes}) + encode ({encode_bytes}); total={}",
        miss_stats.allocated_bytes
    );
    fixture.remove();
}
