// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::file_descriptors::ProjectFileDescriptors;
use crate::relational::{
    RelationalColumnSchema, RelationalOverflowConfig, RelationalOverflowExtentInput,
    RelationalOverflowPublicationConfig, RelationalOverflowPublisher, RelationalRowPageEntry,
    RelationalRowPageId, RelationalRowPageProjectedFields, RelationalRowPagePublicationConfig,
    RelationalRowPagePublisher, RelationalRowPageTableDelta, RelationalScalarType,
    RelationalTableSchema,
};
use std::num::{NonZeroU32, NonZeroU64};

fn publish_multi_page_fixture(
    name: &str,
    pages: usize,
    rows_per_page: usize,
) -> (
    std::path::PathBuf,
    Arc<RelationalRowPageRootReader>,
    Arc<RelationalOverflowRootReader>,
    RelationalRowPageDemandReader,
    Vec<RelationalOverflowRef>,
) {
    let directory = unique_test_dir(name);
    fs::create_dir_all(&directory).unwrap();

    let overflow_config = RelationalOverflowPublicationConfig::default();
    let mut overflow_inputs = Vec::new();
    let mut overflow_refs = Vec::new();
    let overflow_policy = RelationalOverflowConfig::default();

    for i in 0..pages {
        let payload = format!("overflow-document-body-for-page-{i:04}-{}", "x".repeat(64));
        let input = RelationalOverflowExtentInput::encode(
            RelationalScalarType::Text,
            payload.as_bytes(),
            overflow_policy,
        )
        .expect("encode overflow");
        overflow_refs.push(*input.reference());
        overflow_inputs.push(input);
    }

    RelationalOverflowPublisher::new(overflow_config)
        .publish(&directory, 1, 10, None, overflow_inputs)
        .unwrap();
    let overflow = Arc::new(
        RelationalOverflowRootReader::open_latest(&directory, overflow_config)
            .unwrap()
            .unwrap(),
    );

    let schema = RelationalTableSchema {
        name: "items".to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "body".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "tag".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
        materialized_view: None,
    };
    let schema_digest = crate::relational::index_shadow::relational_schema_digest(&schema).unwrap();

    let mut dirty_pages = Vec::with_capacity(pages);
    for (p, overflow_ref) in overflow_refs.iter().enumerate().take(pages) {
        let mut entries = Vec::with_capacity(rows_per_page);
        // Leave a gap of 100 between pages so inter-page gaps can be tested.
        let base_key = (p as i64) * 100 + 10;
        for r in 0..rows_per_page {
            let k = base_key + (r as i64) * 2;
            entries.push(RelationalRowPageEntry {
                primary_key: RelationalKey(vec![RelationalValue::BigInt(k)]),
                row: RelationalRow::new(vec![
                    RelationalValue::BigInt(k),
                    RelationalValue::Overflow(*overflow_ref),
                    RelationalValue::Text(format!("tag-{p:03}-{r:03}")),
                ]),
            });
        }
        dirty_pages.push(ImmutableRelationalRowPage {
            generation: 1,
            source_commit_epoch: 10,
            page_id: RelationalRowPageId::new(NonZeroU64::new((p + 1) as u64).unwrap()),
            schema_digest,
            column_count: 3,
            rows: entries,
        });
    }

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
                table: "items".to_string(),
                schema: Some(schema),
                schema_digest,
                column_count: NonZeroU32::new(3).unwrap(),
                next_page_id: NonZeroU64::new((pages + 1) as u64).unwrap(),
                dirty_pages,
                deleted_page_ids: Vec::new(),
            }],
            &overflow,
        )
        .unwrap();

    let row_root = Arc::new(
        RelationalRowPageRootReader::open_latest(&directory, row_config)
            .unwrap()
            .unwrap(),
    );
    let cache = Arc::new(SegmentCache::new(4 * 1024 * 1024));
    let reader = RelationalRowPageDemandReader::new(
        Arc::clone(&row_root),
        Arc::clone(&overflow),
        cache,
        StoreId(2200),
    )
    .unwrap();
    (directory, row_root, overflow, reader, overflow_refs)
}

#[test]
fn points_projected_fields_skips_same_page_searches_and_matches_point_reads() {
    let (directory, _row_root, _overflow, reader, _refs) =
        publish_multi_page_fixture("points-gallop", 24, 8);
    let project =
        ProjectFileDescriptors::acquire_with_capacity_limit(&directory, 32, true).unwrap();
    let task = RuntimeTaskContext::default();
    let limits = RelationalRowPageDemandReadLimits::default();

    // Mix below-min, clustered same-page keys, inter-page gaps, duplicates,
    // adjacent pages, distant pages, and past-end keys.
    let mut keys = vec![
        key(1),    // below first page (starts at 10)
        key(10),   // page 0
        key(12),   // page 0
        key(14),   // page 0
        key(16),   // page 0
        key(14),   // duplicate
        key(55),   // gap between page 0 (max 24) and page 1 (min 110)
        key(110),  // page 1
        key(112),  // page 1
        key(118),  // page 1
        key(150),  // gap between page 1 and page 2
        key(210),  // page 2
        key(220),  // page 2
        key(1510), // page 15 (distant jump)
        key(1514), // page 15
        key(2310), // last page (page 23)
        key(2324), // last page (page 23)
        key(9000), // past last page
        key(9999), // past last page
    ];
    // Reverse input order to verify sorting + deduplication still works.
    keys.reverse();

    let mut batch_hydration = RelationalHydrationBudget::default();
    let (batch_rows, batch_report) = reader
        .points_projected_fields(
            "items",
            &keys,
            RelationalRowPageProjectedFields {
                requested_fields: &[0, 1, 2],
                hydration_fields: &[1],
            },
            limits,
            &mut batch_hydration,
            &task,
        )
        .expect("batch points read");

    // Same-page reuse + galloping + past-end early break keeps descriptor_reads
    // strictly below the number of distinct keys queried (18 distinct keys).
    assert!(
        batch_report.descriptor_reads < 18,
        "expected same-page skip/gallop to cut descriptor_reads below 18, got {}",
        batch_report.descriptor_reads
    );

    // Verify 100% exact parity against individual point_projected calls.
    for k in &keys {
        let mut single_hydration = RelationalHydrationBudget::default();
        let (expected, _) = reader
            .point_projected("items", k, &[0, 1, 2], limits, &mut single_hydration, &task)
            .expect("single point read");
        assert_eq!(batch_rows.get(k), expected.as_ref(), "mismatch for {k:?}");
    }

    // Standalone unbound readers must leave zero native FDs open after returning.
    assert_eq!(project.metrics().open, 0);

    // Range scan across all 24 pages also returns all 24 * 8 = 192 rows and leaves 0 FDs open.
    let mut range_hydration = RelationalHydrationBudget::default();
    let mut visited = 0usize;
    let range_report = reader
        .visit_projected_range(
            RelationalRowPageProjectedRange {
                table: "items",
                lower: Bound::Included(&key(10)),
                upper: Bound::Included(&key(2324)),
                requested_fields: &[0, 2],
            },
            limits,
            &mut range_hydration,
            &task,
            |_row| {
                visited += 1;
                true
            },
        )
        .expect("range scan");
    assert_eq!(visited, 24 * 8);
    assert_eq!(range_report.pages_read, 24);
    assert_eq!(project.metrics().open, 0);

    drop(reader);
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn overflow_descriptor_cache_and_extent_reads_preserve_results_and_fd_bounds() {
    let (directory, _row_root, overflow, reader, refs) =
        publish_multi_page_fixture("overflow-cache-fds", 16, 4);
    let project =
        ProjectFileDescriptors::acquire_with_capacity_limit(&directory, 32, true).unwrap();

    // Repeated lookups and hydrations hit the bounded descriptor cache and leave 0 native FDs open.
    for round in 0..3 {
        for (idx, reference) in refs.iter().enumerate() {
            let mut budget = RelationalHydrationBudget::default();
            let value = overflow
                .hydrate(reference, &mut budget, None)
                .expect("hydrate overflow value");
            let RelationalValue::Text(text) = value else {
                panic!("expected text overflow value");
            };
            assert!(
                text.starts_with(&format!("overflow-document-body-for-page-{idx:04}-")),
                "round {round} mismatch for idx {idx}: {text}"
            );
        }
        assert_eq!(project.metrics().open, 0);
    }

    drop(reader);
    drop(overflow);
    fs::remove_dir_all(directory).unwrap();
}
