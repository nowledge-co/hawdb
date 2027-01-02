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

//! Serving-cache behavior of chunked row-page directory blocks (#3227).

use super::*;
use crate::background::{CheckpointDecodeContext, CheckpointWorkContext};
use crate::relational::{
    relational_row_page_dir_blocks_file, RelationalRowPageReadView, RelationalRowPageSnapshotReader,
};

const PAGES: u64 = 40;

struct Chunked {
    directory: PathBuf,
    cache: Arc<SegmentCache>,
    root: Arc<RelationalRowPageRootReader>,
    overflow: Arc<RelationalOverflowRootReader>,
    reader: RelationalRowPageDemandReader,
}

impl Chunked {
    /// Forty two-row pages behind a chunked directory, read through a cache of
    /// `capacity` bytes. Keys run from 1 to `PAGES * 2`.
    fn new(label: &str, capacity: u64) -> Self {
        let directory = unique_test_dir(label);
        let overflow_config = RelationalOverflowPublicationConfig::default();
        RelationalOverflowPublisher::new(overflow_config)
            .publish(&directory, 1, 10, None, Vec::new())
            .unwrap();
        let overflow = Arc::new(
            RelationalOverflowRootReader::open_latest(&directory, overflow_config)
                .unwrap()
                .unwrap(),
        );
        let pages = (1..=PAGES)
            .map(|id| {
                let lower = i64::try_from(id).unwrap() * 2 - 1;
                ImmutableRelationalRowPage {
                    generation: 1,
                    source_commit_epoch: 10,
                    page_id: RelationalRowPageId::new(NonZeroU64::new(id).unwrap()),
                    schema_digest: schema_digest(),
                    column_count: 4,
                    rows: (lower..=lower + 1)
                        .map(|value| RelationalRowPageEntry {
                            primary_key: key(value),
                            row: RelationalRow::new(vec![
                                RelationalValue::BigInt(value),
                                RelationalValue::Text("a".into()),
                                RelationalValue::Text("b".into()),
                                RelationalValue::Text(format!("inline-{value}")),
                            ]),
                        })
                        .collect(),
                }
            })
            .collect();
        let mut delta = table_delta(pages);
        delta.next_page_id = NonZeroU64::new(PAGES + 1).unwrap();
        let config = row_publication_config();
        RelationalRowPagePublisher::new(config)
            .with_chunked_directory(true)
            .publish(&directory, 1, 10, None, vec![delta])
            .unwrap();
        let root = Arc::new(
            RelationalRowPageRootReader::open_latest(&directory, config)
                .unwrap()
                .unwrap(),
        );
        let cache = Arc::new(SegmentCache::new(capacity));
        let reader = RelationalRowPageDemandReader::new(
            Arc::clone(&root),
            Arc::clone(&overflow),
            Arc::clone(&cache),
            StoreId(902),
        )
        .unwrap();
        Self {
            directory,
            cache,
            root,
            overflow,
            reader,
        }
    }

    fn read(&self, value: i64) -> Result<bool, RelationalRowPageDemandReadError> {
        self.reader
            .point_projected_unhydrated(
                "documents",
                &key(value),
                &[3],
                RelationalRowPageDemandReadLimits::default(),
                &RuntimeTaskContext::default(),
            )
            .map(|(row, _)| row.is_some())
    }

    /// Returns the number of rows a scan of the whole table visits.
    fn scan(&self) -> u64 {
        let mut rows = 0;
        self.reader
            .visit_projected_range(
                projected_range(Bound::Unbounded, Bound::Unbounded, &[0]),
                RelationalRowPageDemandReadLimits::default(),
                &mut RelationalHydrationBudget::default(),
                &RuntimeTaskContext::default(),
                |_| {
                    rows += 1;
                    true
                },
            )
            .unwrap();
        rows
    }

    /// Damages every directory block on disk, so only a cached block can
    /// still be read.
    fn damage_directory_blocks(&self) {
        let path = self.directory.join(relational_row_page_dir_blocks_file(1));
        let length = fs::metadata(&path).unwrap().len();
        for offset in (0..length).step_by(64) {
            flip_byte(&path, offset);
        }
    }

    fn remove(self) {
        let directory = self.directory.clone();
        drop(self);
        fs::remove_dir_all(directory).unwrap();
    }
}

#[test]
fn warm_point_read_does_not_reread_directory_blocks() {
    let fixture = Chunked::new("dir-block-warm", 1 << 20);
    assert!(fixture.read(1).unwrap());
    fixture.damage_directory_blocks();
    assert!(fixture.read(1).unwrap());
    assert_eq!(fixture.cache.snapshot().pinned_bytes, 0);
    fixture.remove();
}

#[test]
fn damaged_directory_block_is_never_cached() {
    let fixture = Chunked::new("dir-block-corrupt", 1 << 20);
    fixture.damage_directory_blocks();
    assert!(matches!(
        fixture.read(1),
        Err(RelationalRowPageDemandReadError::Corrupt(_))
    ));
    assert_eq!(fixture.cache.snapshot().entry_count, 0);
    fixture.remove();
}

#[test]
fn refused_cache_admission_still_answers_the_read() {
    let fixture = Chunked::new("dir-block-refused", 1);
    assert!(fixture.read(1).unwrap());
    assert!(fixture.read(1).unwrap());
    assert_eq!(fixture.cache.snapshot().entry_count, 0);
    fixture.remove();
}

#[test]
fn directory_blocks_in_use_survive_a_scan_larger_than_the_cache() {
    // Room for the directory and well under half of the forty pages.
    let fixture = Chunked::new("dir-block-scan", 16 * 1024);
    assert!(fixture.read(1).unwrap());
    let mut rows = 0_u64;
    fixture
        .reader
        .visit_projected_range(
            projected_range(Bound::Unbounded, Bound::Unbounded, &[0]),
            RelationalRowPageDemandReadLimits::default(),
            &mut RelationalHydrationBudget::default(),
            &RuntimeTaskContext::default(),
            |_| {
                rows += 1;
                // Point traffic on the first key while the scan runs.
                if rows.is_multiple_of(8) {
                    assert!(fixture.read(1).unwrap());
                }
                true
            },
        )
        .unwrap();
    assert_eq!(rows, PAGES * 2);
    assert!(fixture.cache.snapshot().eviction_count > 0);
    fixture.damage_directory_blocks();
    assert!(fixture.read(1).unwrap());
    fixture.remove();
}

#[test]
fn warm_range_scan_does_not_reread_directory_blocks() {
    let fixture = Chunked::new("dir-block-warm-scan", 1 << 20);
    assert_eq!(fixture.scan(), PAGES * 2);
    fixture.damage_directory_blocks();
    assert_eq!(fixture.scan(), PAGES * 2);
    fixture.remove();
}

#[test]
fn warm_multi_point_read_does_not_reread_directory_blocks() {
    let fixture = Chunked::new("dir-block-warm-multi", 1 << 20);
    let keys = [key(1), key(41), key(79)];
    let read = || {
        fixture
            .reader
            .points_projected_fields(
                "documents",
                &keys,
                RelationalRowPageProjectedFields {
                    requested_fields: &[3],
                    hydration_fields: &[],
                },
                RelationalRowPageDemandReadLimits::default(),
                &mut RelationalHydrationBudget::default(),
                &RuntimeTaskContext::default(),
            )
            .unwrap()
            .0
            .len()
    };
    assert_eq!(read(), keys.len());
    fixture.damage_directory_blocks();
    assert_eq!(read(), keys.len());
    fixture.remove();
}

#[test]
fn warm_partition_absence_proof_does_not_reread_directory_blocks() {
    let fixture = Chunked::new("dir-block-warm-absence", 1 << 20);
    let snapshot = RelationalRowPageSnapshotReader::new(
        Arc::new(RelationalRowPageReadView::from_base(Arc::clone(
            &fixture.root,
        ))),
        Arc::clone(&fixture.overflow),
        None,
        Arc::clone(&fixture.cache),
        StoreId(902),
    )
    .unwrap();
    let prove = || {
        snapshot
            .prove_partition_absent_at_or_after(
                "documents",
                &RelationalKey(Vec::new()),
                &key(1_000),
                RelationalRowPageDemandReadLimits::default(),
                &mut RelationalHydrationBudget::default(),
                &RuntimeTaskContext::default(),
            )
            .unwrap()
            .absent
    };
    assert!(prove());
    fixture.damage_directory_blocks();
    assert!(prove());
    fixture.remove();
}

#[test]
fn only_a_serving_read_publishes_directory_blocks() {
    let fixture = Chunked::new("dir-block-private", 1 << 20);
    for (cache_use, cached) in [
        (ReadCacheUse::Private, false),
        (ReadCacheUse::Serving, true),
    ] {
        let work = CheckpointWorkContext::new(RuntimeTaskContext::default());
        work.classify(|scoped| {
            let allocations = CheckpointDecodeContext {
                work: scoped.clone(),
                memory: Default::default(),
            };
            let (row, _) =
                fixture
                    .reader
                    .point_projected_with_hydration_mode(ProjectedPointReadRequest {
                        table: "documents",
                        primary_key: &key(1),
                        requested_fields: &[3],
                        limits: RelationalRowPageDemandReadLimits::default(),
                        hydration: &mut RelationalHydrationBudget::default(),
                        task: scoped.task_context(),
                        hydration_fields: None,
                        allocations: Some(&allocations),
                        cache_use,
                    })?;
            assert!(row.is_some());
            Ok::<_, RelationalRowPageDemandReadError>(())
        })
        .unwrap();
        // The admitted row page itself stays private, so any entry is a
        // directory block.
        assert_eq!(fixture.cache.snapshot().entry_count > 0, cached);
    }
    fixture.remove();
}
