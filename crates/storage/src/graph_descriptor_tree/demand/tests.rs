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
use crate::graph_descriptor_page::{
    GraphDescriptorPageLimits, ImmutableGraphDescriptorPage, ImmutableGraphDescriptorPageBody,
};
use crate::graph_descriptor_tree::{
    GraphDescriptorTreeBuilder, GraphDescriptorTreePaths, GraphDescriptorTreeWriteOutput,
};
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

mod checkpoint;
mod leaf_scope;

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new(name: &str) -> Self {
        let sequence = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "hawdb-graph-descriptor-demand-{name}-{}-{sequence}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn paths(root: &Path) -> GraphDescriptorTreePaths {
    GraphDescriptorTreePaths::new(
        root.join("adjacency-descriptors-7.pages.hawdb"),
        root.join("adjacency-descriptors-7.root.hawdb"),
    )
}

fn config() -> GraphDescriptorTreeBuildConfig {
    GraphDescriptorTreeBuildConfig {
        page_limits: GraphDescriptorPageLimits {
            max_page_bytes: NonZeroUsize::new(512).unwrap(),
            max_entries: NonZeroUsize::new(4).unwrap(),
            max_key_bytes: NonZeroUsize::new(64).unwrap(),
            max_value_bytes: NonZeroUsize::new(128).unwrap(),
        },
        max_root_bytes: NonZeroUsize::new(4_096).unwrap(),
        max_page_count: NonZeroU64::new(16_384).unwrap(),
        max_page_artifact_bytes: NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        max_intermediate_bytes: NonZeroU64::new(16 * 1024 * 1024).unwrap(),
    }
}

fn limits() -> GraphDescriptorTreeReadLimits {
    GraphDescriptorTreeReadLimits {
        max_pages: NonZeroU64::new(1_024).unwrap(),
        max_page_bytes: NonZeroU64::new(4 * 1024 * 1024).unwrap(),
        max_descriptors: NonZeroU64::new(1_024).unwrap(),
        max_tree_height: NonZeroU32::new(16).unwrap(),
    }
}

fn build(root: &Path) -> GraphDescriptorTreeWriteOutput {
    let mut builder = GraphDescriptorTreeBuilder::create(
        paths(root),
        GraphDescriptorKind::CanonicalAdjacency,
        7,
        19,
        0x534b_4744_4144_4a31,
        config(),
    )
    .unwrap();
    for group in 0u64..10 {
        for item in 0u64..100 {
            let mut key = Vec::with_capacity(16);
            key.extend_from_slice(&group.to_be_bytes());
            key.extend_from_slice(&item.to_be_bytes());
            builder.push(key, item.to_le_bytes().to_vec()).unwrap();
        }
    }
    builder.finish().unwrap().publish().unwrap()
}

fn open_reader(root: &Path, cache_bytes: u64) -> GraphDescriptorTreeDemandReader {
    let root_reader = GraphDescriptorTreeRootReader::open(paths(root), config()).unwrap();
    GraphDescriptorTreeDemandReader::open(
        root_reader,
        config(),
        Arc::new(SegmentCache::new(cache_bytes)),
        StoreId(17),
    )
    .unwrap()
}

fn scan_group(
    reader: &GraphDescriptorTreeDemandReader,
    group: u64,
    read_limits: GraphDescriptorTreeReadLimits,
) -> Result<(Vec<u64>, GraphDescriptorTreeReadReport), GraphDescriptorTreeError> {
    let mut values = Vec::new();
    let (report, control) =
        reader.scan_prefix(&group.to_be_bytes(), read_limits, |_, encoded_value| {
            values.push(u64::from_le_bytes(encoded_value.try_into().map_err(
                |_| corrupt("test descriptor value has an invalid length"),
            )?));
            Ok(GraphDescriptorTreeScanControl::Continue)
        })?;
    assert_eq!(control, GraphDescriptorTreeScanControl::Continue);
    Ok((values, report))
}

fn scan_from(
    reader: &GraphDescriptorTreeDemandReader,
    group: u64,
    item: u64,
    max_descriptors: u64,
) -> Result<(Vec<(u64, u64)>, GraphDescriptorTreeReadReport), GraphDescriptorTreeError> {
    let mut lower_bound = Vec::with_capacity(16);
    lower_bound.extend_from_slice(&group.to_be_bytes());
    lower_bound.extend_from_slice(&item.to_be_bytes());
    let mut values = Vec::new();
    let mut read_limits = limits();
    read_limits.max_descriptors = NonZeroU64::new(max_descriptors).unwrap();
    let (report, _) = reader.scan_from(&lower_bound, read_limits, |key, encoded_value| {
        let key_group = u64::from_be_bytes(key[..8].try_into().unwrap());
        let key_item = u64::from_be_bytes(key[8..].try_into().unwrap());
        let value = u64::from_le_bytes(encoded_value.try_into().unwrap());
        assert_eq!(key_item, value);
        values.push((key_group, key_item));
        Ok(if values.len() as u64 == max_descriptors {
            GraphDescriptorTreeScanControl::Stop
        } else {
            GraphDescriptorTreeScanControl::Continue
        })
    })?;
    Ok((values, report))
}

#[test]
fn reverse_bound_scan_seeks_without_visiting_the_preceding_prefix() {
    let directory = TestDirectory::new("reverse-bound");
    let output = build(directory.path());
    let reader = open_reader(directory.path(), 128 * 1024);
    let oracle = (0u64..10)
        .flat_map(|group| (0u64..100).map(move |item| (group, item)))
        .collect::<Vec<_>>();
    for bound in [
        (0, 0),
        (0, 2),
        (7, 0),
        (7, 37),
        (7, 100),
        (9, 99),
        (u64::MAX, u64::MAX),
    ] {
        let mut key = bound.0.to_be_bytes().to_vec();
        key.extend_from_slice(&bound.1.to_be_bytes());
        let expected = oracle
            .iter()
            .rev()
            .copied()
            .filter(|entry| *entry <= bound)
            .take(3)
            .collect::<Vec<_>>();
        let mut actual = Vec::new();
        let (report, control) = reader
            .scan_through(&key, limits(), |key, value| {
                let group = u64::from_be_bytes(key[..8].try_into().unwrap());
                let item = u64::from_be_bytes(key[8..].try_into().unwrap());
                assert_eq!(item, u64::from_le_bytes(value.try_into().unwrap()));
                actual.push((group, item));
                Ok(if actual.len() == 3 {
                    GraphDescriptorTreeScanControl::Stop
                } else {
                    GraphDescriptorTreeScanControl::Continue
                })
            })
            .unwrap();
        assert_eq!(actual, expected, "{bound:?}");
        assert_eq!(report.descriptors_emitted as usize, expected.len());
        assert_eq!(
            control == GraphDescriptorTreeScanControl::Stop,
            expected.len() == 3
        );
        assert!(
            report.pages_visited <= 3 * (u64::from(output.root.height) + 1),
            "{report:?}"
        );
    }
    let (report, control) = reader
        .scan_through(&[0], limits(), |_, _| {
            panic!("bound precedes the first key")
        })
        .unwrap();
    assert_eq!(report.pages_visited, 0);
    assert_eq!(control, GraphDescriptorTreeScanControl::Continue);
    let mut refused = limits();
    refused.max_descriptors = NonZeroU64::new(1).unwrap();
    let error = reader
        .scan_through(&[255; 16], refused, |_, _| {
            Ok(GraphDescriptorTreeScanControl::Continue)
        })
        .unwrap_err();
    assert!(error.to_string().contains("exceeding limit"));
    assert!(!reader.is_poisoned());
    let error = reader
        .scan_through(&[255; 16], limits(), |_, _| {
            Err(admission("caller refused reverse delivery"))
        })
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("caller refused reverse delivery"));
    assert!(!reader.is_poisoned());
    assert_eq!(scan_from(&reader, 7, 37, 1).unwrap().0, vec![(7, 37)]);
}

#[test]
fn prefix_scan_is_bounded_ordered_and_cacheable() {
    let directory = TestDirectory::new("prefix");
    let output = build(directory.path());
    let reader = open_reader(directory.path(), 128 * 1024);
    let (cold_values, cold) = scan_group(&reader, 7, limits()).unwrap();
    assert_eq!(cold_values, (0..100).collect::<Vec<_>>());
    assert_eq!(cold.descriptors_emitted, 100);
    assert!(cold.pages_visited < output.root.page_count);
    assert!(cold.storage_bytes_read > 0);
    assert!(cold.page_bytes_decoded >= cold.storage_bytes_read);
    assert!(cold.cache_misses > 0);

    let (warm_values, warm) = scan_group(&reader, 7, limits()).unwrap();
    assert_eq!(warm_values, cold_values);
    assert_eq!(warm.storage_bytes_read, 0);
    assert_eq!(warm.page_bytes_decoded, cold.page_bytes_decoded);
    assert_eq!(warm.cache_hits, warm.pages_visited);
    assert!(!reader.is_poisoned());
}

#[test]
fn warm_page_views_reuse_integrity_proof_and_seek_without_full_leaf_walks() {
    let directory = TestDirectory::new("verified-seek");
    let mut page_config = config();
    page_config.page_limits.max_page_bytes = NonZeroUsize::new(64 * 1024).unwrap();
    page_config.page_limits.max_entries = NonZeroUsize::new(1024).unwrap();
    let mut builder = GraphDescriptorTreeBuilder::create(
        paths(directory.path()),
        GraphDescriptorKind::CanonicalAdjacency,
        7,
        19,
        0x534b_4744_4144_4a31,
        page_config,
    )
    .unwrap();
    for item in 0u64..1000 {
        let mut key = 7u64.to_be_bytes().to_vec();
        key.extend_from_slice(&item.to_be_bytes());
        builder.push(key, item.to_le_bytes().to_vec()).unwrap();
    }
    builder.finish().unwrap().publish().unwrap();
    let reader = GraphDescriptorTreeDemandReader::open(
        GraphDescriptorTreeRootReader::open(paths(directory.path()), page_config).unwrap(),
        page_config,
        Arc::new(SegmentCache::new(128 * 1024)),
        StoreId(17),
    )
    .unwrap();
    crate::cache::PAGE_INTEGRITY_CHECKS.set(0);
    let (cold, _) = scan_from(&reader, 7, 999, 1).unwrap();
    assert_eq!(cold, vec![(7, 999)]);
    assert!(crate::cache::PAGE_INTEGRITY_CHECKS.get() > 0);

    crate::cache::PAGE_INTEGRITY_CHECKS.set(0);
    let (warm, report) = scan_from(&reader, 7, 999, 1).unwrap();
    assert_eq!(warm, cold);
    assert_eq!(report.descriptors_emitted, 1);
    assert!(
        report.leaf_entries_examined <= 11,
        "binary search comparisons must also be reported"
    );
    assert_eq!(report.cache_hits, report.pages_visited);
    assert_eq!(report.storage_bytes_read, 0);
    assert_eq!(crate::cache::PAGE_INTEGRITY_CHECKS.get(), 0);
    let cache = reader.cache.snapshot();
    assert_eq!(
        cache.resident_bytes,
        report.page_bytes_decoded + 1000 * 8 + 24
    );
    assert!(cache.resident_bytes <= cache.capacity_bytes);
    assert_eq!(cache.pinned_bytes, 0);

    crate::cache::PAGE_INTEGRITY_CHECKS.set(0);
    let mut upper = 7u64.to_be_bytes().to_vec();
    upper.extend_from_slice(&999u64.to_be_bytes());
    let mut reverse = Vec::new();
    let (report, control) = reader
        .scan_through(&upper, limits(), |_, value| {
            reverse.push(u64::from_le_bytes(value.try_into().unwrap()));
            Ok(GraphDescriptorTreeScanControl::Stop)
        })
        .unwrap();
    assert_eq!(reverse, vec![999]);
    assert_eq!(control, GraphDescriptorTreeScanControl::Stop);
    assert!(report.leaf_entries_examined <= 11);
    assert_eq!(report.storage_bytes_read, 0);
    assert_eq!(crate::cache::PAGE_INTEGRITY_CHECKS.get(), 0);

    reader
        .deep_visit(|_, _| Ok(GraphDescriptorTreeScanControl::Continue))
        .unwrap();
    assert!(crate::cache::PAGE_INTEGRITY_CHECKS.get() > 0);
}

#[test]
fn verified_warm_pages_still_enforce_codec_limits_and_source_binding() {
    let directory = TestDirectory::new("verified-binding");
    build(directory.path());
    let reader = open_reader(directory.path(), 128 * 1024);
    scan_group(&reader, 7, limits()).unwrap();

    let mut bounded = reader.clone();
    bounded.config.page_limits.max_entries = NonZeroUsize::new(1).unwrap();
    assert!(matches!(
        scan_group(&bounded, 7, limits()),
        Err(GraphDescriptorTreeError::Page(
            GraphDescriptorPageError::Admission(_)
        ))
    ));
    assert!(!bounded.is_poisoned());

    let mut bounded_value = reader.clone();
    bounded_value.config.page_limits.max_value_bytes = NonZeroUsize::new(7).unwrap();
    assert!(matches!(
        scan_group(&bounded_value, 7, limits()),
        Err(GraphDescriptorTreeError::Page(
            GraphDescriptorPageError::Admission(_)
        ))
    ));
    assert!(!bounded_value.is_poisoned());

    let mut changed_source = reader.clone();
    Arc::make_mut(&mut changed_source.root).source_commit_epoch += 1;
    let error = scan_group(&changed_source, 7, limits()).unwrap_err();
    assert!(error.to_string().contains("does not match its reference"));
    assert!(changed_source.is_poisoned());
}

#[test]
fn elastic_descriptor_views_retain_uncached_bytes_and_retry_after_refusal() {
    use hawdb_qos::unstable::ElasticMemoryPool;
    use std::num::NonZeroUsize;
    let directory = TestDirectory::new("elastic-view");
    build(directory.path());
    let pool = ElasticMemoryPool::new(
        NonZeroU64::new(256 * 1024).unwrap(),
        NonZeroU64::MIN,
        NonZeroUsize::new(4).unwrap(),
    )
    .unwrap();
    // Every page is larger than this cache, but scratch may use domain space.
    let cache = SegmentCache::new_elastic(&pool, NonZeroU64::MIN, NonZeroU64::MIN, NonZeroU64::MIN)
        .unwrap();
    let root_reader =
        GraphDescriptorTreeRootReader::open(paths(directory.path()), config()).unwrap();
    let reader =
        GraphDescriptorTreeDemandReader::open(root_reader, config(), cache.clone(), StoreId(17))
            .unwrap();
    pool.set_growth_paused(true);
    assert!(scan_group(&reader, 7, limits()).is_err());
    assert!(!reader.is_poisoned());
    pool.set_growth_paused(false);
    let (values, report) = scan_group(&reader, 7, limits()).unwrap();
    assert_eq!(values, (0..100).collect::<Vec<_>>());
    assert_eq!(report.cache_admission_rejections, report.pages_visited);
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert!(pool.snapshot().granted_bytes <= 256 * 1024);
    drop((reader, cache));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn indexed_view_rejection_preserves_uncached_reads_and_full_verification() {
    let directory = TestDirectory::new("view-rejection");
    build(directory.path());
    let reader = open_reader(directory.path(), 1);
    for _ in 0..2 {
        crate::cache::PAGE_INTEGRITY_CHECKS.set(0);
        let (values, report) = scan_group(&reader, 7, limits()).unwrap();
        assert_eq!(values, (0..100).collect::<Vec<_>>());
        assert_eq!(report.cache_admission_rejections, report.pages_visited);
        assert_eq!(report.cache_hits, 0);
        assert!(crate::cache::PAGE_INTEGRITY_CHECKS.get() > 0);
        assert_eq!(reader.cache.snapshot().resident_bytes, 0);
    }
    assert!(!reader.is_poisoned());
}

#[test]
fn lower_bound_scan_seeks_to_the_first_greater_or_equal_descriptor() {
    let directory = TestDirectory::new("lower-bound");
    let output = build(directory.path());
    let reader = open_reader(directory.path(), 128 * 1024);

    let (values, cold) = scan_from(&reader, 4, 37, 3).unwrap();
    assert_eq!(values, vec![(4, 37), (4, 38), (4, 39)]);
    assert_eq!(cold.descriptors_emitted, 3);
    assert!(cold.pages_visited < output.root.page_count);
    assert!(cold.storage_bytes_read > 0);

    let (after_last, _) = scan_from(&reader, 10, 0, 1).unwrap();
    assert!(after_last.is_empty());
    assert!(!reader.is_poisoned());
}

#[test]
fn page_admission_does_not_poison_the_reader() {
    let directory = TestDirectory::new("admission");
    build(directory.path());
    let reader = open_reader(directory.path(), 128 * 1024);
    let mut read_limits = limits();
    read_limits.max_pages = NonZeroU64::new(1).unwrap();
    let error = scan_group(&reader, 3, read_limits)
        .expect_err("one page cannot traverse a multi-level tree");
    assert!(error.to_string().contains("page"));
    assert!(!reader.is_poisoned());
    assert_eq!(scan_group(&reader, 3, limits()).unwrap().0.len(), 100);
}

#[test]
fn warm_cache_cannot_bypass_the_page_byte_budget() {
    let directory = TestDirectory::new("warm-byte-admission");
    build(directory.path());
    let reader = open_reader(directory.path(), 128 * 1024);
    assert_eq!(scan_group(&reader, 3, limits()).unwrap().0.len(), 100);

    let mut read_limits = limits();
    read_limits.max_page_bytes = NonZeroU64::new(1).unwrap();
    let error = scan_group(&reader, 3, read_limits)
        .expect_err("warm pages must remain subject to the decoded-byte budget");
    assert!(error.to_string().contains("page bytes"));
    assert!(!reader.is_poisoned());
}

#[test]
fn page_codec_admission_does_not_poison_the_reader() {
    let directory = TestDirectory::new("page-codec-admission");
    build(directory.path());
    let root_reader =
        GraphDescriptorTreeRootReader::open(paths(directory.path()), config()).unwrap();
    let mut read_config = config();
    read_config.page_limits.max_page_bytes = NonZeroUsize::new(1).unwrap();
    let reader = GraphDescriptorTreeDemandReader::open(
        root_reader,
        read_config,
        Arc::new(SegmentCache::new(128 * 1024)),
        StoreId(17),
    )
    .unwrap();

    let error = scan_group(&reader, 3, limits())
        .expect_err("page format admission must reject the oversized encoded page");
    assert!(matches!(
        error,
        GraphDescriptorTreeError::Page(GraphDescriptorPageError::Admission(_))
    ));
    assert!(!reader.is_poisoned());
}

#[test]
fn deep_scrub_checks_the_complete_tree_without_warming_the_cache() {
    let directory = TestDirectory::new("scrub");
    let output = build(directory.path());
    let reader = open_reader(directory.path(), 128 * 1024);
    let before = reader.cache.snapshot();
    let report = reader
        .deep_visit(|_, _| Ok(GraphDescriptorTreeScanControl::Continue))
        .unwrap();
    let after = reader.cache.snapshot();
    assert_eq!(report.checked_pages, output.root.page_count);
    assert_eq!(report.checked_leaf_pages, output.root.leaf_page_count);
    assert_eq!(report.checked_descriptors, output.root.descriptor_count);
    assert_eq!(report.artifact_bytes_hashed, output.root.page_artifact_len);
    assert_eq!(report.page_bytes_decoded, output.root.page_artifact_len);
    assert_eq!(before, after);
}

#[test]
fn deep_scrub_detects_corruption_outside_a_warm_lookup_path_and_poison_is_sticky() {
    let directory = TestDirectory::new("corrupt");
    let output = build(directory.path());
    let reader = open_reader(directory.path(), 128 * 1024);
    assert_eq!(scan_group(&reader, 0, limits()).unwrap().0.len(), 100);

    let target = find_leaf_for_prefix(
        &paths(directory.path()).page_artifact,
        output.root.root.as_ref().unwrap(),
        output.root.height,
        &9u64.to_be_bytes(),
    );
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(paths(directory.path()).page_artifact)
        .unwrap();
    file.seek(SeekFrom::Start(
        target.offset + target.length.get().saturating_sub(1),
    ))
    .unwrap();
    file.write_all(&[0xff]).unwrap();
    file.sync_all().unwrap();

    assert_eq!(scan_group(&reader, 0, limits()).unwrap().0.len(), 100);
    let error = reader
        .deep_visit(|_, _| Ok(GraphDescriptorTreeScanControl::Continue))
        .expect_err("scrub must reject corruption outside the warm path");
    assert!(error.to_string().contains("checksum mismatch"));
    assert!(reader.is_poisoned());
    let poisoned =
        scan_group(&reader, 0, limits()).expect_err("poisoned descriptor reader must fail closed");
    assert!(poisoned.to_string().contains("poisoned"));
}

fn find_leaf_for_prefix(
    artifact_path: &Path,
    reference: &GraphDescriptorPageRef,
    remaining_height: u32,
    prefix: &[u8],
) -> GraphDescriptorPageRef {
    let mut file = File::open(artifact_path).unwrap();
    file.seek(SeekFrom::Start(reference.offset)).unwrap();
    let mut encoded = vec![0u8; reference.length.get() as usize];
    file.read_exact(&mut encoded).unwrap();
    let page = ImmutableGraphDescriptorPage::decode_bound(
        reference,
        GraphDescriptorKind::CanonicalAdjacency,
        19,
        &encoded,
        config().page_limits,
    )
    .unwrap();
    match page.body {
        ImmutableGraphDescriptorPageBody::Leaf(_) => {
            assert_eq!(remaining_height, 0);
            reference.clone()
        }
        ImmutableGraphDescriptorPageBody::Interior(entries) => {
            assert!(remaining_height > 0);
            let child = entries
                .into_iter()
                .find(|entry| range_can_contain_prefix(&entry.child, prefix))
                .expect("tree contains the requested prefix");
            find_leaf_for_prefix(artifact_path, &child.child, remaining_height - 1, prefix)
        }
    }
}

#[test]
fn nested_resource_and_cancellation_refusals_preserve_the_demand_reader() {
    let directory = TestDirectory::new("refusal-classification");
    build(directory.path());
    let reader = open_reader(directory.path(), 128 * 1024);
    for error in crate::reader_failure::tests::refusals() {
        reader.poison_on_physical_failure::<()>(&Err(GraphDescriptorTreeError::Io(error)));
        assert!(!reader.is_poisoned());
    }
    assert_eq!(scan_group(&reader, 0, limits()).unwrap().0.len(), 100);
    reader.poison_on_physical_failure::<()>(&Err(GraphDescriptorTreeError::Io(
        std::io::Error::from(std::io::ErrorKind::UnexpectedEof),
    )));
    assert!(reader.is_poisoned());
}

#[test]
fn warm_demand_scans_are_zero_alloc_and_promote_past_inline_visited_cap() {
    let dir = TestDirectory::new("zero-alloc-deep");
    build(dir.path());
    let reader = open_reader(dir.path(), 4 * 1024 * 1024);
    let lim = limits();
    let mut pt = Vec::with_capacity(16);
    pt.extend_from_slice(&5u64.to_be_bytes());
    pt.extend_from_slice(&42u64.to_be_bytes());
    // Warm cache for deep point lookup (height 6, 7 pages <= inline cap 8).
    let mut hits = 0usize;
    let _ = reader
        .scan_prefix(&pt, lim, |_, _| {
            hits += 1;
            Ok(GraphDescriptorTreeScanControl::Continue)
        })
        .unwrap();
    assert_eq!(hits, 1);

    let obs = crate::test_allocator::AllocationObservation::start_all();
    for _ in 0..50 {
        let mut inner_hits = 0usize;
        let _ = reader
            .scan_prefix(&pt, lim, |_, value| {
                assert_eq!(value, 42u64.to_le_bytes());
                inner_hits += 1;
                Ok(GraphDescriptorTreeScanControl::Continue)
            })
            .unwrap();
        assert_eq!(inner_hits, 1);
    }
    let stats = obs.finish_stats();
    assert_eq!(
        (stats.allocations, stats.allocated_bytes),
        (0, 0),
        "warm deep point scan must perform zero heap allocations, got {stats:?}"
    );

    // Group scan visiting > INLINE_VISITED_PAGES promotes cleanly and preserves results.
    let (group_rows, _) = scan_group(&reader, 5, lim).unwrap();
    assert_eq!(group_rows.len(), 100);
    for (expected_item, &value) in group_rows.iter().enumerate() {
        assert_eq!(value, expected_item as u64);
    }

    // Inline -> Sparse promotion preserves exact duplicate detection across the boundary.
    let mut visited = VisitedPages::inline();
    let mk_ref = |page_id: u64| GraphDescriptorPageRef {
        artifact_id: 1,
        physical_generation: 1,
        page_id: crate::graph_descriptor_page::GraphDescriptorPageId::new(
            NonZeroU64::new(page_id).unwrap(),
        ),
        offset: 0,
        length: NonZeroU64::new(128).unwrap(),
        content_crc32c: hawdb_integrity::Crc32c::new(0),
        content_sha256: hawdb_integrity::Sha256Digest::from_bytes([0u8; 32]),
        lower_bound: vec![0],
        upper_bound: vec![1],
    };
    for id in 1..=INLINE_VISITED_PAGES as u64 {
        let r = mk_ref(id);
        assert!(visited.insert(&r.as_view()).unwrap());
        assert!(!visited.insert(&r.as_view()).unwrap());
    }
    assert!(matches!(visited, VisitedPages::Inline { .. }));
    let ninth = mk_ref(INLINE_VISITED_PAGES as u64 + 1);
    assert!(visited.insert(&ninth.as_view()).unwrap());
    assert!(matches!(visited, VisitedPages::Sparse(_)));
    assert!(!visited.insert(&mk_ref(1).as_view()).unwrap());
    assert!(!visited.insert(&ninth.as_view()).unwrap());

    // Realistic wide tree (2,000 nodes x 10 edges, max_entries=64): zero alloc when warm.
    let dir2 = TestDirectory::new("zero-alloc-wide");
    let cfg2 = GraphDescriptorTreeBuildConfig {
        page_limits: GraphDescriptorPageLimits {
            max_page_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
            max_entries: NonZeroUsize::new(64).unwrap(),
            max_key_bytes: NonZeroUsize::new(64).unwrap(),
            max_value_bytes: NonZeroUsize::new(128).unwrap(),
        },
        max_root_bytes: NonZeroUsize::new(8_192).unwrap(),
        max_page_count: NonZeroU64::new(16_384).unwrap(),
        max_page_artifact_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
        max_intermediate_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
    };
    let mut b2 = GraphDescriptorTreeBuilder::create(
        paths(dir2.path()),
        GraphDescriptorKind::CanonicalAdjacency,
        7,
        19,
        0x534b_4744_4144_4a31,
        cfg2,
    )
    .unwrap();
    for node in 0u64..200 {
        for edge in 0u64..10 {
            let mut key = Vec::with_capacity(16);
            key.extend_from_slice(&node.to_be_bytes());
            key.extend_from_slice(&edge.to_be_bytes());
            b2.push(key, edge.to_le_bytes().to_vec()).unwrap();
        }
    }
    b2.finish().unwrap().publish().unwrap();
    let r2 = GraphDescriptorTreeDemandReader::open(
        GraphDescriptorTreeRootReader::open(paths(dir2.path()), cfg2).unwrap(),
        cfg2,
        Arc::new(SegmentCache::new(16 * 1024 * 1024)),
        StoreId(17),
    )
    .unwrap();
    for node in 0u64..200 {
        let p = node.to_be_bytes();
        let mut inner_hits = 0usize;
        let _ = r2
            .scan_prefix(&p, lim, |_, _| {
                inner_hits += 1;
                Ok(GraphDescriptorTreeScanControl::Continue)
            })
            .unwrap();
        assert_eq!(inner_hits, 10);
    }
    let obs = crate::test_allocator::AllocationObservation::start_all();
    for node in 0u64..200 {
        let p = node.to_be_bytes();
        let mut inner_hits = 0usize;
        let _ = r2
            .scan_prefix(&p, lim, |_, _| {
                inner_hits += 1;
                Ok(GraphDescriptorTreeScanControl::Continue)
            })
            .unwrap();
        assert_eq!(inner_hits, 10);
    }
    let stats = obs.finish_stats();
    assert_eq!(
        (stats.allocations, stats.allocated_bytes),
        (0, 0),
        "warm wide adjacency scan must perform zero heap allocations, got {stats:?}"
    );
}
