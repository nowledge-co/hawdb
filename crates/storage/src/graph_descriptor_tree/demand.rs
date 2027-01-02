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

//! Demand traversal and exhaustive scrub for one selected descriptor tree.

use super::{
    admission, corrupt, GraphDescriptorTreeBuildConfig, GraphDescriptorTreeError,
    GraphDescriptorTreeRoot, GraphDescriptorTreeRootReader,
};
use crate::cache::{
    ContentDigest, ManifestGeneration, RepresentationKind, SegmentCache, SegmentCacheError,
    SegmentCacheKey, StoreId,
};
use crate::file_io::File;
use crate::graph_descriptor_page::{
    encode_verified_view, GraphDescriptorKind, GraphDescriptorPageError, GraphDescriptorPageRef,
    GraphDescriptorPageRefView, GraphDescriptorPageView,
};
use hawdb_integrity::IntegrityHasher;
use std::collections::BTreeSet;
use std::fmt::{self, Debug, Formatter};
use std::io::{Read, Seek, SeekFrom};
use std::num::{NonZeroU32, NonZeroU64};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

mod checkpoint;
mod leaf_scope;
#[cfg(any(test, feature = "test-support"))]
pub use leaf_scope::descriptor_retained_leaf_hits_for_test;
pub use leaf_scope::DescriptorLeafScope;
use leaf_scope::RetainedLeaf;

// Borrow the callback at the traversal boundary so all callers share the
// recursive page walker, including retained-leaf scans and exhaustive scrubs.
type ScanConsumer<'a> = dyn FnMut(&[u8], &[u8]) -> Result<GraphDescriptorTreeScanControl, GraphDescriptorTreeError>
    + 'a;

const DEFAULT_MAX_READ_PAGES: u64 = 4_096;
const DEFAULT_MAX_READ_BYTES: u64 = 64 * 1024 * 1024;
const DEFAULT_MAX_READ_DESCRIPTORS: u64 = 1_048_576;
const DEFAULT_MAX_TREE_HEIGHT: u32 = 32;
const SCRUB_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GraphDescriptorTreeReadLimits {
    pub(crate) max_pages: NonZeroU64,
    pub(crate) max_page_bytes: NonZeroU64,
    pub(crate) max_descriptors: NonZeroU64,
    pub(crate) max_tree_height: NonZeroU32,
}

impl Default for GraphDescriptorTreeReadLimits {
    fn default() -> Self {
        Self {
            max_pages: NonZeroU64::new(DEFAULT_MAX_READ_PAGES)
                .expect("default graph descriptor read page limit is non-zero"),
            max_page_bytes: NonZeroU64::new(DEFAULT_MAX_READ_BYTES)
                .expect("default graph descriptor read byte limit is non-zero"),
            max_descriptors: NonZeroU64::new(DEFAULT_MAX_READ_DESCRIPTORS)
                .expect("default graph descriptor read descriptor limit is non-zero"),
            max_tree_height: NonZeroU32::new(DEFAULT_MAX_TREE_HEIGHT)
                .expect("default graph descriptor tree height limit is non-zero"),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct GraphDescriptorTreeReadReport {
    pub(crate) pages_visited: u64,
    pub(crate) page_bytes_decoded: u64,
    pub(crate) storage_bytes_read: u64,
    pub(crate) leaf_entries_examined: u64,
    pub(crate) descriptors_emitted: u64,
    pub(crate) cache_hits: u64,
    pub(crate) cache_misses: u64,
    pub(crate) cache_admission_rejections: u64,
    pub(crate) maximum_depth: u32,
    /// 1 when a [`DescriptorLeafScope`] answered the scan from a retained
    /// leaf: `pages_visited` then counts that one leaf, which needed neither
    /// a cache lookup nor storage I/O.
    pub(crate) retained_leaf_hits: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct GraphDescriptorTreeScrubReport {
    pub(crate) checked_pages: u64,
    pub(crate) checked_leaf_pages: u64,
    pub(crate) checked_descriptors: u64,
    pub(crate) page_bytes_decoded: u64,
    pub(crate) artifact_bytes_hashed: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GraphDescriptorTreeScanControl {
    Continue,
    Stop,
}

#[derive(Clone)]
pub(crate) struct GraphDescriptorTreeDemandReader {
    root: Arc<GraphDescriptorTreeRoot>,
    page_artifact: PathBuf,
    config: GraphDescriptorTreeBuildConfig,
    cache: Arc<SegmentCache>,
    store_id: StoreId,
    representation: RepresentationKind,
    poisoned: Arc<AtomicBool>,
    checkpoint_reader: Arc<crate::scan::FileSegmentRangeReader>,
}

impl Debug for GraphDescriptorTreeDemandReader {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GraphDescriptorTreeDemandReader")
            .field("root", &self.root)
            .field("page_artifact", &self.page_artifact)
            .field("poisoned", &self.is_poisoned())
            .finish_non_exhaustive()
    }
}

impl GraphDescriptorTreeDemandReader {
    pub(crate) fn open(
        root_reader: GraphDescriptorTreeRootReader,
        config: GraphDescriptorTreeBuildConfig,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
    ) -> Result<Self, GraphDescriptorTreeError> {
        let root = Arc::clone(&root_reader.root);
        let representation = match root.kind {
            GraphDescriptorKind::CanonicalSegment => {
                RepresentationKind::CanonicalSegmentDescriptorPage
            }
            GraphDescriptorKind::CanonicalAdjacency => {
                RepresentationKind::CanonicalAdjacencyDescriptorPage
            }
            GraphDescriptorKind::PropertyProjection => {
                RepresentationKind::PropertyProjectionDescriptorPage
            }
            GraphDescriptorKind::PropertySpill => RepresentationKind::PropertySpillDescriptorPage,
        };
        let mut checkpoint_reader = crate::scan::FileSegmentRangeReader::new();
        checkpoint_reader.register(
            root.page_artifact_id,
            root_reader.paths.page_artifact.clone(),
        );
        Ok(Self {
            root,
            page_artifact: root_reader.paths.page_artifact,
            config,
            cache,
            store_id,
            representation,
            poisoned: Arc::new(AtomicBool::new(false)),
            checkpoint_reader: Arc::new(checkpoint_reader),
        })
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    pub(crate) fn scan_prefix(
        &self,
        prefix: &[u8],
        limits: GraphDescriptorTreeReadLimits,
        mut consumer: impl FnMut(
            &[u8],
            &[u8],
        )
            -> Result<GraphDescriptorTreeScanControl, GraphDescriptorTreeError>,
    ) -> Result<
        (
            GraphDescriptorTreeReadReport,
            GraphDescriptorTreeScanControl,
        ),
        GraphDescriptorTreeError,
    > {
        self.scan_bound(
            GraphDescriptorTreeScanStart::Prefix(prefix),
            limits,
            None,
            &mut consumer,
        )
    }

    /// [`Self::scan_prefix`] that, inside a [`DescriptorLeafScope`], answers
    /// a prefix lying strictly inside a leaf retained by an earlier scan from
    /// that leaf, and retains the leaf this scan reaches. Results, order,
    /// limits and failure handling equal [`Self::scan_prefix`]; only the read
    /// report differs on a retained hit (one page, no cache lookup).
    #[cfg(test)]
    pub(crate) fn scan_prefix_retained(
        &self,
        prefix: &[u8],
        limits: GraphDescriptorTreeReadLimits,
        mut consumer: impl FnMut(
            &[u8],
            &[u8],
        )
            -> Result<GraphDescriptorTreeScanControl, GraphDescriptorTreeError>,
    ) -> Result<
        (
            GraphDescriptorTreeReadReport,
            GraphDescriptorTreeScanControl,
        ),
        GraphDescriptorTreeError,
    > {
        self.scan_bound(
            GraphDescriptorTreeScanStart::Prefix(prefix),
            limits,
            Some(prefix),
            &mut consumer,
        )
    }

    pub(crate) fn scan_from(
        &self,
        lower_bound: &[u8],
        limits: GraphDescriptorTreeReadLimits,
        mut consumer: impl FnMut(
            &[u8],
            &[u8],
        )
            -> Result<GraphDescriptorTreeScanControl, GraphDescriptorTreeError>,
    ) -> Result<
        (
            GraphDescriptorTreeReadReport,
            GraphDescriptorTreeScanControl,
        ),
        GraphDescriptorTreeError,
    > {
        self.scan_bound(
            GraphDescriptorTreeScanStart::LowerBound(lower_bound),
            limits,
            None,
            &mut consumer,
        )
    }

    /// [`Self::scan_from`] that, inside a [`DescriptorLeafScope`], reuses a
    /// verified retained leaf whenever `[lower_bound, upper_bound]` (plus the
    /// first stopping key `> upper_bound`, or the entire single-leaf tree)
    /// lies inside that leaf. Callers must return [`GraphDescriptorTreeScanControl::Stop`]
    /// on or before the first key strictly greater than `upper_bound`.
    pub(crate) fn scan_from_retained(
        &self,
        lower_bound: &[u8],
        upper_bound: &[u8],
        limits: GraphDescriptorTreeReadLimits,
        mut consumer: impl FnMut(
            &[u8],
            &[u8],
        )
            -> Result<GraphDescriptorTreeScanControl, GraphDescriptorTreeError>,
    ) -> Result<
        (
            GraphDescriptorTreeReadReport,
            GraphDescriptorTreeScanControl,
        ),
        GraphDescriptorTreeError,
    > {
        self.scan_bound(
            GraphDescriptorTreeScanStart::LowerBound(lower_bound),
            limits,
            Some(upper_bound),
            &mut consumer,
        )
    }

    /// Stream keys at or below the inclusive bound in descending order.
    pub(crate) fn scan_through(
        &self,
        upper_bound: &[u8],
        limits: GraphDescriptorTreeReadLimits,
        mut consumer: impl FnMut(
            &[u8],
            &[u8],
        )
            -> Result<GraphDescriptorTreeScanControl, GraphDescriptorTreeError>,
    ) -> Result<
        (
            GraphDescriptorTreeReadReport,
            GraphDescriptorTreeScanControl,
        ),
        GraphDescriptorTreeError,
    > {
        self.scan_bound(
            GraphDescriptorTreeScanStart::UpperBound(upper_bound),
            limits,
            None,
            &mut consumer,
        )
    }

    fn scan_bound(
        &self,
        start: GraphDescriptorTreeScanStart<'_>,
        limits: GraphDescriptorTreeReadLimits,
        retain_upper: Option<&[u8]>,
        consumer: &mut ScanConsumer<'_>,
    ) -> Result<
        (
            GraphDescriptorTreeReadReport,
            GraphDescriptorTreeScanControl,
        ),
        GraphDescriptorTreeError,
    > {
        self.ensure_healthy()?;
        let bound = match start {
            GraphDescriptorTreeScanStart::All => None,
            GraphDescriptorTreeScanStart::Prefix(key) => Some((key, "prefix")),
            GraphDescriptorTreeScanStart::LowerBound(key) => Some((key, "lower bound")),
            GraphDescriptorTreeScanStart::UpperBound(key) => Some((key, "upper bound")),
        };
        if let Some((key, description)) = bound
            && (key.is_empty() || key.len() > self.config.page_limits.max_key_bytes.get())
        {
            return Err(admission(format!(
                "graph descriptor {description} contains {} bytes, outside admitted range 1..={}",
                key.len(),
                self.config.page_limits.max_key_bytes
            )));
        }
        if self.root.height > limits.max_tree_height.get() {
            return Err(admission(format!(
                "graph descriptor tree height {} exceeds read limit {}",
                self.root.height, limits.max_tree_height
            )));
        }
        let mut state = TraversalState::new(limits, self.root.page_count, false)?;
        let retain_active = retain_upper.is_some() && leaf_scope::is_open();
        let retained = if retain_active {
            match (start, retain_upper) {
                (GraphDescriptorTreeScanStart::Prefix(prefix), Some(_)) => {
                    leaf_scope::retained_leaf(&self.root, self.config.page_limits, prefix)
                }
                (GraphDescriptorTreeScanStart::LowerBound(lower), Some(upper)) => {
                    leaf_scope::retained_leaf_for_range(
                        &self.root,
                        self.config.page_limits,
                        lower,
                        upper,
                    )
                }
                _ => None,
            }
        } else {
            None
        };
        let result = match (&retained, &self.root.root) {
            (Some(leaf), _) => self.scan_retained_leaf(leaf, start, &mut state, consumer),
            (None, Some(root)) if start.range_may_match(root) => {
                state.capture_leaf = retain_active;
                self.scan_page(
                    root.as_view(),
                    self.root.height,
                    start,
                    true,
                    &mut state,
                    consumer,
                )
            }
            (None, Some(_) | None) => Ok(GraphDescriptorTreeScanControl::Continue),
        };
        self.poison_on_physical_failure(&result);
        if result.is_ok()
            && let Some(leaf) = state.captured_leaf.take()
        {
            leaf_scope::retain_leaf(
                &self.root,
                self.config.page_limits,
                leaf,
                self.cache.capacity_bytes(),
            );
        }
        result.map(|control| (state.report, control))
    }

    pub(crate) fn deep_visit(
        &self,
        mut consumer: impl FnMut(
            &[u8],
            &[u8],
        )
            -> Result<GraphDescriptorTreeScanControl, GraphDescriptorTreeError>,
    ) -> Result<GraphDescriptorTreeScrubReport, GraphDescriptorTreeError> {
        self.ensure_healthy()?;
        let result = self.deep_visit_inner(&mut consumer);
        self.poison_on_physical_failure(&result);
        result
    }

    fn deep_visit_inner(
        &self,
        consumer: &mut ScanConsumer<'_>,
    ) -> Result<GraphDescriptorTreeScrubReport, GraphDescriptorTreeError> {
        let artifact_bytes_hashed = self.verify_whole_artifact()?;
        let limits = GraphDescriptorTreeReadLimits {
            max_pages: self.config.max_page_count,
            max_page_bytes: self.config.max_page_artifact_bytes,
            max_descriptors: NonZeroU64::new(u64::MAX)
                .expect("maximum scrub descriptor limit is non-zero"),
            max_tree_height: NonZeroU32::new(self.root.height.max(1))
                .expect("scrub height limit is non-zero"),
        };
        let mut state = TraversalState::new(limits, self.root.page_count, true)?;
        state.verify_global_key_order = true;
        let control = match &self.root.root {
            Some(root) => self.scan_page(
                root.as_view(),
                self.root.height,
                GraphDescriptorTreeScanStart::All,
                false,
                &mut state,
                consumer,
            ),
            None => Ok(GraphDescriptorTreeScanControl::Continue),
        }?;
        if control != GraphDescriptorTreeScanControl::Continue
            || state.report.pages_visited != self.root.page_count
            || state.leaf_pages != self.root.leaf_page_count
            || state.report.leaf_entries_examined != self.root.descriptor_count
            || state.report.storage_bytes_read != self.root.page_artifact_len
        {
            return Err(corrupt(format!(
                "graph descriptor scrub counts pages/leaf/descriptors/bytes {}/{}/{}/{} do not match root {}/{}/{}/{}",
                state.report.pages_visited,
                state.leaf_pages,
                state.report.leaf_entries_examined,
                state.report.storage_bytes_read,
                self.root.page_count,
                self.root.leaf_page_count,
                self.root.descriptor_count,
                self.root.page_artifact_len
            )));
        }
        Ok(GraphDescriptorTreeScrubReport {
            checked_pages: state.report.pages_visited,
            checked_leaf_pages: state.leaf_pages,
            checked_descriptors: state.report.leaf_entries_examined,
            page_bytes_decoded: state.report.page_bytes_decoded,
            artifact_bytes_hashed,
        })
    }

    fn verify_whole_artifact(&self) -> Result<u64, GraphDescriptorTreeError> {
        let mut file = File::open(&self.page_artifact)?;
        let actual_len = file.metadata()?.len();
        if actual_len != self.root.page_artifact_len {
            return Err(corrupt(format!(
                "graph descriptor artifact length mismatch during scrub: expected {}, got {actual_len}",
                self.root.page_artifact_len
            )));
        }
        let mut hasher = IntegrityHasher::new();
        let mut buffer = vec![0u8; SCRUB_BUFFER_BYTES];
        let mut total = 0u64;
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
            total = total
                .checked_add(read as u64)
                .ok_or_else(|| corrupt("graph descriptor scrub byte count overflow"))?;
        }
        let digest = hasher.finish();
        if digest.crc32c != self.root.page_artifact_crc32c
            || digest.sha256 != self.root.page_artifact_sha256
        {
            return Err(corrupt(
                "graph descriptor page artifact checksum mismatch during scrub",
            ));
        }
        Ok(total)
    }

    fn scan_page(
        &self,
        reference: GraphDescriptorPageRefView<'_>,
        remaining_height: u32,
        start: GraphDescriptorTreeScanStart<'_>,
        use_cache: bool,
        state: &mut TraversalState,
        consumer: &mut ScanConsumer<'_>,
    ) -> Result<GraphDescriptorTreeScanControl, GraphDescriptorTreeError> {
        state.admit_page(&reference)?;
        let page = self.read_page(&reference, use_cache, &mut state.report)?;
        state.report.maximum_depth = state
            .report
            .maximum_depth
            .max(self.root.height.saturating_sub(remaining_height));
        self.scan_loaded_page(
            (&reference, &page),
            remaining_height,
            start,
            use_cache,
            state,
            consumer,
        )
    }

    /// A retained leaf was reached by a complete verified read of this root
    /// under the same codec limits; it stands in for the root traversal and
    /// still counts against the page and page-byte limits.
    fn scan_retained_leaf(
        &self,
        leaf: &RetainedLeaf,
        start: GraphDescriptorTreeScanStart<'_>,
        state: &mut TraversalState,
        consumer: &mut ScanConsumer<'_>,
    ) -> Result<GraphDescriptorTreeScanControl, GraphDescriptorTreeError> {
        let view = leaf.reference.as_view();
        state.admit_page(&view)?;
        state.report.retained_leaf_hits = 1;
        state.report.maximum_depth = state.report.maximum_depth.max(self.root.height);
        self.scan_loaded_page((&view, &leaf.page), 0, start, true, state, consumer)
    }

    /// Scan a page already admitted and read (or retained) for `reference`.
    fn scan_loaded_page(
        &self,
        (reference, page): (&GraphDescriptorPageRefView<'_>, &GraphDescriptorPageView),
        remaining_height: u32,
        start: GraphDescriptorTreeScanStart<'_>,
        use_cache: bool,
        state: &mut TraversalState,
        consumer: &mut ScanConsumer<'_>,
    ) -> Result<GraphDescriptorTreeScanControl, GraphDescriptorTreeError> {
        let (first, last, reverse, comparisons) = match start {
            GraphDescriptorTreeScanStart::All => (0, page.len(), false, 0),
            GraphDescriptorTreeScanStart::Prefix(key)
            | GraphDescriptorTreeScanStart::LowerBound(key) => {
                let (first, comparisons) = page.lower_bound(key)?;
                (first, page.len(), false, comparisons)
            }
            GraphDescriptorTreeScanStart::UpperBound(key) => {
                let (last, comparisons) = page.upper_bound(key)?;
                (0, last, true, comparisons)
            }
        };
        if page.is_leaf() {
            state.report.leaf_entries_examined = state
                .report
                .leaf_entries_examined
                .checked_add(comparisons)
                .ok_or_else(|| corrupt("graph descriptor entry count overflow"))?;
            if remaining_height != 0 {
                return Err(corrupt(
                    "graph descriptor leaf page appears above the declared tree height",
                ));
            }
            state.leaf_pages = state
                .leaf_pages
                .checked_add(1)
                .ok_or_else(|| corrupt("graph descriptor leaf page count overflow"))?;
            if state.capture_leaf {
                // The last verified leaf reached is the likeliest to hold the
                // next ascending prefix.
                state.captured_leaf = Some(RetainedLeaf {
                    reference: Arc::new(reference.to_owned_ref()),
                    page: page.clone(),
                });
            }
            for offset in 0..last - first {
                let index = if reverse {
                    last - 1 - offset
                } else {
                    first + offset
                };
                let (key, value) = page.leaf_entry(index)?;
                state.report.leaf_entries_examined = state
                    .report
                    .leaf_entries_examined
                    .checked_add(1)
                    .ok_or_else(|| corrupt("graph descriptor entry count overflow"))?;
                if state.verify_global_key_order {
                    if state
                        .previous_key
                        .as_ref()
                        .is_some_and(|previous| previous.as_slice() >= key)
                    {
                        return Err(corrupt(
                            "graph descriptor leaf keys are not globally ordered",
                        ));
                    }
                    state.previous_key = Some(key.to_vec());
                }
                if let GraphDescriptorTreeScanStart::Prefix(prefix) = start
                    && !key.starts_with(prefix)
                {
                    break;
                }
                state.report.descriptors_emitted = state
                    .report
                    .descriptors_emitted
                    .checked_add(1)
                    .ok_or_else(|| admission("graph descriptor result count overflow"))?;
                if state.report.descriptors_emitted > state.limits.max_descriptors.get() {
                    return Err(admission(format!(
                        "graph descriptor scan emits {} descriptors, exceeding limit {}",
                        state.report.descriptors_emitted, state.limits.max_descriptors,
                    )));
                }
                if consumer(key, value)? == GraphDescriptorTreeScanControl::Stop {
                    return Ok(GraphDescriptorTreeScanControl::Stop);
                }
            }
        } else {
            if remaining_height == 0 {
                return Err(corrupt(
                    "graph descriptor interior page appears below the declared tree height",
                ));
            }
            for offset in 0..last - first {
                let index = if reverse {
                    last - 1 - offset
                } else {
                    first + offset
                };
                let child = page.child_view(index, self.config.page_limits)?;
                if !start.bounds_may_match(child.lower_bound, child.upper_bound) {
                    // Ordered, disjoint ranges cannot match this prefix later.
                    break;
                }
                if self.scan_page(
                    child,
                    remaining_height - 1,
                    start,
                    use_cache,
                    state,
                    consumer,
                )? == GraphDescriptorTreeScanControl::Stop
                {
                    return Ok(GraphDescriptorTreeScanControl::Stop);
                }
            }
        }
        Ok(GraphDescriptorTreeScanControl::Continue)
    }

    fn read_page(
        &self,
        reference: &GraphDescriptorPageRefView<'_>,
        use_cache: bool,
        report: &mut GraphDescriptorTreeReadReport,
    ) -> Result<GraphDescriptorPageView, GraphDescriptorTreeError> {
        self.validate_selected_reference(reference)?;
        let cache_key = SegmentCacheKey {
            store_id: self.store_id,
            manifest_generation: ManifestGeneration(reference.physical_generation),
            segment_id: reference.page_id.get(),
            content_digest: ContentDigest(reference.content_crc32c.as_u64()),
            representation: self.representation,
        };
        let verification_tag = *reference.content_sha256.as_bytes();
        if use_cache && let Some(encoded) = self.cache.get_verified(&cache_key, verification_tag) {
            report.cache_hits = report
                .cache_hits
                .checked_add(1)
                .ok_or_else(|| admission("graph descriptor cache hit accounting overflow"))?;
            return GraphDescriptorPageView::from_verified_cache_validated(
                encoded.into_bytes(),
                reference,
                self.root.kind,
                self.root.source_commit_epoch,
                self.config.page_limits,
            )
            .map_err(GraphDescriptorTreeError::Page);
        }
        if use_cache {
            report.cache_misses = report
                .cache_misses
                .checked_add(1)
                .ok_or_else(|| admission("graph descriptor cache miss accounting overflow"))?;
        }
        let next_storage_bytes = report
            .storage_bytes_read
            .checked_add(reference.length.get())
            .ok_or_else(|| admission("graph descriptor read byte accounting overflow"))?;
        let mut file = File::open(&self.page_artifact)?;
        let actual_len = file.metadata()?.len();
        let end = reference
            .offset
            .checked_add(reference.length.get())
            .ok_or_else(|| corrupt("graph descriptor page range overflow"))?;
        if end > actual_len {
            return Err(corrupt(format!(
                "graph descriptor page range {}/{} exceeds artifact length {actual_len}",
                reference.offset, reference.length
            )));
        }
        file.seek(SeekFrom::Start(reference.offset))?;
        let page_bytes = usize::try_from(reference.length.get())
            .map_err(|_| admission("graph descriptor page length does not fit this platform"))?;
        let input_memory = self
            .cache
            .reserve_read_buffer(page_bytes)
            .map_err(|error| admission(error.to_string()))?;
        let mut encoded = vec![0u8; page_bytes];
        file.read_exact(&mut encoded)?;
        report.storage_bytes_read = next_storage_bytes;
        let (encoded, mut memory) = encode_verified_view(
            &reference.to_owned_ref(),
            self.root.kind,
            self.root.source_commit_epoch,
            encoded,
            self.config.page_limits,
            &self.cache,
        )
        .map_err(GraphDescriptorTreeError::Page)?;
        drop(input_memory);
        let encoded = if use_cache {
            match self.cache.insert_verified_admitted(
                cache_key,
                verification_tag,
                encoded,
                &mut memory,
            ) {
                Ok(lease) => lease.into_bytes(),
                Err(error) => {
                    let (reason, encoded) = error.into_parts();
                    match reason {
                        SegmentCacheError::EntryTooLarge { .. }
                        | SegmentCacheError::PinnedCapacity { .. } => {
                            report.cache_admission_rejections = report
                                .cache_admission_rejections
                                .checked_add(1)
                                .ok_or_else(|| {
                                    admission(
                                        "graph descriptor cache rejection accounting overflow",
                                    )
                                })?;
                            crate::cache::SegmentBytes::from_admitted(encoded, memory.take())
                                .map_err(|error| admission(error.to_string()))?
                        }
                        error => {
                            return Err(corrupt(format!(
                                "graph descriptor cache rejected immutable page identity: {error}"
                            )))
                        }
                    }
                }
            }
        } else {
            crate::cache::SegmentBytes::from_admitted(encoded, memory.take())
                .map_err(|error| admission(error.to_string()))?
        };
        GraphDescriptorPageView::from_verified_cache_validated(
            encoded,
            reference,
            self.root.kind,
            self.root.source_commit_epoch,
            self.config.page_limits,
        )
        .map_err(GraphDescriptorTreeError::Page)
    }

    fn validate_selected_reference(
        &self,
        reference: &GraphDescriptorPageRefView<'_>,
    ) -> Result<(), GraphDescriptorTreeError> {
        reference
            .validate(self.config.page_limits)
            .map_err(GraphDescriptorTreeError::Page)?;
        if reference.artifact_id != self.root.page_artifact_id
            || reference.physical_generation != self.root.generation
        {
            return Err(corrupt(format!(
                "graph descriptor page identity {}/{} is outside selected artifact {}/{}",
                reference.artifact_id,
                reference.physical_generation,
                self.root.page_artifact_id,
                self.root.generation
            )));
        }
        let end = reference
            .offset
            .checked_add(reference.length.get())
            .ok_or_else(|| corrupt("graph descriptor page range overflow"))?;
        if end > self.root.page_artifact_len {
            return Err(corrupt(format!(
                "graph descriptor page range ends at {end}, beyond selected artifact length {}",
                self.root.page_artifact_len
            )));
        }
        Ok(())
    }

    fn ensure_healthy(&self) -> Result<(), GraphDescriptorTreeError> {
        if self.is_poisoned() {
            return Err(corrupt(
                "graph descriptor demand reader is poisoned by an earlier physical failure",
            ));
        }
        Ok(())
    }

    fn poison_on_physical_failure<T>(&self, result: &Result<T, GraphDescriptorTreeError>) {
        if result
            .as_ref()
            .is_err_and(|error| crate::reader_failure::is_admission_or_cancellation(error))
        {
            return;
        }
        if matches!(
            result,
            Err(GraphDescriptorTreeError::Io(_))
                | Err(GraphDescriptorTreeError::Page(
                    GraphDescriptorPageError::Corrupt(_)
                ))
                | Err(GraphDescriptorTreeError::Corrupt(_))
        ) {
            self.poisoned.store(true, Ordering::Release);
        }
    }
}

#[derive(Clone, Copy)]
enum GraphDescriptorTreeScanStart<'a> {
    All,
    Prefix(&'a [u8]),
    LowerBound(&'a [u8]),
    UpperBound(&'a [u8]),
}

impl GraphDescriptorTreeScanStart<'_> {
    fn range_may_match(self, reference: &GraphDescriptorPageRef) -> bool {
        self.bounds_may_match(&reference.lower_bound, &reference.upper_bound)
    }

    fn bounds_may_match(self, lower: &[u8], upper: &[u8]) -> bool {
        match self {
            Self::All => true,
            Self::Prefix(prefix) => {
                upper >= prefix && (lower <= prefix || lower.starts_with(prefix))
            }
            Self::LowerBound(lower_bound) => upper >= lower_bound,
            Self::UpperBound(upper_bound) => lower <= upper_bound,
        }
    }
}

struct TraversalState {
    limits: GraphDescriptorTreeReadLimits,
    report: GraphDescriptorTreeReadReport,
    visited: VisitedPages,
    leaf_pages: u64,
    previous_key: Option<Vec<u8>>,
    verify_global_key_order: bool,
    // Retained-prefix scans inside an open leaf scope keep the last leaf.
    capture_leaf: bool,
    captured_leaf: Option<RetainedLeaf>,
}

impl TraversalState {
    fn new(
        limits: GraphDescriptorTreeReadLimits,
        root_page_count: u64,
        dense_tracking: bool,
    ) -> Result<Self, GraphDescriptorTreeError> {
        Ok(Self {
            limits,
            report: GraphDescriptorTreeReadReport::default(),
            visited: if dense_tracking {
                VisitedPages::dense(root_page_count)?
            } else {
                VisitedPages::inline()
            },
            leaf_pages: 0,
            previous_key: None,
            verify_global_key_order: false,
            capture_leaf: false,
            captured_leaf: None,
        })
    }

    fn admit_page(
        &mut self,
        reference: &GraphDescriptorPageRefView<'_>,
    ) -> Result<(), GraphDescriptorTreeError> {
        if !self.visited.insert(reference)? {
            return Err(corrupt(
                "graph descriptor tree references the same physical page more than once",
            ));
        }
        let pages = self
            .report
            .pages_visited
            .checked_add(1)
            .ok_or_else(|| admission("graph descriptor page accounting overflow"))?;
        if pages > self.limits.max_pages.get() {
            return Err(admission(format!(
                "graph descriptor scan visits {pages} pages, exceeding limit {}",
                self.limits.max_pages
            )));
        }
        let page_bytes = self
            .report
            .page_bytes_decoded
            .checked_add(reference.length.get())
            .ok_or_else(|| admission("graph descriptor page byte accounting overflow"))?;
        if page_bytes > self.limits.max_page_bytes.get() {
            return Err(admission(format!(
                "graph descriptor scan decodes {page_bytes} page bytes, exceeding limit {}",
                self.limits.max_page_bytes
            )));
        }
        self.report.pages_visited = pages;
        self.report.page_bytes_decoded = page_bytes;
        Ok(())
    }
}

const INLINE_VISITED_PAGES: usize = 8;

enum VisitedPages {
    Inline {
        entries: [(u64, u64, u64); INLINE_VISITED_PAGES],
        len: usize,
    },
    Sparse(BTreeSet<(u64, u64, u64)>),
    Dense {
        words: Vec<u64>,
        page_count: u64,
    },
}

impl VisitedPages {
    fn inline() -> Self {
        Self::Inline {
            entries: [(0, 0, 0); INLINE_VISITED_PAGES],
            len: 0,
        }
    }

    fn dense(page_count: u64) -> Result<Self, GraphDescriptorTreeError> {
        let word_count = page_count
            .checked_add(u64::BITS as u64 - 1)
            .map(|bits| bits / u64::BITS as u64)
            .ok_or_else(|| admission("graph descriptor scrub tracker length overflow"))?;
        let word_count = usize::try_from(word_count)
            .map_err(|_| admission("graph descriptor scrub tracker does not fit this platform"))?;
        Ok(Self::Dense {
            words: vec![0; word_count],
            page_count,
        })
    }

    fn insert(
        &mut self,
        reference: &GraphDescriptorPageRefView<'_>,
    ) -> Result<bool, GraphDescriptorTreeError> {
        let key = (
            reference.artifact_id,
            reference.physical_generation,
            reference.page_id.get(),
        );
        match self {
            Self::Inline { entries, len } => {
                if entries[..*len].contains(&key) {
                    return Ok(false);
                }
                if *len < INLINE_VISITED_PAGES {
                    entries[*len] = key;
                    *len += 1;
                    return Ok(true);
                }
                let mut visited = BTreeSet::new();
                for &existing in &entries[..*len] {
                    visited.insert(existing);
                }
                visited.insert(key);
                *self = Self::Sparse(visited);
                Ok(true)
            }
            Self::Sparse(visited) => Ok(visited.insert(key)),
            Self::Dense { words, page_count } => {
                let page_id = reference.page_id.get();
                if page_id > *page_count {
                    return Err(corrupt(format!(
                        "graph descriptor page id {page_id} exceeds root page count {page_count}"
                    )));
                }
                let ordinal = page_id - 1;
                let word = usize::try_from(ordinal / u64::BITS as u64)
                    .map_err(|_| corrupt("graph descriptor page id does not fit scrub tracker"))?;
                let mask = 1u64 << (ordinal % u64::BITS as u64);
                let was_absent = words[word] & mask == 0;
                words[word] |= mask;
                Ok(was_absent)
            }
        }
    }
}

#[cfg(test)]
fn range_can_contain_prefix(reference: &GraphDescriptorPageRef, prefix: &[u8]) -> bool {
    reference.upper_bound.as_slice() >= prefix
        && (reference.lower_bound.as_slice() <= prefix || reference.lower_bound.starts_with(prefix))
}

#[cfg(test)]
mod tests;
