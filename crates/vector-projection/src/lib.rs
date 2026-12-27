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

//! Rebuildable vector candidate projections. Applications integrate through
//! the embedded `hawdb` facade, not through experimental index primitives.
//!
//! [`diskann`] supplies immutable Vamana graph and file-provider primitives for
//! Filtered DiskANN integration. It does not independently grant source custody,
//! database CRUD/MVCC authority or default-engine readiness. The remaining gates
//! are recorded in `docs/specs/FILTERED_DISKANN_SPEC.md` in the repository.
//!
//! # Experimental APIs
//!
//! The HNSW, delta, and advisor exports are retained for standalone experiments
//! and benchmarks, not used by the embedded serving or maintenance path:
//!
//! - [`HnswIndex`] and [`HnswBuildConfig`] have no persistent generation binding
//!   or candidate-filter support.
//! - [`DeltaBuffer`], [`search_with_delta`], and [`DeltaMergedSearchOutput`] have
//!   no delete/tombstone or checkpoint/recovery contract.
//! - [`IndexAdvisor`], [`IndexPlanner`], [`AutoIndexPolicy`], [`WorkloadSample`],
//!   [`IndexRecommendation`], [`IndexAction`], and [`QueryPath`] express
//!   recommendations or caller-supplied availability, not serving readiness.
//!
//! Their retention decision, prerequisites, verification gates, and removal
//! criteria are tracked in the
//! [vector experiment roadmap](https://github.com/nowledge-co/hawdb/blob/main/docs/VECTOR_EXPERIMENT_ROADMAP.md)
//! for [issue #228](https://github.com/nowledge-co/hawdb/issues/228).
//! This is not approval to wire them into production or auto-apply advice.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

mod advisor;
mod artifact;
#[cfg(feature = "storage-io")]
#[doc(hidden)]
pub mod block_reader;
mod build;
mod codec;
mod delta;
pub mod diskann;
mod error;
pub mod f16;
mod hnsw;
mod kernel;
mod model;
mod rabitq;
mod scan;
mod transform;

pub use advisor::{
    AutoIndexPolicy, IndexAction, IndexAdvisor, IndexPlanner, IndexRecommendation, QueryPath,
    WorkloadSample,
};
#[doc(hidden)]
pub use artifact::ProjectionReadAdmission;
pub use artifact::{EmbeddedRaBitQ, FileProjection, ProjectionWriter, RawQuantizedVector};
pub use build::{source_digest, ProjectionBuilder};
pub use delta::{search_with_delta, DeltaBuffer, DeltaMergedSearchOutput};
pub use error::{ProjectionError, Result};
pub use hnsw::{HnswBuildConfig, HnswIndex};
pub use kernel::{KernelPreference, ScanKernel};
#[doc(hidden)]
pub fn select_scan_kernel(preference: KernelPreference) -> Result<ScanKernel> {
    kernel::select_kernel(preference)
}
pub use model::{
    InMemoryProjection, ProjectionBuildAdmission, ProjectionBuildConfig, ProjectionBuildReport,
    ProjectionIdentity, ProjectionManifest, ProjectionMetric, RaBitQBitWidth, SegmentDescriptor,
    DEFAULT_BUILD_MEMORY_BYTES, DEFAULT_PROJECTION_BIT_WIDTH, DEFAULT_SEGMENT_ROWS,
    DEFAULT_TRANSFORM_SEED, PROJECTION_ALGORITHM, PROJECTION_BIT_WIDTH, PROJECTION_CALIBRATION,
    PROJECTION_FORMAT_VERSION, PROJECTION_PROTOCOL, PROJECTION_QUANTIZER, PROJECTION_TRANSFORM,
};
pub use scan::{
    CandidateSet, PreparedRaBitQQuery, ProjectionHit, ProjectionSearchOptions,
    ProjectionSearchOutput, ProjectionSearchReport,
};

#[cfg(test)]
mod metric_tests;

/// Advises the OS to drop clean page-cache pages mapped by an immutable
/// read-only [`memmap2::Mmap`] (`MADV_DONTNEED` on Unix).
///
/// # Safety premise
///
/// This helper MUST only be called on an immutable, shared read-only file
/// mapping (`memmap2::Mmap` created via `Mmap::map` over a published artifact
/// file). It must NEVER be used on a writable mapping (`MmapMut`) or a private
/// copy-on-write mapping (`MAP_PRIVATE` with dirty pages), where
/// `MADV_DONTNEED` can silently discard uncommitted writes or zero anonymous
/// pages. Requiring `&memmap2::Mmap` enforces read-only immutability at the
/// type level.
pub(crate) fn release_read_only_mapped_pages(mmap: &memmap2::Mmap) {
    #[cfg(unix)]
    if !mmap.is_empty() {
        // SAFETY: `mmap` is an immutable, read-only file mapping
        // (`memmap2::Mmap`, `MAP_SHARED` + `PROT_READ`) backed by a published
        // artifact. Advising `MADV_DONTNEED` unmaps clean resident page-table
        // entries from this process while leaving the underlying file and shared
        // OS page cache intact.
        let _ = unsafe { mmap.unchecked_advise(memmap2::UncheckedAdvice::DontNeed) };
    }
    #[cfg(not(unix))]
    let _ = mmap;
}

/// Advises the OS to disable speculative sequential readahead on an immutable
/// read-only [`memmap2::Mmap`] (`MADV_RANDOM` on Unix). Avoids multi-megabyte
/// readahead faults on devices with large `read_ahead_kb` during lazy open and
/// random graph traversal.
pub(crate) fn advise_random_read_only(mmap: &memmap2::Mmap) {
    #[cfg(unix)]
    if !mmap.is_empty() {
        let _ = mmap.advise(memmap2::Advice::Random);
    }
    #[cfg(not(unix))]
    let _ = mmap;
}
