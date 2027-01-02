// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Verifies that FileDiskAnn Float16 queries reuse a single per-query decode
//! scratch across the entire beam walk instead of allocating per batch/row.

use hawdb_core::VectorDistance;
use hawdb_vector_projection::diskann::{
    search_diskann, DiskAnnArtifactIdentity, DiskAnnBuildConfig, DiskAnnIndex, DiskAnnRead,
    DiskAnnSearchOptions, FileDiskAnn,
};
use hawdb_vector_projection::{
    CandidateSet, ProjectionBuildConfig, ProjectionIdentity, ProjectionReadAdmission,
    ProjectionWriter, RaBitQBitWidth,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fs::File;
use std::num::NonZeroUsize;

struct CountingAlloc;

thread_local! {
    static TRACK: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
    static BYTES: Cell<usize> = const { Cell::new(0) };
}

fn record(size: usize) {
    let _ = TRACK.try_with(|t| {
        if t.get() {
            let _ = ALLOCS.try_with(|a| a.set(a.get() + 1));
            let _ = BYTES.try_with(|b| b.set(b.get() + size));
        }
    });
}

// SAFETY: forwards every allocation unchanged to `std::alloc::System` and only
// updates thread-local counters after the allocator call returns.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: caller upholds `GlobalAlloc::alloc` preconditions for `layout`.
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            record(layout.size());
        }
        p
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: caller upholds `GlobalAlloc::alloc_zeroed` preconditions for `layout`.
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            record(layout.size());
        }
        p
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: caller upholds `GlobalAlloc::realloc` preconditions.
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            record(new_size);
        }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: caller upholds `GlobalAlloc::dealloc` preconditions.
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

struct NoAdmission;
impl ProjectionReadAdmission for NoAdmission {
    type Retained = ();
    type Scratch = ();
    type Io = ();
    fn reserve_retained(&self, _bytes: usize) -> hawdb_vector_projection::Result<()> {
        Ok(())
    }
    fn reserve_scratch(&self, _bytes: usize) -> hawdb_vector_projection::Result<()> {
        Ok(())
    }
    fn acquire_io(&self) -> hawdb_vector_projection::Result<()> {
        Ok(())
    }
    fn checkpoint(&self) -> hawdb_vector_projection::Result<()> {
        Ok(())
    }
}

fn measure<T>(f: impl FnOnce() -> T) -> (T, usize, usize) {
    ALLOCS.set(0);
    BYTES.set(0);
    TRACK.set(true);
    let out = f();
    TRACK.set(false);
    (out, ALLOCS.get(), BYTES.get())
}

#[test]
fn f16_diskann_search_reuses_single_decode_scratch_per_query() {
    let count = 256usize;
    let dim = 128usize;
    let entries: Vec<(u64, Vec<f32>)> = (0..count as u64)
        .map(|id| {
            let mut v: Vec<f32> = (0..dim)
                .map(|d| (((id * 41 + d as u64 * 17) % 131) as f32 / 131.0) - 0.5)
                .collect();
            let inv = 1.0 / v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-6);
            for x in &mut v {
                *x *= inv;
            }
            (id, v)
        })
        .collect();
    let query: Vec<f32> = (0..dim).map(|d| ((d as f32) * 0.17).sin()).collect();
    let allow_ids: Vec<u64> = (0..count as u64).filter(|i| i % 2 == 0).collect();
    let allow = CandidateSet {
        ids: &allow_ids,
        exact: true,
    };

    let identity = DiskAnnArtifactIdentity {
        source_digest: [0x11; 32],
        binding_digest: [0x22; 32],
        source_epoch: 1,
        generation: 1,
    };
    let cfg = DiskAnnBuildConfig {
        max_degree: 24,
        build_beam: 48,
        alpha: 1.2,
        max_working_bytes: 64 << 20,
        max_build_threads: NonZeroUsize::new(1).unwrap(),
        ..DiskAnnBuildConfig::default()
    };
    let index =
        DiskAnnIndex::build(dim, VectorDistance::Cosine, entries.clone(), cfg, None).unwrap();

    let dir = std::env::temp_dir().join(format!(
        "hawdb_diskann_f16_alloc_test_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let rq_stage = dir.join("rabitq.stage");
    let rq_cfg = ProjectionBuildConfig::new(dim, ProjectionIdentity::new(1))
        .with_bit_width(RaBitQBitWidth::Four)
        .with_segment_rows(64);
    let mut rq_writer = ProjectionWriter::create_staged(&rq_stage, rq_cfg).unwrap();
    for (id, v) in &entries {
        rq_writer.push(*id, v).unwrap();
    }
    let (rq_path, _) = rq_writer.finish_staged().unwrap();
    let rq_len = std::fs::metadata(&rq_path).unwrap().len();
    let f16_path = dir.join("f16.diskann");
    {
        let mut out = File::create(&f16_path).unwrap();
        let mut rq_file = File::open(&rq_path).unwrap();
        index
            .write_f16_artifact_with_rabitq(&mut out, identity, &mut rq_file, rq_len, None)
            .unwrap();
        out.sync_all().unwrap();
    }
    let f16_file = {
        #[cfg(feature = "storage-io")]
        {
            hawdb_storage::file_io::File::open(&f16_path).unwrap()
        }
        #[cfg(not(feature = "storage-io"))]
        {
            File::open(&f16_path).unwrap()
        }
    };
    let f16_graph = FileDiskAnn::open_admitted_file(f16_file, identity, &NoAdmission).unwrap();

    let opts = DiskAnnSearchOptions {
        beam_width: 48,
        max_visited: 10_000,
        ..DiskAnnSearchOptions::default()
    };

    let (mem_unfilt, mem_unfilt_allocs, mem_unfilt_bytes) =
        measure(|| search_diskann(&index, &query, 10, None, opts).unwrap());
    assert_eq!(mem_unfilt_allocs, 3, "in-memory unfiltered allocs");
    assert!(mem_unfilt.report.distance_comparisons >= 16);

    let (mem_filt, mem_filt_allocs, _) =
        measure(|| search_diskann(&index, &query, 10, Some(allow), opts).unwrap());
    assert!(
        mem_filt_allocs <= 4,
        "in-memory filtered allocs={mem_filt_allocs}"
    );
    assert!(mem_filt.report.distance_comparisons >= 16);

    let (f16_unfilt, f16_unfilt_allocs, f16_unfilt_bytes) =
        measure(|| search_diskann(&f16_graph, &query, 10, None, opts).unwrap());
    assert_eq!(
        f16_unfilt_allocs, 4,
        "f16 unfiltered must allocate only Seen + beam + hits + 4-row float scratch (f16 bytes use stack)"
    );
    assert!(
        f16_unfilt.report.distance_comparisons >= 16,
        "walk must decode many f16 vectors while reusing scratch"
    );
    let expected_scratch_bytes = dim * 4 * std::mem::size_of::<f32>();
    assert_eq!(
        f16_unfilt_bytes,
        mem_unfilt_bytes + expected_scratch_bytes,
        "f16 unfiltered bytes must exceed in-memory only by the reused 4-row float scratch"
    );

    let (f16_filt, f16_filt_allocs, _) =
        measure(|| search_diskann(&f16_graph, &query, 10, Some(allow), opts).unwrap());
    assert!(
        f16_filt_allocs <= 5,
        "f16 filtered allocs={f16_filt_allocs}"
    );
    assert!(f16_filt.report.distance_comparisons >= 16);

    // Direct Float16 distance, 4-way batch, and embedding reads with d <= 256
    // must avoid heap allocations when the output buffer is already sized.
    let prepared = hawdb_core::vector::PreparedVectorQuery::new(&query).unwrap();
    let (single_dist, single_allocs, single_bytes) =
        measure(|| f16_graph.distance(&query, 0, None).unwrap());
    assert_eq!((single_allocs, single_bytes), (0, 0));
    let (batch_dists, batch_allocs, batch_bytes) = measure(|| {
        f16_graph
            .distances_prepared(&prepared, [0, 1, 2, 3], None)
            .unwrap()
    });
    assert_eq!((batch_allocs, batch_bytes), (0, 0));
    assert_eq!(batch_dists[0].to_bits(), single_dist.to_bits());
    for (slot, ord) in [1u32, 2, 3].into_iter().enumerate() {
        let expected = f16_graph.distance(&query, ord, None).unwrap();
        assert_eq!(batch_dists[slot + 1].to_bits(), expected.to_bits());
    }
    let mut empty_byte_scratch = Vec::new();
    let mut embedding_out = Vec::with_capacity(dim);
    let (_, read_allocs, read_bytes) = measure(|| {
        f16_graph
            .read_embedding_by_ordinal_with_scratch(
                0,
                &mut empty_byte_scratch,
                &mut embedding_out,
                None,
            )
            .unwrap();
    });
    assert_eq!((read_allocs, read_bytes), (0, 0));
    assert_eq!(embedding_out.len(), dim);
    assert_eq!(empty_byte_scratch.capacity(), 0);

    drop(f16_graph);
    std::fs::remove_dir_all(&dir).unwrap();
}
