// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn identity() -> DiskAnnArtifactIdentity {
    DiskAnnArtifactIdentity {
        binding_digest: [17; 32],
        source_digest: [17; 32],
        source_epoch: 19,
        generation: 23,
    }
}

#[derive(Debug)]
struct Memory {
    bytes: usize,
    used: Arc<AtomicUsize>,
}
impl Drop for Memory {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}
struct Admission {
    used: Arc<AtomicUsize>,
    limit: usize,
    checkpoints: AtomicUsize,
    cancel_after: usize,
}
impl Default for Admission {
    fn default() -> Self {
        Self {
            used: Arc::default(),
            limit: 1 << 20,
            checkpoints: AtomicUsize::new(0),
            cancel_after: usize::MAX,
        }
    }
}
impl Admission {
    fn reserve(&self, bytes: usize) -> Result<Memory> {
        let used = self.used.load(Ordering::SeqCst);
        require_memory(used.saturating_add(bytes), self.limit)?;
        self.used.fetch_add(bytes, Ordering::SeqCst);
        Ok(Memory {
            bytes,
            used: self.used.clone(),
        })
    }
}
impl ProjectionReadAdmission for Admission {
    type Retained = Memory;
    type Scratch = Memory;
    type Io = ();
    fn reserve_retained(&self, bytes: usize) -> Result<Memory> {
        self.reserve(bytes)
    }
    fn reserve_scratch(&self, bytes: usize) -> Result<Memory> {
        self.reserve(bytes)
    }
    fn acquire_io(&self) -> Result<()> {
        Ok(())
    }
    fn checkpoint(&self) -> Result<()> {
        if self.checkpoints.fetch_add(1, Ordering::SeqCst) >= self.cancel_after {
            return Err(ProjectionError::Cancelled(
                hawdb_core::RuntimeCancellationReason::Cancelled,
            ));
        }
        Ok(())
    }
}

struct Source(PathBuf);
impl Source {
    fn new(bytes: &[u8]) -> Self {
        let path = std::env::temp_dir().join(format!(
            "hawdb-diskann-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        std::fs::write(&path, bytes).unwrap();
        Self(path)
    }
    fn open(
        &self,
        expected: DiskAnnArtifactIdentity,
        admission: &Admission,
    ) -> Result<FileDiskAnn<Memory>> {
        FileDiskAnn::open_admitted_file(File::open(&self.0).unwrap(), expected, admission)
    }
}
impl Drop for Source {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0).unwrap();
    }
}

fn build(metric: VectorDistance, lsg: bool) -> DiskAnnIndex {
    DiskAnnIndex::build(
        2,
        metric,
        (0..31)
            .map(|id| {
                (
                    id * 13 + 7,
                    vec![((id * 7) % 17) as f32 - 8.0, id as f32 - 15.5],
                )
            })
            .collect(),
        DiskAnnBuildConfig {
            max_degree: 4,
            build_beam: 16,
            lsg: lsg.then_some(LsgBuildConfig::default()),
            ..Default::default()
        },
        None,
    )
    .unwrap()
}

fn encoded() -> Vec<u8> {
    let mut bytes = Vec::new();
    build(VectorDistance::Cosine, true)
        .write_artifact(&mut bytes, identity(), None)
        .unwrap();
    bytes
}

fn resign(bytes: &mut [u8]) {
    let checksum_position = bytes.len() - FOOTER_BYTES;
    let checksum = crc32fast::hash(&bytes[..checksum_position]);
    bytes[checksum_position..checksum_position + 4].copy_from_slice(&checksum.to_le_bytes());
}

#[test]
fn diskann_file_preserves_parameters_links_raw_distances_and_filtered_navigation() {
    for metric in [VectorDistance::Cosine, VectorDistance::Euclidean] {
        for lsg in [false, true] {
            let graph = build(metric, lsg);
            let mut bytes = Vec::new();
            let metadata = graph.write_artifact(&mut bytes, identity(), None).unwrap();
            let source = Source::new(&bytes);
            let admission = Admission::default();
            let file = source.open(identity(), &admission).unwrap();
            assert_eq!(file.metadata(), &metadata);
            #[cfg(feature = "storage-io")]
            {
                let mut checksum = hawdb_integrity::Crc32cHasher::new();
                checksum.update(&bytes);
                assert_eq!(
                    file.artifact_fingerprint(),
                    (bytes.len() as u64, checksum.finish() as u32)
                );
            }
            assert_eq!(
                admission.used.load(Ordering::SeqCst),
                size_of::<FileDiskAnn<Memory>>()
            );
            for ordinal in 0..graph.len() as u32 {
                assert_eq!(file.id(ordinal).unwrap(), graph.id(ordinal).unwrap());
                assert_eq!(
                    file.neighbors(ordinal).unwrap().collect::<Vec<_>>(),
                    graph.neighbors(ordinal).unwrap().collect::<Vec<_>>()
                );
            }
            for eligible in [None, Some(CandidateSet::exact(&[7, 137, 397]))] {
                let options = DiskAnnSearchOptions {
                    beam_width: 31,
                    ..Default::default()
                };
                let memory = search_diskann(&graph, &[1.0, -2.0], 3, eligible, options).unwrap();
                let mapped = search_diskann(&file, &[1.0, -2.0], 3, eligible, options).unwrap();
                assert_eq!(mapped.hits, memory.hits);
                assert_eq!(mapped.report, memory.report);
            }
            drop(file);
            assert_eq!(admission.used.load(Ordering::SeqCst), 0);
        }
    }
}

/// The in-memory graph scores one vertex at a time and the mapped graph four.
#[test]
fn diskann_batched_mapped_scores_match_single_scores_and_reports() {
    const DIMENSION: usize = 35;
    let mut random = 0x5ca1_ab1e_0000_0001u64;
    let mut next = || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        (random % 10_000) as f32 / 5000.0 - 1.0
    };
    // Repeated vectors make ties decide the order.
    let distinct: Vec<Vec<f32>> = (0..250)
        .map(|_| (0..DIMENSION).map(|_| next()).collect())
        .collect();
    let queries: Vec<Vec<f32>> = (0..6)
        .map(|_| (0..DIMENSION).map(|_| next()).collect())
        .collect();
    let every: Vec<u64> = (0..400).collect();
    let most: Vec<u64> = (0..400).filter(|id| id % 5 != 2).collect();
    let mut switched = [0; 2];
    for metric in [VectorDistance::Cosine, VectorDistance::Euclidean] {
        let graph = DiskAnnIndex::build(
            DIMENSION,
            metric,
            (0..400u64)
                .map(|id| (id, distinct[id as usize % 250].clone()))
                .collect(),
            DiskAnnBuildConfig {
                max_degree: 12,
                build_beam: 48,
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let mut bytes = Vec::new();
        graph.write_artifact(&mut bytes, identity(), None).unwrap();
        let source = Source::new(&bytes);
        let admission = Admission::default();
        let mapped = source.open(identity(), &admission).unwrap();
        for query in &queries {
            for filter in [None, Some(&every), Some(&most)] {
                let filter = filter.map(|ids| CandidateSet::exact(ids));
                // Beam 40 stays above the cap; beam 128 is below it.
                for beam_width in [40, 128] {
                    let options = DiskAnnSearchOptions {
                        beam_width,
                        ..Default::default()
                    };
                    let single = search_diskann(&graph, query, 20, filter, options).unwrap();
                    let batched = search_diskann(&mapped, query, 20, filter, options).unwrap();
                    assert_eq!(batched.report, single.report);
                    assert_eq!(batched.hits.len(), single.hits.len());
                    assert!(batched.hits.iter().zip(&single.hits).all(|(left, right)| {
                        left.id == right.id && left.distance.to_bits() == right.distance.to_bits()
                    }));
                    switched[usize::from(single.report.adaptive_exact_scan)] += 1;
                }
            }
        }
    }
    assert!(switched.iter().all(|count| *count > 0), "{switched:?}");
}

#[test]
fn diskann_filtered_seeds_and_non_selective_walk_batch_scores_bit_identically() {
    use std::cell::Cell;

    struct CountingRead<'a, R> {
        inner: &'a FileDiskAnn<R>,
        ones: Cell<usize>,
        fours: Cell<usize>,
    }
    impl<R> DiskAnnRead for CountingRead<'_, R> {
        fn len(&self) -> usize {
            self.inner.len()
        }
        fn dimension(&self) -> usize {
            self.inner.dimension()
        }
        fn max_degree(&self) -> usize {
            self.inner.max_degree()
        }
        fn metric(&self) -> VectorDistance {
            self.inner.metric()
        }
        fn entry_point(&self) -> Option<u32> {
            self.inner.entry_point()
        }
        fn ids_are_sorted(&self) -> bool {
            self.inner.ids_are_sorted()
        }
        fn id(&self, ordinal: u32) -> Result<u64> {
            self.inner.id(ordinal)
        }
        fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
            self.inner.neighbors(ordinal)
        }
        fn distance(
            &self,
            query: &[f32],
            ordinal: u32,
            task: Option<&RuntimeTaskContext>,
        ) -> Result<f64> {
            self.ones.set(self.ones.get() + 1);
            self.inner.distance(query, ordinal, task)
        }
        fn distance_prepared(
            &self,
            query: &hawdb_core::vector::PreparedVectorQuery<'_>,
            ordinal: u32,
            task: Option<&RuntimeTaskContext>,
        ) -> Result<f64> {
            self.ones.set(self.ones.get() + 1);
            self.inner.distance_prepared(query, ordinal, task)
        }
        fn distances_prepared(
            &self,
            query: &hawdb_core::vector::PreparedVectorQuery<'_>,
            ordinals: [u32; 4],
            task: Option<&RuntimeTaskContext>,
        ) -> Result<[f64; 4]> {
            self.fours.set(self.fours.get() + 1);
            self.inner.distances_prepared(query, ordinals, task)
        }
    }

    const COUNT: usize = 2_000;
    const DIMENSION: usize = 16;
    let mut state = 0x1918_5eed_0000_0001u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 40) as f32 / (1u64 << 23) as f32 - 1.0
    };
    let entries: Vec<(u64, Vec<f32>)> = (0..COUNT as u64)
        .map(|id| (id, (0..DIMENSION).map(|_| next()).collect()))
        .collect();
    let query: Vec<f32> = (0..DIMENSION).map(|_| next()).collect();
    let graph = DiskAnnIndex::build(
        DIMENSION,
        VectorDistance::Euclidean,
        entries,
        DiskAnnBuildConfig {
            max_degree: 16,
            build_beam: 48,
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let mut bytes = Vec::new();
    graph.write_artifact(&mut bytes, identity(), None).unwrap();
    let source = Source::new(&bytes);
    let admission = Admission::default();
    let mapped = source.open(identity(), &admission).unwrap();

    // 1. Small allowlist (<= beam): all seeds are scored in 4-way batches.
    let small: Vec<u64> = (0..40).map(|i| i * 37).collect();
    let counting = CountingRead {
        inner: &mapped,
        ones: Cell::new(0),
        fours: Cell::new(0),
    };
    let options = DiskAnnSearchOptions {
        beam_width: 64,
        ..Default::default()
    };
    let single = search_diskann(
        &graph,
        &query,
        10,
        Some(CandidateSet::exact(&small)),
        options,
    )
    .unwrap();
    let batched = search_diskann(
        &counting,
        &query,
        10,
        Some(CandidateSet::exact(&small)),
        options,
    )
    .unwrap();
    assert_eq!(batched.report, single.report);
    assert!(batched
        .hits
        .iter()
        .zip(&single.hits)
        .all(|(l, r)| { l.id == r.id && l.distance.to_bits() == r.distance.to_bits() }));
    assert_eq!(counting.fours.get(), 10);
    assert_eq!(counting.ones.get(), 0);

    // 2. Non-selective filtered walk (99% eligible): restores 4-way batching
    //    during traversal with bit-exact identical report and hits.
    let live99: Vec<u64> = (0..COUNT as u64).filter(|id| id % 100 != 99).collect();
    let counting = CountingRead {
        inner: &mapped,
        ones: Cell::new(0),
        fours: Cell::new(0),
    };
    let options = DiskAnnSearchOptions {
        beam_width: 128,
        ..Default::default()
    };
    let single = search_diskann(
        &graph,
        &query,
        10,
        Some(CandidateSet::exact(&live99)),
        options,
    )
    .unwrap();
    let batched = search_diskann(
        &counting,
        &query,
        10,
        Some(CandidateSet::exact(&live99)),
        options,
    )
    .unwrap();
    assert_eq!(batched.report, single.report);
    assert!(batched
        .hits
        .iter()
        .zip(&single.hits)
        .all(|(l, r)| { l.id == r.id && l.distance.to_bits() == r.distance.to_bits() }));
    assert!(
        counting.fours.get() * 4 > batched.report.distance_comparisons / 2,
        "expected majority of non-selective filtered scores to use 4-way batching: fours={} ones={} total={}",
        counting.fours.get(),
        counting.ones.get(),
        batched.report.distance_comparisons
    );
}

#[test]
fn diskann_mapped_successor_matches_a_fresh_artifact_without_reconstruction() {
    for metric in [VectorDistance::Cosine, VectorDistance::Euclidean] {
        for lsg in [false, true] {
            let graph = build(metric, lsg);
            let mut original = Vec::new();
            graph
                .write_artifact(&mut original, identity(), None)
                .unwrap();
            let source = Source::new(&original);
            let admission = Admission::default();
            let mapped = source.open(identity(), &admission).unwrap();
            let next = DiskAnnArtifactIdentity {
                generation: identity().generation + 1,
                ..identity()
            };
            let mut expected = Vec::new();
            graph.write_artifact(&mut expected, next, None).unwrap();
            let mut actual = Vec::new();
            mapped.write_artifact(&mut actual, next, None).unwrap();
            assert_eq!(actual, expected);
            let held = source.open(identity(), &admission).unwrap();
            assert_eq!(held.metadata().identity, identity());
            let mut input = File::open(&source.0).unwrap();
            assert_eq!(
                FileDiskAnn::inspect_file(&mut input).unwrap(),
                *held.metadata()
            );
            let cancellation = hawdb_core::RuntimeCancellationToken::new();
            cancellation.cancel();
            let task = RuntimeTaskContext::without_deadline(cancellation);
            let mut refused = Vec::new();
            assert!(matches!(
                held.write_artifact(&mut refused, next, Some(&task)),
                Err(ProjectionError::Cancelled(_))
            ));
            assert!(refused.is_empty());
            // The source mapping remains usable after a refused successor.
            let expected =
                search_diskann(&graph, &[1.0, 0.0], 3, None, Default::default()).unwrap();
            let actual = search_diskann(&held, &[1.0, 0.0], 3, None, Default::default()).unwrap();
            assert_eq!(actual.hits, expected.hits);
        }
    }
}

#[test]
fn diskann_file_rejects_truncation_trailing_bytes_and_checksum_damage() {
    let bytes = encoded();
    for length in [
        0,
        7,
        HEADER_BYTES - 1,
        HEADER_BYTES,
        bytes.len() - FOOTER_BYTES,
        bytes.len() - 1,
    ] {
        let source = Source::new(&bytes[..length]);
        assert!(source.open(identity(), &Admission::default()).is_err());
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(Source::new(&trailing)
        .open(identity(), &Admission::default())
        .is_err());
    let mut damaged = bytes;
    damaged[HEADER_BYTES + 24] ^= 1;
    assert!(matches!(
        Source::new(&damaged).open(identity(), &Admission::default()),
        Err(ProjectionError::CorruptArtifact(_))
    ));
}

#[test]
fn diskann_file_validates_semantics_even_with_a_matching_checksum() {
    let original = encoded();
    let stride = RECORD_PREFIX_BYTES + 2 * 4 + 4 * 4;
    for (offset, replacement) in [
        (12, vec![2]),
        (13, vec![1]),
        (16, 1u32.to_le_bytes().to_vec()),
        (24, f64::NAN.to_le_bytes().to_vec()),
        (40, 0.0f64.to_le_bytes().to_vec()),
        (48, u64::MAX.to_le_bytes().to_vec()),
        (56, u32::MAX.to_le_bytes().to_vec()),
        (HEADER_BYTES + 8, 0.0f64.to_le_bytes().to_vec()),
        (HEADER_BYTES + 16, 5u32.to_le_bytes().to_vec()),
        (HEADER_BYTES + 20, 3u32.to_le_bytes().to_vec()),
        (HEADER_BYTES + 24, f32::NAN.to_le_bytes().to_vec()),
        (HEADER_BYTES + 32, 0u32.to_le_bytes().to_vec()),
        (HEADER_BYTES + 32, 31u32.to_le_bytes().to_vec()),
        (HEADER_BYTES + stride, 7u64.to_le_bytes().to_vec()),
    ] {
        let mut bytes = original.clone();
        bytes[offset..offset + replacement.len()].copy_from_slice(&replacement);
        resign(&mut bytes);
        let admission = Admission::default();
        assert!(
            matches!(
                Source::new(&bytes).open(identity(), &admission),
                Err(ProjectionError::CorruptArtifact(_))
            ),
            "offset {offset}"
        );
        assert_eq!(admission.used.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn diskann_file_refuses_identity_drift_and_retains_no_memory_after_refusal() {
    let source = Source::new(&encoded());
    for expected in [
        DiskAnnArtifactIdentity {
            source_digest: [0; 32],
            ..identity()
        },
        DiskAnnArtifactIdentity {
            binding_digest: [0; 32],
            ..identity()
        },
        DiskAnnArtifactIdentity {
            source_epoch: 20,
            ..identity()
        },
        DiskAnnArtifactIdentity {
            generation: 24,
            ..identity()
        },
    ] {
        let admission = Admission::default();
        assert!(matches!(
            source.open(expected, &admission),
            Err(ProjectionError::CorruptArtifact(_))
        ));
        assert_eq!(admission.used.load(Ordering::SeqCst), 0);
    }
    for limit in [1, VERIFY_BYTES] {
        let admission = Admission {
            limit,
            ..Default::default()
        };
        assert!(matches!(
            source.open(identity(), &admission),
            Err(ProjectionError::ResourceBudgetExceeded { .. })
        ));
        assert_eq!(admission.used.load(Ordering::SeqCst), 0);
    }
    assert!(source.open(identity(), &Admission::default()).is_ok());
}

#[test]
fn diskann_file_cancellation_releases_all_opening_charges() {
    let source = Source::new(&encoded());
    for cancel_after in [0, 1, 3, 20] {
        let admission = Admission {
            cancel_after,
            ..Default::default()
        };
        assert!(matches!(
            source.open(identity(), &admission),
            Err(ProjectionError::Cancelled(_))
        ));
        assert_eq!(admission.used.load(Ordering::SeqCst), 0);
    }
    assert!(source.open(identity(), &Admission::default()).is_ok());
}

#[test]
fn diskann_empty_and_singleton_files_are_valid_graphs() {
    for entries in [Vec::new(), vec![(17, vec![1.0, 0.0])]] {
        let graph = DiskAnnIndex::build(
            2,
            VectorDistance::Cosine,
            entries,
            DiskAnnBuildConfig::default(),
            None,
        )
        .unwrap();
        let mut bytes = Vec::new();
        graph.write_artifact(&mut bytes, identity(), None).unwrap();
        let source = Source::new(&bytes);
        let mapped = source.open(identity(), &Admission::default()).unwrap();
        let result = search_diskann(&mapped, &[1.0, 0.0], 1, None, Default::default()).unwrap();
        assert_eq!(result.hits.len(), graph.len());
    }
}

#[test]
fn streaming_validator_handles_unaligned_chunk_sizes_and_preserves_checksum_priority() {
    let bytes = encoded();
    let header: [u8; HEADER_BYTES] = bytes[..HEADER_BYTES].try_into().unwrap();
    let metadata = DiskAnnArtifactMetadata::decode(&header).unwrap();
    let body = &bytes[HEADER_BYTES..bytes.len() - FOOTER_BYTES];
    let admission = Admission::default();

    // Feed valid body across unaligned chunk sizes (1, 3, 7, 13, 29, 101 bytes).
    for chunk_size in [1, 3, 7, 13, 29, 101] {
        let mut validator = StreamingRecordValidator::new(&metadata);
        for chunk in body.chunks(chunk_size) {
            validator.feed(chunk, &admission).unwrap();
        }
        validator.finish().unwrap();
    }

    // Corrupt a coordinate to NaN WITHOUT re-signing the checksum: open must
    // still report checksum/footer mismatch rather than record validation error.
    let mut unsigned_nan = bytes.clone();
    unsigned_nan[HEADER_BYTES + 24..HEADER_BYTES + 28].copy_from_slice(&f32::NAN.to_le_bytes());
    let err = Source::new(&unsigned_nan)
        .open(identity(), &Admission::default())
        .unwrap_err();
    assert!(
        err.to_string().contains("checksum"),
        "expected checksum mismatch priority, got: {err}"
    );
}

#[cfg(target_os = "linux")]
fn diskann_smaps_stats(range: (usize, usize)) -> (Vec<String>, u64) {
    let content = std::fs::read_to_string("/proc/self/smaps").expect("read /proc/self/smaps");
    let mut perms = Vec::new();
    let mut rss_kib = 0u64;
    let mut active = false;
    for line in content.lines() {
        if let Some((addr_range, rest)) = line.split_once(' ')
            && let Some((start_hex, end_hex)) = addr_range.split_once('-')
            && let (Ok(start), Ok(end)) = (
                usize::from_str_radix(start_hex, 16),
                usize::from_str_radix(end_hex, 16),
            )
        {
            active = start < range.1 && end > range.0;
            if active && let Some(perm) = rest.split_whitespace().next() {
                perms.push(perm.to_string());
            }
            continue;
        }
        if active
            && let Some(value) = line.strip_prefix("Rss:")
            && let Some(kib_str) = value.split_whitespace().next()
            && let Ok(kib) = kib_str.parse::<u64>()
        {
            rss_kib = rss_kib.saturating_add(kib);
        }
    }
    (perms, rss_kib)
}

#[test]
fn file_diskann_release_pages_requires_read_only_shared_map_and_preserves_concurrent_reads() {
    let dim = 64usize;
    let count = 1500usize;
    let entries: Vec<(u64, Vec<f32>)> = (0..count as u64)
        .map(|id| {
            let mut v = vec![0.0f32; dim];
            for (d, val) in v.iter_mut().enumerate() {
                *val = ((id * 31 + d as u64 * 17) as f32).sin();
            }
            (id, v)
        })
        .collect();
    let graph = DiskAnnIndex::build(
        dim,
        VectorDistance::Cosine,
        entries.clone(),
        DiskAnnBuildConfig::default(),
        None,
    )
    .unwrap();
    let mut bytes = Vec::new();
    graph.write_artifact(&mut bytes, identity(), None).unwrap();
    let source = Source::new(&bytes);
    let mapped = source.open(identity(), &Admission::default()).unwrap();

    let queries: Vec<Vec<f32>> = (0..4)
        .map(|q| {
            (0..dim)
                .map(|d| ((d + q * 5) as f32 * 0.41).cos())
                .collect()
        })
        .collect();
    let baselines: Vec<_> = queries
        .iter()
        .map(|q| {
            search_diskann(&mapped, q, 10, None, Default::default())
                .unwrap()
                .hits
        })
        .collect();

    #[cfg(target_os = "linux")]
    {
        let (perms, rss_before) = diskann_smaps_stats(mapped.mapped_range());
        assert!(!perms.is_empty(), "expected FileDiskAnn mmap in smaps");
        for perm in &perms {
            assert!(
                perm.starts_with("r-") && !perm.contains('w') && perm.ends_with('s'),
                "DONTNEED safety invariant requires read-only shared mapping, got {perm}"
            );
        }
        assert!(
            rss_before > 0,
            "expected faulted FileDiskAnn RSS before release, got {rss_before} KiB"
        );
        mapped.release_pages();
        let (_, rss_after) = diskann_smaps_stats(mapped.mapped_range());
        assert!(
            rss_after < rss_before / 2,
            "expected FileDiskAnn RSS drop after release_pages(): before={rss_before} KiB after={rss_after} KiB"
        );
    }

    std::thread::scope(|scope| {
        for worker in 0..4 {
            let mapped_ref = &mapped;
            let queries_ref = &queries;
            let baselines_ref = &baselines;
            let entries_ref = &entries;
            scope.spawn(move || {
                let mut buf = Vec::new();
                for round in 0..8 {
                    let q_idx = (worker + round) % queries_ref.len();
                    let actual = search_diskann(
                        mapped_ref,
                        &queries_ref[q_idx],
                        10,
                        None,
                        Default::default(),
                    )
                    .unwrap();
                    assert_eq!(actual.hits, baselines_ref[q_idx]);
                    if let Some(hit) = actual.hits.first() {
                        assert!(mapped_ref
                            .read_embedding_by_id(hit.id, &mut buf, None)
                            .unwrap());
                        assert_eq!(buf, entries_ref[hit.id as usize].1);
                    }
                    mapped_ref.release_pages();
                }
            });
        }
    });
}

#[test]
fn hdann003_unmapped_f16_vectors_pread_coarse_rabitq_and_view_work() {
    let dim = 64usize;
    let count = 256usize;
    let entries: Vec<(u64, Vec<f32>)> = (0..count as u64)
        .map(|id| {
            let mut v = vec![0.0f32; dim];
            for (d, val) in v.iter_mut().enumerate() {
                *val = ((id * 29 + d as u64 * 13) as f32 * 0.17).sin();
            }
            (id, v)
        })
        .collect();
    let dir = std::env::temp_dir().join(format!(
        "hawdb_hdann003_test_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    let rabitq_stage = dir.join("rabitq.stage");
    let rabitq_cfg = crate::ProjectionBuildConfig::new(dim, crate::ProjectionIdentity::new(1))
        .with_bit_width(crate::RaBitQBitWidth::Four)
        .with_segment_rows(64);
    let mut rabitq_writer =
        crate::ProjectionWriter::create_staged(&rabitq_stage, rabitq_cfg).unwrap();
    for (id, vec) in &entries {
        rabitq_writer.push(*id, vec).unwrap();
    }
    let (rabitq_path, _) = rabitq_writer.finish_staged().unwrap();
    let mut rabitq_file = std::fs::File::open(&rabitq_path).unwrap();
    let rabitq_len = rabitq_file.metadata().unwrap().len();

    let graph = DiskAnnIndex::build(
        dim,
        VectorDistance::Cosine,
        entries.clone(),
        DiskAnnBuildConfig::default(),
        None,
    )
    .unwrap();
    let ann_path = dir.join("graph.hdann003");
    {
        let mut out = std::fs::File::create(&ann_path).unwrap();
        graph
            .write_f16_artifact_with_rabitq(
                &mut out,
                identity(),
                &mut rabitq_file,
                rabitq_len,
                None,
            )
            .unwrap();
        out.sync_all().unwrap();
    }

    let opened = {
        #[cfg(feature = "storage-io")]
        let file = hawdb_storage::file_io::File::open(&ann_path).unwrap();
        #[cfg(not(feature = "storage-io"))]
        let file = std::fs::File::open(&ann_path).unwrap();
        FileDiskAnn::open_admitted_file(file, identity(), &Admission::default()).unwrap()
    };
    assert_eq!(opened.metadata().scalar_type, DiskAnnScalarType::Float16);
    #[cfg(target_os = "linux")]
    {
        let file_len = std::fs::metadata(&ann_path).unwrap().len() as usize;
        let (start, end) = opened.mapped_range();
        let mapped_len = end - start;
        assert_eq!(
            mapped_len,
            opened.metadata().vector_section_offset().unwrap()
        );
        assert!(
            mapped_len < file_len,
            "f16 vector table must stay unmapped: mapped={mapped_len} file_len={file_len}"
        );
    }

    let mut read_vec = Vec::new();
    let mut scratch = Vec::new();
    for &check_id in &[0u64, 7, 127, 255] {
        assert!(opened
            .read_embedding_by_id(check_id, &mut read_vec, None)
            .unwrap());
        let orig = &entries[check_id as usize].1;
        for (a, b) in read_vec.iter().zip(orig.iter()) {
            assert!((a - b).abs() < 2e-3, "f16 diff too large: {a} vs {b}");
        }
        opened
            .read_embedding_by_ordinal_with_scratch(
                check_id as u32,
                &mut scratch,
                &mut read_vec,
                None,
            )
            .unwrap();
        assert_eq!(read_vec.len(), dim);
    }

    let query: Vec<f32> = (0..dim).map(|d| (d as f32 * 0.23).cos()).collect();
    let embedded = opened.coarse_rabitq().unwrap().unwrap();
    let embedded_out = embedded
        .search(&query, 10, crate::ProjectionSearchOptions::new())
        .unwrap();
    let standalone = crate::FileProjection::open(&rabitq_path).unwrap();
    let standalone_out = standalone
        .search(&query, 10, crate::ProjectionSearchOptions::new())
        .unwrap();
    assert_eq!(embedded_out.hits, standalone_out.hits);

    let prepared = crate::PreparedRaBitQQuery::new(
        &query,
        dim,
        embedded.manifest().transform_seed,
        embedded.manifest().metric,
        crate::RaBitQBitWidth::Four,
        crate::KernelPreference::Auto,
    )
    .unwrap();
    for hit in &embedded_out.hits {
        let s = prepared
            .score_id_embedded(&embedded, hit.id)
            .unwrap()
            .unwrap();
        assert!((s - hit.score).abs() < 1e-9);
    }

    let view = DiskAnnRaBitQView::new(&opened, &query).unwrap();
    let view_out = search_diskann(&view, &query, 10, None, Default::default()).unwrap();
    assert_eq!(view_out.hits.len(), 10);

    // Tampering a byte in the unmapped f16 vector tail must fail open CRC32 verification.
    let mut raw_bytes = std::fs::read(&ann_path).unwrap();
    let vec_off = opened.metadata().vector_section_offset().unwrap();
    raw_bytes[vec_off] ^= 0x01;
    let corrupt_path = dir.join("corrupt.hdann003");
    std::fs::write(&corrupt_path, &raw_bytes).unwrap();
    let corrupt_err = {
        #[cfg(feature = "storage-io")]
        let file = hawdb_storage::file_io::File::open(&corrupt_path).unwrap();
        #[cfg(not(feature = "storage-io"))]
        let file = std::fs::File::open(&corrupt_path).unwrap();
        FileDiskAnn::open_admitted_file(file, identity(), &Admission::default()).unwrap_err()
    };
    assert!(corrupt_err.to_string().contains("checksum"));

    drop(opened);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn lazy_open_hdann003_defers_verification_and_fails_closed_on_first_read() {
    let dir = std::env::temp_dir().join(format!(
        "hawdb_hdann003_lazy_test_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let dim = 64usize;
    let count = 128usize;
    let entries: Vec<(u64, Vec<f32>)> = (0..count as u64)
        .map(|id| {
            let mut v = vec![0.0f32; dim];
            for (d, val) in v.iter_mut().enumerate() {
                *val = ((id * 29 + d as u64 * 13) as f32 * 0.17).sin();
            }
            (id, v)
        })
        .collect();
    let rabitq_stage = dir.join("rabitq.stage");
    let rabitq_cfg = crate::ProjectionBuildConfig::new(dim, crate::ProjectionIdentity::new(1))
        .with_bit_width(crate::RaBitQBitWidth::Four)
        .with_segment_rows(64);
    let mut rabitq_writer =
        crate::ProjectionWriter::create_staged(&rabitq_stage, rabitq_cfg).unwrap();
    for (id, vec) in &entries {
        rabitq_writer.push(*id, vec).unwrap();
    }
    let (rabitq_path, _) = rabitq_writer.finish_staged().unwrap();
    let mut rabitq_file = std::fs::File::open(&rabitq_path).unwrap();
    let rabitq_len = rabitq_file.metadata().unwrap().len();

    let graph = DiskAnnIndex::build(
        dim,
        VectorDistance::Cosine,
        entries,
        DiskAnnBuildConfig::default(),
        None,
    )
    .unwrap();
    let ann_path = dir.join("graph.hdann003");
    {
        let mut out = std::fs::File::create(&ann_path).unwrap();
        graph
            .write_f16_artifact_with_rabitq(
                &mut out,
                identity(),
                &mut rabitq_file,
                rabitq_len,
                None,
            )
            .unwrap();
        out.sync_all().unwrap();
    }

    let original = std::fs::read(&ann_path).unwrap();
    let open_lazy = |p: &PathBuf| {
        #[cfg(feature = "storage-io")]
        let file = hawdb_storage::file_io::File::open(p).unwrap();
        #[cfg(not(feature = "storage-io"))]
        let file = std::fs::File::open(p).unwrap();
        FileDiskAnn::open_lazy_file(file, identity())
    };
    let clean = open_lazy(&ann_path).unwrap();
    let rabitq_off = clean.metadata().rabitq_section_offset().unwrap();
    let vec_off = clean.metadata().vector_section_offset().unwrap();
    drop(clean);

    // 1. Corrupt byte 0 of embedded RaBitQ segment 0: lazy open succeeds,
    // first read of embedded segment 0 fails closed with checksum mismatch.
    let mut bad_rq = original.clone();
    bad_rq[rabitq_off] ^= 0xff;
    let bad_rq_path = dir.join("bad_rq.hdann003");
    std::fs::write(&bad_rq_path, &bad_rq).unwrap();
    let lazy_rq = open_lazy(&bad_rq_path).expect("lazy open skips full scan");
    let embedded = lazy_rq.coarse_rabitq().unwrap().unwrap();
    let rq_err = embedded.read_raw_quantized_by_ordinal(0).unwrap_err();
    assert!(
        rq_err.to_string().contains("checksum mismatch"),
        "unexpected embedded RaBitQ error: {rq_err}"
    );
    drop(lazy_rq);

    // 2. Corrupt f16 coordinate 0 of ordinal 0 to NaN (0x7e00): lazy open
    // succeeds, first read of ordinal 0 fails closed as non-finite.
    let mut bad_vec = original;
    bad_vec[vec_off..vec_off + 2].copy_from_slice(&0x7e00u16.to_le_bytes());
    let bad_vec_path = dir.join("bad_vec.hdann003");
    std::fs::write(&bad_vec_path, &bad_vec).unwrap();
    let lazy_vec = open_lazy(&bad_vec_path).expect("lazy open skips f16 tail");
    let mut scratch = Vec::new();
    let mut out = Vec::new();
    let vec_err = lazy_vec
        .base_source()
        .read_embedding_by_ordinal_with_scratch(0, &mut scratch, &mut out, None)
        .unwrap_err();
    assert!(
        vec_err.to_string().contains("non-finite"),
        "unexpected f16 error: {vec_err}"
    );
    drop(lazy_vec);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn diskann_rabitq_view_cached_segments_match_uncached_raw_reads() {
    let dir = std::env::temp_dir().join(format!(
        "hawdb_hdann003_rabitq_cache_test_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let dim = 64usize;
    let count = 1024usize;
    let entries: Vec<(u64, Vec<f32>)> = (0..count as u64)
        .map(|id| {
            let vector = (0..dim)
                .map(|d| (((id * 31 + d as u64 * 17) % 101) as f32 / 101.0) - 0.5)
                .collect();
            (id, vector)
        })
        .collect();
    let rabitq_stage = dir.join("rabitq.stage");
    let rabitq_cfg = crate::ProjectionBuildConfig::new(dim, crate::ProjectionIdentity::new(1))
        .with_bit_width(crate::RaBitQBitWidth::Four)
        .with_segment_rows(64);
    let mut rabitq_writer =
        crate::ProjectionWriter::create_staged(&rabitq_stage, rabitq_cfg).unwrap();
    for (id, vec) in &entries {
        rabitq_writer.push(*id, vec).unwrap();
    }
    let (rabitq_path, _) = rabitq_writer.finish_staged().unwrap();
    let mut rabitq_file = std::fs::File::open(&rabitq_path).unwrap();
    let rabitq_len = rabitq_file.metadata().unwrap().len();
    let graph = DiskAnnIndex::build(
        dim,
        VectorDistance::Cosine,
        entries.clone(),
        DiskAnnBuildConfig::default(),
        None,
    )
    .unwrap();
    let ann_path = dir.join("graph.hdann003");
    {
        let mut out = std::fs::File::create(&ann_path).unwrap();
        graph
            .write_f16_artifact_with_rabitq(
                &mut out,
                identity(),
                &mut rabitq_file,
                rabitq_len,
                None,
            )
            .unwrap();
        out.sync_all().unwrap();
    }
    let file = {
        #[cfg(feature = "storage-io")]
        {
            hawdb_storage::file_io::File::open(&ann_path).unwrap()
        }
        #[cfg(not(feature = "storage-io"))]
        {
            std::fs::File::open(&ann_path).unwrap()
        }
    };
    let opened = FileDiskAnn::open_admitted_file(file, identity(), &Admission::default()).unwrap();
    let embedded = opened.coarse_rabitq().unwrap().unwrap();
    let query: Vec<f32> = (0..dim).map(|d| ((d as f32) * 0.03).sin()).collect();
    let prepared = crate::PreparedRaBitQQuery::new(
        &query,
        embedded.manifest().dimension,
        embedded.manifest().transform_seed,
        embedded.manifest().metric,
        crate::RaBitQBitWidth::from_bits(embedded.manifest().bit_width).unwrap(),
        crate::KernelPreference::Auto,
    )
    .unwrap();
    let view = DiskAnnRaBitQView::new(&opened, &query).unwrap();

    // Verify bit-identical distances against uncached EmbeddedRaBitQ::read_raw_quantized_by_ordinal.
    for ordinal in 0..count as u32 {
        let expected_raw = embedded
            .read_raw_quantized_by_ordinal(ordinal as usize)
            .unwrap();
        let expected = prepared.distance_raw(&expected_raw).unwrap();
        let actual = view.distance(&query, ordinal, None).unwrap();
        assert_eq!(actual.to_bits(), expected.to_bits(), "ordinal={ordinal}");
    }
    // Verify out-of-bounds fails cleanly.
    assert!(view.distance(&query, count as u32, None).is_err());

    // Verify bit-identical 4-way batch distances via distances_prepared.
    let prepared_vec = hawdb_core::vector::PreparedVectorQuery::for_distance(
        VectorDistance::Cosine,
        &query,
        || Ok(()),
    )
    .unwrap();
    let batch = [0u32, 63, 64, 1023];
    let batch_actual = view.distances_prepared(&prepared_vec, batch, None).unwrap();
    for (actual, ordinal) in batch_actual.into_iter().zip(batch) {
        let expected_raw = embedded
            .read_raw_quantized_by_ordinal(ordinal as usize)
            .unwrap();
        let expected = prepared.distance_raw(&expected_raw).unwrap();
        assert_eq!(
            actual.to_bits(),
            expected.to_bits(),
            "batch ordinal={ordinal}"
        );
    }

    // Verify search_diskann works cleanly over the multi-segment cached view.
    let view_out = search_diskann(&view, &query, 10, None, Default::default()).unwrap();
    assert_eq!(view_out.hits.len(), 10);

    drop(opened);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn f16_scratch_distances_and_mem_batch_match_single_bits_and_error_contracts() {
    let dir = std::env::temp_dir().join(format!(
        "hawdb_hdann003_f16_scratch_test_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let count = 128usize;
    for (dim, metric) in [
        (12usize, VectorDistance::Cosine),
        (128usize, VectorDistance::Cosine),
        (128usize, VectorDistance::Euclidean),
    ] {
        let entries: Vec<(u64, Vec<f32>)> = (0..count as u64)
            .map(|id| {
                let mut v: Vec<f32> = (0..dim)
                    .map(|d| (((id * 37 + d as u64 * 19) % 127) as f32 / 127.0) - 0.5)
                    .collect();
                let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-6);
                for x in &mut v {
                    *x /= norm;
                }
                (id, v)
            })
            .collect();
        let query: Vec<f32> = (0..dim).map(|d| ((d as f32) * 0.13 + 0.25).sin()).collect();
        let prepared =
            hawdb_core::vector::PreparedVectorQuery::for_distance(metric, &query, || Ok(()))
                .unwrap();
        let graph = DiskAnnIndex::build(
            dim,
            metric,
            entries.clone(),
            DiskAnnBuildConfig::default(),
            None,
        )
        .unwrap();

        // DiskAnnIndex::distances_prepared must be bit-identical to 4 single calls.
        let batch = [0u32, 3, 41, 127];
        let mem_batch = graph.distances_prepared(&prepared, batch, None).unwrap();
        let mem_single = batch.map(|ord| graph.distance_prepared(&prepared, ord, None).unwrap());
        assert_eq!(
            mem_batch.map(f64::to_bits),
            mem_single.map(f64::to_bits),
            "mem batch dim={dim} metric={metric:?}"
        );
        // Out-of-bounds ordinal must still fail cleanly.
        assert!(graph
            .distances_prepared(&prepared, [0, 1, count as u32, 3], None)
            .is_err());

        let rabitq_stage = dir.join(format!("rabitq_{dim}_{metric:?}.stage"));
        let rabitq_cfg = crate::ProjectionBuildConfig::new(dim, crate::ProjectionIdentity::new(1))
            .with_metric(match metric {
                VectorDistance::Cosine => crate::ProjectionMetric::Cosine,
                VectorDistance::Euclidean => crate::ProjectionMetric::SquaredL2,
            })
            .with_bit_width(crate::RaBitQBitWidth::Four)
            .with_segment_rows(64);
        let mut rabitq_writer =
            crate::ProjectionWriter::create_staged(&rabitq_stage, rabitq_cfg).unwrap();
        for (id, vec) in &entries {
            rabitq_writer.push(*id, vec).unwrap();
        }
        let (rabitq_path, _) = rabitq_writer.finish_staged().unwrap();
        let mut rabitq_file = std::fs::File::open(&rabitq_path).unwrap();
        let rabitq_len = rabitq_file.metadata().unwrap().len();
        let ann_path = dir.join(format!("graph_{dim}_{metric:?}.hdann003"));
        {
            let mut out = std::fs::File::create(&ann_path).unwrap();
            graph
                .write_f16_artifact_with_rabitq(
                    &mut out,
                    identity(),
                    &mut rabitq_file,
                    rabitq_len,
                    None,
                )
                .unwrap();
            out.sync_all().unwrap();
        }
        let file = {
            #[cfg(feature = "storage-io")]
            {
                hawdb_storage::file_io::File::open(&ann_path).unwrap()
            }
            #[cfg(not(feature = "storage-io"))]
            {
                std::fs::File::open(&ann_path).unwrap()
            }
        };
        let opened =
            FileDiskAnn::open_admitted_file(file, identity(), &Admission::default()).unwrap();

        let mut scratch = DiskAnnDistanceScratch::default();
        for ord in [0u32, 7, 63, 127] {
            let expected = opened.distance_prepared(&prepared, ord, None).unwrap();
            let actual = opened
                .distance_prepared_with_scratch(&prepared, ord, &mut scratch, None)
                .unwrap();
            assert_eq!(
                actual.to_bits(),
                expected.to_bits(),
                "f16 single scratch dim={dim} metric={metric:?} ord={ord}"
            );
        }
        let f16_expected = opened.distances_prepared(&prepared, batch, None).unwrap();
        let f16_actual = opened
            .distances_prepared_with_scratch(&prepared, batch, &mut scratch, None)
            .unwrap();
        assert_eq!(
            f16_actual.map(f64::to_bits),
            f16_expected.map(f64::to_bits),
            "f16 batch scratch dim={dim} metric={metric:?}"
        );
        assert!(opened
            .distances_prepared_with_scratch(&prepared, [0, 1, 2, count as u32], &mut scratch, None)
            .is_err());

        // Search results must match the unbatched fallback wrapper bit-for-bit.
        struct Unbatched<'a, R>(&'a R);
        impl<R: DiskAnnRead> DiskAnnRead for Unbatched<'_, R> {
            fn len(&self) -> usize {
                self.0.len()
            }
            fn dimension(&self) -> usize {
                self.0.dimension()
            }
            fn max_degree(&self) -> usize {
                self.0.max_degree()
            }
            fn metric(&self) -> VectorDistance {
                self.0.metric()
            }
            fn entry_point(&self) -> Option<u32> {
                self.0.entry_point()
            }
            fn ids_are_sorted(&self) -> bool {
                self.0.ids_are_sorted()
            }
            fn id(&self, ordinal: u32) -> Result<u64> {
                self.0.id(ordinal)
            }
            fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
                self.0.neighbors(ordinal)
            }
            fn distance(
                &self,
                query: &[f32],
                ordinal: u32,
                task: Option<&RuntimeTaskContext>,
            ) -> Result<f64> {
                self.0.distance(query, ordinal, task)
            }
            fn distance_prepared(
                &self,
                query: &hawdb_core::vector::PreparedVectorQuery<'_>,
                ordinal: u32,
                task: Option<&RuntimeTaskContext>,
            ) -> Result<f64> {
                self.0.distance_prepared(query, ordinal, task)
            }
        }
        let opts = DiskAnnSearchOptions {
            beam_width: 32,
            max_visited: 10_000,
            ..DiskAnnSearchOptions::default()
        };
        let mem_out = search_diskann(&graph, &query, 10, None, opts).unwrap();
        let mem_ref = search_diskann(&Unbatched(&graph), &query, 10, None, opts).unwrap();
        assert_eq!(mem_out.report, mem_ref.report);
        assert_eq!(
            mem_out
                .hits
                .iter()
                .map(|h| (h.id, h.distance.to_bits()))
                .collect::<Vec<_>>(),
            mem_ref
                .hits
                .iter()
                .map(|h| (h.id, h.distance.to_bits()))
                .collect::<Vec<_>>()
        );

        let f16_out = search_diskann(&opened, &query, 10, None, opts).unwrap();
        let f16_ref = search_diskann(&Unbatched(&opened), &query, 10, None, opts).unwrap();
        assert_eq!(f16_out.report, f16_ref.report);
        assert_eq!(
            f16_out
                .hits
                .iter()
                .map(|h| (h.id, h.distance.to_bits()))
                .collect::<Vec<_>>(),
            f16_ref
                .hits
                .iter()
                .map(|h| (h.id, h.distance.to_bits()))
                .collect::<Vec<_>>()
        );
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
