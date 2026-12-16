// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! #2116: the active segment count, and with it the manifest, stays bounded
//! when single-document deltas arrive faster than a host runs pairwise merges.

use super::*;
use crate::{
    SearchOutOfCoreReader, SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow,
};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::Path;

/// Mem's maintenance worker merges at most this many times per tick.
const MERGES_PER_TICK: usize = 16;

fn row(number: usize, revision: usize) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("{number:06}"),
        title: format!("growth {number}"),
        body: format!("segment growth revision {revision}"),
        embedding: Some(vec![1.0, number as f32]),
        source_id: None,
        metadata: Default::default(),
    }
}

fn root_with_one_document(name: &str) -> PathBuf {
    let root = test_dir(name);
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    writer.push(document(0)).unwrap();
    writer.finish().unwrap();
    root
}

/// One replayed transaction: a single-document delta. Every fifth one
/// updates an earlier document, so mutation runs are published and later
/// rewritten by compaction, as in Mem's replay.
fn single_document_delta(root: &Path, sequence: usize) {
    let number = if sequence % 5 == 4 {
        sequence / 2
    } else {
        sequence
    };
    let reader = SearchOutOfCoreReader::open(root).unwrap();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        SearchProjectionDelta {
            upserts: vec![row(number, sequence)],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
}

/// Mem's policy: HawDB's default (fan-in 2).
fn mem_policy() -> SearchOutOfCoreSegmentCompactionPolicy {
    SearchOutOfCoreSegmentCompactionPolicy::default()
}

/// Runs up to `budget` merges, stopping when none is eligible, as Mem's
/// worker does. Returns the merges run.
#[cfg(feature = "vector-search")]
fn merge_tick(root: &Path, budget: usize) -> usize {
    for merged in 0..budget {
        let reader = SearchOutOfCoreReader::open(root).unwrap();
        let report = SearchOutOfCoreGenerationWriter::compact_segments(
            &reader,
            mem_policy(),
            Default::default(),
        )
        .unwrap();
        if report.is_none() {
            return merged;
        }
    }
    budget
}

fn segment_count(root: &Path) -> usize {
    SearchOutOfCoreReader::open(root)
        .unwrap()
        .manifest
        .segments
        .len()
}

#[cfg(feature = "vector-search")]
fn manifest_bytes(root: &Path) -> u64 {
    fs::metadata(root.join(OUT_OF_CORE_MANIFEST_FILE))
        .unwrap()
        .len()
}

/// Every visible document is found once, with its latest revision.
#[cfg(feature = "vector-search")]
fn assert_documents(root: &Path, expected: &std::collections::BTreeMap<usize, usize>) {
    let reader = SearchOutOfCoreReader::open(root).unwrap();
    assert_eq!(reader.manifest.document_count, expected.len());
    for (&number, &revision) in expected.iter().step_by(37) {
        let id = format!("memory:{number:06}");
        let documents = reader
            .lookup_documents(std::slice::from_ref(&id))
            .unwrap()
            .documents;
        assert_eq!(documents.len(), 1, "{id}");
        if number != 0 {
            assert_eq!(
                documents[0].content,
                format!("segment growth revision {revision}"),
                "{id}"
            );
        }
    }
}

/// Three single-document deltas per merge attempt: a pairwise merge removes
/// one segment, so the old selector grew by two segments per attempt (41
/// segments after 59 deltas) until the manifest crossed its 1 MiB read cap.
#[cfg(feature = "vector-search")]
fn sustained(name: &str, deltas: usize) {
    let root = root_with_one_document(name);
    let mut expected = std::collections::BTreeMap::from([(0, 0)]);
    let (mut peak_segments, mut peak_bytes) = (0, 0);
    for sequence in 1..=deltas {
        single_document_delta(&root, sequence);
        let number = if sequence % 5 == 4 {
            sequence / 2
        } else {
            sequence
        };
        expected.insert(number, sequence);
        if sequence % 3 == 0 {
            merge_tick(&root, 1);
        }
        let segments = segment_count(&root);
        peak_segments = peak_segments.max(segments);
        peak_bytes = peak_bytes.max(manifest_bytes(&root));
        assert!(
            segments <= 40,
            "{segments} active segments after {sequence} deltas"
        );
    }
    eprintln!(
        "sustained: {deltas} deltas, peak {peak_segments} segments, peak manifest {peak_bytes} bytes"
    );
    assert!(peak_bytes < 128 * 1024, "{peak_bytes}");
    assert_documents(&root, &expected);
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "vector-search")]
fn sustained_single_document_deltas_keep_segments_and_manifest_bounded() {
    sustained("growth_sustained", 200);
}

/// One maintenance tick schedule: deltas per tick (cycled), merges per tick,
/// ticks, and the bounds every tick must hold after its merges.
#[cfg(feature = "vector-search")]
struct Cadence {
    arrivals: &'static [usize],
    merges_per_tick: usize,
    ticks: usize,
    max_segments: usize,
    max_manifest_bytes: u64,
}

/// A host cadence: single-document transactions arrive every tick, then the
/// host runs at most `merges_per_tick` merges with HawDB's default policy
/// (fan-in 2), ending the tick when none is eligible. Deterministic: one loop
/// iteration is one tick, with no sleeping. Every tick, after its merges, the
/// segment count and the manifest stay within the bounds.
#[cfg(feature = "vector-search")]
fn cadence(name: &str, cadence: &Cadence) {
    let root = root_with_one_document(name);
    let mut sequence = 0;
    let (mut peak_segments, mut peak_bytes, mut merges) = (0, 0, 0);
    let mut after_tick = Vec::new();
    for tick in 0..cadence.ticks {
        for _ in 0..cadence.arrivals[tick % cadence.arrivals.len()] {
            sequence += 1;
            single_document_delta(&root, sequence);
        }
        peak_segments = peak_segments.max(segment_count(&root));
        peak_bytes = peak_bytes.max(manifest_bytes(&root));
        merges += merge_tick(&root, cadence.merges_per_tick);
        let bytes = manifest_bytes(&root);
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        let segments = reader.manifest.segments.len();
        let runs = reader.manifest.mutation_runs.len();
        drop(reader);
        after_tick.push((segments, runs, bytes));
        assert!(
            segments <= cadence.max_segments && bytes <= cadence.max_manifest_bytes,
            "tick {tick}: {segments} segments, manifest {bytes} bytes"
        );
        // Mutation runs are folded too: one update publishes one run.
        assert!(runs <= 32, "tick {tick}: {runs} mutation runs");
    }
    let steady = &after_tick[after_tick.len() - 6..];
    eprintln!(
        "cadence: {sequence} deltas over {} ticks, {merges} merges, \
         peak {peak_segments} segments / {peak_bytes} manifest bytes before a tick's merges, \
         last 6 ticks after merges (segments, runs, bytes) {steady:?}",
        cadence.ticks
    );
    assert!(
        steady.iter().all(|&(segments, _, _)| segments <= 16),
        "{steady:?}"
    );
    fs::remove_dir_all(root).unwrap();
}

/// Mem's cadence scaled to half (#2116): 20 to 50 single-document
/// transactions a minute and 8 merges per tick, so the old pairwise
/// selector gained about 9 segments a tick, as at Mem's full rates. 32
/// ticks run past tick 22, where the full-rate run on the old selector
/// crossed the 1 MiB cap; every tick must stay within 24 segments and
/// 96 KiB of manifest, a budget the old selector exceeded within the first
/// few ticks.
#[test]
#[cfg(feature = "vector-search")]
fn mem_cadence_keeps_the_manifest_far_below_its_read_cap() {
    cadence(
        "growth_mem_cadence",
        &Cadence {
            arrivals: &[10, 15, 20, 25, 18, 12],
            merges_per_tick: MERGES_PER_TICK / 2,
            ticks: 32,
            max_segments: 24,
            max_manifest_bytes: 96 * 1024,
        },
    );
}

/// Rewrites the active manifest's segment levels in place: the shape Mem's
/// database reached (hundreds of level-1 segments ahead of the level-0 tail).
fn set_levels(root: &Path, level: impl Fn(usize) -> u32) {
    let path = root.join(OUT_OF_CORE_MANIFEST_FILE);
    let mut envelope: crate::out_of_core::SearchOutOfCoreManifestEnvelope =
        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    for (index, segment) in envelope.body.segments.iter_mut().enumerate() {
        segment.level = level(index);
    }
    envelope.checksum = checksum_bytes(&serde_json::to_vec(&envelope.body).unwrap());
    fs::write(path, serde_json::to_vec(&envelope).unwrap()).unwrap();
}

/// An existing database with a level-1 backlog (`level_one` segments, then a
/// `level_zero` tail) converges under continued Mem-rate inflow (25 deltas
/// and 16 merges per tick), without a rebuild: the count falls every tick
/// until it reaches the bound, then stays there. The old selector, removing
/// one segment per merge, grew by nine a tick.
#[cfg(feature = "vector-search")]
fn backlog(name: &str, level_one: usize, level_zero: usize, ticks: usize) {
    let root = root_with_one_document(name);
    let mut sequence = 0;
    while sequence + 1 < level_one + level_zero {
        sequence += 1;
        single_document_delta(&root, sequence);
    }
    set_levels(&root, |index| u32::from(index < level_one));
    let mut counts = vec![segment_count(&root)];
    assert_eq!(counts[0], level_one + level_zero);
    for _ in 0..ticks {
        for _ in 0..25 {
            sequence += 1;
            single_document_delta(&root, sequence);
        }
        merge_tick(&root, MERGES_PER_TICK);
        counts.push(segment_count(&root));
    }
    eprintln!("backlog: segments after each tick {counts:?}");
    let settled = counts
        .iter()
        .position(|&count| count <= 16)
        .unwrap_or_else(|| panic!("never converged: {counts:?}"));
    assert!(
        counts[..=settled].windows(2).all(|pair| pair[1] < pair[0]),
        "{counts:?}"
    );
    assert!(
        counts[settled..].iter().all(|&count| count <= 16),
        "{counts:?}"
    );
    let documents: std::collections::BTreeSet<_> = std::iter::once(0)
        .chain((1..=sequence).map(|sequence| {
            if sequence % 5 == 4 {
                sequence / 2
            } else {
                sequence
            }
        }))
        .collect();
    assert_eq!(
        SearchOutOfCoreReader::open(&root)
            .unwrap()
            .manifest
            .document_count,
        documents.len()
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "vector-search")]
fn existing_level_one_backlog_converges_without_rebuild() {
    backlog("growth_backlog", 120, 21, 6);
}

/// A compaction whose selected range has no visible document removes the
/// range and publishes no empty segment in its place.
#[test]
fn compaction_of_only_retracted_documents_publishes_no_empty_segment() {
    let root = root_with_one_document("growth_empty_output");
    for sequence in 1..=3 {
        single_document_delta(&root, sequence);
    }
    // Retract every document of the first two segments.
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        SearchProjectionDelta {
            deletes: vec!["memory:000000".into(), "memory:000001".into()],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    drop(reader);
    // Levels [0, 0, 1, 1]: only the retracted pair is a normal window.
    set_levels(&root, |index| u32::from(index >= 2));
    let before = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(before.manifest.segments.len(), 4);
    assert_eq!(before.manifest.document_count, 2);
    let survivors: Vec<_> = before.manifest.segments[2..]
        .iter()
        .map(|segment| segment.segment_id)
        .collect();
    let policy = SearchOutOfCoreSegmentCompactionPolicy::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroU64::new(256 * 1024 * 1024).unwrap(),
    )
    .unwrap();
    let report =
        SearchOutOfCoreGenerationWriter::compact_segments(&before, policy, Default::default())
            .unwrap()
            .expect("the retracted pair merges");
    assert_eq!(report.source_segment_count(), 2);
    assert_eq!(report.build().published_content_segments, 0);
    drop(before);

    let after = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(
        after
            .manifest
            .segments
            .iter()
            .map(|segment| segment.segment_id)
            .collect::<Vec<_>>(),
        survivors
    );
    assert!(after
        .manifest
        .segments
        .iter()
        .all(|segment| segment.document_count != 0));
    assert_eq!(after.manifest.document_count, 2);
    // Every retraction targeted the removed range and was absorbed.
    assert_eq!(after.visibility.retractions().count(), 0);
    for (id, found) in [
        ("memory:000000", 0),
        ("memory:000001", 0),
        ("memory:000002", 1),
        ("memory:000003", 1),
    ] {
        assert_eq!(
            after
                .lookup_documents(&[id.to_string()])
                .unwrap()
                .documents
                .len(),
            found,
            "{id}"
        );
    }
    // The next segment ID stays past every ID ever published.
    drop(after);
    single_document_delta(&root, 5);
    let reopened = SearchOutOfCoreReader::open(&root).unwrap();
    let last = reopened.manifest.segments.last().unwrap().segment_id;
    assert!(survivors.iter().all(|&survivor| last > survivor));
    fs::remove_dir_all(root).unwrap();
}

/// One modelled segment: what selection reads about it.
fn modelled(level: u32, bytes: u64, vectors: usize) -> super::super::compaction::SegmentFacts {
    super::super::compaction::SegmentFacts {
        level,
        bytes,
        vectors,
        has_target: false,
        diskann: None,
    }
}

/// Applies the production selector to a modelled manifest, as publication
/// does: the window becomes one segment at the target level.
fn model_merge(
    segments: &mut Vec<super::super::compaction::SegmentFacts>,
    policy: SearchOutOfCoreSegmentCompactionPolicy,
    vector_bound: usize,
) -> bool {
    let task = hawdb_core::RuntimeTaskContext::default();
    let mut fits = |slice: &[super::super::compaction::SegmentFacts]| {
        Ok(slice.iter().map(|segment| segment.vectors).sum::<usize>() <= vector_bound)
    };
    let Some(window) = super::super::compaction::choose(
        segments,
        0,
        policy,
        super::super::compaction::WindowCaps::NONE,
        &mut fits,
        &mut 0,
        &task,
    )
    .unwrap() else {
        return false;
    };
    let range = window.start..window.start + window.len;
    let level = segments[range.clone()]
        .iter()
        .map(|segment| segment.level)
        .max()
        .unwrap();
    let target = (level + 1).min((policy.level_count().get() - 1).max(level));
    let vectors = segments[range.clone()]
        .iter()
        .map(|segment| segment.vectors)
        .sum();
    segments.splice(range, [modelled(target, window.bytes, vectors)]);
    true
}

/// Mem's measured manifest cost per active segment.
const MANIFEST_BYTES_PER_SEGMENT: usize = 2_190;

/// The production selector over a modelled manifest, for Mem's cadence and
/// for a spike above it, with and without a binding DiskANN
/// bound (#2116; one merge is capped at `MAX_DISKANN_MERGE_VECTORS` = 32,768 vectors of build work, while the mapped memory bound alone would admit 556,902 at the default 128 MiB budget and d = 1024).
#[test]
fn modelled_mem_cadence_stays_bounded_with_and_without_the_vector_bound() {
    modelled_cadence(240); // two hours of 30 s ticks
}

fn modelled_cadence(ticks: usize) {
    let policy = SearchOutOfCoreSegmentCompactionPolicy::default();
    for (name, arrivals, vector_bound) in [
        ("mem", &[20usize, 30, 40, 50, 35, 25][..], usize::MAX),
        ("spike", &[50, 120, 50, 120][..], usize::MAX),
        (
            "diskann-1024",
            &[20, 30, 40, 50, 35, 25][..],
            super::super::compaction::MAX_DISKANN_MERGE_VECTORS,
        ),
    ] {
        let mut segments = vec![modelled(0, 40_000, 1)];
        let (mut documents, mut peak, mut terminal_peak) = (1usize, 0usize, 0usize);
        let mut tail = Vec::new();
        for tick in 0..ticks {
            for _ in 0..arrivals[tick % arrivals.len()] {
                segments.push(modelled(0, 40_000, 1));
                documents += 1;
            }
            peak = peak.max(segments.len());
            for _ in 0..MERGES_PER_TICK {
                if !model_merge(&mut segments, policy, vector_bound) {
                    break;
                }
            }
            // Adjacent segments that cannot merge within the byte or vector bound.
            let terminal = segments
                .windows(2)
                .filter(|pair| {
                    pair[0].vectors + pair[1].vectors > vector_bound
                        || pair[0].bytes + pair[1].bytes > policy.max_input_bytes().get()
                })
                .count();
            terminal_peak = terminal_peak.max(terminal);
            if tick + 120 >= ticks {
                tail.push(segments.len());
            }
        }
        let steady = *tail.iter().max().unwrap();
        // Segments that cannot pair within the bound: at most 2N/V + 1.
        // Segments that cannot pair within a limit: any two adjacent ones
        // exceed it together, so at most 2 * total / limit + 1.
        let byte_bound =
            2 * (documents as u64 * 40_000 / policy.max_input_bytes().get()) as usize + 1;
        let vector_bound_count = if vector_bound == usize::MAX {
            0
        } else {
            2 * documents / vector_bound + 1
        };
        let terminal_bound = byte_bound + vector_bound_count;
        eprintln!(
            "model {name}: {documents} documents over {ticks} ticks, peak {peak} segments \
             ({} manifest bytes), steady state after merges at most {steady} segments \
             ({} bytes), adjacent non-mergeable pairs at most {terminal_peak}, \
             terminal bound {terminal_bound}",
            peak * MANIFEST_BYTES_PER_SEGMENT,
            steady * MANIFEST_BYTES_PER_SEGMENT,
        );
        assert!(
            steady <= 16 + terminal_bound,
            "{name}: {steady} > 16 + {terminal_bound}"
        );
        assert!(
            peak * MANIFEST_BYTES_PER_SEGMENT
                < crate::out_of_core::MAX_OUT_OF_CORE_MANIFEST_BYTES as usize / 2,
            "{name}: {peak}"
        );
    }
}

/// #2116's terminal case on real artifacts: 1024-d vectors with a DiskANN
/// budget that fits only a few of them, so outputs soon exceed the build
/// bound and stop merging. Selection never picks a merge the build refuses,
/// and the segments left are bounded by the data (any two adjacent ones
/// exceed the bound together), not by the update rate.
#[test]
#[cfg(feature = "vector-search")]
fn diskann_terminal_segments_stay_bounded_by_the_data_at_1024_dimensions() {
    const DIMENSION: usize = 1024;
    const FITTING: usize = 6;
    let backend = SearchOutOfCoreGenerationBuildOptions::default()
        .vector_backend
        .unwrap();
    let config = crate::vector_index::diskann_build_config(backend, usize::MAX).unwrap();
    let options = SearchOutOfCoreGenerationBuildOptions {
        rabitq_build_memory_bytes: NonZeroUsize::new(
            hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound_mapped(
                FITTING, DIMENSION, config,
            )
            .unwrap(),
        )
        .unwrap(),
        ..Default::default()
    };
    let wide_row = |number: usize| {
        let mut embedding = vec![0.0; DIMENSION];
        embedding[number % DIMENSION] = 1.0;
        embedding[(number * 7 + 1) % DIMENSION] += 0.5;
        SearchProjectionRow {
            embedding: Some(embedding),
            ..row(number, number)
        }
    };
    let root = test_dir("growth_diskann_1024");
    {
        let mut writer =
            SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        let mut first = document(0);
        first.embedding = wide_row(0).embedding;
        writer.push(first).unwrap();
        writer.finish().unwrap();
    }
    let mut documents = 1;
    let mut counts = Vec::new();
    for tick in 0..12 {
        for _ in 0..5 {
            let reader = SearchOutOfCoreReader::open(&root).unwrap();
            SearchOutOfCoreGenerationWriter::prepare_delta(
                &reader,
                SearchProjectionDelta {
                    upserts: vec![wide_row(documents)],
                    ..Default::default()
                },
                Default::default(),
            )
            .unwrap()
            .finish()
            .unwrap();
            documents += 1;
        }
        for _ in 0..MERGES_PER_TICK {
            let reader = SearchOutOfCoreReader::open(&root).unwrap();
            // Never a merge the DiskANN build refuses: an error fails here.
            if SearchOutOfCoreGenerationWriter::compact_segments(
                &reader,
                mem_policy(),
                options.clone(),
            )
            .unwrap()
            .is_none()
            {
                break;
            }
        }
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        let vectors: Vec<usize> = reader
            .segments
            .iter()
            .map(|artifact| {
                artifact
                    .layout
                    .segments
                    .iter()
                    .map(|segment| segment.vectors.entry_count)
                    .sum()
            })
            .collect();
        assert!(
            vectors.iter().all(|&count| count <= FITTING),
            "tick {tick}: {vectors:?}"
        );
        counts.push(vectors.len());
    }
    // Fewer than the crisis threshold, or only pairs that exceed the bound.
    let terminal_bound = (2 * documents / FITTING + 1).max(15);
    eprintln!(
        "diskann 1024-d: {documents} documents, {FITTING} vectors fit, segments after each \
         tick {counts:?}, data bound {terminal_bound}"
    );
    assert!(
        counts.iter().all(|&count| count <= terminal_bound),
        "{counts:?} exceeds {terminal_bound}"
    );
    fs::remove_dir_all(root).unwrap();
}

fn root_files(root: &Path) -> std::collections::BTreeSet<String> {
    fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

/// A merge stopped mid-copy (the deadline or cancellation, checked per
/// document) publishes nothing and leaves no file behind, and the next
/// attempt selects a smaller window instead of the same one (#2116 review:
/// no livelock while level-0 segments keep arriving). The hook stops any
/// attempt that copies more than ten documents, as a deadline would stop a
/// merge larger than the time allows.
#[test]
fn stopped_merges_leave_no_output_and_shrink_until_they_complete() {
    let root = root_with_one_document("growth_stopped_merges");
    let mut sequence = 0;
    for _ in 0..47 {
        sequence += 1;
        single_document_delta(&root, sequence);
    }
    let mut counts = vec![segment_count(&root)];
    let (mut stopped, mut completed) = (0, 0);
    for _tick in 0..14 {
        for _ in 0..3 {
            sequence += 1;
            single_document_delta(&root, sequence);
        }
        // Mem's worker: up to 16 attempts, ending the tick at the first
        // attempt that does not publish.
        for _ in 0..MERGES_PER_TICK {
            let manifest = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
            let files = root_files(&root);
            let token = hawdb_core::RuntimeCancellationToken::new();
            let task = hawdb_core::RuntimeTaskContext::without_deadline(token.clone());
            super::super::compaction::stop_after::arm(10, token);
            let reader = SearchOutOfCoreReader::open(&root).unwrap();
            let result = SearchOutOfCoreGenerationWriter::compact_segments_with_context(
                &reader,
                mem_policy(),
                Default::default(),
                task,
            );
            super::super::compaction::stop_after::disarm();
            drop(reader);
            match result {
                Ok(Some(report)) => {
                    // At most the eleventh document trips the stop after the copy's
                    // last checkpoint.
                    assert!(report.source_read_metrics().streamed_documents <= 11);
                    completed += 1;
                }
                Ok(None) => break,
                Err(error) => {
                    assert!(
                        matches!(error, crate::HawDBError::RuntimeTaskStopped(_)),
                        "{error:?}"
                    );
                    stopped += 1;
                    // Nothing published, nothing left behind.
                    assert_eq!(
                        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
                        manifest
                    );
                    assert_eq!(root_files(&root), files);
                    assert_eq!(stage_directories(&root), 0);
                    break;
                }
            }
        }
        counts.push(segment_count(&root));
    }
    eprintln!(
        "stopped merges: {stopped} stopped, {completed} completed, segments after each tick \
         {counts:?}, window cap now {}",
        super::super::compaction::window_cap_for_tests(&root)
    );
    assert!(stopped >= 3, "{stopped}");
    // The backlog falls every tick once the window has shrunk below what an
    // attempt can finish, although three segments arrive per tick.
    assert!(
        counts[2..=5].windows(2).all(|pair| pair[1] < pair[0]),
        "{counts:?}"
    );
    // Afterwards, only segments too large to merge within one attempt's
    // work (any two adjacent ones exceed it together) stay apart: at most
    // 2 * documents / 10 + 1 of them, beside fewer than 16 others.
    let bound = 2 * (sequence + 1) / 10 + 1 + 15;
    assert!(
        counts[5..].iter().all(|&count| count <= bound),
        "{counts:?} > {bound}"
    );
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let expected: std::collections::BTreeSet<_> = std::iter::once(0)
        .chain((1..=sequence).map(|sequence| {
            if sequence % 5 == 4 {
                sequence / 2
            } else {
                sequence
            }
        }))
        .collect();
    assert_eq!(reader.manifest.document_count, expected.len());
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// The window never holds more sources than the task's memory reservation
/// admits beside the lexical build memory (one admitted document header
/// and cursor per source while an overlapping merge interleaves them), and
/// the merge chosen under that reservation builds within it.
#[test]
#[cfg(feature = "vector-search")]
fn merge_window_fits_the_memory_reservation() {
    let root = root_with_one_document("growth_memory_window");
    for sequence in 1..=19 {
        // Out-of-order IDs, so the merge interleaves overlapping sources.
        single_document_delta(&root, 1_000 - sequence);
    }
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let options = SearchOutOfCoreGenerationBuildOptions::default();
    let per_source = reader.config.max_document_header_bytes.get() + 16 * 1024;
    let reserved = |sources: usize| {
        hawdb_core::RuntimeTaskContext::default().with_memory_reservation(
            hawdb_core::RuntimeMemoryReservation::new(
                (options.lexical_build_memory_bytes.get() as usize + sources * per_source) as u64,
                0,
            ),
        )
    };
    let ids: Vec<_> = reader
        .manifest
        .segments
        .iter()
        .map(|segment| segment.segment_id)
        .collect();
    let select = |task: &hawdb_core::RuntimeTaskContext| {
        super::super::compaction::selected_segment_ids(&reader, mem_policy(), &options, task)
            .unwrap()
            .0
    };
    // Unreserved: the whole level-0 run.
    assert_eq!(
        select(&hawdb_core::RuntimeTaskContext::default()),
        Some((ids[0], ids[19]))
    );
    // Room for four sources: four.
    assert_eq!(select(&reserved(4)), Some((ids[0], ids[3])));
    // Never below a pair, even when the headroom holds one source.
    assert_eq!(select(&reserved(1)), Some((ids[0], ids[1])));
    let report = SearchOutOfCoreGenerationWriter::compact_segments_with_context(
        &reader,
        mem_policy(),
        options.clone(),
        reserved(4),
    )
    .unwrap()
    .unwrap();
    assert_eq!(report.source_segment_count(), 4);
    drop(reader);
    assert_eq!(segment_count(&root), 17);
    fs::remove_dir_all(root).unwrap();
}

/// Folding mutation runs on a range that holds no retracted target (the
/// path forced once 16 runs accumulate) leaves visibility unchanged: the
/// same retractions, document count and digest, and the same documents
/// found or hidden.
#[test]
fn folding_mutation_runs_without_a_target_preserves_visibility() {
    let root = test_dir("growth_fold_runs");
    {
        let mut writer =
            SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        for number in 0..30 {
            writer.push(document(number)).unwrap();
        }
        writer.finish().unwrap();
    }
    // Sixteen delete-only deltas: sixteen runs, all targeting segment 0.
    for number in 0..16 {
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            SearchProjectionDelta {
                deletes: vec![format!("memory:{number:06}")],
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
    }
    for sequence in [101, 102, 103] {
        single_document_delta(&root, sequence);
    }
    // Segment 0 at level 1: the only window is the untargeted level-0 tail.
    set_levels(&root, |index| u32::from(index == 0));
    let snapshot = |root: &Path| {
        let reader = SearchOutOfCoreReader::open(root).unwrap();
        let mut retractions: Vec<_> = reader
            .visibility
            .retractions()
            .map(|entry| (entry.document_id.clone(), entry.target_segment_id))
            .collect();
        retractions.sort();
        let ids: Vec<String> = (0..30)
            .chain([101, 102, 103])
            .map(|number| format!("memory:{number:06}"))
            .collect();
        let lookup = reader.lookup_documents(&ids).unwrap();
        let found: Vec<_> = lookup
            .documents
            .iter()
            .map(|document| (document.id.clone(), document.content.clone()))
            .collect();
        (
            retractions,
            reader.manifest.document_count,
            reader.manifest.documents_digest,
            found,
            lookup.missing_document_ids,
            reader.manifest.mutation_runs.len(),
        )
    };
    let before = snapshot(&root);
    assert_eq!(before.5, 16);
    assert_eq!(before.0.len(), 16);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let report = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        mem_policy(),
        Default::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(report.source_segment_count(), 3);
    drop(reader);
    let after = snapshot(&root);
    // One folded run, every retraction and every visible document intact.
    assert_eq!(after.5, 1);
    assert_eq!(after.0, before.0);
    assert_eq!(after.1, before.1);
    assert_eq!(after.2, before.2);
    assert_eq!(after.3, before.3);
    assert_eq!(after.4, before.4);
    assert_eq!(after.4.len(), 16);
    fs::remove_dir_all(root).unwrap();
}

/// Opt-in measurement (#2116 review): the first maintenance tick on Mem's
/// backlog shape (260 level-1 segments of two documents, then 41 level-0
/// single-document segments) with Mem-like Memory documents (about 1.5 KB of
/// text, metadata, 1024-d vectors, default DiskANN options), up to 16 merges
/// under Mem's 30 s attempt deadline.
#[test]
#[ignore = "measurement, about a minute"]
#[cfg(feature = "vector-search")]
fn measure_first_tick_on_mems_backlog() {
    const DIMENSION: usize = 1024;
    let body = "Remembered context about a project decision, the people involved, \
                follow-ups and links to earlier notes. "
        .repeat(14);
    let memory_row = |number: usize| {
        let mut embedding: Vec<f32> = (0..DIMENSION)
            .map(|index| ((number * 31 + index * 7) % 97) as f32 / 97.0)
            .collect();
        embedding[number % DIMENSION] += 1.0;
        SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: format!("{number:06}"),
            title: format!("Memory {number}: weekly planning notes"),
            body: format!("{body} #{number}"),
            embedding: Some(embedding),
            source_id: Some(format!("source-{}", number % 17)),
            metadata: [
                ("space_id".to_string(), "default".to_string()),
                ("importance".to_string(), format!("{}", number % 5)),
            ]
            .into_iter()
            .collect(),
        }
    };
    let root = test_dir("growth_measure_backlog");
    {
        let mut writer =
            SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        for number in 0..2 {
            writer.push(memory_row(number).into_document()).unwrap();
        }
        writer.finish().unwrap();
    }
    let started = std::time::Instant::now();
    let mut next = 2;
    for segment in 1..301 {
        let count = if segment < 260 { 2 } else { 1 };
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            SearchProjectionDelta {
                upserts: (next..next + count).map(memory_row).collect(),
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
        next += count;
    }
    set_levels(&root, |index| u32::from(index < 260));
    eprintln!(
        "backlog fixture: {} segments, {next} documents, manifest {} bytes, built in {:?}",
        segment_count(&root),
        manifest_bytes(&root),
        started.elapsed()
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let tick = std::time::Instant::now();
    for merge in 0..MERGES_PER_TICK {
        let task = hawdb_core::RuntimeTaskContext::new(
            hawdb_core::RuntimeCancellationToken::new(),
            Some(deadline),
        );
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        let started = std::time::Instant::now();
        let result = SearchOutOfCoreGenerationWriter::compact_segments_with_context(
            &reader,
            mem_policy(),
            Default::default(),
            task,
        );
        drop(reader);
        match result {
            Ok(Some(report)) => eprintln!(
                "merge {merge}: {} sources, {} documents, {} input bytes in {:?}; {} segments",
                report.source_segment_count(),
                report.source_read_metrics().streamed_documents,
                report.source_bytes(),
                started.elapsed(),
                segment_count(&root)
            ),
            Ok(None) => {
                eprintln!("merge {merge}: nothing eligible");
                break;
            }
            Err(error) => {
                eprintln!(
                    "merge {merge}: stopped after {:?}: {error}",
                    started.elapsed()
                );
                break;
            }
        }
    }
    eprintln!(
        "first tick: {:?}, {} segments, manifest {} bytes",
        tick.elapsed(),
        segment_count(&root),
        manifest_bytes(&root)
    );
    fs::remove_dir_all(root).unwrap();
}

/// Long-horizon versions of the cases above (#2116), run weekly by the
/// Scheduled Quality workflow's `search-segment-growth-long` job:
/// `cargo test --locked -p hawdb-search --lib segment_growth::long -- --ignored --nocapture`
/// (default features; about 5 minutes on 8 threads).
#[cfg(feature = "vector-search")]
mod long {
    use super::*;

    #[test]
    #[ignore = "long horizon: weekly in Scheduled Quality"]
    fn sustained_single_document_deltas_over_1500_deltas() {
        sustained("growth_sustained_long", 1_500);
    }

    /// Mem's full cadence for an hour: 40 to 100 transactions a minute, 16
    /// merges per 30 s tick. The old selector crossed the 1 MiB cap at tick
    /// 22.
    #[test]
    #[ignore = "long horizon: weekly in Scheduled Quality"]
    fn mem_cadence_for_an_hour() {
        cadence(
            "growth_mem_cadence_long",
            &Cadence {
                arrivals: &[20, 30, 40, 50, 35, 25],
                merges_per_tick: MERGES_PER_TICK,
                ticks: 120,
                max_segments: 64,
                max_manifest_bytes: crate::out_of_core::MAX_OUT_OF_CORE_MANIFEST_BYTES / 8,
            },
        );
    }

    /// Mem's measured backlog shape: 260 level-1 segments and a 41-segment
    /// level-0 tail.
    #[test]
    #[ignore = "long horizon: weekly in Scheduled Quality"]
    fn existing_level_one_backlog_at_mems_size() {
        backlog("growth_backlog_long", 260, 41, 12);
    }

    #[test]
    #[ignore = "long horizon: weekly in Scheduled Quality"]
    fn modelled_day_of_mem_cadence() {
        modelled_cadence(2_880); // 24 hours of 30 s ticks
    }
}

/// The memory-mapped build bound: at the default 128 MiB budget and d = 1024
/// exactly 556,902 vectors fit (30,775 when the build copied every vector onto
/// the heap). The selector additionally caps one merge at
/// `MAX_DISKANN_MERGE_VECTORS` (see `compaction::work_cap_tests`).
#[test]
#[cfg(feature = "vector-search")]
fn mapped_diskann_bound_at_default_budget_and_mem_dimension() {
    let backend = SearchOutOfCoreGenerationBuildOptions::default()
        .vector_backend
        .unwrap();
    let config = crate::vector_index::diskann_build_config(backend, 128 << 20).unwrap();
    let bound = hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound_mapped;
    assert!(bound(556_902, 1024, config).is_ok());
    assert!(bound(556_903, 1024, config).is_err());
}

#[test]
#[cfg(feature = "vector-search")]
fn modelled_diskann_incremental_merges_small_layers_into_100k_base() {
    let policy = SearchOutOfCoreSegmentCompactionPolicy::default();
    let backend = SearchOutOfCoreGenerationBuildOptions::default()
        .vector_backend
        .unwrap();
    let config = crate::vector_index::diskann_build_config(backend, 128 << 20).unwrap();
    let task = hawdb_core::RuntimeTaskContext::default();

    let diskann_fact =
        |vectors: usize, live: usize| super::super::compaction::DiskAnnSegmentFacts {
            node_count: vectors,
            live_vectors: live,
            compatible_with_target: true,
        };
    let seg = |level: u32, vectors: usize, live: usize| super::super::compaction::SegmentFacts {
        level,
        bytes: (vectors as u64) * 4_096,
        vectors,
        has_target: live < vectors,
        diskann: Some(diskann_fact(vectors, live)),
    };

    let mut fits = |slice: &[super::super::compaction::SegmentFacts]| {
        let mut best: Option<(usize, usize, usize)> = None;
        for (idx, fact) in slice.iter().enumerate() {
            if let Some(df) = fact.diskann
                && df.compatible_with_target
                && best.is_none_or(|(_, n, _)| df.node_count > n)
            {
                best = Some((idx, df.node_count, df.live_vectors));
            }
        }
        if let Some((base_idx, node_count, live)) = best {
            let deleted = node_count.saturating_sub(live);
            let insert_count: usize = slice
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != base_idx)
                .map(|(_, s)| s.vectors)
                .sum();
            if deleted.saturating_mul(4) < node_count
                && insert_count <= super::super::compaction::MAX_DISKANN_INCREMENTAL_INSERT_VECTORS
                && hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound_incremental_mapped(
                    node_count,
                    live,
                    insert_count,
                    1024,
                    config,
                )
                .is_ok()
            {
                return Ok(true);
            }
        }
        let total: usize = slice.iter().map(|s| s.vectors).sum();
        Ok(total <= super::super::compaction::MAX_DISKANN_MERGE_VECTORS)
    };

    // Same-level merge of `100K@L1` + `1K@L1` (`level_fan_in = 2`, within L1 byte cap
    // 512 MiB) merges incrementally into one `101K@L2` segment instead of being
    // blocked by `MAX_DISKANN_MERGE_VECTORS = 32_768`.
    let fan_in_2 = SearchOutOfCoreSegmentCompactionPolicy::new(
        std::num::NonZeroUsize::new(2).unwrap(),
        std::num::NonZeroU64::new(2 << 30).unwrap(),
    )
    .unwrap();
    let mut segments = vec![seg(1, 100_000, 100_000), seg(1, 1_000, 1_000)];
    let window = super::super::compaction::choose(
        &segments,
        0,
        fan_in_2,
        super::super::compaction::WindowCaps::NONE,
        &mut fits,
        &mut 0,
        &task,
    )
    .unwrap()
    .expect("100K + 1K pair must be admitted incrementally");
    assert_eq!((window.start, window.len), (0, 2));

    // With default policy (`crisis_segment_count = 16`), 100K base + 15 1K L0 layers
    // converges far below the crisis threshold instead of stalling.
    segments = vec![seg(1, 100_000, 100_000)];
    for _ in 0..15 {
        segments.push(seg(0, 1_000, 1_000));
    }
    let mut rounds = 0usize;
    while let Some(window) = super::super::compaction::choose(
        &segments,
        0,
        policy,
        super::super::compaction::WindowCaps::NONE,
        &mut fits,
        &mut 0,
        &task,
    )
    .unwrap()
    {
        let range = window.start..window.start + window.len;
        let level = segments[range.clone()]
            .iter()
            .map(|s| s.level)
            .max()
            .unwrap();
        let target = (level + 1).min((policy.level_count().get() - 1).max(level));
        let vectors: usize = segments[range.clone()].iter().map(|s| s.vectors).sum();
        segments.splice(range, [seg(target, vectors, vectors)]);
        rounds += 1;
        assert!(rounds < 32);
    }
    assert!(segments.len() <= 2);
    assert_eq!(segments.iter().map(|s| s.vectors).sum::<usize>(), 115_000);
}
