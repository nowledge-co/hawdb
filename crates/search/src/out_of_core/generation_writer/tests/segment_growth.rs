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

fn manifest_bytes(root: &Path) -> u64 {
    fs::metadata(root.join(OUT_OF_CORE_MANIFEST_FILE))
        .unwrap()
        .len()
}

/// Every visible document is found once, with its latest revision.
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
/// one segment, so the old selector grew by two segments per attempt until
/// the manifest crossed its 1 MiB read cap.
#[test]
fn sustained_single_document_deltas_keep_segments_and_manifest_bounded() {
    let root = root_with_one_document("growth_sustained");
    let deltas = 1_500;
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

/// Mem's cadence (#2116): 40 to 100 replayed single-document transactions a
/// minute and a maintenance tick every 30 s running at most 16 merges, each
/// with HawDB's default policy (fan-in 2). Deterministic: one loop iteration
/// is one tick, with no sleeping.
#[test]
fn mem_cadence_keeps_the_manifest_far_below_its_read_cap() {
    let root = root_with_one_document("growth_mem_cadence");
    // Per 30 s tick: 20, 30, 40, 50, 35, 25 deltas (40 to 100 a minute).
    let arrivals = [20, 30, 40, 50, 35, 25];
    let ticks = 120; // one hour
    let mut sequence = 0;
    let (mut peak_segments, mut peak_bytes, mut merges) = (0, 0, 0);
    let mut after_tick = Vec::new();
    for tick in 0..ticks {
        for _ in 0..arrivals[tick % arrivals.len()] {
            sequence += 1;
            single_document_delta(&root, sequence);
        }
        peak_segments = peak_segments.max(segment_count(&root));
        peak_bytes = peak_bytes.max(manifest_bytes(&root));
        merges += merge_tick(&root, MERGES_PER_TICK);
        let bytes = manifest_bytes(&root);
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        let segments = reader.manifest.segments.len();
        let runs = reader.manifest.mutation_runs.len();
        drop(reader);
        after_tick.push((segments, runs, bytes));
        assert!(
            bytes < crate::out_of_core::MAX_OUT_OF_CORE_MANIFEST_BYTES / 8,
            "tick {tick}: {segments} segments, manifest {bytes} bytes"
        );
    }
    let steady = &after_tick[after_tick.len() - 12..];
    eprintln!(
        "mem cadence: {sequence} deltas over {ticks} ticks, {merges} merges, \
         peak {peak_segments} segments / {peak_bytes} manifest bytes before a tick's merges, \
         last 12 ticks after merges {steady:?}"
    );
    assert!(peak_segments <= 80, "{peak_segments}");
    assert!(
        steady.iter().all(|&(segments, _, _)| segments <= 16),
        "{steady:?}"
    );
    // Mutation runs are folded too: one update publishes one run.
    assert!(
        after_tick.iter().all(|&(_, runs, _)| runs <= 32),
        "{after_tick:?}"
    );
    assert!(
        peak_bytes < crate::out_of_core::MAX_OUT_OF_CORE_MANIFEST_BYTES / 4,
        "{peak_bytes}"
    );
    fs::remove_dir_all(root).unwrap();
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

/// An existing database with a level-1 backlog converges under continued
/// Mem-rate inflow, without a rebuild: the count falls every tick until it
/// reaches the bound, then stays there.
#[test]
fn existing_level_one_backlog_converges_without_rebuild() {
    let root = root_with_one_document("growth_backlog");
    let mut sequence = 0;
    while sequence < 300 {
        sequence += 1;
        single_document_delta(&root, sequence);
    }
    // 260 level-1 segments, then a 41-segment level-0 tail.
    set_levels(&root, |index| u32::from(index < 260));
    let mut counts = vec![segment_count(&root)];
    assert_eq!(counts[0], 301);
    for _ in 0..12 {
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
    let mut fits = |vectors: usize| Ok(vectors <= vector_bound);
    let Some(window) =
        super::super::compaction::choose(segments, 0, policy, &mut fits, &mut 0, &task).unwrap()
    else {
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

/// The production selector over a modelled manifest, for a day of Mem's
/// cadence and for a spike above it, with and without a binding DiskANN
/// bound (#2116: 30,775 vectors fit the default 128 MiB budget at d = 1024).
#[test]
fn modelled_day_of_mem_cadence_stays_bounded_with_and_without_the_vector_bound() {
    let policy = SearchOutOfCoreSegmentCompactionPolicy::default();
    for (name, arrivals, vector_bound) in [
        ("mem", &[20usize, 30, 40, 50, 35, 25][..], usize::MAX),
        ("spike", &[50, 120, 50, 120][..], usize::MAX),
        ("diskann-1024", &[20, 30, 40, 50, 35, 25][..], 30_775),
    ] {
        let mut segments = vec![modelled(0, 40_000, 1)];
        let (mut documents, mut peak, mut terminal_peak) = (1usize, 0usize, 0usize);
        let mut tail = Vec::new();
        let ticks = 2_880; // 24 hours of 30 s ticks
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
            hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound(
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
