// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! #2116: mutation-run files are retained by the manifest's own mutation-run
//! references, never by a content segment sharing their generation, and
//! cleanup never removes a run that is being written or about to be
//! published.

use super::*;
use crate::{
    SearchOutOfCoreReader, SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow,
};
use std::path::Path;

fn row(number: usize, revision: usize) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("{number:06}"),
        title: format!("run cleanup {number}"),
        body: format!("mutation run cleanup revision {revision}"),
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

/// A single-document delta; every fifth one updates an earlier document, so
/// it publishes a mutation run beside its content segment.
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

fn pairwise() -> SearchOutOfCoreSegmentCompactionPolicy {
    SearchOutOfCoreSegmentCompactionPolicy::new(
        std::num::NonZeroUsize::new(2).unwrap(),
        std::num::NonZeroU64::new(256 * 1024 * 1024).unwrap(),
    )
    .unwrap()
}

/// Runs up to `budget` merges, stopping when none is eligible.
fn merge_tick(root: &Path, budget: usize) -> usize {
    for merged in 0..budget {
        let reader = SearchOutOfCoreReader::open(root).unwrap();
        if SearchOutOfCoreGenerationWriter::compact_segments(
            &reader,
            pairwise(),
            Default::default(),
        )
        .unwrap()
        .is_none()
        {
            return merged;
        }
    }
    budget
}

/// Rewrites the active manifest's segment levels in place.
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

/// Every referenced run exists, and no unreferenced run older than the
/// previous generation remains.
fn assert_run_closure(root: &Path) {
    let reader = SearchOutOfCoreReader::open(root).unwrap();
    let referenced: std::collections::BTreeSet<_> = reader
        .manifest
        .mutation_runs
        .iter()
        .map(|run| run.file.clone())
        .collect();
    let retained = previous_selector_runs(root);
    let current = reader.manifest.generation;
    let files = mutation_run_files(root);
    for name in &referenced {
        assert!(files.iter().any(|(_, file)| file == name), "{name} deleted");
    }
    let leaked: Vec<_> = files
        .iter()
        .filter(|(generation, name)| {
            *generation + 1 < current && !referenced.contains(name) && !retained.contains(name)
        })
        .collect();
    assert!(leaked.is_empty(), "generation {current}: leaked {leaked:?}");
}

/// Mutation runs of the previous selector, whose closure is retained for
/// open-time fallback.
fn previous_selector_runs(root: &Path) -> std::collections::BTreeSet<String> {
    fs::read(root.join(crate::out_of_core::PREVIOUS_MANIFEST_FILE))
        .ok()
        .and_then(|bytes| crate::out_of_core::SearchOutOfCoreManifestBody::decode(&bytes).ok())
        .map(|previous| {
            previous
                .mutation_runs
                .into_iter()
                .map(|run| run.file)
                .collect()
        })
        .unwrap_or_default()
}

fn mutation_run_files(root: &Path) -> Vec<(u64, String)> {
    let mut files: Vec<_> = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter_map(|name| {
            let generation = name
                .strip_prefix("search_projection_mutation_run.")?
                .strip_suffix(".hawdb")?
                .parse()
                .ok()?;
            Some((generation, name))
        })
        .collect();
    files.sort();
    files
}

/// A mutation run dropped from the manifest by a compaction is reclaimed
/// even while a content segment of the same generation stays active, and a
/// run left by an interrupted publication is neither adopted nor leaked.
#[test]
fn unreferenced_mutation_runs_are_reclaimed_and_referenced_runs_survive_a_crash() {
    let root = root_with_one_document("run_cleanup_reclaim");
    let upsert = |root: &Path, number: usize, revision: usize| {
        let reader = SearchOutOfCoreReader::open(root).unwrap();
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            SearchProjectionDelta {
                upserts: vec![row(number, revision)],
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
    };
    // [s0: 0][s1: 1][s2: 1 updated]: the update publishes content segment s2
    // and a mutation run (retracting 1 in s1) of the same generation.
    upsert(&root, 1, 1);
    upsert(&root, 1, 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.manifest.mutation_runs.len(), 1);
    let run = reader.manifest.mutation_runs[0].clone();
    assert_eq!(reader.manifest.segments[2].generation, run.generation);
    drop(reader);
    // Merge [s0, s1] alone: it absorbs the retraction and drops the run,
    // while s2, sharing the run's generation, stays active.
    set_levels(&root, |index| u32::from(index == 2));
    merge_tick(&root, 1);
    upsert(&root, 2, 3);
    upsert(&root, 3, 4);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(reader.manifest.mutation_runs.is_empty());
    assert!(reader
        .manifest
        .segments
        .iter()
        .any(|segment| segment.generation == run.generation));
    drop(reader);
    assert!(
        !root.join(&run.file).exists(),
        "{} outlived its manifest reference",
        run.file
    );

    let check = |root: &Path| {
        let reader = SearchOutOfCoreReader::open(root).unwrap();
        let referenced: std::collections::BTreeSet<_> = reader
            .manifest
            .mutation_runs
            .iter()
            .map(|run| run.file.clone())
            .collect();
        let retained = previous_selector_runs(root);
        let current = reader.manifest.generation;
        let files = mutation_run_files(root);
        for name in &referenced {
            assert!(files.iter().any(|(_, file)| file == name), "{name} deleted");
        }
        let leaked: Vec<_> = files
            .iter()
            .filter(|(generation, name)| {
                *generation + 1 < current && !referenced.contains(name) && !retained.contains(name)
            })
            .collect();
        assert!(leaked.is_empty(), "generation {current}: leaked {leaked:?}");
    };
    // Compactions rewrite the mutation closure; later publications clean up.
    for sequence in 5..=40 {
        single_document_delta(&root, sequence);
        merge_tick(&root, 2);
    }
    check(&root);

    // A crash after a run was linked into the root but before the head
    // naming it was written leaves a run of the next generation.
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let next = reader.manifest.generation + 1;
    let source = reader
        .manifest
        .mutation_runs
        .first()
        .map(|run| run.file.clone());
    drop(reader);
    let orphan = format!("search_projection_mutation_run.{next}.hawdb");
    match source {
        Some(source) => fs::copy(root.join(source), root.join(&orphan)).map(|_| ()),
        None => fs::write(root.join(&orphan), b"interrupted"),
    }
    .unwrap();
    // Reopen: the orphan is not part of the closure and nothing referenced
    // is lost.
    check(&root);
    for sequence in 41..=60 {
        single_document_delta(&root, sequence);
        merge_tick(&root, 2);
    }
    check(&root);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(reader
        .manifest
        .mutation_runs
        .iter()
        .all(|run| root.join(&run.file).is_file()));
    assert!(reader.manifest.generation > next + 1);
    drop(reader);
    assert!(
        !root.join(&orphan).exists()
            || SearchOutOfCoreReader::open(&root)
                .unwrap()
                .manifest
                .mutation_runs
                .iter()
                .any(|run| run.file == orphan)
    );
    fs::remove_dir_all(root).unwrap();
}

/// A run whose generation is newer than the published manifest (written by
/// a publication that has not written its head yet, or left by one that
/// crashed before it) is never a deletion candidate: not by the candidate
/// rule, and not by a complete cleanup pass after later publications that
/// stay below its generation.
#[test]
fn runs_newer_than_the_published_manifest_are_never_cleanup_candidates() {
    // The candidate rule itself is pinned by
    // `generation_cleanup::tests::mutation_runs_are_judged_by_their_own_references`.
    let root = root_with_one_document("run_cleanup_newer");
    for sequence in 1..=4 {
        single_document_delta(&root, sequence);
    }
    let current = SearchOutOfCoreReader::open(&root)
        .unwrap()
        .manifest
        .generation;
    // Two publications follow; plant runs beyond both.
    let planted: Vec<_> = [current + 3, current + 4, current + 50]
        .into_iter()
        .map(|generation| {
            let name = format!("search_projection_mutation_run.{generation}.hawdb");
            fs::write(root.join(&name), b"written, not yet published").unwrap();
            name
        })
        .collect();
    for sequence in 5..=6 {
        single_document_delta(&root, sequence);
    }
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.manifest.generation, current + 2);
    let report = reader.retry_projection_cleanup(Default::default());
    assert!(!report.retry_required, "{report:?}");
    drop(reader);
    for name in &planted {
        assert!(root.join(name).exists(), "{name} was deleted");
    }
    assert_run_closure(&root);
    fs::remove_dir_all(root).unwrap();
}

/// Files a publication has already linked into the root but that no
/// published manifest references yet (a compaction rewriting the mutation
/// closure, stopped between installing its content and writing its head)
/// are never deleted by a cleanup attempted at that moment: the attempt
/// defers under the publication's exclusion, and the files are published.
#[test]
fn cleanup_during_an_unpublished_compaction_deletes_nothing() {
    let root = root_with_one_document("run_cleanup_in_progress");
    for sequence in 1..=9 {
        single_document_delta(&root, sequence);
    }
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(!reader.manifest.mutation_runs.is_empty());
    let before = reader.manifest.generation;
    let files_before: std::collections::BTreeSet<_> = fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let observed = std::rc::Rc::new(std::cell::RefCell::new(None));
    let seen = observed.clone();
    super::super::publication::AFTER_CONTENT_INSTALL.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move |root: &Path| {
            // The new generation's content is in the root; the head still
            // names the previous generation.
            let installed: Vec<String> = fs::read_dir(root)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .filter(|name| name.contains(&format!(".{}.hawdb", before + 1)))
                .collect();
            assert!(!installed.is_empty());
            let report = SearchOutOfCoreReader::open(root)
                .unwrap()
                .retry_projection_cleanup(Default::default());
            for name in &installed {
                assert!(root.join(name).exists(), "{name} deleted mid-publication");
            }
            *seen.borrow_mut() = Some((report, installed));
        }));
    });
    // Pairwise merge of the head pair, whose range holds the update targets.
    let report =
        SearchOutOfCoreGenerationWriter::compact_segments(&reader, pairwise(), Default::default())
            .unwrap()
            .expect("a merge");
    drop(reader);
    let (cleanup, installed) = observed.borrow_mut().take().expect("hook ran");
    assert_eq!(cleanup.deleted_files, 0, "{cleanup:?}");
    assert!(cleanup.retry_required, "{cleanup:?}");
    assert_eq!(report.build().generation, before + 1);
    // Everything that existed before, and everything installed, survived
    // the attempted pass; the files the merge superseded are the only
    // candidates the publication's own cleanup removed.
    for name in &installed {
        assert!(root.join(name).exists(), "{name}");
    }
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    for run in &reader.manifest.mutation_runs {
        assert!(root.join(&run.file).exists(), "{}", run.file);
    }
    for name in files_before {
        if name.starts_with("search_projection_mutation_run.") {
            let referenced = reader
                .manifest
                .mutation_runs
                .iter()
                .any(|run| run.file == name);
            let generation: u64 = name
                .trim_start_matches("search_projection_mutation_run.")
                .trim_end_matches(".hawdb")
                .parse()
                .unwrap();
            assert!(
                referenced
                    || generation + 1 < reader.manifest.generation
                    || root.join(&name).exists(),
                "{name}"
            );
        }
    }
    drop(reader);
    assert_run_closure(&root);
    fs::remove_dir_all(root).unwrap();
}

/// Cleanup passes racing a writer that publishes deltas, updates and
/// rewriting compactions never delete a live or about-to-be-published run:
/// after every publication the writer's next reader opens the complete
/// closure (every referenced run file present and readable) and finds every
/// document's latest revision.
#[test]
fn cleanup_racing_publications_never_deletes_a_live_run() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    let root = root_with_one_document("run_cleanup_race");
    let stop = Arc::new(AtomicBool::new(false));
    let passes = Arc::new(AtomicUsize::new(0));
    let deleted = Arc::new(AtomicUsize::new(0));
    let cleaner = {
        let (root, stop, passes, deleted) =
            (root.clone(), stop.clone(), passes.clone(), deleted.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::Acquire) {
                // A reader may fail to open only while its generation is
                // replaced; cleanup itself must never fail the writer.
                if let Ok(reader) = SearchOutOfCoreReader::open(&root) {
                    let report = reader.retry_projection_cleanup(Default::default());
                    deleted.fetch_add(report.deleted_files, Ordering::Relaxed);
                    passes.fetch_add(1, Ordering::Relaxed);
                }
            }
        })
    };
    // A publication that meets a cleanup pass holding the publication
    // exclusion is refused before it writes anything; the writer retries.
    let busy = |error: &crate::HawDBError| matches!(error, crate::HawDBError::ProjectionBusy);
    let mut refused = 0;
    let mut latest = std::collections::BTreeMap::from([(0usize, None)]);
    for sequence in 1..=150 {
        let number = if sequence % 5 == 4 {
            sequence / 2
        } else {
            sequence
        };
        loop {
            let reader = SearchOutOfCoreReader::open(&root).unwrap();
            match SearchOutOfCoreGenerationWriter::prepare_delta(
                &reader,
                SearchProjectionDelta {
                    upserts: vec![row(number, sequence)],
                    ..Default::default()
                },
                Default::default(),
            )
            .and_then(|delta| delta.finish().map(|_| ()))
            {
                Ok(()) => break,
                Err(error) if busy(&error) => refused += 1,
                Err(error) => panic!("{error}"),
            }
        }
        latest.insert(number, Some(sequence));
        if sequence % 3 == 0 {
            loop {
                let reader = SearchOutOfCoreReader::open(&root).unwrap();
                match SearchOutOfCoreGenerationWriter::compact_segments(
                    &reader,
                    pairwise(),
                    Default::default(),
                ) {
                    Ok(_) => break,
                    Err(error) if busy(&error) => refused += 1,
                    Err(error) => panic!("{error}"),
                }
            }
        }
        // Invariant: the published closure opens and every referenced run
        // is present.
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        for run in &reader.manifest.mutation_runs {
            assert!(root.join(&run.file).exists(), "{} deleted", run.file);
        }
        if sequence % 25 == 0 {
            for (&number, &revision) in &latest {
                let id = format!("memory:{number:06}");
                let found = reader
                    .lookup_documents(std::slice::from_ref(&id))
                    .unwrap()
                    .documents;
                assert_eq!(found.len(), 1, "{id}");
                if let Some(revision) = revision {
                    assert_eq!(
                        found[0].content,
                        format!("mutation run cleanup revision {revision}")
                    );
                }
            }
        }
    }
    stop.store(true, Ordering::Release);
    cleaner.join().unwrap();
    eprintln!(
        "race: {} concurrent cleanup passes deleted {} files; {refused} publications refused and retried",
        passes.load(Ordering::Relaxed),
        deleted.load(Ordering::Relaxed)
    );
    assert!(passes.load(Ordering::Relaxed) > 0);
    assert_run_closure(&root);
    fs::remove_dir_all(root).unwrap();
}
