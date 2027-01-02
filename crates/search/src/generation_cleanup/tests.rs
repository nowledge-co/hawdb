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
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{fs, io};

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[test]
fn lexical_manifest_retention_uses_lexical_not_out_of_core_generation() {
    for lexical in 1..=8 {
        for out_of_core in 1..=8 {
            let generations = SearchProjectionGenerations {
                lexical: Some(lexical),
                out_of_core: Some(out_of_core),
                ..SearchProjectionGenerations::default()
            };
            for generation in 1..=8 {
                let manifest =
                    CleanupCandidate::parse(format!("search_lexical.manifest.{generation}.hawdb"))
                        .unwrap();
                let artifact =
                    CleanupCandidate::parse(format!("search_lexical.{generation}.hawdb")).unwrap();
                assert_eq!(manifest.kind, CleanupArtifactKind::Lexical);
                assert_eq!(
                    manifest.is_obsolete(&generations),
                    artifact.is_obsolete(&generations)
                );
            }
        }
    }
    let quarantined =
        CleanupCandidate::parse("search_lexical.manifest.7.hawdb.corrupt.123.456".to_string())
            .unwrap();
    assert_eq!(quarantined.kind, CleanupArtifactKind::Lexical);
    assert!(quarantined.is_obsolete(&SearchProjectionGenerations::default()));
    let legacy_quarantined = CleanupCandidate::parse(
        "search_projection_segments.7.hawdb.corrupt.1700000000000".to_string(),
    )
    .unwrap();
    assert_eq!(legacy_quarantined.kind, CleanupArtifactKind::OutOfCore);
    assert!(legacy_quarantined.is_obsolete(&SearchProjectionGenerations::default()));
    assert!(CleanupCandidate::parse(
        "search_lexical.manifest.7.hawdb.corrupt.unknown.9".to_string()
    )
    .is_none());
    assert!(CleanupCandidate::parse("search_lexical.manifest.hawdb".to_string()).is_none());
}

#[test]
fn retained_generation_sets_preserve_manifest_referenced_artifacts() {
    let root = test_root("retained-generations");
    fs::create_dir_all(&root).unwrap();
    for generation in [1, 2, 5, 8, 9, 10] {
        for prefix in [
            "search_lexical.",
            "search_lexical.manifest.",
            "search_rabitq.",
            "search_projection_segments.",
            "search_projection_segment_payloads.",
            "search_projection_mutation_run.",
        ] {
            fs::write(
                root.join(format!("{prefix}{generation}.hawdb")),
                b"artifact",
            )
            .unwrap();
        }
    }
    let retained = std::collections::BTreeSet::from([2, 5]);
    let generations = SearchProjectionGenerations {
        lexical: Some(10),
        out_of_core: Some(10),
        rabitq: Some(10),
        retained_lexical: retained.clone(),
        retained_out_of_core: retained.clone(),
        retained_mutation_runs: retained.clone(),
        retained_rabitq: retained,
        ..Default::default()
    };

    let report = SearchProjectionCleanupState::default().run(
        &root,
        generations,
        SearchProjectionCleanupOptions::default(),
    );
    assert_eq!(report.deleted_files, 12);
    for generation in [2, 5, 9, 10] {
        for prefix in [
            "search_lexical.",
            "search_lexical.manifest.",
            "search_rabitq.",
            "search_projection_segments.",
            "search_projection_segment_payloads.",
            "search_projection_mutation_run.",
        ] {
            assert!(root.join(format!("{prefix}{generation}.hawdb")).exists());
        }
    }
    fs::remove_dir_all(root).unwrap();
}
#[test]
fn failed_deletion_is_observable_and_retryable_without_removing_previous_generation() {
    let root = test_root("retry");
    fs::create_dir_all(&root).unwrap();
    for name in [
        "search_lexical.1.hawdb",
        "search_lexical.2.hawdb",
        "search_lexical.3.hawdb",
        "search_rabitq.1.hawdb",
        "search_rabitq.2.hawdb",
        "search_rabitq.3.hawdb",
        "search_projection_segments.1.hawdb",
        "search_projection_segments.2.hawdb",
        "search_projection_segments.3.hawdb",
    ] {
        fs::write(root.join(name), b"artifact").unwrap();
    }
    let generations = SearchProjectionGenerations {
        lexical: Some(3),
        out_of_core: Some(3),
        rabitq: Some(3),
        ..SearchProjectionGenerations::default()
    };
    let mut state = SearchProjectionCleanupState::default();
    let first = state.run_with_remover(
        &root,
        generations.clone(),
        SearchProjectionCleanupOptions::default(),
        |path| {
            if path.ends_with("search_lexical.1.hawdb") {
                Err(io::Error::new(io::ErrorKind::PermissionDenied, "pinned"))
            } else {
                fs::remove_file(path)
            }
        },
    );

    assert_eq!(first.deleted_files, 2);
    assert_eq!(first.delete_failures, 1);
    assert_eq!(first.deferred_files, 1);
    assert_eq!(first.pending_after, 1);
    assert!(first.retry_required);
    for name in [
        "search_lexical.2.hawdb",
        "search_lexical.3.hawdb",
        "search_rabitq.2.hawdb",
        "search_rabitq.3.hawdb",
        "search_projection_segments.2.hawdb",
        "search_projection_segments.3.hawdb",
    ] {
        assert!(root.join(name).exists(), "{name} must be retained");
    }

    let retried = state.run(
        &root,
        generations,
        SearchProjectionCleanupOptions::default(),
    );

    assert_eq!(retried.pending_before, 1);
    assert_eq!(retried.deleted_files, 1);
    assert_eq!(retried.pending_after, 0);
    assert!(!retried.retry_required);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn pending_retry_queue_is_bounded_and_reports_overflow() {
    let root = test_root("bounded");
    fs::create_dir_all(&root).unwrap();
    for generation in 1..=8 {
        fs::write(
            root.join(format!("search_lexical.{generation}.hawdb")),
            b"artifact",
        )
        .unwrap();
    }
    let generations = SearchProjectionGenerations {
        lexical: Some(10),
        ..SearchProjectionGenerations::default()
    };
    let mut state = SearchProjectionCleanupState::default();
    let report = state.run_with_remover(
        &root,
        generations,
        SearchProjectionCleanupOptions {
            max_pending_files: NonZeroUsize::new(2).unwrap(),
            max_delete_attempts: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        },
        |_| Err(io::Error::new(io::ErrorKind::PermissionDenied, "pinned")),
    );

    assert_eq!(report.delete_attempts, 2);
    assert_eq!(report.pending_after, 2);
    assert_eq!(report.queue_overflow_files, 6);
    assert_eq!(report.deferred_files, 8);
    assert!(report.retry_required);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn queued_candidate_is_revalidated_before_retry() {
    let root = test_root("revalidate");
    fs::create_dir_all(&root).unwrap();
    let artifact = root.join("search_lexical.1.hawdb");
    fs::write(&artifact, b"artifact").unwrap();
    let mut state = SearchProjectionCleanupState::default();
    let first = state.run_with_remover(
        &root,
        SearchProjectionGenerations {
            lexical: Some(3),
            ..SearchProjectionGenerations::default()
        },
        SearchProjectionCleanupOptions::default(),
        |_| Err(io::Error::new(io::ErrorKind::PermissionDenied, "pinned")),
    );
    assert_eq!(first.pending_after, 1);

    let second = state.run_with_remover(
        &root,
        SearchProjectionGenerations {
            lexical: Some(2),
            ..SearchProjectionGenerations::default()
        },
        SearchProjectionCleanupOptions::default(),
        |_| panic!("retained candidate must not be deleted"),
    );

    assert_eq!(second.pending_before, 1);
    assert_eq!(second.pending_after, 0);
    assert!(artifact.exists());
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn quarantined_generation_is_deleted_without_removing_the_live_artifact() {
    let root = test_root("quarantine");
    fs::create_dir_all(&root).unwrap();
    let live = root.join("search_rabitq.7.hawdb");
    let quarantined = root.join("search_rabitq.7.hawdb.corrupt.42.9");
    let malformed = root.join("search_rabitq.7.hawdb.corrupt.unknown.9");
    fs::write(&live, b"live").unwrap();
    fs::write(&quarantined, b"corrupt").unwrap();
    fs::write(&malformed, b"unrecognized").unwrap();

    let report = SearchProjectionCleanupState::default().run(
        &root,
        SearchProjectionGenerations {
            rabitq: Some(7),
            ..SearchProjectionGenerations::default()
        },
        SearchProjectionCleanupOptions::default(),
    );

    assert_eq!(report.eligible_files, 1);
    assert_eq!(report.deleted_files, 1);
    assert!(live.exists());
    assert!(!quarantined.exists());
    assert!(malformed.exists());
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn cleanup_preserves_the_externally_owned_records() {
    let root = test_root("ownership-record");
    fs::create_dir_all(&root).unwrap();
    let record = root.join(crate::EXTERNALLY_OWNED_KINDS_MARKER);
    let temporary = root.join(format!("{}.tmp.7", crate::EXTERNALLY_OWNED_KINDS_MARKER));
    let rows = root.join(crate::EXTERNALLY_OWNED_ROWS_MARKER);
    let obsolete = root.join("search_rabitq.7.hawdb.corrupt.42.9");
    fs::write(&rows, b"rows").unwrap();
    fs::write(&record, b"record").unwrap();
    fs::write(&temporary, b"temporary").unwrap();
    fs::write(&obsolete, b"obsolete").unwrap();
    assert!(CleanupCandidate::parse(crate::EXTERNALLY_OWNED_KINDS_MARKER.to_string()).is_none());

    let report = SearchProjectionCleanupState::default().run(
        &root,
        SearchProjectionGenerations {
            rabitq: Some(7),
            ..SearchProjectionGenerations::default()
        },
        SearchProjectionCleanupOptions::default(),
    );

    assert_eq!(report.deleted_files, 1);
    assert!(!obsolete.exists());
    assert!(record.exists());
    assert!(rows.exists());
    assert!(temporary.exists());
    fs::remove_dir_all(root).unwrap();
}

fn test_root(name: &str) -> std::path::PathBuf {
    let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    crate::test_temp_dir().join(format!(
        "hawdb-search-projection-cleanup-{name}-{}-{sequence}",
        std::process::id()
    ))
}

#[test]
fn explicit_vector_references_override_a_remove_all_hint() {
    let candidate = CleanupCandidate::parse("search_rabitq.5.hawdb".to_string()).unwrap();
    let generations = SearchProjectionGenerations {
        rabitq_remove_all: true,
        retained_rabitq: BTreeSet::from([5]),
        ..Default::default()
    };
    assert!(!candidate.is_obsolete(&generations));
}

#[test]
fn publication_deferral_bounds_retry_names_and_next_sweep_rediscovers_omissions() {
    let root = test_root("publication_deferral_queue");
    fs::create_dir_all(&root).unwrap();
    for generation in 1..=3 {
        fs::write(
            root.join(format!("search_lexical.{generation}.hawdb")),
            b"artifact",
        )
        .unwrap();
    }
    let mut state = SearchProjectionCleanupState::default();
    let generations = SearchProjectionGenerations {
        lexical: Some(10),
        ..Default::default()
    };
    let initial = state.run_with_remover(
        &root,
        generations.clone(),
        SearchProjectionCleanupOptions::default(),
        |_| Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
    );
    assert_eq!(initial.pending_after, 3);
    let options = SearchProjectionCleanupOptions {
        max_pending_files: NonZeroUsize::new(1).unwrap(),
        ..Default::default()
    };
    let deferred = state.defer_for_publication(options);
    assert_eq!(deferred.pending_before, 3);
    assert_eq!(deferred.pending_after, 1);
    assert_eq!(deferred.queue_overflow_files, 2);
    assert_eq!(deferred.delete_attempts, 0);
    assert_eq!(fs::read_dir(&root).unwrap().count(), 3);
    let retried = state.run(&root, generations, options);
    assert_eq!(retried.deleted_files, 3);
    assert_eq!(retried.pending_after, 0);
    assert!(!retried.retry_required);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn uncertain_closure_retains_quarantine_evidence_and_normal_artifacts() {
    let root = test_root("uncertain_quarantine");
    fs::create_dir_all(&root).unwrap();
    let names = [
        "search_rabitq.5.hawdb",
        "search_lexical.manifest.7.hawdb.corrupt.123.456",
    ];
    for name in names {
        fs::write(root.join(name), b"evidence").unwrap();
    }
    let report = SearchProjectionCleanupState::default().run(
        &root,
        SearchProjectionGenerations {
            rabitq_remove_all: true,
            out_of_core_discovery_failed: true,
            ..Default::default()
        },
        Default::default(),
    );
    assert_eq!(report.delete_attempts, 0);
    assert!(report.retry_required);
    for name in names {
        assert!(root.join(name).exists());
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn unverified_resident_vector_retention_preserves_artifacts_and_reports_retry() {
    let root = test_root("unverified_resident_vector");
    fs::create_dir_all(&root).unwrap();
    let names = [
        "search_rabitq.1.hawdb",
        "search_rabitq.1.hawdb.corrupt.42.9",
    ];
    for name in names {
        fs::write(root.join(name), b"retained evidence").unwrap();
    }
    let generations = SearchProjectionGenerations {
        rabitq_remove_all: true,
        rabitq_discovery_failed: true,
        ..Default::default()
    };
    let mut state = SearchProjectionCleanupState::default();
    let report = state.run(&root, generations.clone(), Default::default());
    assert!(report.retry_required);
    assert_eq!(report.generation_discovery_failures, 1);
    assert_eq!(
        report.failure_kinds.get("rabitq_retention_unverified"),
        Some(&1)
    );
    assert_eq!(report.delete_attempts, 0);
    let task = hawdb_core::RuntimeTaskContext::default();
    let memory = crate::build_memory::BuildMemory::new(&task).unwrap();
    let report = once::PreparedCleanup::prepare(&root, &memory, &task)
        .unwrap()
        .run(&root, generations, Default::default(), &task);
    assert!(report.retry_required);
    assert_eq!(report.deleted_files, 0);
    for name in names {
        assert_eq!(fs::read(root.join(name)).unwrap(), b"retained evidence");
    }
    fs::remove_dir_all(root).unwrap();
}

/// #2116: a mutation run is retained by the manifest's mutation-run
/// references alone, not by a content segment of the same generation, and a
/// run at or beyond the previous generation (being written, or not yet
/// published) is never a candidate.
#[test]
fn mutation_runs_are_judged_by_their_own_references() {
    let generations = SearchProjectionGenerations {
        out_of_core: Some(10),
        retained_out_of_core: std::collections::BTreeSet::from([3, 5]),
        retained_mutation_runs: std::collections::BTreeSet::from([5]),
        ..Default::default()
    };
    let run = |generation: u64| {
        CleanupCandidate::parse(format!("search_projection_mutation_run.{generation}.hawdb"))
            .unwrap()
    };
    let content = |generation: u64| {
        CleanupCandidate::parse(format!("search_projection_segments.{generation}.hawdb")).unwrap()
    };
    assert_eq!(run(3).kind, CleanupArtifactKind::MutationRun);
    // Content of generation 3 is live; the run of generation 3 is not.
    assert!(!content(3).is_obsolete(&generations));
    assert!(run(3).is_obsolete(&generations));
    assert!(!run(5).is_obsolete(&generations));
    assert!(run(8).is_obsolete(&generations));
    // Previous, current and newer generations: never candidates.
    for generation in [9, 10, 11, 12, 1_000] {
        assert!(!run(generation).is_obsolete(&generations), "{generation}");
    }
    // Without a verified closure nothing is a candidate.
    let unverified = SearchProjectionGenerations {
        out_of_core_discovery_failed: true,
        ..generations
    };
    assert!(!run(3).is_obsolete(&unverified));
}

#[test]
fn default_cleanup_reclaims_more_than_256_obsolete_files_in_one_pass() {
    let root = test_root("over-256-default");
    fs::create_dir_all(&root).unwrap();
    for generation in 1..=320 {
        fs::write(
            root.join(format!("search_lexical.{generation}.hawdb")),
            b"obsolete",
        )
        .unwrap();
    }
    let retained = root.join("search_lexical.400.hawdb");
    fs::write(&retained, b"active").unwrap();

    let generations = SearchProjectionGenerations {
        lexical: Some(400),
        ..Default::default()
    };
    let report = SearchProjectionCleanupState::default().run(
        &root,
        generations,
        SearchProjectionCleanupOptions::default(),
    );
    assert!(!report.retry_required, "{report:?}");
    assert_eq!(report.deleted_files, 320, "{report:?}");
    assert_eq!(report.pending_after, 0, "{report:?}");
    assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
    assert!(retained.exists());
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn bounded_cleanup_converges_across_batches_above_max_pending_files() {
    let root = test_root("bounded-batch-convergence");
    fs::create_dir_all(&root).unwrap();
    for generation in 1..=320 {
        fs::write(
            root.join(format!("search_lexical.{generation}.hawdb")),
            b"obsolete",
        )
        .unwrap();
    }
    let retained = root.join("search_lexical.400.hawdb");
    fs::write(&retained, b"active").unwrap();

    let generations = SearchProjectionGenerations {
        lexical: Some(400),
        ..Default::default()
    };
    let options = SearchProjectionCleanupOptions {
        max_pending_files: NonZeroUsize::new(64).unwrap(),
        max_delete_attempts: NonZeroUsize::new(64).unwrap(),
        ..Default::default()
    };
    let mut state = SearchProjectionCleanupState::default();
    let mut total_deleted = 0usize;
    let mut passes = 0usize;
    loop {
        passes += 1;
        let report = state.run(&root, generations.clone(), options);
        total_deleted += report.deleted_files;
        if !report.retry_required {
            assert_eq!(report.pending_after, 0, "{report:?}");
            break;
        }
        assert_eq!(report.deleted_files, 64, "pass {passes}: {report:?}");
        assert_eq!(report.pending_after, 64, "pass {passes}: {report:?}");
        assert!(passes < 10, "cleanup failed to converge: {report:?}");
    }
    assert_eq!(passes, 5);
    assert_eq!(total_deleted, 320);
    assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
    assert!(retained.exists());
    fs::remove_dir_all(root).unwrap();
}
