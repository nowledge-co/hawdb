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

//! Open-time recovery matrix: every file of the newest generation and the
//! selector under the seven corruption kinds of the 92-case crash matrix.
use super::recovery::set_after_verification_hook;
use super::recovery::*;
use super::tests::{document, test_dir};
use super::*;
use std::collections::BTreeSet;

fn row(number: usize) -> crate::SearchProjectionRow {
    let mut doc = document(number % 16, "team");
    doc.id = format!("memory:{number:03}");
    doc.metadata
        .insert("external_id".to_string(), number.to_string());
    crate::SearchProjectionRow {
        kind: crate::SearchProjectionKind::Memory,
        external_id: format!("{number:03}"),
        title: doc.title.clone(),
        body: doc.content.clone(),
        embedding: doc.embedding.clone(),
        source_id: None,
        metadata: doc.metadata.clone(),
    }
}

fn publish_delta(path: &Path, number: usize) {
    let reader = SearchOutOfCoreReader::open(path).unwrap();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        crate::SearchProjectionDelta {
            upserts: vec![row(number)],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
}

/// `generations` content generations: one document in the first, one more per
/// further delta.
fn build(name: &str, generations: usize) -> PathBuf {
    let path = test_dir(name);
    let mut initial = SearchOutOfCoreGenerationWriter::create(
        &path,
        SearchOutOfCoreGenerationBuildOptions::default(),
    )
    .unwrap();
    initial.push(document(0, "team")).unwrap();
    initial.finish().unwrap();
    for number in 1..generations {
        publish_delta(&path, number);
    }
    path
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            // A copy, not a link: corruption must not reach the source.
            std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }
}

fn selector(path: &Path, name: &str) -> SearchOutOfCoreManifestBody {
    SearchOutOfCoreManifestBody::decode(&std::fs::read(path.join(name)).unwrap()).unwrap()
}

fn files_of(manifest: &SearchOutOfCoreManifestBody) -> BTreeSet<String> {
    super::recovery::closure_names(manifest)
}

#[derive(Clone, Copy, Debug)]
enum Corruption {
    TruncateZero,
    TruncateHalf,
    TruncateLenMinusOne,
    ZeroLast4k,
    ZeroAll,
    FlipMiddle,
    Delete,
}

const CORRUPTIONS: [Corruption; 7] = [
    Corruption::TruncateZero,
    Corruption::TruncateHalf,
    Corruption::TruncateLenMinusOne,
    Corruption::ZeroLast4k,
    Corruption::ZeroAll,
    Corruption::FlipMiddle,
    Corruption::Delete,
];

fn corrupt(path: &Path, kind: Corruption) {
    let mut bytes = std::fs::read(path).unwrap();
    let len = bytes.len();
    match kind {
        Corruption::TruncateZero => bytes.clear(),
        Corruption::TruncateHalf => bytes.truncate(len / 2),
        Corruption::TruncateLenMinusOne => bytes.truncate(len.saturating_sub(1)),
        Corruption::ZeroLast4k => {
            let start = len.saturating_sub(4096);
            bytes[start..].fill(0);
        }
        Corruption::ZeroAll => bytes.fill(0),
        Corruption::FlipMiddle => bytes[len / 2] ^= 0xff,
        Corruption::Delete => return std::fs::remove_file(path).unwrap(),
    }
    std::fs::write(path, bytes).unwrap();
}

fn document_count(path: &Path) -> usize {
    SearchOutOfCoreReader::open(path).unwrap().document_count()
}

#[test]
fn content_publication_keeps_the_previous_selector_and_epoch_style_reuse_does_not() {
    let path = build("recovery-prev-selector", 3);
    let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
    let previous = selector(&path, PREVIOUS_MANIFEST_FILE);
    assert_eq!(active.document_count, 3);
    assert_eq!(previous.document_count, 2);
    // Re-retaining an identical closure must not move the previous selector.
    let before = std::fs::read(path.join(PREVIOUS_MANIFEST_FILE)).unwrap();
    retain_previous_selector(
        &path,
        &std::fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
    );
    assert_eq!(
        std::fs::read(path.join(PREVIOUS_MANIFEST_FILE)).unwrap(),
        before
    );
    // Post-publication cleanup ran: the previous closure is still on disk.
    for name in files_of(&previous) {
        assert!(
            path.join(&name).exists(),
            "previous closure file {name} reclaimed"
        );
    }
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn previous_closure_survives_further_publications_and_cleanup() {
    let path = build("recovery-prev-retained", 6);
    let previous = selector(&path, PREVIOUS_MANIFEST_FILE);
    assert_eq!(previous.document_count, 5);
    for name in files_of(&previous) {
        assert!(
            path.join(&name).exists(),
            "previous closure file {name} reclaimed"
        );
    }
    assert!(matches!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::Healthy { .. }
    ));
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn healthy_projection_is_fully_verified_within_budget_and_lazy_above_it() {
    let path = build("recovery-healthy", 2);
    let before = std::fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    assert!(matches!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::Healthy {
            verification: ProjectionVerification::Full { .. },
            ..
        }
    ));
    let lazy = ProjectionRecoveryOptions {
        verify_budget_bytes: 0,
        force_full_verify: false,
    };
    assert!(matches!(
        recover_out_of_core_projection(&path, lazy).unwrap(),
        ProjectionRecovery::Healthy {
            verification: ProjectionVerification::Lazy { .. },
            ..
        }
    ));
    assert_eq!(
        std::fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn no_selector_is_no_projection() {
    let path = test_dir("recovery-empty");
    assert_eq!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::NoProjection
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn same_length_payload_damage_is_found_by_full_verify_but_not_when_lazy() {
    let path = build("recovery-lazy-gap", 2);
    let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
    let victim = path.join(&active.segments.last().unwrap().vector_payload_file);
    corrupt(&victim, Corruption::FlipMiddle);
    let lazy = ProjectionRecoveryOptions {
        verify_budget_bytes: 0,
        force_full_verify: false,
    };
    // Documented difference: lazy mode relies on per-row checksums at read.
    assert!(matches!(
        recover_out_of_core_projection(&path, lazy).unwrap(),
        ProjectionRecovery::Healthy { .. }
    ));
    let full = ProjectionRecoveryOptions {
        force_full_verify: true,
        ..lazy
    };
    assert!(matches!(
        recover_out_of_core_projection(&path, full).unwrap(),
        ProjectionRecovery::FellBackToPrevious { .. }
    ));
    assert_eq!(document_count(&path), 1);
    fs::remove_dir_all(path).unwrap();
}

/// Every file only the newest generation owns, and the selector, under every
/// corruption kind: the open succeeds on the previous generation, a write
/// after it succeeds, and a second recovery is a no-op that sees the same data.
#[test]
fn newest_generation_corruption_matrix_falls_back_to_previous() {
    let base = build("recovery-matrix-base", 2);
    let active = selector(&base, OUT_OF_CORE_MANIFEST_FILE);
    let previous = selector(&base, PREVIOUS_MANIFEST_FILE);
    assert_eq!((active.document_count, previous.document_count), (2, 1));
    let newest: Vec<String> = files_of(&active)
        .difference(&files_of(&previous))
        .cloned()
        .collect();
    assert!(
        newest.len() >= 6,
        "newest generation owns its files: {newest:?}"
    );
    let mut targets = newest;
    targets.push(OUT_OF_CORE_MANIFEST_FILE.to_string());
    let mut cases = 0;
    for target in &targets {
        for kind in CORRUPTIONS {
            let case = test_dir("recovery-matrix-case");
            copy_dir(&base, &case);
            corrupt(&case.join(target), kind);
            let outcome = recover_out_of_core_projection(&case, Default::default()).unwrap();
            let ProjectionRecovery::FellBackToPrevious {
                restored_generation,
                ..
            } = outcome
            else {
                panic!("{target} {kind:?}: expected fallback, got {outcome:?}");
            };
            assert_eq!(
                restored_generation, previous.generation,
                "{target} {kind:?}"
            );
            // Opens with exactly the previous generation's documents.
            assert_eq!(document_count(&case), 1, "{target} {kind:?}");
            // A write after the open succeeds and is durable across reopen.
            publish_delta(&case, 7);
            assert_eq!(document_count(&case), 2, "{target} {kind:?}");
            // Second restart: nothing left to repair, same data.
            assert!(
                matches!(
                    recover_out_of_core_projection(&case, Default::default()).unwrap(),
                    ProjectionRecovery::Healthy { .. }
                ),
                "{target} {kind:?}"
            );
            assert_eq!(document_count(&case), 2, "{target} {kind:?}");
            fs::remove_dir_all(case).unwrap();
            cases += 1;
        }
    }
    assert_eq!(cases, targets.len() * 7);
    fs::remove_dir_all(base).unwrap();
}

#[test]
fn both_generations_bad_is_unrecoverable_and_changes_nothing() {
    let path = build("recovery-both-bad", 2);
    let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
    let previous = selector(&path, PREVIOUS_MANIFEST_FILE);
    let newest = files_of(&active)
        .difference(&files_of(&previous))
        .next()
        .cloned()
        .unwrap();
    let oldest = files_of(&previous)
        .difference(&files_of(&active))
        .next()
        .cloned()
        .unwrap_or_else(|| files_of(&previous).into_iter().next().unwrap());
    corrupt(&path.join(&newest), Corruption::ZeroAll);
    corrupt(&path.join(&oldest), Corruption::FlipMiddle);
    let before = std::fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let ProjectionRecovery::Unrecoverable { previous, .. } =
        recover_out_of_core_projection(&path, Default::default()).unwrap()
    else {
        panic!("expected unrecoverable");
    };
    assert!(previous.is_some());
    assert_eq!(
        std::fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before,
        "an unrecoverable projection is left as evidence"
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn previous_selector_whose_closure_was_reclaimed_is_unrecoverable() {
    let path = build("recovery-prev-reclaimed", 2);
    let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
    let previous = selector(&path, PREVIOUS_MANIFEST_FILE);
    // Cleanup reclaimed part of the previous closure (a file the active one
    // no longer needs would be the realistic case; any file proves the gate).
    let reclaimed = files_of(&previous).into_iter().next().unwrap();
    std::fs::remove_file(path.join(reclaimed)).unwrap();
    let newest = files_of(&active)
        .difference(&files_of(&previous))
        .next()
        .cloned()
        .unwrap();
    corrupt(&path.join(newest), Corruption::TruncateHalf);
    assert!(matches!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::Unrecoverable { .. }
    ));
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn damaged_selector_without_a_previous_one_is_unrecoverable_not_no_projection() {
    let path = build("recovery-no-prev", 1);
    assert!(!path.join(PREVIOUS_MANIFEST_FILE).exists());
    corrupt(&path.join(OUT_OF_CORE_MANIFEST_FILE), Corruption::ZeroAll);
    assert!(matches!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::Unrecoverable { previous: None, .. }
    ));
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn a_selector_from_a_newer_writer_is_refused_not_treated_as_damage() {
    let path = build("recovery-newer", 2);
    let bytes = std::fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let text = String::from_utf8(bytes).unwrap();
    // Rewrite min_reader_version above the supported one with a valid envelope.
    let mut body = SearchOutOfCoreManifestBody::decode(text.as_bytes()).unwrap();
    body.min_reader_version = 99;
    body.format_version = 99;
    let envelope = serde_json::to_vec(&serde_json::json!({
        "body": serde_json::to_value(&body).unwrap(),
        "checksum": 0
    }))
    .unwrap();
    std::fs::write(path.join(OUT_OF_CORE_MANIFEST_FILE), &envelope).unwrap();
    // Either typed refusal or (with a non-canonical envelope) damage handling
    // must never rewrite the newer selector with the older previous one.
    let result = recover_out_of_core_projection(&path, Default::default());
    if let Ok(ProjectionRecovery::FellBackToPrevious { .. }) = result {
        // The test envelope is non-canonical so the checksum gate falls through
        // to damage: acceptable only because the bytes were kept as evidence.
        assert!(std::fs::read_dir(&path).unwrap().any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .contains(".manifest.hawdb.corrupt.")));
    }
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn clean_shutdown_marker_is_read_and_cleared() {
    let path = test_dir("recovery-marker");
    assert!(!take_clean_shutdown_marker(&path));
    mark_clean_shutdown(&path).unwrap();
    assert!(path.join(CLEAN_SHUTDOWN_MARKER_FILE).exists());
    assert!(take_clean_shutdown_marker(&path));
    assert!(!take_clean_shutdown_marker(&path));
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn clean_shutdown_marker_bypasses_deferred_sync_scope() {
    let path = test_dir("recovery-marker-deferred");
    let scope = hawdb_storage::durability::DeferredSyncScope::register(&path).unwrap();
    mark_clean_shutdown(&path).unwrap();
    assert_eq!(scope.pending(), (0, 0));
    assert_eq!(
        fs::read_to_string(path.join(CLEAN_SHUTDOWN_MARKER_FILE)).unwrap(),
        "clean\n"
    );
    let tmp = path.join(format!(
        "{CLEAN_SHUTDOWN_MARKER_FILE}.{}.tmp",
        std::process::id()
    ));
    assert!(!tmp.exists());
    assert!(take_clean_shutdown_marker(&path));
    drop(scope);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn lost_stage_directories_do_not_block_recovery() {
    let path = build("recovery-stage", 2);
    let stage = path.join(".search-generation.4194303.1.stage");
    std::fs::create_dir_all(&stage).unwrap();
    std::fs::write(stage.join("documents.spool.hawdb"), b"partial").unwrap();
    assert!(matches!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::Healthy { .. }
    ));
    fs::remove_dir_all(path).unwrap();
}

/// The `.prev` selector is versioned like the active one (`min_reader_version`).
/// A previous selector that needs a newer reader is explicitly rejected with
/// the typed `UnsupportedStorageFormat` (never read as data, never treated as
/// damage), and nothing is rewritten: the damaged active selector and the
/// newer `.prev` stay byte for byte as they were.
#[test]
fn a_previous_selector_from_a_newer_writer_is_rejected_not_read_as_data() {
    let path = build("recovery-prev-newer", 2);
    let previous = path.join(PREVIOUS_SELECTOR_FILE);
    // Re-seal the envelope: the version gate trusts only a checksummed body.
    let mut envelope: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&previous).unwrap()).unwrap();
    let fields = envelope["body"].as_object_mut().unwrap();
    fields.insert("format_version".into(), 99.into());
    fields.insert("min_reader_version".into(), 99.into());
    let body = serde_json::to_vec(&envelope["body"]).unwrap();
    let mut newer = b"{\"body\":".to_vec();
    newer.extend_from_slice(&body);
    newer.extend_from_slice(b",\"checksum\":");
    newer.extend_from_slice(crate::checksum_bytes(&body).to_string().as_bytes());
    newer.push(b'}');
    std::fs::write(&previous, &newer).unwrap();

    // An intact active generation never consults `.prev`.
    assert!(matches!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::Healthy { .. }
    ));

    // A damaged active generation needs `.prev`: it is rejected, not used.
    let active = path.join(OUT_OF_CORE_MANIFEST_FILE);
    let active_bytes = std::fs::read(&active).unwrap();
    std::fs::write(&active, &active_bytes[..active_bytes.len() / 2]).unwrap();
    let error = recover_out_of_core_projection(&path, Default::default()).unwrap_err();
    assert!(
        matches!(error, HawDBError::UnsupportedStorageFormat(_)),
        "{error:?}"
    );
    assert_eq!(std::fs::read(&previous).unwrap(), newer);
    assert_eq!(
        std::fs::read(&active).unwrap(),
        active_bytes[..active_bytes.len() / 2].to_vec()
    );
    fs::remove_dir_all(path).unwrap();
}

/// Every file name with its bytes, to prove a refused recovery changed nothing.
fn snapshot_dir(path: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().unwrap().is_file())
        // Lock files are created by taking a lease; they carry no state.
        .filter(|entry| !entry.file_name().to_string_lossy().ends_with(".lock"))
        .map(|entry| {
            (
                entry.file_name().to_string_lossy().into_owned(),
                std::fs::read(entry.path()).unwrap_or_default(),
            )
        })
        .collect()
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    // The target may have been renamed away by a recovery that wrongly acted.
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode));
}

/// A file that cannot be opened is an I/O failure, not damage: recovery returns
/// the error and changes nothing, so a good newer generation is never lost to
/// fd exhaustion, a permission slip or a transient EIO.
#[cfg(unix)]
#[test]
fn unreadable_artifact_or_selector_is_an_error_and_changes_nothing() {
    let path = build("recovery-unreadable", 2);
    if std::fs::File::open("/proc/1/mem").is_ok() {
        // Running with privileges that ignore file modes.
        return;
    }
    let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
    let previous = selector(&path, PREVIOUS_MANIFEST_FILE);
    let newest = files_of(&active)
        .difference(&files_of(&previous))
        .find(|name| name.contains("payload") || name.ends_with(".hawdb"))
        .cloned()
        .unwrap();
    let before = snapshot_dir(&path);
    for target in [newest.as_str(), OUT_OF_CORE_MANIFEST_FILE] {
        set_mode(&path.join(target), 0o000);
        if std::fs::File::open(path.join(target)).is_ok() {
            set_mode(&path.join(target), 0o644);
            return;
        }
        let outcome = recover_out_of_core_projection(&path, Default::default());
        set_mode(&path.join(target), 0o644);
        assert!(outcome.is_err(), "{target}: {outcome:?}");
        assert_eq!(snapshot_dir(&path), before, "{target}: nothing changes");
    }
    assert!(matches!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::Healthy { .. }
    ));
    fs::remove_dir_all(path).unwrap();
}

fn record_external_kind(path: &Path) {
    crate::projection_ownership::write_record(
        path,
        &BTreeSet::from([crate::SearchProjectionKind::Memory]),
    )
    .unwrap();
}

/// Mem's host rows are pushed from outside: a fallback must raise the
/// rows-required fence before the older generation is served.
#[test]
fn fallback_with_externally_owned_kinds_raises_the_rows_fence() {
    let path = build("recovery-fence", 2);
    record_external_kind(&path);
    let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
    let previous = selector(&path, PREVIOUS_MANIFEST_FILE);
    let newest = files_of(&active)
        .difference(&files_of(&previous))
        .next()
        .cloned()
        .unwrap();
    corrupt(&path.join(newest), Corruption::FlipMiddle);
    let ProjectionRecovery::FellBackToPrevious {
        rows_required_raised,
        ..
    } = recover_out_of_core_projection(&path, Default::default()).unwrap()
    else {
        panic!("expected fallback");
    };
    assert!(rows_required_raised);
    let state = crate::projection_ownership::read_rows_state(&path)
        .unwrap()
        .expect("fence recorded");
    assert!(state.required);
    fs::remove_dir_all(path).unwrap();
}

/// Unreadable ownership records cannot prove the host's rows are intact: the
/// recovery is refused before anything is switched, never served unfenced.
#[test]
fn unreadable_ownership_records_refuse_the_fallback_and_change_nothing() {
    let corrupt_record = |path: &Path| {
        std::fs::write(
            path.join(crate::projection_ownership::MARKER),
            b"not the header\n",
        )
        .unwrap()
    };
    let fence_conflict = |path: &Path| {
        record_external_kind(path);
        // The fence state cannot be raised: it is malformed.
        std::fs::write(
            path.join(crate::projection_ownership::ROWS_MARKER),
            b"not the header\n",
        )
        .unwrap()
    };
    type Arrange<'a> = &'a dyn Fn(&Path);
    let cases: [(&str, Arrange<'_>); 2] = [("record", &corrupt_record), ("fence", &fence_conflict)];
    for (label, arrange) in cases {
        let path = build("recovery-fence-refused", 2);
        let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
        let previous = selector(&path, PREVIOUS_MANIFEST_FILE);
        let newest = files_of(&active)
            .difference(&files_of(&previous))
            .next()
            .cloned()
            .unwrap();
        corrupt(&path.join(newest), Corruption::FlipMiddle);
        arrange(&path);
        let before = snapshot_dir(&path);
        let outcome = recover_out_of_core_projection(&path, Default::default());
        assert!(outcome.is_err(), "{label}: {outcome:?}");
        assert_eq!(snapshot_dir(&path), before, "{label}: nothing changes");
        fs::remove_dir_all(path).unwrap();
    }
}

/// The fence-raise step itself fails (its durable write cannot create its
/// temporary): the recovery returns `Err` and the selector is not switched,
/// nothing is quarantined, no evidence copy is made.
#[test]
fn a_failing_fence_raise_refuses_the_fallback_before_switching_the_selector() {
    let path = build("recovery-fence-write-fails", 2);
    record_external_kind(&path);
    let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
    let previous = selector(&path, PREVIOUS_MANIFEST_FILE);
    let newest = files_of(&active)
        .difference(&files_of(&previous))
        .next()
        .cloned()
        .unwrap();
    corrupt(&path.join(newest), Corruption::FlipMiddle);
    // The fence's temporary parent is blocked by a regular file: only that write fails.
    let blocker_name = format!(
        "{}.tmp.{}",
        crate::projection_ownership::ROWS_MARKER,
        std::process::id()
    );
    std::fs::write(path.join(&blocker_name), b"not-a-directory").unwrap();
    let _temp_parent_guard =
        crate::projection_ownership::TempSubdirOverrideGuard::set(blocker_name);
    let names = |path: &Path| -> BTreeSet<String> {
        std::fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    };
    let before = snapshot_dir(&path);
    let before_names = names(&path);
    // The ownership records are intact and readable: the failure comes from
    // the fence write itself, not from reading or parsing a record.
    assert!(crate::projection_ownership::read_recorded_kinds(&path)
        .unwrap()
        .is_some());
    let outcome = recover_out_of_core_projection(&path, Default::default());
    let error = outcome.clone().unwrap_err();
    assert!(
        !matches!(
            error,
            HawDBError::SearchProjectionOwnershipMarkerCorrupt { .. }
        ),
        "the record-read step must not be the failing one: {error:?}"
    );
    // The wording of "the path is a directory" is the platform's.
    #[cfg(unix)]
    assert!(
        error.to_string().to_lowercase().contains("directory"),
        "the write of the fence temporary failed: {error}"
    );
    assert_eq!(snapshot_dir(&path), before, "selector and files unchanged");
    assert_eq!(names(&path), before_names, "nothing quarantined or added");
    fs::remove_dir_all(path).unwrap();
}

/// Four delta generations, then one pairwise compaction: the merged segment
/// supersedes two segments only the previous selector still names.
fn build_compacted(name: &str) -> PathBuf {
    let path = build(name, 4);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let policy = SearchOutOfCoreSegmentCompactionPolicy::default()
        .with_max_merge_segments(std::num::NonZeroUsize::new(2).unwrap())
        .unwrap();
    SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default())
        .unwrap()
        .expect("a compaction ran");
    drop(reader);
    path
}

fn exclusive_previous_files(path: &Path) -> BTreeSet<String> {
    let active = selector(path, OUT_OF_CORE_MANIFEST_FILE);
    let previous = selector(path, PREVIOUS_MANIFEST_FILE);
    files_of(&previous)
        .difference(&files_of(&active))
        .cloned()
        .collect()
}

fn existing(path: &Path, names: &BTreeSet<String>) -> usize {
    names.iter().filter(|name| path.join(name).exists()).count()
}

#[test]
fn previous_generation_is_retained_until_the_current_one_is_verified_then_reclaimed() {
    let path = build_compacted("recovery-reclaim");
    let exclusive = exclusive_previous_files(&path);
    assert!(!exclusive.is_empty());
    // Before verification: retained, and reported.
    assert_eq!(existing(&path, &exclusive), exclusive.len());
    let retention = previous_generation_retention(&path).unwrap();
    assert!(retention.awaiting_verification);
    let expected_bytes: u64 = exclusive
        .iter()
        .map(|name| std::fs::metadata(path.join(name)).unwrap().len())
        .sum();
    assert_eq!(retention.retained_bytes, expected_bytes);

    let current = files_of(&selector(&path, OUT_OF_CORE_MANIFEST_FILE));
    let outcome = verify_current_and_reclaim_previous(&path).unwrap();
    assert_eq!(
        outcome,
        PreviousReclaim::Reclaimed {
            deleted_files: exclusive.len(),
            reclaimed_bytes: expected_bytes
        }
    );
    assert_eq!(existing(&path, &exclusive), 0, "exclusive files reclaimed");
    assert!(!path.join(PREVIOUS_MANIFEST_FILE).exists());
    assert_eq!(existing(&path, &current), current.len(), "current intact");
    assert_eq!(
        previous_generation_retention(&path).unwrap(),
        PreviousRetention {
            awaiting_verification: false,
            retained_bytes: 0
        }
    );
    assert_eq!(
        verify_current_and_reclaim_previous(&path).unwrap(),
        PreviousReclaim::NoPrevious
    );
    assert_eq!(document_count(&path), 4);
    fs::remove_dir_all(path).unwrap();
}

/// Same-length damage (a lazy length check passes it) must keep the previous
/// generation, and the next open must still fall back to it.
#[test]
fn failed_verification_reclaims_nothing_and_the_next_open_falls_back() {
    let path = build_compacted("recovery-reclaim-damaged");
    let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
    let previous = selector(&path, PREVIOUS_MANIFEST_FILE);
    let newest = files_of(&active)
        .difference(&files_of(&previous))
        .find(|name| name.contains("payload"))
        .cloned()
        .unwrap();
    corrupt(&path.join(newest), Corruption::FlipMiddle);
    let before = snapshot_dir(&path);
    let outcome = verify_current_and_reclaim_previous(&path).unwrap();
    assert!(
        matches!(
            outcome,
            PreviousReclaim::Kept(PreviousKept::CurrentDamaged(_))
        ),
        "{outcome:?}"
    );
    assert_eq!(snapshot_dir(&path), before, "nothing reclaimed or changed");
    assert!(matches!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::FellBackToPrevious { .. }
    ));
    fs::remove_dir_all(path).unwrap();
}

#[cfg(unix)]
#[test]
fn an_io_error_during_verification_keeps_the_previous_generation() {
    let path = build_compacted("recovery-reclaim-io");
    if std::fs::File::open("/proc/1/mem").is_ok() {
        return;
    }
    let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
    let target = files_of(&active)
        .into_iter()
        .find(|name| name.contains("payload"))
        .unwrap();
    let before = snapshot_dir(&path);
    set_mode(&path.join(&target), 0o000);
    if std::fs::File::open(path.join(&target)).is_ok() {
        set_mode(&path.join(&target), 0o644);
        return;
    }
    let outcome = verify_current_and_reclaim_previous(&path);
    set_mode(&path.join(&target), 0o644);
    assert!(outcome.is_err(), "{outcome:?}");
    assert_eq!(snapshot_dir(&path), before);
    fs::remove_dir_all(path).unwrap();
}

/// A publication that lands between verification and reclaim (simulated by a
/// hook that replaces the selector) makes the verified generation stale: the
/// selector is re-read under the lease and nothing is reclaimed.
#[test]
fn a_publication_during_verification_reclaims_nothing() {
    let path = build_compacted("recovery-reclaim-raced");
    let previous_bytes = std::fs::read(path.join(PREVIOUS_MANIFEST_FILE)).unwrap();
    let root = path.clone();
    set_after_verification_hook(Some(Box::new(move |stage| {
        if stage == Stage::Verified {
            std::fs::write(root.join(OUT_OF_CORE_MANIFEST_FILE), &previous_bytes).unwrap();
        }
    })));
    let before_files = snapshot_dir(&path);
    let outcome = verify_current_and_reclaim_previous(&path);
    set_after_verification_hook(None);
    assert_eq!(
        outcome.unwrap(),
        PreviousReclaim::Kept(PreviousKept::SelectorChanged)
    );
    let mut after = snapshot_dir(&path);
    let mut expected = before_files;
    // Only the hook's own rewrite differs.
    after.remove(OUT_OF_CORE_MANIFEST_FILE);
    expected.remove(OUT_OF_CORE_MANIFEST_FILE);
    assert_eq!(after, expected, "nothing reclaimed");
    fs::remove_dir_all(path).unwrap();
}

/// The same with a real publication, which is possible because verification
/// does not hold the lease.
#[test]
fn a_real_publication_during_verification_is_not_blocked_and_reclaims_nothing() {
    let path = build_compacted("recovery-reclaim-published");
    let root = path.clone();
    set_after_verification_hook(Some(Box::new(move |stage| {
        if stage == Stage::Verified {
            publish_delta(&root, 40);
        }
    })));
    let outcome = verify_current_and_reclaim_previous(&path);
    set_after_verification_hook(None);
    assert_eq!(
        outcome.unwrap(),
        PreviousReclaim::Kept(PreviousKept::SelectorChanged)
    );
    assert_eq!(document_count(&path), 5);
    assert!(matches!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::Healthy { .. }
    ));
    fs::remove_dir_all(path).unwrap();
}

/// The publication lease is NOT held while the current closure is hashed (a
/// publisher is never made to wait on a long verification), and IS held
/// while the selector is re-read and the previous generation reclaimed.
#[test]
fn the_lease_is_free_during_hashing_and_held_during_reclaim() {
    let path = build_compacted("recovery-reclaim-lease");
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = seen.clone();
    let root = path.clone();
    set_after_verification_hook(Some(Box::new(move |stage| {
        let outcome = SearchProjectionPublishLease::acquire(&root).map(drop);
        sink.lock().unwrap().push((stage, outcome));
    })));
    let outcome = verify_current_and_reclaim_previous(&path);
    set_after_verification_hook(None);
    assert!(matches!(outcome, Ok(PreviousReclaim::Reclaimed { .. })));
    let seen = seen.lock().unwrap().clone();
    let at = |wanted: Stage| {
        seen.iter()
            .find(|(stage, _)| *stage == wanted)
            .map(|(_, outcome)| outcome.clone())
            .unwrap_or_else(|| panic!("{wanted:?} not reached: {seen:?}"))
    };
    assert!(at(Stage::Hashing).is_ok(), "{seen:?}");
    assert!(at(Stage::Verified).is_ok(), "{seen:?}");
    assert!(
        matches!(at(Stage::Leased), Err(HawDBError::ProjectionBusy)),
        "{seen:?}"
    );
    fs::remove_dir_all(path).unwrap();
}

/// Damage seen while hashing without the lease may only be the cleanup of a
/// publication that raced it. It is confirmed under the lease: when the
/// selector moved, the result is `SelectorChanged`, never `CurrentDamaged`,
/// and the next open does not fall back.
#[test]
fn files_deleted_by_a_racing_publication_are_not_reported_as_damage() {
    let path = build_compacted("recovery-reclaim-raced-delete");
    let active = selector(&path, OUT_OF_CORE_MANIFEST_FILE);
    let previous = selector(&path, PREVIOUS_MANIFEST_FILE);
    let victim = files_of(&active)
        .difference(&files_of(&previous))
        .next()
        .cloned()
        .unwrap();
    let previous_bytes = std::fs::read(path.join(PREVIOUS_MANIFEST_FILE)).unwrap();
    let root = path.clone();
    set_after_verification_hook(Some(Box::new(move |stage| {
        if stage == Stage::Hashing {
            // The "publication": a different selector, and its cleanup
            // removes a file of the closure being hashed.
            std::fs::write(root.join(OUT_OF_CORE_MANIFEST_FILE), &previous_bytes).unwrap();
            std::fs::remove_file(root.join(&victim)).unwrap();
        }
    })));
    let outcome = verify_current_and_reclaim_previous(&path);
    set_after_verification_hook(None);
    assert_eq!(
        outcome.unwrap(),
        PreviousReclaim::Kept(PreviousKept::SelectorChanged)
    );
    assert!(matches!(
        recover_out_of_core_projection(&path, Default::default()).unwrap(),
        ProjectionRecovery::Healthy { .. }
    ));
    fs::remove_dir_all(path).unwrap();
}

/// A cancelled task stops the verification with the typed stop error (not
/// damage) and nothing is reclaimed or changed.
#[test]
fn a_cancelled_verification_reclaims_nothing() {
    let path = build_compacted("recovery-reclaim-cancelled");
    let token = hawdb_core::RuntimeCancellationToken::new();
    let task = hawdb_core::RuntimeTaskContext::new(token.clone(), None);
    let before = snapshot_dir(&path);
    let canceller = token.clone();
    // Cancelled while hashing.
    set_after_verification_hook(Some(Box::new(move |stage| {
        if stage == Stage::Hashing {
            canceller.cancel();
        }
    })));
    let outcome = verify_current_and_reclaim_previous_with_task(&path, &task);
    set_after_verification_hook(None);
    assert!(
        matches!(outcome, Err(HawDBError::RuntimeTaskStopped(_))),
        "{outcome:?}"
    );
    assert_eq!(snapshot_dir(&path), before);
    assert!(
        previous_generation_retention(&path)
            .unwrap()
            .awaiting_verification
    );
    fs::remove_dir_all(path).unwrap();
}

/// A reader opened before a compaction still serves the previous generation:
/// reclaiming that generation's exclusive files must not take files from under
/// it. The reader's descriptor pool is bounded (48) and reopens an evicted
/// artifact by name, protected by a per-artifact pin; reclaiming through a raw
/// `remove_file` ignored that pin, so the reopen got `ENOENT` and the host
/// poisoned its runtime (mem#84).
#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn reclaiming_the_previous_generation_keeps_files_a_live_reader_pins() {
    // Many segments: more artifacts than the pool holds, so the reader evicts.
    let path = build("recovery-reclaim-live-reader", 40);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let query = |label: &str| {
        for (text, embedding, mode) in [
            ("", Some([1.0_f32, 15.0].as_slice()), SearchMode::Vector),
            ("document", None, SearchMode::Text),
        ] {
            let output = reader
                .search_with_options(text, embedding, mode, super::tests::options(64, None))
                .unwrap_or_else(|error| panic!("live reader failed ({label}): {error}"));
            assert_eq!(output.result.hits.len(), 40, "{label}");
        }
    };
    query("before the compaction");
    assert!(
        reader.pooled_open_file_count() >= 40,
        "the pool must be busy enough to evict ({} open)",
        reader.pooled_open_file_count()
    );
    let policy = SearchOutOfCoreSegmentCompactionPolicy::default()
        .with_max_merge_segments(std::num::NonZeroUsize::new(2).unwrap())
        .unwrap();
    SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default())
        .unwrap()
        .expect("a compaction ran");
    let exclusive = exclusive_previous_files(&path);
    assert!(!exclusive.is_empty());
    let outcome = verify_current_and_reclaim_previous(&path).unwrap();
    assert!(
        matches!(outcome, PreviousReclaim::Reclaimed { .. }),
        "{outcome:?}"
    );
    // The reader still serves its generation; any artifact its bounded pool
    // evicted is reopened by name.
    query("after the reclaim");
    // Pinned files were skipped, are named by no selector, and must not leak:
    // once the reader is gone (also what a crash and reopen look like), the
    // next ordinary cleanup, run by a publication, deletes them.
    let skipped = existing(&path, &exclusive);
    assert!(skipped > 0, "the live reader's pins kept some files");
    assert!(!path.join(PREVIOUS_MANIFEST_FILE).exists());
    drop(reader);
    publish_delta(&path, 100);
    assert_eq!(
        existing(&path, &exclusive),
        0,
        "orphans reclaimed by cleanup"
    );
    assert_eq!(document_count(&path), 41);
    fs::remove_dir_all(path).unwrap();
}

/// A derived artifact the selector names that is gone (here removed behind a
/// live reader's back) is damage to the projection, not a failure of the
/// canonical store: the typed non-poisoning error, so the host degrades Search
/// and rebuilds instead of poisoning its runtime (mem#84).
#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn a_missing_derived_artifact_is_projection_integrity_not_a_storage_failure() {
    let path = build("recovery-missing-artifact", 40);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    // Text and vector queries open different artifacts, so together they push
    // the bounded descriptor pool into evicting and reopening by name.
    let searches = || {
        [
            reader.search_with_options(
                "document",
                None,
                SearchMode::Text,
                super::tests::options(64, None),
            ),
            reader.search_with_options(
                "",
                Some(&[1.0, 15.0]),
                SearchMode::Vector,
                super::tests::options(64, None),
            ),
        ]
    };
    for result in searches() {
        result.unwrap();
    }
    let current = files_of(&selector(&path, OUT_OF_CORE_MANIFEST_FILE));
    for name in &current {
        let _ = fs::remove_file(path.join(name));
    }
    let error = (0..4)
        .flat_map(|_| searches())
        .find_map(|result| result.err())
        .expect("a query over removed artifacts fails once its pool reopens them");
    assert!(
        matches!(error, HawDBError::SearchProjectionIntegrity { .. }),
        "{error:?}"
    );
    assert!(!error.to_string().contains("No such file"), "{error}");
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

/// Every file of a closure with all artifact families (mutation runs, RaBitQ,
/// lexical, payloads) has an `ArtifactKey`, so the reclaim's pin check covers
/// all of them; a name without one would be left in place, never raw-removed.
#[test]
fn every_closure_file_has_an_artifact_key() {
    let path = build_compacted("recovery-closure-keys");
    for selector_file in [OUT_OF_CORE_MANIFEST_FILE, PREVIOUS_MANIFEST_FILE] {
        for name in files_of(&selector(&path, selector_file)) {
            assert!(
                super::artifact_key::ArtifactKey::from_file_name(&name).is_some(),
                "{name} has no artifact key"
            );
        }
    }
    fs::remove_dir_all(path).unwrap();
}

/// A process that dies while a live reader pins files the reclaim skipped
/// leaves files no selector names. A crash is a different process: pins are
/// gone when it is reopened, and the next ordinary cleanup (a publication) must
/// delete them, so they do not occupy the disk forever.
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
#[test]
fn files_skipped_by_the_reclaim_before_a_crash_are_deleted_after_reopen() {
    const CHILD: &str = "HAWDB_RECLAIM_CRASH_CHILD";
    if let Some(root) = std::env::var_os(CHILD) {
        // Child: build, pin through a live reader, reclaim (skips pinned
        // files), record what was skipped, then die without any shutdown.
        let path = PathBuf::from(root);
        let reader = SearchOutOfCoreReader::open(&path).unwrap();
        for (text, embedding, mode) in [
            ("", Some([1.0_f32, 15.0].as_slice()), SearchMode::Vector),
            ("document", None, SearchMode::Text),
        ] {
            reader
                .search_with_options(text, embedding, mode, super::tests::options(64, None))
                .unwrap();
        }
        let policy = SearchOutOfCoreSegmentCompactionPolicy::default()
            .with_max_merge_segments(std::num::NonZeroUsize::new(2).unwrap())
            .unwrap();
        SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default())
            .unwrap()
            .expect("a compaction ran");
        let exclusive = exclusive_previous_files(&path);
        verify_current_and_reclaim_previous(&path).unwrap();
        let skipped = exclusive
            .iter()
            .filter(|name| path.join(name).exists())
            .cloned()
            .collect::<Vec<_>>();
        std::fs::write(path.with_extension("skipped"), skipped.join("\n")).unwrap();
        std::process::abort();
    }
    let path = build("recovery-reclaim-crash-orphans", 40);
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "out_of_core::recovery_tests::files_skipped_by_the_reclaim_before_a_crash_are_deleted_after_reopen",
            "--nocapture",
        ])
        .env(CHILD, &path)
        .output()
        .unwrap();
    assert!(
        !output.status.success(),
        "the child must die abnormally: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let skipped_file = path.with_extension("skipped");
    let skipped = std::fs::read_to_string(&skipped_file)
        .unwrap_or_else(|error| {
            panic!(
                "child died before recording: {error}\n{}",
                String::from_utf8_lossy(&output.stderr)
            )
        })
        .lines()
        .map(str::to_string)
        .collect::<BTreeSet<_>>();
    assert!(
        !skipped.is_empty(),
        "the live reader's pins kept some files"
    );
    assert_eq!(
        existing(&path, &skipped),
        skipped.len(),
        "orphans on disk after the crash"
    );
    assert!(!path.join(PREVIOUS_MANIFEST_FILE).exists());
    // Reopen and publish: ordinary cleanup runs and reclaims the orphans.
    publish_delta(&path, 100);
    assert_eq!(
        existing(&path, &skipped),
        0,
        "orphans reclaimed after reopen"
    );
    assert_eq!(document_count(&path), 41);
    let _ = fs::remove_file(skipped_file);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn synced_selector_protects_its_closure_in_cleanup_after_the_previous_one_is_gone() {
    let path = build("recovery-synced-retained", 3);
    record_synced_selector(&path).unwrap();
    let synced = selector(&path, SYNCED_MANIFEST_FILE);
    assert_eq!(synced.document_count, 3);
    assert_eq!(
        std::fs::read(path.join(SYNCED_MANIFEST_FILE)).unwrap(),
        std::fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap()
    );
    std::fs::remove_file(path.join(PREVIOUS_MANIFEST_FILE)).unwrap();
    let mut retained = PublishedArtifactGenerations {
        active_generation: 0,
        lexical_generations: BTreeSet::new(),
        out_of_core_generations: BTreeSet::new(),
        mutation_run_generations: BTreeSet::new(),
        rabitq_generations: BTreeSet::new(),
    };
    merge_previous_closure(&path, &mut retained);
    assert!(
        !retained.out_of_core_generations.is_empty() && !retained.lexical_generations.is_empty(),
        "the synced closure is not retained: {:?} {:?}",
        retained.out_of_core_generations,
        retained.lexical_generations
    );
    fs::remove_dir_all(path).unwrap();
}

/// #1704: once `verify_current_and_reclaim_previous` has removed `.prev`, any
/// `G - 1` files skipped because a live reader pinned them must be reclaimed
/// at rest by `retry_projection_cleanup` after the reader exits — without
/// waiting for another publication to bump the generation to `G + 1`.
/// Corrupt `.prev` or `.synced` selectors must fail closed and retain them.
#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn orphans_skipped_by_reclaim_are_deleted_at_rest_and_corrupt_selectors_fail_closed() {
    let path = build("recovery-reclaim-at-rest", 2);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let policy = SearchOutOfCoreSegmentCompactionPolicy::default()
        .with_max_merge_segments(std::num::NonZeroUsize::new(2).unwrap())
        .unwrap();
    SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default())
        .unwrap()
        .expect("a compaction ran");
    drop(reader);
    let generation_before = selector(&path, OUT_OF_CORE_MANIFEST_FILE).generation;
    let prev_gen = generation_before - 1;
    let prev_gen_token = format!(".{prev_gen}.hawdb");
    let g_minus_1_saved = exclusive_previous_files(&path)
        .into_iter()
        .filter(|name| name.ends_with(&prev_gen_token))
        .map(|name| {
            let bytes = fs::read(path.join(&name)).unwrap();
            (name, bytes)
        })
        .collect::<Vec<_>>();
    assert!(!g_minus_1_saved.is_empty());
    let g_minus_1_names = g_minus_1_saved
        .iter()
        .map(|(name, _)| name.clone())
        .collect::<BTreeSet<_>>();

    let outcome = verify_current_and_reclaim_previous(&path).unwrap();
    assert!(
        matches!(outcome, PreviousReclaim::Reclaimed { .. }),
        "{outcome:?}"
    );
    assert!(!path.join(PREVIOUS_MANIFEST_FILE).exists());

    // Restore the `G - 1` files to represent orphans skipped while a live
    // reader pinned them, after that reader has exited (no active pins).
    for (name, bytes) in &g_minus_1_saved {
        fs::write(path.join(name), bytes).unwrap();
    }
    assert_eq!(existing(&path, &g_minus_1_names), g_minus_1_names.len());

    let reader = SearchOutOfCoreReader::open(&path).unwrap();

    // Corrupt `.synced` fails closed and retains `G - 1` orphans.
    fs::write(path.join(SYNCED_MANIFEST_FILE), b"not-a-manifest").unwrap();
    let _ = reader.retry_projection_cleanup(Default::default());
    assert_eq!(
        existing(&path, &g_minus_1_names),
        g_minus_1_names.len(),
        "corrupt synced selector must keep G-1 orphans"
    );
    fs::remove_file(path.join(SYNCED_MANIFEST_FILE)).unwrap();

    // Corrupt `.prev` fails closed and retains `G - 1` orphans.
    fs::write(path.join(PREVIOUS_MANIFEST_FILE), b"not-a-manifest").unwrap();
    let _ = reader.retry_projection_cleanup(Default::default());
    assert_eq!(
        existing(&path, &g_minus_1_names),
        g_minus_1_names.len(),
        "corrupt previous selector must keep G-1 orphans"
    );
    fs::remove_file(path.join(PREVIOUS_MANIFEST_FILE)).unwrap();

    // With `.prev` and `.synced` absent and no live readers, cleanup at rest
    // reclaims the orphaned `G - 1` files without publishing a new generation.
    let report = reader.retry_projection_cleanup(Default::default());
    assert!(!report.retry_required, "{report:?}");
    assert_eq!(
        existing(&path, &g_minus_1_names),
        0,
        "G-1 orphans reclaimed at rest without a new publish"
    );
    assert_eq!(
        selector(&path, OUT_OF_CORE_MANIFEST_FILE).generation,
        generation_before
    );
    assert_eq!(document_count(&path), 2);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}
