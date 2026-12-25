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

//! Open-time integrity verification and previous-generation fallback for an
//! out-of-core search projection (phase A, no on-disk format change).
//!
//! The selector stores `{byte_length, sha256}` for every artifact of its
//! closure. [`recover_out_of_core_projection`] re-verifies them before a host
//! opens the projection, and when the active generation is damaged it
//! reinstates the previous complete selector (`PREVIOUS_SELECTOR_FILE`, kept at
//! publication by hard link, so no extra fsync) and quarantines the files only
//! the damaged generation owned. The host then catches the projection up from
//! the graph change log exactly as for any lagging projection, or rebuilds
//! when that is impossible. The projection is derived data; this module never
//! touches the graph.
use super::*;
use hawdb_core::RuntimeTaskContext;
use std::collections::BTreeSet;

/// Selector of the generation that preceded the active one *in content*
/// (a metadata-only epoch advance does not replace it).
pub const PREVIOUS_SELECTOR_FILE: &str = PREVIOUS_MANIFEST_FILE;
/// Selector of the last generation a checkpoint made durable (#27).
pub const SYNCED_SELECTOR_FILE: &str = SYNCED_MANIFEST_FILE;
/// Marker written at a clean shutdown and removed at the next start.
pub const CLEAN_SHUTDOWN_MARKER_FILE: &str = "search_projection.clean_shutdown.hawdb";
/// Default closure size up to which payload files are fully hashed at open.
pub const DEFAULT_VERIFY_BUDGET_BYTES: u64 = 256 * 1024 * 1024;

/// Options for [`recover_out_of_core_projection`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectionRecoveryOptions {
    /// Payload artifacts (segment, metadata, vector, lexical and RaBitQ files)
    /// are fully hashed when their total size is at most this many bytes.
    /// Above it they are only length-checked here; their per-block and
    /// per-row checksums still run on every read, before any byte is used.
    /// Small control files (descriptor, layout, lexical manifest, mutation
    /// runs) are always fully hashed.
    pub verify_budget_bytes: u64,
    /// Hash every artifact regardless of the budget (after an unclean
    /// shutdown, or on operator request).
    pub force_full_verify: bool,
}

impl Default for ProjectionRecoveryOptions {
    fn default() -> Self {
        Self {
            verify_budget_bytes: DEFAULT_VERIFY_BUDGET_BYTES,
            force_full_verify: false,
        }
    }
}

/// What was verified for one selector's closure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectionVerification {
    /// Every artifact was length-checked and hashed.
    Full { bytes: u64 },
    /// Payload artifacts exceeded the budget: they are length-checked only and
    /// verified block by block on read.
    Lazy {
        hashed_bytes: u64,
        deferred_bytes: u64,
    },
}

/// The first defect found in a generation's closure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionDefect {
    /// Artifact file (or the selector) that failed.
    pub file: String,
    /// Short reason: `missing`, `length`, `sha256`, `selector`.
    pub reason: String,
}

impl std::fmt::Display for ProjectionDefect {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.file, self.reason)
    }
}

/// Outcome of [`recover_out_of_core_projection`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectionRecovery {
    /// No selector exists: nothing to verify.
    NoProjection,
    /// The active generation is intact.
    Healthy {
        generation: u64,
        verification: ProjectionVerification,
    },
    /// The active generation was damaged; the previous complete generation is
    /// selected again and must be caught up from the graph change log.
    FellBackToPrevious {
        failed: ProjectionDefect,
        failed_generation: Option<u64>,
        restored_generation: u64,
        quarantined_files: usize,
        /// The projection records externally owned kinds, whose documents the
        /// graph change log cannot replay: the rows-required fence was raised
        /// and the host must re-push them.
        rows_required_raised: bool,
    },
    /// Neither generation is usable. Nothing was changed. The host rebuilds
    /// the projection from the graph.
    Unrecoverable {
        active: ProjectionDefect,
        previous: Option<ProjectionDefect>,
    },
}

struct ClosureFile {
    name: String,
    object: ArtifactObject,
    /// Control files are hashed whatever the budget.
    control: bool,
}

fn closure_files(manifest: &SearchOutOfCoreManifestBody) -> Vec<ClosureFile> {
    let mut files = Vec::new();
    for segment in &manifest.segments {
        let objects = &segment.objects;
        let mut push = |name: String, object: ArtifactObject, control: bool| {
            files.push(ClosureFile {
                name,
                object,
                control,
            })
        };
        push(segment.descriptor_file.clone(), objects.descriptor, true);
        push(segment.layout_file.clone(), objects.layout, true);
        push(
            segment.lexical_manifest_file.clone(),
            objects.lexical_manifest,
            true,
        );
        push(segment.payload_file.clone(), objects.payload, false);
        push(
            segment.metadata_payload_file.clone(),
            objects.metadata,
            false,
        );
        push(segment.vector_payload_file.clone(), objects.vector, false);
        push(
            crate::lexical_projection::artifact_file(objects.lexical_generation),
            objects.lexical_payload,
            false,
        );
        if let (Some(name), Some(object)) = (&segment.rabitq_artifact_file, objects.rabitq) {
            push(name.clone(), object, false);
        }
    }
    for run in &manifest.mutation_runs {
        files.push(ClosureFile {
            name: run.file.clone(),
            object: run.object,
            control: true,
        });
    }
    files
}

fn defect(file: &str, reason: &str) -> ProjectionDefect {
    ProjectionDefect {
        file: file.to_string(),
        reason: reason.to_string(),
    }
}

/// Reads and decodes a selector. `Ok(Err(defect))` is a damaged selector (too
/// large or undecodable); `Err` is a refusal that is not damage (newer format)
/// or any I/O failure on an existing file: an unreadable file is not evidence
/// of damage, so nothing may be changed because of it.
type DecodedSelector =
    std::result::Result<(Vec<u8>, SearchOutOfCoreManifestBody), ProjectionDefect>;

fn read_selector(root: &Path, name: &str) -> Result<Option<DecodedSelector>> {
    use std::io::Read;
    let path = root.join(name);
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::new();
    Read::take(&mut file, MAX_OUT_OF_CORE_MANIFEST_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_OUT_OF_CORE_MANIFEST_BYTES {
        return Ok(Some(Err(defect(name, "selector"))));
    }
    match SearchOutOfCoreManifestBody::decode(&bytes) {
        Ok(manifest) => Ok(Some(Ok((bytes, manifest)))),
        Err(error @ HawDBError::UnsupportedStorageFormat(_)) => Err(error),
        Err(_) => Ok(Some(Err(defect(name, "selector")))),
    }
}

fn verify_closure(
    root: &Path,
    manifest: &SearchOutOfCoreManifestBody,
    options: &ProjectionRecoveryOptions,
    task: Option<&RuntimeTaskContext>,
) -> Result<std::result::Result<ProjectionVerification, ProjectionDefect>> {
    verify_closure_with_cache(root, manifest, options, task, false)
}

fn verify_closure_with_cache(
    root: &Path,
    manifest: &SearchOutOfCoreManifestBody,
    options: &ProjectionRecoveryOptions,
    task: Option<&RuntimeTaskContext>,
    use_verified_cache: bool,
) -> Result<std::result::Result<ProjectionVerification, ProjectionDefect>> {
    let files = closure_files(manifest);
    // Cheap pass first: existence and exact length of every artifact.
    for file in &files {
        match fs::metadata(root.join(&file.name)) {
            Ok(metadata) if metadata.len() == file.object.byte_length => {}
            Ok(_) => return Ok(Err(defect(&file.name, "length"))),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Err(defect(&file.name, "missing")))
            }
            Err(error) => return Err(error.into()),
        }
    }
    let payload_bytes: u64 = files
        .iter()
        .filter(|file| !file.control)
        .map(|file| file.object.byte_length)
        .sum();
    let hash_payloads = options.force_full_verify || payload_bytes <= options.verify_budget_bytes;
    let mut hashed = 0u64;
    for file in files.iter().filter(|file| file.control || hash_payloads) {
        if let Some(task) = task {
            crate::build_control::checkpoint(task)?;
        }
        // Only a vanished file, a wrong length or a wrong digest is damage.
        // Failing to open or read the file (fd exhaustion, permissions,
        // transient EIO) says nothing about its content: it is an error.
        match hash_file(
            &root.join(&file.name),
            file.object,
            task,
            use_verified_cache,
        )? {
            FileHash::Matches => hashed = hashed.saturating_add(file.object.byte_length),
            FileHash::Missing => return Ok(Err(defect(&file.name, "missing"))),
            FileHash::Length => return Ok(Err(defect(&file.name, "length"))),
            FileHash::Sha256 => return Ok(Err(defect(&file.name, "sha256"))),
        }
    }
    Ok(Ok(if hash_payloads {
        ProjectionVerification::Full { bytes: hashed }
    } else {
        ProjectionVerification::Lazy {
            hashed_bytes: hashed,
            deferred_bytes: payload_bytes,
        }
    }))
}

/// Hashing checks its task for cancellation about every this many bytes.
const CHECKPOINT_EVERY_BYTES: usize = 1 << 20;

enum FileHash {
    Matches,
    Missing,
    Length,
    Sha256,
}

/// Streams the file through the artifact digest. Any I/O error other than the
/// file being absent is returned, never classified.
fn hash_file(
    path: &Path,
    object: ArtifactObject,
    task: Option<&RuntimeTaskContext>,
    use_verified_cache: bool,
) -> Result<FileHash> {
    use hawdb_storage::immutable_object::ObjectReferenceWriter;
    use std::io::Read;
    let expected = object.reference();
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(FileHash::Missing),
        Err(error) => return Err(error.into()),
    };
    if file.metadata()?.len() != expected.byte_length {
        return Ok(FileHash::Length);
    }
    if use_verified_cache
        && hawdb_storage::immutable_object::verified_file_unchanged(expected, &file)
    {
        return Ok(FileHash::Matches);
    }
    let stamp = hawdb_storage::immutable_object::VerifiedFileStamp::capture(&file);
    // `ArtifactObject::reference` always yields format version 1 (checked when
    // the selector is decoded), and `new` only fails for version 0, so this
    // cannot fail for a decoded selector; it is not a damage signal either way.
    let mut writer =
        ObjectReferenceWriter::new(expected.kind, expected.format_version, expected.byte_length)
            .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
    let mut buffer = vec![0u8; 64 * 1024];
    let mut since_checkpoint = 0usize;
    loop {
        // A cancelled or expired task stops between buffers (about every
        // MiB), so a foreground task preempts a long verification.
        if since_checkpoint >= CHECKPOINT_EVERY_BYTES {
            since_checkpoint = 0;
            if let Some(task) = task {
                crate::build_control::checkpoint(task)?;
            }
        }
        let read = match file.read(&mut buffer) {
            Ok(read) => read,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        if read == 0 {
            break;
        }
        since_checkpoint += read;
        writer.write_all(&buffer[..read])?;
    }
    Ok(if writer.finish().ok() == Some(expected) {
        if let Some(stamp) = stamp {
            hawdb_storage::immutable_object::record_verified_file(expected, stamp, &file);
        }
        FileHash::Matches
    } else {
        FileHash::Sha256
    })
}

/// Verifies every artifact of the active out-of-core closure without holding
/// the publication lock and populates the per-process verified-file cache so
/// the subsequent short-lease unlink pass reuses those hashes (#2379).
pub(crate) fn verify_current_closure_for_cleanup(
    root: &Path,
    task: &RuntimeTaskContext,
) -> Result<bool> {
    let Some(Ok((_, current))) = read_selector(root, OUT_OF_CORE_MANIFEST_FILE)? else {
        return Ok(false);
    };
    let full = ProjectionRecoveryOptions {
        verify_budget_bytes: u64::MAX,
        force_full_verify: true,
    };
    Ok(verify_closure_with_cache(root, &current, &full, Some(task), true)?.is_ok())
}

pub(super) fn closure_names(manifest: &SearchOutOfCoreManifestBody) -> BTreeSet<String> {
    closure_files(manifest)
        .into_iter()
        .map(|file| file.name)
        .collect()
}

/// Checks one selector: `Ok(None)` when the file is absent.
type CheckedSelector = std::result::Result<
    (Vec<u8>, SearchOutOfCoreManifestBody, ProjectionVerification),
    (ProjectionDefect, Option<SearchOutOfCoreManifestBody>),
>;

fn check_selector(
    root: &Path,
    name: &str,
    options: &ProjectionRecoveryOptions,
) -> Result<Option<CheckedSelector>> {
    Ok(match read_selector(root, name)? {
        None => None,
        Some(Err(defect)) => Some(Err((defect, None))),
        Some(Ok((bytes, manifest))) => {
            Some(match verify_closure(root, &manifest, options, None)? {
                Ok(verification) => Ok((bytes, manifest, verification)),
                Err(defect) => Err((defect, Some(manifest))),
            })
        }
    })
}

fn unix_millis() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis())
}

/// Renames artifact files that no longer belong to any selected closure and
/// are newer than the restored generation. Their generation numbers would
/// otherwise collide with the next publication's file names. They keep the
/// ordinary `.corrupt.<id>` quarantine name that generation cleanup deletes
/// once a verified closure is active.
fn quarantine_unselected_newer_artifacts(
    root: &Path,
    restored: &SearchOutOfCoreManifestBody,
    failed: Option<&SearchOutOfCoreManifestBody>,
) -> Result<usize> {
    let keep = closure_names(restored);
    let newest = restored
        .segments
        .iter()
        .flat_map(|segment| [segment.generation, segment.objects.lexical_generation])
        .chain(restored.mutation_runs.iter().map(|run| run.generation))
        .chain(std::iter::once(restored.generation))
        .max()
        .unwrap_or(restored.generation);
    let mut candidates: BTreeSet<String> = failed.map(closure_names).unwrap_or_default();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if let Some(key) = artifact_key::ArtifactKey::from_file_name(&name)
            && key.generation() > newest
        {
            candidates.insert(name);
        }
    }
    let pid = std::process::id();
    let stamp = u64::try_from(unix_millis()).unwrap_or(u64::MAX);
    let mut moved = 0usize;
    for name in candidates {
        if keep.contains(&name) {
            continue;
        }
        let from = root.join(&name);
        if !from.exists() {
            continue;
        }
        let to = root.join(format!("{name}.corrupt.{pid}.{stamp}"));
        if fs::rename(&from, &to).is_ok() {
            moved += 1;
        }
    }
    Ok(moved)
}

/// Verifies the active generation of the projection at `root` and falls back
/// to the previous complete generation when it is damaged.
///
/// Must run while no handle has the projection open. It takes the root's
/// publication lease, so a concurrent publisher excludes it. A damaged
/// generation is never repaired in place: only a verified previous selector is
/// reinstated (durable replace of the selector; evidence kept as
/// `<selector>.corrupt.<id>`).
///
/// A refusal that is not damage (a selector from a newer HawDB) is returned as
/// the typed error and nothing is changed.
pub fn recover_out_of_core_projection(
    root: impl AsRef<Path>,
    options: ProjectionRecoveryOptions,
) -> Result<ProjectionRecovery> {
    let root = root.as_ref();
    if !root.is_dir() {
        return Ok(ProjectionRecovery::NoProjection);
    }
    let _lease = SearchProjectionPublishLease::acquire(root)?;
    // A projection that defers its syncs to checkpoints (#27) can lose the
    // newest generations to a power loss with their length intact: after an
    // unclean shutdown every artifact of every candidate is hashed.
    let mut options = options;
    // The clean-shutdown marker alone is not trusted: it only counts when the
    // active selector is byte-identical to the synced one, i.e. nothing was
    // published after the last checkpoint. This does not depend on the order in
    // which the host closed the handle and wrote the marker.
    if root.join(SYNCED_MANIFEST_FILE).exists()
        && (!root.join(CLEAN_SHUTDOWN_MARKER_FILE).exists() || !selector_matches_synced(root))
    {
        options.force_full_verify = true;
    }
    let fallbacks_exist =
        root.join(PREVIOUS_MANIFEST_FILE).exists() || root.join(SYNCED_MANIFEST_FILE).exists();
    let (active_defect, active_manifest) =
        match check_selector(root, OUT_OF_CORE_MANIFEST_FILE, &options)? {
            // A vanished selector with a fallback beside it is damage (the
            // selector is never absent once published); with nothing beside it
            // there is no projection.
            None if fallbacks_exist => (defect(OUT_OF_CORE_MANIFEST_FILE, "missing"), None),
            None => return Ok(ProjectionRecovery::NoProjection),
            Some(Ok((_, manifest, verification))) => {
                return Ok(ProjectionRecovery::Healthy {
                    generation: manifest.generation,
                    verification,
                })
            }
            Some(Err(failure)) => failure,
        };
    // The previous generation first, then the last one a checkpoint made
    // durable: with deferred syncs the previous one can be as incomplete as
    // the active one.
    let mut previous_defect = None;
    for name in [PREVIOUS_MANIFEST_FILE, SYNCED_MANIFEST_FILE] {
        match check_selector(root, name, &options)? {
            Some(Ok((bytes, previous, _))) => {
                return restore_selector(root, bytes, previous, active_defect, active_manifest);
            }
            Some(Err((found, _))) => previous_defect = previous_defect.or(Some(found)),
            None => {}
        }
    }
    Ok(ProjectionRecovery::Unrecoverable {
        active: active_defect,
        previous: previous_defect,
    })
}

/// Reinstates `previous` (already verified) as the active selector.
fn restore_selector(
    root: &Path,
    bytes: Vec<u8>,
    previous: SearchOutOfCoreManifestBody,
    active_defect: ProjectionDefect,
    active_manifest: Option<SearchOutOfCoreManifestBody>,
) -> Result<ProjectionRecovery> {
    // Keep the damaged selector as evidence, then reinstate the previous one
    // durably. The externally owned rows cannot be replayed from the graph
    // change log. Decide and fence BEFORE any selector is switched: an
    // unreadable record or a fence that cannot be raised refuses the recovery
    // with nothing changed, never serves the older generation unfenced.
    let owned_kinds = crate::projection_ownership::read_recorded_kinds(root)?
        .is_some_and(|kinds| !kinds.is_empty());
    if owned_kinds {
        crate::projection_ownership::raise_rows_required(root)?;
    }
    let selector = root.join(OUT_OF_CORE_MANIFEST_FILE);
    if selector.exists() {
        let evidence = root.join(format!(
            "{OUT_OF_CORE_MANIFEST_FILE}.corrupt.{}",
            unix_millis()
        ));
        if fs::hard_link(&selector, &evidence).is_err() {
            let _ = fs::copy(&selector, &evidence);
        }
    }
    let temporary = root.join(format!(
        "{OUT_OF_CORE_MANIFEST_FILE}.restore.{}.tmp",
        std::process::id()
    ));
    {
        let mut file = File::create(&temporary)?;
        file.write_all(&bytes)?;
        // Recovery fallback must persist the restored selector immediately even
        // under a live DeferredSyncScope (#2720).
        file.sync_all_forced()?;
    }
    hawdb_storage::durability::durable_replace_file_now(&temporary, &selector)?;
    let quarantined =
        quarantine_unselected_newer_artifacts(root, &previous, active_manifest.as_ref())?;
    Ok(ProjectionRecovery::FellBackToPrevious {
        failed: active_defect,
        failed_generation: active_manifest.map(|manifest| manifest.generation),
        restored_generation: previous.generation,
        quarantined_files: quarantined,
        rows_required_raised: owned_kinds,
    })
}

/// Result of one [`sync_projection_checkpoint`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectionCheckpointReport {
    /// Files and directories synced.
    pub files: u64,
    pub directories: u64,
    /// Publications and file bytes whose syncs had been deferred.
    pub publications: u64,
    pub bytes: u64,
    /// The generation of the selector now recorded as the last durable one;
    /// every publication up to and including it survives a power loss.
    pub synced_generation: Option<u64>,
}

/// Makes the whole projection tree durable and records the active selector as
/// the last durable one (#27). Takes the publication lease, so no publication
/// replaces the selector between the sync and the record. Nothing is recorded
/// when the tree sync fails.
pub fn sync_projection_checkpoint(
    root: impl AsRef<Path>,
    scope: &hawdb_storage::durability::DeferredSyncScope,
) -> Result<ProjectionCheckpointReport> {
    let root = root.as_ref();
    let _lease = SearchProjectionPublishLease::acquire(root)?;
    let (publications, bytes) = scope.pending();
    let (files, directories) = scope.sync_tree()?;
    let mut synced_generation = None;
    if root.join(OUT_OF_CORE_MANIFEST_FILE).exists() {
        record_synced_selector(root)?;
        if let Some(Ok((_, manifest))) = read_selector(root, SYNCED_MANIFEST_FILE)? {
            synced_generation = Some(manifest.generation);
        }
    }
    Ok(ProjectionCheckpointReport {
        files,
        directories,
        publications,
        bytes,
        synced_generation,
    })
}

/// Records the selector that is active now as the last durable one (#27),
/// after the whole projection tree was synced: a hard link replaced
/// atomically, then the root directory is synced. The caller holds the
/// publication lease, so no publication replaces the selector meanwhile.
pub(crate) fn record_synced_selector(root: &Path) -> std::io::Result<()> {
    let selector = root.join(OUT_OF_CORE_MANIFEST_FILE);
    let temporary = root.join(format!(
        "{SYNCED_MANIFEST_FILE}.link.{}.tmp",
        std::process::id()
    ));
    let _ = fs::remove_file(&temporary);
    hawdb_storage::file_io::hard_link(&selector, &temporary)?;
    if let Err(error) = fs::rename(&temporary, root.join(SYNCED_MANIFEST_FILE)) {
        let _ = fs::remove_file(&temporary);
        return Err(error);
    }
    // A real sync of the root, outside any deferred scope's skip: the link
    // must be durable before the checkpoint is reported.
    hawdb_storage::durability::sync_directory_now(root)
}

/// Preserves the selector that is about to be replaced as the previous one,
/// but only when the replacement changes the closure (a metadata-only epoch
/// advance reuses the closure, so the previous selector would protect
/// nothing). A hard link, so no data is written or synced: the caller's own
/// durable selector replace and directory sync also persist this entry.
/// Best effort: a failure here never fails a publication.
pub(super) fn retain_previous_selector(root: &Path, next_selector: &[u8]) {
    let selector = root.join(OUT_OF_CORE_MANIFEST_FILE);
    let Ok(current_bytes) = read_bounded_file(&selector, MAX_OUT_OF_CORE_MANIFEST_BYTES) else {
        return;
    };
    let (Ok(current), Ok(next)) = (
        SearchOutOfCoreManifestBody::decode(&current_bytes),
        SearchOutOfCoreManifestBody::decode(next_selector),
    ) else {
        return;
    };
    if current.segments == next.segments && current.mutation_runs == next.mutation_runs {
        return;
    }
    let temporary = root.join(format!(
        "{PREVIOUS_MANIFEST_FILE}.link.{}.tmp",
        std::process::id()
    ));
    let _ = fs::remove_file(&temporary);
    let linked = fs::hard_link(&selector, &temporary).is_ok()
        || fs::write(&temporary, &current_bytes).is_ok();
    if linked && fs::rename(&temporary, root.join(PREVIOUS_MANIFEST_FILE)).is_err() {
        let _ = fs::remove_file(&temporary);
    }
}

/// Outcome of merging the previous and synced fallback selector closures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FallbackClosureMerge {
    /// `true` only when `PREVIOUS_MANIFEST_FILE` is confirmed `NotFound`
    /// (via `symlink_metadata`, so dangling symlinks fail closed).
    pub(crate) prev_absent: bool,
    /// `true` only when `SYNCED_MANIFEST_FILE` is confirmed `NotFound` or was
    /// cleanly decoded and merged into `generations`.
    pub(crate) synced_absent_or_valid: bool,
    /// `true` when either fallback selector exists (or failed `symlink_metadata`)
    /// and could not be cleanly decoded.
    pub(crate) fallback_unreadable: bool,
}

/// Unions the previous selector's closure and the last durable (synced)
/// selector's closure into `generations`.
pub(crate) fn merge_previous_closure(root: &Path, generations: &mut PublishedArtifactGenerations) {
    let _ = merge_previous_closure_and_check_reclaim(root, generations);
}

/// Unions the previous and synced selector closures into `generations` and
/// reports whether `.prev` is confirmed absent, `.synced` is absent or valid,
/// and whether either fallback selector was unreadable. Any I/O error or
/// undecodable selector fails closed.
pub(crate) fn merge_previous_closure_and_check_reclaim(
    root: &Path,
    generations: &mut PublishedArtifactGenerations,
) -> FallbackClosureMerge {
    let extend = |generations: &mut PublishedArtifactGenerations,
                  retained: PublishedArtifactGenerations| {
        generations
            .lexical_generations
            .extend(retained.lexical_generations);
        generations
            .out_of_core_generations
            .extend(retained.out_of_core_generations);
        generations
            .mutation_run_generations
            .extend(retained.mutation_run_generations);
        generations
            .rabitq_generations
            .extend(retained.rabitq_generations);
    };

    let (prev_absent, prev_unreadable) =
        match fs::symlink_metadata(root.join(PREVIOUS_MANIFEST_FILE)) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (true, false),
            Ok(_) => match read_selector(root, PREVIOUS_MANIFEST_FILE) {
                Ok(Some(Ok((_, manifest)))) => {
                    extend(generations, artifact_generations_from_manifest(&manifest));
                    (false, false)
                }
                _ => (false, true),
            },
            Err(_) => (false, true),
        };
    let (synced_absent_or_valid, synced_unreadable) =
        match fs::symlink_metadata(root.join(SYNCED_MANIFEST_FILE)) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (true, false),
            Ok(_) => match read_selector(root, SYNCED_MANIFEST_FILE) {
                Ok(Some(Ok((_, manifest)))) => {
                    extend(generations, artifact_generations_from_manifest(&manifest));
                    (true, false)
                }
                _ => (false, true),
            },
            Err(_) => (false, true),
        };
    FallbackClosureMerge {
        prev_absent,
        synced_absent_or_valid,
        fallback_unreadable: prev_unreadable || synced_unreadable,
    }
}

/// Why the previous generation was kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreviousKept {
    /// The current generation failed full verification: it is the fallback's
    /// reason to exist, so nothing is reclaimed.
    CurrentDamaged(ProjectionDefect),
    /// The selector no longer names the generation that was verified (a
    /// publication, with its own cleanup, ran meanwhile). Not damage.
    SelectorChanged,
    /// The verification was not a full sha256 pass (not reachable: the mode
    /// is forced). Nothing was changed.
    NotVerified,
}

/// Outcome of [`verify_current_and_reclaim_previous`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreviousReclaim {
    /// There is no previous selector: nothing is retained.
    NoPrevious,
    /// The current generation passed a full sha256 verification; the previous
    /// selector and the files only it owned were removed.
    Reclaimed {
        deleted_files: usize,
        reclaimed_bytes: u64,
    },
    /// Nothing was changed.
    Kept(PreviousKept),
}

/// The previous generation a projection still retains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreviousRetention {
    /// A previous selector exists: the current generation has not yet passed a
    /// full verification since it was published.
    pub awaiting_verification: bool,
    /// Bytes of the files only the previous generation owns.
    pub retained_bytes: u64,
}

/// Where a test hook runs inside `verify_current_and_reclaim_previous`.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stage {
    /// Before the current closure is hashed.
    Hashing,
    /// After it was hashed, before the lease is taken.
    Verified,
    /// With the lease held, before the selector is re-read.
    Leased,
}
#[cfg(test)]
type AfterVerification = Box<dyn FnMut(Stage)>;
#[cfg(test)]
thread_local! {
    static AFTER_VERIFICATION: std::cell::RefCell<Option<AfterVerification>> =
        const { std::cell::RefCell::new(None) };
}
#[cfg(test)]
fn run_hook(stage: Stage) {
    AFTER_VERIFICATION.with_borrow_mut(|hook| {
        if let Some(hook) = hook {
            hook(stage);
        }
    });
}
#[cfg(test)]
pub(super) fn set_after_verification_hook(hook: Option<AfterVerification>) {
    AFTER_VERIFICATION.with_borrow_mut(|slot| *slot = hook);
}

/// Files only the previous selector's closure names, with their sizes.
fn exclusive_to_previous(
    previous: &SearchOutOfCoreManifestBody,
    current: &BTreeSet<String>,
) -> Vec<(String, u64)> {
    closure_files(previous)
        .into_iter()
        .filter(|file| !current.contains(&file.name))
        .map(|file| (file.name, file.object.byte_length))
        .collect::<std::collections::BTreeMap<_, _>>()
        .into_iter()
        .collect()
}

/// What the previous generation still costs: whether it is awaiting the
/// current generation's verification, and the bytes of the files only it owns.
/// Read-only; a failure to read the selectors is an error, not "no retention".
pub fn previous_generation_retention(root: impl AsRef<Path>) -> Result<PreviousRetention> {
    let root = root.as_ref();
    let Some(previous) = read_selector(root, PREVIOUS_MANIFEST_FILE)? else {
        return Ok(PreviousRetention {
            awaiting_verification: false,
            retained_bytes: 0,
        });
    };
    let Ok((_, previous)) = previous else {
        // Present but undecodable: awaiting, and its files are unknown.
        return Ok(PreviousRetention {
            awaiting_verification: true,
            retained_bytes: 0,
        });
    };
    let current = match read_selector(root, OUT_OF_CORE_MANIFEST_FILE)? {
        Some(Ok((_, current))) => closure_names(&current),
        _ => BTreeSet::new(),
    };
    Ok(PreviousRetention {
        awaiting_verification: true,
        retained_bytes: exclusive_to_previous(&previous, &current)
            .iter()
            .fold(0u64, |total, (_, bytes)| total.saturating_add(*bytes)),
    })
}

/// Releases the previous generation once the current one is proven intact.
///
/// The current closure gets a FULL sha256 verification (never the budgeted
/// lazy mode) WITHOUT the publication lease, so a long verification never
/// makes a publisher wait. The correctness rests on what happens next, under
/// the lease: the selector is re-read and must be byte-identical to the
/// verified one, otherwise a publication ran meanwhile and the result is
/// [`PreviousKept::SelectorChanged`] (a damage seen without the lease is
/// confirmed the same way, because a publication's own cleanup may have
/// deleted the files being hashed). Only then the previous selector is
/// re-read, removed, and the files only it owned are deleted; nothing the
/// current selector names is ever touched. Anything that is not a definitive
/// pass keeps everything: a confirmed defect is
/// [`PreviousKept::CurrentDamaged`] (the fallback is still needed) and every
/// I/O error is `Err`, like the damage rules of
/// [`recover_out_of_core_projection`].
pub fn verify_current_and_reclaim_previous(root: impl AsRef<Path>) -> Result<PreviousReclaim> {
    verify_current_and_reclaim_previous_with_task(root, &RuntimeTaskContext::default())
}

/// [`verify_current_and_reclaim_previous`] under a task context: cancellation
/// or a deadline stops the hashing between buffers with the typed
/// `RuntimeTaskStopped` error and nothing is changed.
pub fn verify_current_and_reclaim_previous_with_task(
    root: impl AsRef<Path>,
    task: &RuntimeTaskContext,
) -> Result<PreviousReclaim> {
    let root = root.as_ref();
    if !root.is_dir() {
        return Ok(PreviousReclaim::NoPrevious);
    }
    if read_selector(root, PREVIOUS_MANIFEST_FILE)?.is_none() {
        return Ok(PreviousReclaim::NoPrevious);
    }
    crate::build_control::checkpoint(task)?;
    // Without the lease.
    let mut started_with = None;
    let verified = match read_selector(root, OUT_OF_CORE_MANIFEST_FILE)? {
        None => Err(defect(OUT_OF_CORE_MANIFEST_FILE, "missing")),
        Some(Err(failure)) => Err(failure),
        Some(Ok((bytes, current))) => {
            started_with = Some(bytes.clone());
            #[cfg(test)]
            run_hook(Stage::Hashing);
            let full = ProjectionRecoveryOptions {
                verify_budget_bytes: u64::MAX,
                force_full_verify: true,
            };
            match verify_closure(root, &current, &full, Some(task))? {
                Ok(verification) => Ok((bytes, current, verification)),
                Err(failure) => Err(failure),
            }
        }
    };
    #[cfg(test)]
    run_hook(Stage::Verified);
    crate::build_control::checkpoint(task)?;
    let lease = SearchProjectionPublishLease::acquire(root)?;
    #[cfg(test)]
    run_hook(Stage::Leased);
    let (verified_bytes, current) = match verified {
        Ok((bytes, current, ProjectionVerification::Full { .. })) => (bytes, current),
        Ok((_, _, ProjectionVerification::Lazy { .. })) => {
            debug_assert!(false, "verification is forced to be full");
            return Ok(PreviousReclaim::Kept(PreviousKept::NotVerified));
        }
        Err(failure) => {
            // Damage seen without the lease is confirmed under it: if the
            // selector moved, a publication (and its cleanup) raced the
            // hashing and the "damage" says nothing about the current
            // generation.
            let now = match read_selector(root, OUT_OF_CORE_MANIFEST_FILE)? {
                Some(Ok((bytes, _))) => Some(bytes),
                _ => None,
            };
            return Ok(PreviousReclaim::Kept(if now == started_with {
                PreviousKept::CurrentDamaged(failure)
            } else {
                PreviousKept::SelectorChanged
            }));
        }
    };
    // A publication, or anything else, that replaced the selector since it
    // was verified makes the verification stale.
    match read_selector(root, OUT_OF_CORE_MANIFEST_FILE)? {
        Some(Ok((bytes, _))) if bytes == verified_bytes => {}
        _ => return Ok(PreviousReclaim::Kept(PreviousKept::SelectorChanged)),
    }
    // The previous selector may have changed too: read it under the lease.
    let previous = match read_selector(root, PREVIOUS_MANIFEST_FILE)? {
        None => return Ok(PreviousReclaim::NoPrevious),
        Some(Ok((_, manifest))) => Some(manifest),
        Some(Err(_)) => None,
    };
    // The selector goes first: a crash afterwards leaves only unreferenced
    // files, which ordinary cleanup reclaims. A removal that is not durable
    // leaves a previous selector whose files are gone; recovery reports it as
    // unrecoverable and a repeat of this call finishes the job.
    match fs::remove_file(root.join(PREVIOUS_MANIFEST_FILE)) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut keep = closure_names(&current);
    // The last selector a checkpoint made durable keeps its files too (#27):
    // it is the fallback after a power loss.
    if let Some(Ok((_, synced))) = read_selector(root, SYNCED_MANIFEST_FILE)? {
        keep.extend(closure_names(&synced));
    }
    let (mut deleted_files, mut reclaimed_bytes) = (0usize, 0u64);
    for (name, bytes) in previous
        .as_ref()
        .map(|previous| exclusive_to_previous(previous, &keep))
        .unwrap_or_default()
    {
        if keep.contains(&name) {
            continue;
        }
        // The same protection ordinary cleanup applies: a file a live reader
        // pins (its bounded descriptor pool reopens an evicted artifact by
        // name) is left in place. It is no longer named by any selector, so
        // the next cleanup reclaims it once the reader is gone.
        let removed = match super::artifact_key::ArtifactKey::from_file_name(&name) {
            Some(key) => lease.with_eviction_unlink_lock(|| {
                if lease.protects(key) {
                    None
                } else {
                    Some(fs::remove_file(root.join(&name)))
                }
            }),
            // Every closure file name (descriptor, layout, payloads, lexical
            // manifest and artifacts, mutation runs, RaBitQ) parses to an
            // `ArtifactKey` (pinned by a test). A name that does not is left
            // alone: it cannot be shown to be unpinned.
            None => None,
        };
        match removed {
            None => {}
            Some(Ok(())) => {
                deleted_files += 1;
                reclaimed_bytes = reclaimed_bytes.saturating_add(bytes);
            }
            Some(Err(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
            Some(Err(error)) => return Err(error.into()),
        }
    }
    Ok(PreviousReclaim::Reclaimed {
        deleted_files,
        reclaimed_bytes,
    })
}

/// `true` only when the active selector and the synced selector have the same
/// bytes (any read failure counts as different).
fn selector_matches_synced(root: &Path) -> bool {
    match (
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)),
        fs::read(root.join(SYNCED_MANIFEST_FILE)),
    ) {
        (Ok(active), Ok(synced)) => active == synced,
        _ => false,
    }
}

/// Records a clean shutdown. Absent marker means unclean: the next start
/// verifies everything. Its absence never prevents opening.
///
/// A projection that defers its syncs to checkpoints (#27) refuses while it has
/// unsynced publications: the marker makes the next open skip full
/// verification, which is only sound once the tree is durable. Checkpoint
/// first (`EmbeddedStoreHandle::mark_search_projection_clean_shutdown` does).
pub fn mark_clean_shutdown(root: impl AsRef<Path>) -> std::io::Result<()> {
    let root = root.as_ref();
    if !root.is_dir() {
        return Ok(());
    }
    if let Some((publications, bytes)) = hawdb_storage::durability::deferred_pending_for(root)
        && (publications, bytes) != (0, 0)
    {
        return Err(std::io::Error::other(
            "the search projection has unsynced publications; checkpoint it before marking a clean shutdown",
        ));
    }
    let marker = root.join(CLEAN_SHUTDOWN_MARKER_FILE);
    let temporary = root.join(format!(
        "{CLEAN_SHUTDOWN_MARKER_FILE}.{}.tmp",
        std::process::id()
    ));
    {
        let mut file = File::create(&temporary)?;
        file.write_all(b"clean\n")?;
        // Ensure both marker bytes and directory entry survive power loss
        // even if a DeferredSyncScope is still live (#2720 follow-up).
        file.sync_all_forced()?;
    }
    if let Err(error) = hawdb_storage::durability::durable_replace_file_now(&temporary, &marker) {
        let _ = fs::remove_file(&temporary);
        return Err(error);
    }
    Ok(())
}

/// Reads and removes the clean-shutdown marker. `true` only when it existed.
pub fn take_clean_shutdown_marker(root: impl AsRef<Path>) -> bool {
    fs::remove_file(root.as_ref().join(CLEAN_SHUTDOWN_MARKER_FILE)).is_ok()
}
