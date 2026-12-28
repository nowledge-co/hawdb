// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Explicit open-time storage upgrade policy, read-only upgrade status, and
//! atomic pre-upgrade backup/verify/restore helpers (#2008).

use crate::file_io::{self as fs, File, OpenOptions};
use crate::ownership::{DatabaseDirectoryLease, DatabaseDirectoryLeaseError};
use crate::probe::{probe_storage, BranchStorageProbe, StorageCompatibility, StorageLayout};
use hawdb_core::{HawDBError, Result, StorageUpgradeError};
use hawdb_integrity::{IntegrityHasher, Sha256Digest};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const BACKUP_DIR_PREFIX: &str = "hawdb-upgrade-backup-rev";
const BACKUP_TMP_PREFIX: &str = ".hawdb-upgrade-backup-";
const BACKUP_TMP_SUFFIX: &str = ".tmp";
const BACKUP_MANIFEST_FILE: &str = "backup-manifest.json";
const BACKUP_COMPLETE_FILE: &str = "COMPLETE";
const BACKUP_MANIFEST_VERSION: u32 = 1;
const SPACE_OVERHEAD_BYTES: u64 = 64 * 1024;
const COPY_BUFFER_BYTES: usize = 1024 * 1024;

#[cfg(test)]
thread_local! {
    static AVAILABLE_SPACE_OVERRIDE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_available_space_override_for_test(bytes: Option<u64>) {
    AVAILABLE_SPACE_OVERRIDE.with(|slot| slot.set(bytes));
}

/// Explicit policy controlling what a writable open does when encountering a
/// readable older storage manifest revision whose first checkpoint would
/// perform a one-way format upgrade.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum StorageUpgradePolicy {
    /// Refuse writable opens that would upgrade the storage format in place.
    /// Read-only opens remain allowed without creating or modifying files.
    Refuse,
    /// Acquire exclusive storage locks, take a verified atomic backup into
    /// `backup_dir` (hard-link deduplicated, symlink-safe, fsynced, SHA-256
    /// verified, retaining only the latest completed backup), then open.
    BackupThenUpgrade { backup_dir: PathBuf },
    /// Open and allow the first checkpoint to upgrade the storage format in
    /// place. Kept as the default for backward compatibility with existing
    /// callers and fixtures.
    #[default]
    Upgrade,
}

/// Summary metadata for a completed, verified pre-upgrade backup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpgradeBackupMetadata {
    pub backup_path: PathBuf,
    pub from_revision: u32,
    pub to_revision: u32,
    pub created_unix_secs: u64,
    pub file_count: u64,
    pub logical_bytes: u64,
    pub deduplicated_bytes: u64,
    pub manifest_sha256: String,
}

/// Read-only pre-upgrade inspection built on [`probe_storage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageUpgradeStatus {
    pub layout: StorageLayout,
    pub branches: Vec<BranchStorageProbe>,
    pub manifest_revision: Option<u32>,
    pub compatibility: StorageCompatibility,
    pub requires_upgrade: bool,
    pub latest_backup: Option<UpgradeBackupMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UpgradeBackupManifest {
    version: u32,
    source_path: String,
    from_revision: u32,
    to_revision: u32,
    created_unix_secs: u64,
    file_count: u64,
    logical_bytes: u64,
    deduplicated_bytes: u64,
    entries: Vec<UpgradeBackupEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UpgradeBackupEntry {
    relative_path: String,
    size: u64,
    sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hardlink_to: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum FileKey {
    #[cfg(unix)]
    Inode { dev: u64, ino: u64 },
    #[cfg(not(unix))]
    Unique(usize),
}

struct PlannedFile {
    relative_path: String,
    source_path: PathBuf,
    size: u64,
    hardlink_to: Option<String>,
}

/// Pure read-only pre-upgrade status check built on [`probe_storage`].
///
/// Never creates directories, acquires leases, replays WAL, or mutates any file.
/// When `backup_dir` is provided, also reports the latest completed backup
/// whose `COMPLETE` marker and manifest SHA-256 validate cleanly.
pub fn upgrade_status(
    path: impl AsRef<Path>,
    backup_dir: Option<&Path>,
) -> Result<StorageUpgradeStatus> {
    let probe = probe_storage(path)?;
    let requires_upgrade = matches!(
        probe.compatibility,
        StorageCompatibility::WouldUpgrade { .. }
    );
    let latest_backup = backup_dir.and_then(find_latest_completed_backup);
    Ok(StorageUpgradeStatus {
        layout: probe.layout,
        branches: probe.branches,
        manifest_revision: probe.manifest_revision,
        compatibility: probe.compatibility,
        requires_upgrade,
        latest_backup,
    })
}

/// Creates a verified, atomic pre-upgrade backup of `source` into `backup_dir`.
///
/// Holds an exclusive [`DatabaseDirectoryLease`] on `source` (plus the
/// catalog lock on branch-project directories) for the entire snapshot copy so
/// concurrent writers fail cleanly with [`StorageUpgradeError::StorageBusy`].
/// Deduplicates hard links by `(dev, ino)` on Unix, refuses symlinks without
/// following them, verifies free space before copying, computes SHA-256 for
/// every copied file, fsyncs every file and directory, writes a `COMPLETE`
/// marker, atomically renames the staging directory into place, cleans stale
/// `.tmp` directories, and retains only the latest completed backup.
pub fn create_upgrade_backup(
    source: impl AsRef<Path>,
    backup_dir: impl AsRef<Path>,
    from_revision: u32,
    to_revision: u32,
) -> Result<UpgradeBackupMetadata> {
    let source = source.as_ref();
    let backup_dir = backup_dir.as_ref();
    if cfg!(all(target_arch = "wasm32", target_os = "unknown")) {
        return Err(backup_failed(
            backup_dir,
            "persistent storage upgrade backups are unavailable in browser WASM",
        ));
    }

    let source_canonical = fs::canonicalize(source)
        .map_err(|error| backup_failed(source, format!("cannot resolve source path: {error}")))?;
    let _lease = acquire_exclusive_lease(&source_canonical)?;
    let _branch_lock = try_acquire_branch_locks(&source_canonical)?;

    fs::create_dir_all(backup_dir).map_err(|error| {
        backup_failed(
            backup_dir,
            format!("cannot create backup directory: {error}"),
        )
    })?;
    let backup_dir_canonical = fs::canonicalize(backup_dir).map_err(|error| {
        backup_failed(
            backup_dir,
            format!("cannot resolve backup directory: {error}"),
        )
    })?;
    if backup_dir_canonical.starts_with(&source_canonical) {
        return Err(backup_failed(
            backup_dir,
            "backup directory must not be inside the database directory",
        ));
    }

    cleanup_stale_tmp_dirs(&backup_dir_canonical);

    let (dirs, files, logical_bytes, deduplicated_bytes) =
        plan_directory_copy(&source_canonical, &backup_dir_canonical)?;
    let required_bytes = deduplicated_bytes.saturating_add(SPACE_OVERHEAD_BYTES);
    let available_bytes = available_space(&backup_dir_canonical)?;
    if available_bytes < required_bytes {
        return Err(HawDBError::StorageUpgrade(
            StorageUpgradeError::InsufficientSpace {
                path: backup_dir_canonical,
                required_bytes,
                available_bytes,
            },
        ));
    }

    let created_unix_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let id = hawdb_core::generate_uuidv7()
        .map_err(|error| backup_failed(&backup_dir_canonical, format!("uuid error: {error}")))?;
    let final_name =
        format!("{BACKUP_DIR_PREFIX}{from_revision}-to-rev{to_revision}-{created_unix_secs}-{id}");
    let tmp_path = backup_dir_canonical.join(format!("{BACKUP_TMP_PREFIX}{id}{BACKUP_TMP_SUFFIX}"));
    let final_path = backup_dir_canonical.join(&final_name);

    let stage_result = (|| -> Result<UpgradeBackupMetadata> {
        fs::create_dir(&tmp_path).map_err(|error| {
            backup_failed(
                &tmp_path,
                format!("cannot create staging directory: {error}"),
            )
        })?;
        for rel_dir in &dirs {
            let dst = tmp_path.join(rel_dir);
            fs::create_dir_all(&dst).map_err(|error| {
                backup_failed(&dst, format!("cannot create backup subdirectory: {error}"))
            })?;
        }

        let mut entries = Vec::with_capacity(files.len());
        let mut copied_digests: BTreeMap<String, String> = BTreeMap::new();
        for planned in &files {
            let dst = tmp_path.join(&planned.relative_path);
            let sha256 = if let Some(target_rel) = &planned.hardlink_to {
                let target_path = tmp_path.join(target_rel);
                std::fs::hard_link(&target_path, &dst).map_err(|error| {
                    backup_failed(
                        &dst,
                        format!(
                            "cannot preserve hard link from {} to {}: {error}",
                            target_rel, planned.relative_path
                        ),
                    )
                })?;
                copied_digests.get(target_rel).cloned().ok_or_else(|| {
                    backup_failed(
                        &dst,
                        format!("missing digest for hard-link target {target_rel}"),
                    )
                })?
            } else {
                let (copied_len, digest) = copy_file_sha256(&planned.source_path, &dst)?;
                if copied_len != planned.size {
                    return Err(backup_failed(
                        &planned.source_path,
                        format!(
                            "source file size changed during backup (expected {}, copied {copied_len})",
                            planned.size
                        ),
                    ));
                }
                let hex = digest.to_string();
                copied_digests.insert(planned.relative_path.clone(), hex.clone());
                hex
            };
            entries.push(UpgradeBackupEntry {
                relative_path: planned.relative_path.clone(),
                size: planned.size,
                sha256,
                hardlink_to: planned.hardlink_to.clone(),
            });
        }

        let manifest = UpgradeBackupManifest {
            version: BACKUP_MANIFEST_VERSION,
            source_path: source_canonical.display().to_string(),
            from_revision,
            to_revision,
            created_unix_secs,
            file_count: entries.len() as u64,
            logical_bytes,
            deduplicated_bytes,
            entries,
        };
        let manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(|error| {
            backup_failed(&tmp_path, format!("cannot encode backup manifest: {error}"))
        })?;
        let manifest_sha256 = sha256_bytes(&manifest_bytes).to_string();
        let manifest_path = tmp_path.join(BACKUP_MANIFEST_FILE);
        write_and_sync(&manifest_path, &manifest_bytes)?;
        let complete_path = tmp_path.join(BACKUP_COMPLETE_FILE);
        write_and_sync(&complete_path, manifest_sha256.as_bytes())?;

        sync_tree_dirs(&tmp_path, &dirs)?;

        fs::rename(&tmp_path, &final_path).map_err(|error| {
            backup_failed(
                &final_path,
                format!("cannot atomically publish upgrade backup: {error}"),
            )
        })?;
        sync_dir(&backup_dir_canonical)?;

        Ok(UpgradeBackupMetadata {
            backup_path: final_path.clone(),
            from_revision,
            to_revision,
            created_unix_secs,
            file_count: manifest.file_count,
            logical_bytes,
            deduplicated_bytes,
            manifest_sha256,
        })
    })();

    let metadata = match stage_result {
        Ok(metadata) => metadata,
        Err(error) => {
            let _ = fs::remove_dir_all(&tmp_path);
            return Err(error);
        }
    };

    // The new backup was already durably published and directory-synced above;
    // pruning older backups and syncing the post-prune directory state is best-effort.
    prune_older_backups(&backup_dir_canonical, &final_name);
    let _ = sync_dir(&backup_dir_canonical);
    Ok(metadata)
}

/// Validates a completed upgrade backup's `COMPLETE` marker, manifest SHA-256,
/// and every file entry's existence, regular-file type, size, and SHA-256.
pub fn verify_upgrade_backup(backup_path: impl AsRef<Path>) -> Result<UpgradeBackupMetadata> {
    let backup_path = backup_path.as_ref();
    let complete_path = backup_path.join(BACKUP_COMPLETE_FILE);
    let manifest_path = backup_path.join(BACKUP_MANIFEST_FILE);
    let expected_manifest_sha = fs::read_to_string(&complete_path)
        .map_err(|error| backup_failed(backup_path, format!("missing COMPLETE marker: {error}")))?
        .trim()
        .to_string();
    let manifest_bytes = fs::read(&manifest_path)
        .map_err(|error| backup_failed(backup_path, format!("missing backup manifest: {error}")))?;
    let actual_manifest_sha = sha256_bytes(&manifest_bytes).to_string();
    if actual_manifest_sha != expected_manifest_sha {
        return Err(backup_failed(
            backup_path,
            format!(
                "backup manifest SHA-256 mismatch (expected {expected_manifest_sha}, found {actual_manifest_sha})"
            ),
        ));
    }
    let manifest: UpgradeBackupManifest = serde_json::from_slice(&manifest_bytes)
        .map_err(|error| backup_failed(backup_path, format!("invalid backup manifest: {error}")))?;
    if manifest.version != BACKUP_MANIFEST_VERSION {
        return Err(backup_failed(
            backup_path,
            format!("unsupported backup manifest version {}", manifest.version),
        ));
    }

    for entry in &manifest.entries {
        validate_relative_path(backup_path, &entry.relative_path)?;
        let file_path = backup_path.join(&entry.relative_path);
        let meta = fs::symlink_metadata(&file_path).map_err(|error| {
            backup_failed(
                &file_path,
                format!("missing backup file {}: {error}", entry.relative_path),
            )
        })?;
        if !meta.file_type().is_file() {
            return Err(backup_failed(
                &file_path,
                format!(
                    "backup entry is not a regular file: {}",
                    entry.relative_path
                ),
            ));
        }
        if meta.len() != entry.size {
            return Err(backup_failed(
                &file_path,
                format!(
                    "backup file size mismatch for {} (expected {}, found {})",
                    entry.relative_path,
                    entry.size,
                    meta.len()
                ),
            ));
        }
        let (_, _, digest) = crate::backup::file_checksum(&file_path).map_err(|error| {
            backup_failed(
                &file_path,
                format!("failed to hash {}: {error}", entry.relative_path),
            )
        })?;
        let actual_sha = digest.to_string();
        if actual_sha != entry.sha256 {
            return Err(backup_failed(
                &file_path,
                format!(
                    "backup file SHA-256 mismatch for {} (expected {}, found {actual_sha})",
                    entry.relative_path, entry.sha256
                ),
            ));
        }
    }

    Ok(UpgradeBackupMetadata {
        backup_path: backup_path.to_path_buf(),
        from_revision: manifest.from_revision,
        to_revision: manifest.to_revision,
        created_unix_secs: manifest.created_unix_secs,
        file_count: manifest.file_count,
        logical_bytes: manifest.logical_bytes,
        deduplicated_bytes: manifest.deduplicated_bytes,
        manifest_sha256: actual_manifest_sha,
    })
}

/// Restores a verified upgrade backup to `target_dir`.
///
/// Verifies every file SHA-256 before touching `target_dir`, acquires an
/// exclusive directory lease if `target_dir` already exists (returning
/// [`StorageUpgradeError::StorageBusy`] if in use), stages the restored tree
/// preserving hard links and fsyncing all files/dirs, and swaps it into place.
pub fn restore_upgrade_backup(
    backup_path: impl AsRef<Path>,
    target_dir: impl AsRef<Path>,
) -> Result<UpgradeBackupMetadata> {
    let backup_path = backup_path.as_ref();
    let target_dir = target_dir.as_ref();
    let metadata = verify_upgrade_backup(backup_path)?;
    let manifest_bytes = fs::read(backup_path.join(BACKUP_MANIFEST_FILE))
        .map_err(|error| backup_failed(backup_path, format!("cannot read manifest: {error}")))?;
    let manifest: UpgradeBackupManifest = serde_json::from_slice(&manifest_bytes)
        .map_err(|error| backup_failed(backup_path, format!("invalid manifest: {error}")))?;

    let target_exists = fs::try_exists(target_dir)
        .map_err(|error| backup_failed(target_dir, format!("cannot stat target: {error}")))?;
    let target_lease = if target_exists {
        Some(acquire_exclusive_lease(target_dir)?)
    } else {
        None
    };

    let parent = target_dir.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| {
        backup_failed(parent, format!("cannot create target parent dir: {error}"))
    })?;
    let id = hawdb_core::generate_uuidv7()
        .map_err(|error| backup_failed(target_dir, format!("uuid error: {error}")))?;
    let staging = parent.join(format!(".hawdb-restore-{id}.tmp"));
    let old_target = parent.join(format!(".hawdb-restore-old-{id}.tmp"));

    let required_bytes = manifest
        .deduplicated_bytes
        .saturating_add(SPACE_OVERHEAD_BYTES);
    let available_bytes = available_space(parent)?;
    if available_bytes < required_bytes {
        return Err(HawDBError::StorageUpgrade(
            StorageUpgradeError::InsufficientSpace {
                path: parent.to_path_buf(),
                required_bytes,
                available_bytes,
            },
        ));
    }

    let copy_result = (|| -> Result<()> {
        fs::create_dir(&staging).map_err(|error| {
            backup_failed(&staging, format!("cannot create restore staging: {error}"))
        })?;
        let mut created_dirs = Vec::new();
        for entry in &manifest.entries {
            validate_relative_path(backup_path, &entry.relative_path)?;
            let dst = staging.join(&entry.relative_path);
            if let Some(dir) = dst.parent() {
                fs::create_dir_all(dir).map_err(|error| {
                    backup_failed(dir, format!("cannot create restore dir: {error}"))
                })?;
                if let Ok(rel) = dir.strip_prefix(&staging)
                    && !rel.as_os_str().is_empty()
                {
                    created_dirs.push(rel.to_path_buf());
                }
            }
            if let Some(link_target) = &entry.hardlink_to {
                validate_relative_path(backup_path, link_target)?;
                std::fs::hard_link(staging.join(link_target), &dst).map_err(|error| {
                    backup_failed(&dst, format!("cannot restore hard link: {error}"))
                })?;
            } else {
                let src = backup_path.join(&entry.relative_path);
                let (_, digest) = copy_file_sha256(&src, &dst)?;
                if digest.to_string() != entry.sha256 {
                    return Err(backup_failed(
                        &dst,
                        format!(
                            "restored file checksum mismatch for {}",
                            entry.relative_path
                        ),
                    ));
                }
            }
        }
        created_dirs.sort();
        created_dirs.dedup();
        sync_tree_dirs(&staging, &created_dirs)?;
        Ok(())
    })();

    if let Err(error) = copy_result {
        let _ = fs::remove_dir_all(&staging);
        return Err(error);
    }

    // Release target directory lock right before swapping directory names.
    drop(target_lease);
    if target_exists {
        fs::rename(target_dir, &old_target).map_err(|error| {
            let _ = fs::remove_dir_all(&staging);
            backup_failed(
                target_dir,
                format!("cannot move existing target aside during restore: {error}"),
            )
        })?;
        if let Err(error) = fs::rename(&staging, target_dir) {
            let rollback_detail = match fs::rename(&old_target, target_dir) {
                Ok(()) => String::new(),
                Err(rollback_error) => format!(
                    "; rollback failed ({rollback_error}); previous directory remains at {}",
                    old_target.display()
                ),
            };
            let _ = fs::remove_dir_all(&staging);
            return Err(backup_failed(
                target_dir,
                format!("cannot swap restored directory into place: {error}{rollback_detail}"),
            ));
        }
        let _ = fs::remove_dir_all(&old_target);
    } else {
        fs::rename(&staging, target_dir).map_err(|error| {
            let _ = fs::remove_dir_all(&staging);
            backup_failed(
                target_dir,
                format!("cannot move restored directory into place: {error}"),
            )
        })?;
    }
    sync_dir(parent)?;
    Ok(metadata)
}

fn acquire_exclusive_lease(path: &Path) -> Result<DatabaseDirectoryLease> {
    DatabaseDirectoryLease::acquire(path).map_err(|error| match error {
        DatabaseDirectoryLeaseError::AlreadyOpen => {
            HawDBError::StorageUpgrade(StorageUpgradeError::StorageBusy {
                path: path.to_path_buf(),
                message: error.to_string(),
            })
        }
        DatabaseDirectoryLeaseError::Lock(ref source)
            if source.kind() == std::io::ErrorKind::WouldBlock =>
        {
            HawDBError::StorageUpgrade(StorageUpgradeError::StorageBusy {
                path: path.to_path_buf(),
                message: error.to_string(),
            })
        }
        other => backup_failed(path, other.to_string()),
    })
}

struct ProjectBackupLocks {
    _metadata: crate::branch_catalog::CatalogMetadataLease,
    _reclamation: crate::branch_catalog::ReclamationLease,
    _branches: Vec<DatabaseDirectoryLease>,
}

fn try_acquire_branch_locks(source: &Path) -> Result<Option<ProjectBackupLocks>> {
    let catalog_path = crate::branch_project::catalog_path(source);
    if !fs::try_exists(&catalog_path)
        .map_err(|error| backup_failed(&catalog_path, format!("cannot stat catalog: {error}")))?
    {
        return Ok(None);
    }
    let metadata = match crate::branch_catalog::CatalogMetadataLease::acquire(source) {
        Ok(lock) => lock,
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
            return Err(HawDBError::StorageUpgrade(
                StorageUpgradeError::StorageBusy {
                    path: source.to_path_buf(),
                    message: format!("branch catalog metadata lock is held: {error}"),
                },
            ));
        }
        Err(error) => {
            return Err(backup_failed(
                source,
                format!("cannot acquire branch catalog metadata lock: {error}"),
            ));
        }
    };
    let reclamation = match crate::branch_catalog::ReclamationLease::try_acquire(source) {
        Ok(lock) => lock,
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
            return Err(HawDBError::StorageUpgrade(
                StorageUpgradeError::StorageBusy {
                    path: source.to_path_buf(),
                    message: format!("branch reclamation lock is held: {error}"),
                },
            ));
        }
        Err(error) => {
            return Err(backup_failed(
                source,
                format!("cannot acquire branch reclamation lock: {error}"),
            ));
        }
    };
    let mut branches = Vec::new();
    let catalog = crate::branch_catalog::read_catalog(&catalog_path)
        .map_err(|error| backup_failed(&catalog_path, format!("cannot read catalog: {error}")))?;
    let branches_dir = source.join("branches");
    for record in &catalog.branches {
        if record.state != crate::branch_catalog::BranchState::Ready {
            continue;
        }
        let branch_dir = branches_dir.join(record.id.as_uuid().to_string());
        if fs::try_exists(&branch_dir).map_err(|error| {
            backup_failed(&branch_dir, format!("cannot stat branch dir: {error}"))
        })? {
            branches.push(acquire_exclusive_lease(&branch_dir)?);
        }
    }
    Ok(Some(ProjectBackupLocks {
        _metadata: metadata,
        _reclamation: reclamation,
        _branches: branches,
    }))
}

fn plan_directory_copy(
    source_root: &Path,
    backup_dir_canonical: &Path,
) -> Result<(Vec<PathBuf>, Vec<PlannedFile>, u64, u64)> {
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    let mut seen_inodes: BTreeMap<FileKey, String> = BTreeMap::new();
    let mut logical_bytes = 0u64;
    let mut deduplicated_bytes = 0u64;
    let mut unique_counter = 0usize;

    let mut stack = vec![source_root.to_path_buf()];
    while let Some(current) = stack.pop() {
        let mut entries: Vec<_> = fs::read_dir(&current)
            .map_err(|error| backup_failed(&current, format!("cannot read directory: {error}")))?
            .collect::<std::io::Result<Vec<_>>>()
            .map_err(|error| backup_failed(&current, format!("cannot read entry: {error}")))?;
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let entry_path = entry.path();
            if entry_path == backup_dir_canonical {
                continue;
            }
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            let meta = fs::symlink_metadata(&entry_path).map_err(|error| {
                backup_failed(&entry_path, format!("cannot stat entry: {error}"))
            })?;
            let file_type = meta.file_type();
            if file_type.is_symlink() {
                return Err(backup_failed(
                    &entry_path,
                    "refusing to follow symlink inside database directory during upgrade backup",
                ));
            }
            let rel = entry_path.strip_prefix(source_root).map_err(|error| {
                backup_failed(&entry_path, format!("relative path error: {error}"))
            })?;
            if file_type.is_dir() {
                dirs.push(rel.to_path_buf());
                stack.push(entry_path);
            } else if file_type.is_file() {
                if name_str == crate::ownership::DATABASE_DIRECTORY_LOCK_FILE
                    || name_str.ends_with(".lock")
                {
                    continue;
                }
                let size = meta.len();
                let rel_str = rel.to_string_lossy().replace('\\', "/");
                logical_bytes = logical_bytes.saturating_add(size);
                #[cfg(unix)]
                let key = {
                    use std::os::unix::fs::MetadataExt;
                    FileKey::Inode {
                        dev: meta.dev(),
                        ino: meta.ino(),
                    }
                };
                #[cfg(not(unix))]
                let key = {
                    let k = FileKey::Unique(unique_counter);
                    unique_counter = unique_counter.saturating_add(1);
                    k
                };
                let _ = &mut unique_counter;
                let hardlink_to = if let Some(first_rel) = seen_inodes.get(&key) {
                    Some(first_rel.clone())
                } else {
                    seen_inodes.insert(key, rel_str.clone());
                    deduplicated_bytes = deduplicated_bytes.saturating_add(size);
                    None
                };
                files.push(PlannedFile {
                    relative_path: rel_str,
                    source_path: entry_path,
                    size,
                    hardlink_to,
                });
            } else {
                return Err(backup_failed(
                    &entry_path,
                    "unsupported non-regular filesystem entry inside database directory",
                ));
            }
        }
    }
    dirs.sort();
    files.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    // Re-order so hard-link targets are always copied before their links.
    let mut primary = Vec::new();
    let mut links = Vec::new();
    for file in files {
        if file.hardlink_to.is_some() {
            links.push(file);
        } else {
            primary.push(file);
        }
    }
    primary.extend(links);
    Ok((dirs, primary, logical_bytes, deduplicated_bytes))
}

fn available_space(dir: &Path) -> Result<u64> {
    #[cfg(test)]
    if let Some(override_bytes) = AVAILABLE_SPACE_OVERRIDE.with(|slot| slot.get()) {
        return Ok(override_bytes);
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        fs2::available_space(dir).map_err(|error| {
            backup_failed(dir, format!("cannot probe available disk space: {error}"))
        })
    }
    #[cfg(target_arch = "wasm32")]
    {
        Err(backup_failed(
            dir,
            "cannot probe available disk space on wasm32",
        ))
    }
}

fn copy_file_sha256(src: &Path, dst: &Path) -> Result<(u64, Sha256Digest)> {
    let mut reader = File::open(src)
        .map_err(|error| backup_failed(src, format!("cannot open source file: {error}")))?;
    let mut writer = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dst)
        .map_err(|error| backup_failed(dst, format!("cannot create backup file: {error}")))?;
    let mut hasher = IntegrityHasher::new();
    let mut buf = vec![0u8; COPY_BUFFER_BYTES];
    let mut total = 0u64;
    loop {
        let read = reader
            .read(&mut buf)
            .map_err(|error| backup_failed(src, format!("read error: {error}")))?;
        if read == 0 {
            break;
        }
        writer
            .write_all(&buf[..read])
            .map_err(|error| backup_failed(dst, format!("write error: {error}")))?;
        hasher.update(&buf[..read]);
        total = total.saturating_add(read as u64);
    }
    writer
        .sync_all()
        .map_err(|error| backup_failed(dst, format!("fsync error: {error}")))?;
    Ok((total, hasher.finish().sha256))
}

fn write_and_sync(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| backup_failed(path, format!("cannot create file: {error}")))?;
    file.write_all(bytes)
        .map_err(|error| backup_failed(path, format!("write error: {error}")))?;
    file.sync_all()
        .map_err(|error| backup_failed(path, format!("fsync error: {error}")))?;
    Ok(())
}

fn sha256_bytes(bytes: &[u8]) -> Sha256Digest {
    let mut hasher = IntegrityHasher::new();
    hasher.update(bytes);
    hasher.finish().sha256
}

fn sync_dir(path: &Path) -> Result<()> {
    crate::durability::sync_directory(path)
        .map_err(|error| backup_failed(path, format!("cannot sync directory: {error}")))
}

fn sync_tree_dirs(root: &Path, rel_dirs: &[PathBuf]) -> Result<()> {
    for rel in rel_dirs.iter().rev() {
        sync_dir(&root.join(rel))?;
    }
    sync_dir(root)
}

fn cleanup_stale_tmp_dirs(backup_dir: &Path) {
    let Ok(entries) = fs::read_dir(backup_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(BACKUP_TMP_PREFIX) && name.ends_with(BACKUP_TMP_SUFFIX) {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

fn prune_older_backups(backup_dir: &Path, keep_name: &str) {
    let Ok(entries) = fs::read_dir(backup_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.starts_with(BACKUP_DIR_PREFIX) && name_str != keep_name {
            let path = entry.path();
            if path.join(BACKUP_COMPLETE_FILE).is_file() {
                let _ = fs::remove_dir_all(path);
            }
        }
    }
}

fn find_latest_completed_backup(backup_dir: &Path) -> Option<UpgradeBackupMetadata> {
    let entries = fs::read_dir(backup_dir).ok()?;
    let mut candidates = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.starts_with(BACKUP_DIR_PREFIX) {
            let path = entry.path();
            if let Ok(meta) = verify_upgrade_backup(&path) {
                candidates.push(meta);
            }
        }
    }
    candidates.sort_by(|a, b| {
        a.created_unix_secs
            .cmp(&b.created_unix_secs)
            .then_with(|| a.backup_path.cmp(&b.backup_path))
    });
    candidates.pop()
}

fn validate_relative_path(root: &Path, relative: &str) -> Result<()> {
    let path = Path::new(relative);
    if path.is_absolute()
        || path.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(backup_failed(
            root,
            format!("invalid relative path in backup manifest: {relative}"),
        ));
    }
    Ok(())
}

fn backup_failed(path: &Path, message: impl Into<String>) -> HawDBError {
    HawDBError::StorageUpgrade(StorageUpgradeError::BackupFailed {
        path: path.to_path_buf(),
        message: message.into(),
    })
}

#[cfg(test)]
mod tests;
