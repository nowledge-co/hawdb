// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

fn unique_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "hawdb_upgrade_test_{name}_{}_{}",
        std::process::id(),
        NEXT_DIR.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn backup_deduplicates_hard_links_cleans_tmp_and_retains_latest() {
    let src = unique_dir("src_dedup");
    let backup_dir = unique_dir("bak_dedup");
    let payload = vec![b'x'; 4096];
    std::fs::write(src.join("a.bin"), &payload).unwrap();
    std::fs::create_dir_all(src.join("sub")).unwrap();
    std::fs::hard_link(src.join("a.bin"), src.join("sub/b.bin")).unwrap();

    // Seed a stale .tmp directory that must be cleaned up.
    let stale_tmp = backup_dir.join(".hawdb-upgrade-backup-stale.tmp");
    std::fs::create_dir_all(&stale_tmp).unwrap();
    std::fs::write(stale_tmp.join("partial"), b"stale").unwrap();

    let first = create_upgrade_backup(&src, &backup_dir, 1, 4).unwrap();
    assert!(!stale_tmp.exists(), "stale tmp directory must be cleaned");
    assert_eq!(first.file_count, 2);
    assert_eq!(first.logical_bytes, 8192);
    #[cfg(unix)]
    assert_eq!(first.deduplicated_bytes, 4096);
    assert!(first.backup_path.join(BACKUP_COMPLETE_FILE).is_file());
    verify_upgrade_backup(&first.backup_path).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let a = std::fs::metadata(first.backup_path.join("a.bin")).unwrap();
        let b = std::fs::metadata(first.backup_path.join("sub/b.bin")).unwrap();
        assert_eq!(a.ino(), b.ino(), "hard link must be preserved in backup");
    }

    // Creating a second backup retains only the latest completed backup.
    let second = create_upgrade_backup(&src, &backup_dir, 2, 4).unwrap();
    verify_upgrade_backup(&second.backup_path).unwrap();
    assert!(
        !first.backup_path.exists(),
        "older completed backup should be pruned"
    );
    assert!(second.backup_path.exists());

    // Tampering with a backed-up file fails checksum verification.
    std::fs::write(second.backup_path.join("a.bin"), b"corrupt").unwrap();
    assert!(verify_upgrade_backup(&second.backup_path).is_err());

    let _ = std::fs::remove_dir_all(&src);
    let _ = std::fs::remove_dir_all(&backup_dir);
}

#[cfg(unix)]
#[test]
fn backup_refuses_symlinks_without_following() {
    let src = unique_dir("src_symlink");
    let outside = unique_dir("outside_symlink");
    let backup_dir = unique_dir("bak_symlink");
    let secret = outside.join("secret.txt");
    std::fs::write(&secret, b"do not copy").unwrap();
    std::os::unix::fs::symlink(&secret, src.join("link.txt")).unwrap();

    let err = create_upgrade_backup(&src, &backup_dir, 1, 4).unwrap_err();
    assert!(matches!(
        err,
        HawDBError::StorageUpgrade(StorageUpgradeError::BackupFailed { .. })
    ));
    assert!(err.to_string().contains("symlink"));

    let _ = std::fs::remove_dir_all(&src);
    let _ = std::fs::remove_dir_all(&outside);
    let _ = std::fs::remove_dir_all(&backup_dir);
}

#[test]
fn backup_rejects_destination_inside_source_directory() {
    let src = unique_dir("src_nested");
    let nested = src.join("backups");
    let err = create_upgrade_backup(&src, &nested, 1, 4).unwrap_err();
    assert!(matches!(
        err,
        HawDBError::StorageUpgrade(StorageUpgradeError::BackupFailed { .. })
    ));
    let _ = std::fs::remove_dir_all(&src);
}

#[test]
fn backup_and_restore_fail_with_storage_busy_when_lease_held() {
    let src = unique_dir("src_busy");
    let backup_dir = unique_dir("bak_busy");
    std::fs::write(src.join("data.bin"), b"hello").unwrap();
    let backup = create_upgrade_backup(&src, &backup_dir, 1, 4).unwrap();

    let lease = DatabaseDirectoryLease::acquire(&src).unwrap();
    let err = create_upgrade_backup(&src, &backup_dir, 1, 4).unwrap_err();
    assert!(matches!(
        err,
        HawDBError::StorageUpgrade(StorageUpgradeError::StorageBusy { .. })
    ));
    assert!(err.is_retryable());

    let restore_err = restore_upgrade_backup(&backup.backup_path, &src).unwrap_err();
    assert!(matches!(
        restore_err,
        HawDBError::StorageUpgrade(StorageUpgradeError::StorageBusy { .. })
    ));
    assert!(restore_err.is_retryable());
    drop(lease);

    let _ = std::fs::remove_dir_all(&src);
    let _ = std::fs::remove_dir_all(&backup_dir);
}

#[test]
fn backup_fails_with_insufficient_space_before_copying() {
    let src = unique_dir("src_space");
    let backup_dir = unique_dir("bak_space");
    std::fs::write(src.join("data.bin"), vec![1u8; 2048]).unwrap();

    set_available_space_override_for_test(Some(1024));
    let err = create_upgrade_backup(&src, &backup_dir, 1, 4).unwrap_err();
    set_available_space_override_for_test(None);

    assert!(matches!(
        err,
        HawDBError::StorageUpgrade(StorageUpgradeError::InsufficientSpace { .. })
    ));
    assert!(!err.is_retryable());
    assert_eq!(std::fs::read_dir(&backup_dir).unwrap().count(), 0);

    let _ = std::fs::remove_dir_all(&src);
    let _ = std::fs::remove_dir_all(&backup_dir);
}

#[test]
fn restore_replaces_target_with_verified_backup() {
    let src = unique_dir("src_restore");
    let backup_dir = unique_dir("bak_restore");
    std::fs::write(src.join("state.txt"), b"v1").unwrap();
    let backup = create_upgrade_backup(&src, &backup_dir, 1, 4).unwrap();

    std::fs::write(src.join("state.txt"), b"v4-mutated").unwrap();
    std::fs::write(src.join("extra.txt"), b"extra").unwrap();

    restore_upgrade_backup(&backup.backup_path, &src).unwrap();
    assert_eq!(std::fs::read(src.join("state.txt")).unwrap(), b"v1");
    assert!(!src.join("extra.txt").exists());

    let _ = std::fs::remove_dir_all(&src);
    let _ = std::fs::remove_dir_all(&backup_dir);
}
