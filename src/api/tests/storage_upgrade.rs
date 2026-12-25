// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! End-to-end storage upgrade policy and pre-upgrade backup tests (#2008).

use super::storage_probe::{downgrade_main_branch_manifest, snapshot_tree};
use super::*;
use crate::{StorageCompatibility, StorageUpgradeError, StorageUpgradePolicy};

fn no_auto_checkpoint_config() -> DatabaseConfig {
    DatabaseConfig {
        automatic_checkpoint_max_age: std::time::Duration::from_secs(3600),
        ..DatabaseConfig::default()
    }
}

#[test]
fn upgrade_status_is_read_only_and_reports_would_upgrade() {
    let missing = unique_test_dir("upgrade_status_missing");
    let _ = std::fs::remove_dir_all(&missing);
    let status = Database::upgrade_status(&missing, None).unwrap();
    assert!(!status.requires_upgrade);
    assert_eq!(status.compatibility, StorageCompatibility::Current);
    assert!(status.latest_backup.is_none());

    let dir = unique_test_dir("upgrade_status_v1");
    {
        let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Note {id: 1, title: 'v1'})").unwrap();
        db.checkpoint().unwrap();
    }
    downgrade_main_branch_manifest(&dir, 1);

    let before = snapshot_tree(&dir);
    let status = Database::upgrade_status(&dir, None).unwrap();
    assert!(status.requires_upgrade);
    assert_eq!(
        status.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
    );
    assert_eq!(snapshot_tree(&dir), before);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn refuse_policy_blocks_writable_open_leaves_tree_unchanged_and_allows_read_only() {
    let dir = unique_test_dir("upgrade_refuse_v1");
    {
        let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Note {id: 1, title: 'keep'})").unwrap();
        db.checkpoint().unwrap();
    }
    downgrade_main_branch_manifest(&dir, 1);
    let before = snapshot_tree(&dir);

    let refused = Database::open_with_config(
        &dir,
        DatabaseConfig {
            storage_upgrade_policy: StorageUpgradePolicy::Refuse,
            ..no_auto_checkpoint_config()
        },
    )
    .unwrap_err();
    assert!(
        matches!(
            refused,
            HawDBError::StorageUpgrade(StorageUpgradeError::StorageUpgradeRequired {
                from: 1,
                to: 4,
                ..
            })
        ),
        "expected StorageUpgradeRequired, got: {refused:?}"
    );
    assert!(!refused.is_retryable());
    assert_eq!(snapshot_tree(&dir), before);

    // Read-only open still serves reads cleanly even under Refuse policy.
    let mut ro = Database::open_with_config(
        &dir,
        DatabaseConfig {
            read_only: true,
            recovery_mode: RecoveryMode::Strict,
            storage_upgrade_policy: StorageUpgradePolicy::Refuse,
            ..no_auto_checkpoint_config()
        },
    )
    .unwrap();
    let rows = ro.query("MATCH (n:Note) RETURN n.title AS t").unwrap().rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["t"], Value::String("keep".into()));
    drop(ro);
    assert_eq!(snapshot_tree(&dir), before);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn backup_then_upgrade_creates_verified_backup_and_restores_pre_upgrade_revision() {
    let dir = unique_test_dir("upgrade_backup_then_upgrade");
    let backup_dir = unique_test_dir("upgrade_backup_dir");
    {
        let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Note {id: 1, title: 'before_upgrade'})")
            .unwrap();
        db.checkpoint().unwrap();
    }
    downgrade_main_branch_manifest(&dir, 1);

    {
        let mut db = Database::open_with_config(
            &dir,
            DatabaseConfig {
                storage_upgrade_policy: StorageUpgradePolicy::BackupThenUpgrade {
                    backup_dir: backup_dir.clone(),
                },
                ..no_auto_checkpoint_config()
            },
        )
        .unwrap();
        db.query("CREATE (:Note {id: 2, title: 'after_upgrade'})")
            .unwrap();
        db.checkpoint().unwrap();
    }

    // After checkpoint, live DB is upgraded to current revision.
    let after = Database::upgrade_status(&dir, Some(&backup_dir)).unwrap();
    assert!(!after.requires_upgrade);
    assert_eq!(after.compatibility, StorageCompatibility::Current);
    let backup = after
        .latest_backup
        .expect("latest verified backup must be discovered");
    assert_eq!(backup.from_revision, 1);
    assert_eq!(backup.to_revision, 4);
    Database::verify_upgrade_backup(&backup.backup_path).unwrap();

    // Restoring the backup reverts the directory back to revision 1 with only the pre-upgrade note.
    Database::restore_upgrade_backup(&backup.backup_path, &dir).unwrap();
    let restored_status = Database::upgrade_status(&dir, Some(&backup_dir)).unwrap();
    assert!(restored_status.requires_upgrade);
    assert_eq!(
        restored_status.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
    );
    let mut ro = Database::open_with_config(
        &dir,
        DatabaseConfig {
            read_only: true,
            recovery_mode: RecoveryMode::Strict,
            ..no_auto_checkpoint_config()
        },
    )
    .unwrap();
    let rows = ro.query("MATCH (n:Note) RETURN n.title AS t").unwrap().rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["t"], Value::String("before_upgrade".into()));

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&backup_dir);
}

#[test]
fn default_upgrade_policy_preserves_in_place_upgrade_behavior() {
    let dir = unique_test_dir("upgrade_default_policy");
    {
        let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Note {id: 1})").unwrap();
        db.checkpoint().unwrap();
    }
    downgrade_main_branch_manifest(&dir, 1);
    assert_eq!(
        DatabaseConfig::default().storage_upgrade_policy,
        StorageUpgradePolicy::Upgrade
    );

    let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
    db.checkpoint().unwrap();
    drop(db);
    assert_eq!(
        Database::probe_storage(&dir).unwrap().compatibility,
        StorageCompatibility::Current
    );

    let _ = std::fs::remove_dir_all(&dir);
}
