// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Display, Formatter};
use std::path::PathBuf;

/// Typed error returned by explicit storage-upgrade policy checks and
/// pre-upgrade backup/restore operations (#2008).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageUpgradeError {
    /// A writable open encountered an older supported manifest revision under
    /// `StorageUpgradePolicy::Refuse`. No file was created, replayed, or modified.
    StorageUpgradeRequired { from: u32, to: u32, layout: String },
    /// Another handle or process holds an exclusive lease on the database
    /// directory while preparing a pre-upgrade backup or restore.
    StorageBusy { path: PathBuf, message: String },
    /// The backup or restore destination does not have enough free space for
    /// the deduplicated backup payload.
    InsufficientSpace {
        path: PathBuf,
        required_bytes: u64,
        available_bytes: u64,
    },
    /// Creating, verifying, or restoring the pre-upgrade backup failed.
    BackupFailed { path: PathBuf, message: String },
}

impl StorageUpgradeError {
    /// Stable `snake_case` diagnostic kind.
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::StorageUpgradeRequired { .. } => "storage_upgrade_required",
            Self::StorageBusy { .. } => "storage_busy",
            Self::InsufficientSpace { .. } => "insufficient_space",
            Self::BackupFailed { .. } => "backup_failed",
        }
    }

    /// Only [`Self::StorageBusy`] is retryable without caller or operator action.
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::StorageBusy { .. })
    }
}

impl Display for StorageUpgradeError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StorageUpgradeRequired { from, to, layout } => write!(
                formatter,
                "storage upgrade required ({layout} manifest revision {from} -> {to}) under StorageUpgradePolicy::Refuse; open read-only, use StorageUpgradePolicy::BackupThenUpgrade, or pass StorageUpgradePolicy::Upgrade"
            ),
            Self::StorageBusy { path, message } => write!(
                formatter,
                "storage is busy at {}: {message}",
                path.display()
            ),
            Self::InsufficientSpace {
                path,
                required_bytes,
                available_bytes,
            } => write!(
                formatter,
                "insufficient disk space at {} for upgrade backup: need {required_bytes} bytes, {available_bytes} bytes available",
                path.display()
            ),
            Self::BackupFailed { path, message } => write!(
                formatter,
                "upgrade backup failed at {}: {message}",
                path.display()
            ),
        }
    }
}

impl std::error::Error for StorageUpgradeError {}
