// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::HawDBError;
use std::{error::Error, fmt, io};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskCapacityErrorKind {
    Admission,
    ProbeUnavailable,
    StorageFull,
    QuotaExceeded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskCapacityRecovery {
    /// No mutation, or a verified rollback. Never an automatic business retry.
    RetryAfterSpaceAvailable,
    /// An effect may have occurred. Reopen and recover before admitting writes.
    ReopenRequired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskCapacityError {
    pub kind: DiskCapacityErrorKind,
    pub recovery: DiskCapacityRecovery,
    pub operation: String,
    pub os_code: Option<i32>,
    pub message: String,
}

impl fmt::Display for DiskCapacityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "disk capacity {:?} during {} ({:?}): {}",
            self.kind, self.operation, self.recovery, self.message
        )
    }
}
impl Error for DiskCapacityError {}

pub(super) fn find(error: &(dyn Error + 'static)) -> Option<DiskCapacityError> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(HawDBError::DiskCapacity(error)) = error.downcast_ref::<HawDBError>() {
            return Some(error.clone());
        }
        if let Some(error) = error.downcast_ref::<DiskCapacityError>() {
            return Some(error.clone());
        }
        if let Some(error) = error.downcast_ref::<io::Error>() {
            let kind = match error.kind() {
                io::ErrorKind::StorageFull => Some(DiskCapacityErrorKind::StorageFull),
                io::ErrorKind::QuotaExceeded => Some(DiskCapacityErrorKind::QuotaExceeded),
                _ => None,
            };
            if let Some(kind) = kind {
                return Some(DiskCapacityError {
                    kind,
                    recovery: DiskCapacityRecovery::ReopenRequired,
                    operation: "storage_io".into(),
                    os_code: error.raw_os_error(),
                    message: error.to_string(),
                });
            }
            if let Some(inner) = error.get_ref() {
                current = Some(inner);
                continue;
            }
        }
        current = error.source();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_capacity_kind_and_never_matches_prose() {
        for (io_kind, kind) in [
            (
                io::ErrorKind::StorageFull,
                DiskCapacityErrorKind::StorageFull,
            ),
            (
                io::ErrorKind::QuotaExceeded,
                DiskCapacityErrorKind::QuotaExceeded,
            ),
        ] {
            let error = HawDBError::from(io::Error::other(io::Error::from(io_kind)));
            assert!(matches!(&error, HawDBError::DiskCapacity(error) if error.kind == kind));
            assert!(error.requires_storage_reopen());
            assert_eq!(HawDBError::from_storage_error(error.clone()), error);
        }
        assert!(matches!(
            HawDBError::from(io::Error::other("disk full ENOSPC")),
            HawDBError::Storage(_)
        ));
        assert!(matches!(
            HawDBError::from(io::Error::from(io::ErrorKind::PermissionDenied)),
            HawDBError::Storage(_)
        ));
    }
}
