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

//! Actual file/publication operations for an admitted checkpoint task.
//! A completed rename remains recovery evidence when its reply is lost.
//! Retained memory, disk/FD ownership and cleanup debt need a shared ledger.

use super::*;
use crate::background::CheckpointWorkContext;
use crate::file_io::PublicationLockGuard;

pub(super) fn cpu<T>(
    work: Option<&CheckpointWorkContext>,
    operation: impl FnOnce() -> Result<T, RelationalRowPagePublicationError>,
) -> Result<T, RelationalRowPagePublicationError> {
    let Some(work) = work else {
        return operation();
    };
    let unit = work.start_unit().map_err(root::checkpoint::work_error)?;
    let result = operation()?;
    unit.finish();
    work.checkpoint().map_err(root::checkpoint::work_error)?;
    Ok(result)
}

pub(in crate::relational::row_page::publication) fn sort_dirty_pages(
    pages: &mut [PreparedDirtyPage],
    work: Option<&CheckpointWorkContext>,
) -> Result<(), RelationalRowPagePublicationError> {
    let Some(work) = work else {
        pages.sort_by(|left, right| {
            left.descriptor
                .lower_bound
                .cmp(&right.descriptor.lower_bound)
        });
        return Ok(());
    };
    // Valid dirty pages have distinct non-overlapping bounds. Equal bounds
    // remain an error after sorting, so stable tie order cannot select data.
    for parent in (0..pages.len() / 2).rev() {
        sift(pages, parent, pages.len(), work)?;
    }
    for end in (1..pages.len()).rev() {
        cpu(Some(work), || {
            pages.swap(0, end);
            Ok(())
        })?;
        sift(pages, 0, end, work)?;
    }
    work.checkpoint().map_err(root::checkpoint::work_error)
}

fn sift(
    pages: &mut [PreparedDirtyPage],
    mut parent: usize,
    end: usize,
    work: &CheckpointWorkContext,
) -> Result<(), RelationalRowPagePublicationError> {
    while parent < end / 2 {
        let left = parent * 2 + 1;
        let right = left + 1;
        let child = if right < end
            && root::checkpoint::compare(
                &pages[right].descriptor.lower_bound,
                &pages[left].descriptor.lower_bound,
                work,
            )?
            .is_gt()
        {
            right
        } else {
            left
        };
        if !root::checkpoint::compare(
            &pages[parent].descriptor.lower_bound,
            &pages[child].descriptor.lower_bound,
            work,
        )?
        .is_lt()
        {
            break;
        }
        cpu(Some(work), || {
            pages.swap(parent, child);
            Ok(())
        })?;
        parent = child;
    }
    work.checkpoint().map_err(root::checkpoint::work_error)
}

pub(in crate::relational::row_page::publication) fn io<T>(
    work: Option<&CheckpointWorkContext>,
    operation: impl FnOnce() -> Result<T, RelationalRowPagePublicationError>,
) -> Result<T, RelationalRowPagePublicationError> {
    let Some(work) = work else {
        return operation();
    };
    let unit = work.start_unit().map_err(root::checkpoint::work_error)?;
    let wave = work.io_wave().map_err(root::checkpoint::work_error)?;
    work.checkpoint().map_err(root::checkpoint::work_error)?;
    let result = operation()?;
    drop(wave);
    unit.finish();
    work.checkpoint().map_err(root::checkpoint::work_error)?;
    Ok(result)
}

fn publication_io<T>(
    work: Option<&CheckpointWorkContext>,
    destination: &Path,
    operation_name: &'static str,
    operation: impl FnOnce() -> Result<T, RelationalRowPagePublicationError>,
) -> Result<T, RelationalRowPagePublicationError> {
    let Some(work) = work else {
        return operation();
    };
    let unit = work.start_unit().map_err(root::checkpoint::work_error)?;
    let wave = work.io_wave().map_err(root::checkpoint::work_error)?;
    work.checkpoint().map_err(root::checkpoint::work_error)?;
    let result = operation()?;
    drop(wave);
    unit.finish();
    work.checkpoint()
        .map_err(|error| match error.stop_reason() {
            Some(reason) => RelationalRowPagePublicationError::PublishOutcomeUnknown(Box::new(
                hawdb_core::HawDBError::PublishOutcomeUnknown {
                    destination: destination.to_path_buf(),
                    message: format!(
                        "{operation_name} completed before the runtime task stopped: {reason}"
                    ),
                },
            )),
            None => root::checkpoint::work_error(error),
        })?;
    Ok(result)
}

pub(super) fn after_publication<T>(
    result: Result<T, RelationalRowPagePublicationError>,
    destination: &Path,
    operation_name: &'static str,
) -> Result<T, RelationalRowPagePublicationError> {
    result.map_err(|error| match error {
        RelationalRowPagePublicationError::Stopped(reason) => {
            RelationalRowPagePublicationError::PublishOutcomeUnknown(Box::new(
                hawdb_core::HawDBError::PublishOutcomeUnknown {
                    destination: destination.to_path_buf(),
                    message: format!(
                        "{operation_name} completed before the runtime task stopped: {reason}"
                    ),
                },
            ))
        }
        error => error,
    })
}

pub(super) fn lock(
    directory: &Path,
    work: Option<&CheckpointWorkContext>,
) -> Result<PublicationLockGuard, RelationalRowPagePublicationError> {
    if work.is_none() {
        return acquire_publication_lock(directory).map(PublicationLockGuard::new);
    }
    io(work, || {
        let lock_path = directory.join(RELATIONAL_ROW_PAGE_PUBLICATION_LOCK_FILE);
        let lock = crate::durability::retry_windows_transient_io(|| {
            OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&lock_path)
        })
        .map_err(durability("open row-page publication lock"))?;
        match lock.try_lock() {
            Ok(()) => Ok(PublicationLockGuard::new(lock)),
            Err(std::fs::TryLockError::WouldBlock) => {
                Err(RelationalRowPagePublicationError::Admission(
                    "row-page publication lock is busy".into(),
                ))
            }
            Err(std::fs::TryLockError::Error(error)) => {
                Err(durability("lock row-page publication")(error))
            }
        }
    })
}

pub(super) fn create(
    temporary: &mut OwnedTemporaryArtifacts,
    path: &Path,
    context: &'static str,
    work: Option<&CheckpointWorkContext>,
) -> Result<File, RelationalRowPagePublicationError> {
    io(work, || temporary.create(path, context))
}

pub(super) fn write_synced(
    temporary: &mut OwnedTemporaryArtifacts,
    path: &Path,
    bytes: &[u8],
    work: Option<&CheckpointWorkContext>,
) -> Result<(), RelationalRowPagePublicationError> {
    let Some(work) = work else {
        return super::write_synced(temporary, path, bytes);
    };
    let mut file = create(temporary, path, "create row-page candidate", Some(work))?;
    for block in bytes.chunks(64 * 1024) {
        io(Some(work), || {
            file.write_all(block)
                .map_err(durability("write row-page candidate"))
        })?;
    }
    io(Some(work), || {
        file.sync_all()
            .map_err(durability("sync row-page candidate"))
    })
}

pub(super) fn publish(
    source: &Path,
    destination: &Path,
    work: Option<&CheckpointWorkContext>,
) -> Result<(), RelationalRowPagePublicationError> {
    // Once publication starts, complete its existing synchronization barrier.
    // Cancellation afterward can lose a reply but cannot undo its rename.
    publication_io(work, destination, "row-page artifact publication", || {
        durable_publish_immutable(source, destination)?;
        if crate::relational::take_row_page_publish_outcome_unknown() {
            return Err(RelationalRowPagePublicationError::PublishOutcomeUnknown(
                Box::new(hawdb_core::HawDBError::PublishOutcomeUnknown {
                    destination: destination.to_path_buf(),
                    message: "injected: row-page artifact publication renamed without a reply"
                        .to_string(),
                }),
            ));
        }
        Ok(())
    })
}

pub(super) fn select(
    source: &Path,
    destination: &Path,
    work: Option<&CheckpointWorkContext>,
) -> Result<(), RelationalRowPagePublicationError> {
    publication_io(work, destination, "row-page manifest selection", || {
        durable_replace_file(source, destination)
            .map_err(durability("publish latest row-page manifest"))
    })
}

#[cfg(test)]
mod post_rename_stop_tests {
    use super::*;
    use crate::background::CheckpointWorkProbe;
    use hawdb_core::HawDBError;
    use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    /// A stop observed after the publication rename completed has an unknown
    /// public outcome, never the rollback-safe `RuntimeTaskStopped`.
    #[test]
    fn a_stop_after_the_rename_reports_publish_outcome_unknown() {
        let directory = std::env::temp_dir().join(format!(
            "hawdb-post-rename-stop-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let source = directory.join("candidate");
        let destination = directory.join("published");
        std::fs::write(&source, b"row pages").unwrap();
        let probe = Arc::new(CheckpointWorkProbe::default());
        // The first completed unit is the rename itself; cancel right after it.
        probe.cancel_after.store(1, Ordering::SeqCst);
        let work = probe.context(LocalQosScheduler::new(LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(1),
            ..Default::default()
        }));
        let error = publish(&source, &destination, Some(&work)).unwrap_err();
        assert_eq!(std::fs::read(&destination).unwrap(), b"row pages");
        assert!(matches!(
            &error,
            RelationalRowPagePublicationError::PublishOutcomeUnknown(_)
        ));
        let contextual =
            HawDBError::or_stop(&error, || HawDBError::from_storage_error(error.clone()));
        assert!(matches!(
            contextual,
            HawDBError::PublishOutcomeUnknown { ref destination, .. }
                if destination == &directory.join("published")
        ));
        let storage = HawDBError::from_storage_error(error);
        assert!(
            matches!(storage, HawDBError::PublishOutcomeUnknown { .. }),
            "{storage:?}"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
}
