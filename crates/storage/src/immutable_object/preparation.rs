// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Retained immutable-object authentication and publication cursors.
//! A work refusal never retires an accepted byte or an installed name. The
//! caller owns admission for retained payloads; scratch has its own lease.

use super::*;
use crate::background::{CheckpointBytes, CheckpointWorkContext};
use std::io::{Seek, SeekFrom};
use std::sync::Mutex;

type NativeIdentity = crate::native_file_identity::NativeIdentity;
static ACTIVE_STAGING: Mutex<std::collections::BTreeMap<PathBuf, NativeIdentity>> =
    Mutex::new(std::collections::BTreeMap::new());

struct StagingCustody {
    path: PathBuf,
    identity: NativeIdentity,
}

impl StagingCustody {
    fn new(path: &Path, file: &File) -> Result<Self, ImmutableObjectError> {
        let identity = map_io(
            "capture retained staging custody",
            file.with_native(crate::native_file_identity::of_file),
        )?;
        let path = path.to_path_buf();
        ACTIVE_STAGING
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(path.clone(), identity);
        Ok(Self { path, identity })
    }
}

impl Drop for StagingCustody {
    fn drop(&mut self) {
        let mut active = ACTIVE_STAGING
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if active.get(&self.path) == Some(&self.identity) {
            active.remove(&self.path);
        }
    }
}

pub(super) fn staging_is_live(path: &Path) -> Result<bool, ImmutableObjectError> {
    let identity = ACTIVE_STAGING
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(path)
        .copied();
    let Some(identity) = identity else {
        return Ok(false);
    };
    match File::open(path) {
        Ok(file) => Ok(map_io(
            "validate retained staging custody",
            file.with_native(crate::native_file_identity::of_file),
        )? == identity),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(source) => Err(ImmutableObjectError::Io {
            operation: "open retained staging custody",
            source,
        }),
    }
}

pub(crate) struct ObjectAuthentication {
    reference: ObjectReference,
    file: File,
    stamp: Option<VerifiedFileStamp>,
    identity: Option<ObjectReferenceWriter>,
    offset: u64,
    complete: bool,
    failed: bool,
}

impl ObjectAuthentication {
    pub(crate) fn open(
        store: &ImmutableObjectStore,
        reference: ObjectReference,
        work: &CheckpointWorkContext,
    ) -> Result<Self, ImmutableObjectError> {
        BlockWork(Some(work)).block(block_work_error, || {
            if reference.byte_length > store.streamed_limit(reference.kind) {
                return Err(ImmutableObjectError::ReferenceMismatch);
            }
            store.check_present(reference)?;
            let file = map_io(
                "open incremental object authentication",
                File::open(store.object_path(reference)),
            )?;
            let stamp = VerifiedFileStamp::capture(&file);
            if stamp.is_none() {
                return Err(ImmutableObjectError::Io {
                    operation: "capture incremental object identity",
                    source: io::Error::new(
                        io::ErrorKind::Unsupported,
                        "native immutable-object identity is unavailable",
                    ),
                });
            }
            Ok(Self {
                reference,
                file,
                stamp,
                identity: Some(ObjectReferenceWriter::new(
                    reference.kind,
                    reference.format_version,
                    reference.byte_length,
                )?),
                offset: 0,
                complete: false,
                failed: false,
            })
        })
    }

    pub(super) fn verified_stamp(&self) -> Option<VerifiedFileStamp> {
        self.complete.then_some(self.stamp).flatten()
    }

    /// Accept at most one 64 KiB chunk. `consume` must either accept the whole
    /// chunk atomically. It performs content validation only: its memory and
    /// work admission must precede this call. An error poisons the cursor.
    pub(crate) fn advance(
        &mut self,
        store: &ImmutableObjectStore,
        work: &CheckpointWorkContext,
        mut consume: impl FnMut(&[u8]) -> Result<(), ImmutableObjectError>,
    ) -> Result<bool, ImmutableObjectError> {
        if self.failed {
            return Err(ImmutableObjectError::ReferenceMismatch);
        }
        if self.complete {
            return Ok(true);
        }
        if self.offset < self.reference.byte_length {
            let count =
                (self.reference.byte_length - self.offset).min(STREAM_BUFFER_BYTES as u64) as usize;
            let mut bytes = CheckpointBytes::zeroed(count, work).map_err(block_work_error)?;
            BlockWork(Some(work)).block(block_work_error, || {
                map_io(
                    "seek incremental object authentication",
                    self.file.seek(SeekFrom::Start(self.offset)),
                )?;
                map_io(
                    "read incremental object authentication",
                    self.file.read_exact(bytes.as_mut_slice()),
                )?;
                if let Err(error) = consume(&bytes) {
                    self.failed = true;
                    return Err(error);
                }
                self.identity
                    .as_mut()
                    .expect("unfinished identity")
                    .write_all(&bytes)
                    .map_err(|_| ImmutableObjectError::ReferenceMismatch)?;
                self.offset += count as u64;
                Ok(())
            })?;
            work.checkpoint().map_err(block_work_error)?;
            return Ok(false);
        }
        BlockWork(Some(work)).block(block_work_error, || {
            store.check_present(self.reference)?;
            let named = map_io(
                "reopen authenticated object",
                File::open(store.object_path(self.reference)),
            )?;
            if VerifiedFileStamp::capture(&self.file) != self.stamp
                || VerifiedFileStamp::capture(&named) != self.stamp
            {
                self.failed = true;
                return Err(ImmutableObjectError::ReferenceMismatch);
            }
            let actual = self
                .identity
                .take()
                .expect("unfinished identity")
                .finish()?;
            if actual != self.reference {
                self.failed = true;
                return Err(ImmutableObjectError::ReferenceMismatch);
            }
            self.complete = true;
            Ok(true)
        })
    }
}

/// Encoded bytes already have caller-owned memory admission. Staging writes,
/// identity hashing and existing-object authentication retain exact progress.
pub(crate) struct ObjectPublication {
    payload: Vec<u8>,
    offset: usize,
    identity: Option<ObjectReferenceWriter>,
    reference: Option<ObjectReference>,
    file: Option<File>,
    staging: Option<StagedFile>,
    custody: Option<StagingCustody>,
    stamp: Option<published::WrittenStamp>,
    destination: Option<PathBuf>,
    existing: Option<ObjectAuthentication>,
    installed: bool,
    link_checked: bool,
    outcome: Option<PublishOutcome>,
}

impl ObjectPublication {
    pub(crate) fn new(
        kind: ObjectKind,
        version: u16,
        payload: Vec<u8>,
    ) -> Result<Self, ImmutableObjectError> {
        let identity = ObjectReferenceWriter::new(kind, version, payload.len() as u64)?;
        Ok(Self {
            payload,
            offset: 0,
            identity: Some(identity),
            reference: None,
            staging: None,
            file: None,
            custody: None,
            stamp: None,
            destination: None,
            existing: None,
            installed: false,
            link_checked: false,
            outcome: None,
        })
    }

    pub(crate) fn advance(
        &mut self,
        store: &mut ImmutableObjectStore,
        work: &CheckpointWorkContext,
    ) -> Result<Option<(ObjectReference, PublishOutcome)>, ImmutableObjectError> {
        if store.poisoned {
            return Err(ImmutableObjectError::PublisherPoisoned);
        }
        work.checkpoint().map_err(block_work_error)?;
        if let Some(outcome) = self.outcome {
            return Ok(Some((
                self.reference.expect("completed reference"),
                outcome,
            )));
        }
        if self.payload.len() as u64 > store.max_object_bytes {
            return Err(ImmutableObjectError::ReferenceMismatch);
        }
        if self.staging.is_none() {
            let (staging, file) =
                BlockWork(Some(work)).block(block_work_error, || store.create_staging_file())?;
            self.custody = Some(StagingCustody::new(staging.0.as_path(), &file)?);
            self.staging = Some(staging);
            self.file = Some(file);
        }
        if self.offset < self.payload.len() {
            let end = self
                .offset
                .saturating_add(STREAM_BUFFER_BYTES)
                .min(self.payload.len());
            BlockWork(Some(work)).block(block_work_error, || {
                let file = self.file.as_mut().expect("owned staging descriptor");
                map_io(
                    "seek retained object staging",
                    file.seek(SeekFrom::Start(self.offset as u64)),
                )?;
                let bytes = &self.payload[self.offset..end];
                map_io("write retained object staging", file.write_all(bytes))?;
                self.identity
                    .as_mut()
                    .expect("unfinished identity")
                    .write_all(bytes)
                    .map_err(|_| ImmutableObjectError::ReferenceMismatch)?;
                self.offset = end;
                Ok(())
            })?;
            return Ok(None);
        }
        if self.reference.is_none() {
            self.reference = Some(
                self.identity
                    .take()
                    .expect("unfinished identity")
                    .finish()?,
            );
        }
        let reference = self.reference.expect("complete identity");
        if self.stamp.is_none() {
            let stamp = BlockWork(Some(work)).block(block_work_error, || {
                let file = self.file.as_ref().expect("owned staging descriptor");
                map_io("sync retained object staging", file.sync_all())?;
                map_io(
                    "capture retained object stamp",
                    file.with_native(published::WrittenStamp::of_native),
                )
            })?;
            self.stamp = Some(stamp);
        }
        if self.destination.is_none() {
            self.destination = Some(
                BlockWork(Some(work))
                    .block(block_work_error, || store.prepare_kind_directory(reference))?,
            );
        }
        let destination = self.destination.as_ref().expect("prepared destination");
        if !self.link_checked {
            BlockWork(Some(work)).block(block_work_error, || {
                let staging = self.staging.as_ref().expect("owned staging name");
                let named = map_io(
                    "inspect retained staging name",
                    File::open(staging.0.as_path()),
                )?;
                if Some(map_io(
                    "inspect retained staging identity",
                    named.with_native(published::WrittenStamp::of_native),
                )?) != self.stamp
                {
                    return Err(ImmutableObjectError::ReferenceMismatch);
                }
                #[cfg(target_os = "android")]
                let link_result = fs::rename_file_new(staging.0.as_path(), destination);
                #[cfg(not(target_os = "android"))]
                let link_result = fs::hard_link(staging.0.as_path(), destination);
                match link_result {
                    Ok(()) => self.installed = true,
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(source) => {
                        return Err(ImmutableObjectError::Io {
                            operation: "install retained object",
                            source,
                        })
                    }
                }
                self.link_checked = true;
                Ok(())
            })?;
        }
        if !self.installed && self.existing.is_none() {
            self.existing = Some(ObjectAuthentication::open(store, reference, work)?);
        }
        if let Some(existing) = &mut self.existing
            && !existing.advance(store, work, |_| Ok(()))?
        {
            return Ok(None);
        }
        let outcome = if self.installed {
            PublishOutcome::Published
        } else {
            PublishOutcome::Reused
        };
        BlockWork(Some(work)).block(block_work_error, || {
            let staging = self.staging.as_ref().expect("owned staging name");
            #[cfg(target_os = "android")]
            let cleanup = if self.installed {
                Ok(())
            } else {
                fs::remove_file(staging.0.as_path())
            };
            #[cfg(not(target_os = "android"))]
            let cleanup = fs::remove_file(staging.0.as_path());
            if let Err(source) =
                cleanup.and_then(|_| sync_publication_directories(destination, staging.parent()))
            {
                store.poisoned = true;
                return Err(ImmutableObjectError::PublicationUncertain { source });
            }
            Ok(())
        })?;
        if self.installed {
            published::record(reference, self.stamp.expect("synced staging identity"));
        }
        self.outcome = Some(outcome);
        // Buffers retire before the caller releases their publication lease.
        self.payload = Vec::new();
        self.file = None;
        self.staging = None;
        self.custody = None;
        Ok(Some((reference, outcome)))
    }
}

#[cfg(test)]
mod tests;
