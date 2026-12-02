// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Resumable metadata-only marking. Progress belongs to the admitted branch
//! runtime, never a pathname cache, and is discarded when that runtime closes.
use super::*;
use crate::background::CheckpointWorkContext;
use crate::checkpoint_block_table::TableStream;
use std::collections::{BTreeMap, VecDeque};
use std::io::{Seek, SeekFrom};

#[derive(Debug, Default)]
pub(crate) struct BlockMarkProgress {
    marks: BTreeMap<ObjectReference, Mark>,
    work: CheckpointWorkContext,
    pub(super) sweep: Option<super::automatic::AutomaticSweep>,
    job: Option<(u64, crate::branch_catalog::ReclamationLease)>,
    discarded: Vec<DiscardedMarks>,
}

/// Large working sets are destroyed by the owner, outside scheduler workers.
#[derive(Debug)]
pub(crate) struct DiscardedMarks {
    _marks: BTreeMap<ObjectReference, Mark>,
    _sweep: Option<super::automatic::AutomaticSweep>,
}

/// The caller's task/scheduler context belongs to one reclamation invocation.
/// Retained mark allocations never retain this invocation context.
pub(crate) struct BlockMarkWorkScope<'a> {
    progress: &'a mut BlockMarkProgress,
}

impl std::ops::Deref for BlockMarkWorkScope<'_> {
    type Target = BlockMarkProgress;
    fn deref(&self) -> &Self::Target {
        self.progress
    }
}
impl std::ops::DerefMut for BlockMarkWorkScope<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.progress
    }
}
impl Drop for BlockMarkWorkScope<'_> {
    fn drop(&mut self) {
        self.progress.work = CheckpointWorkContext::default();
    }
}

struct MetadataRead {
    reference: ObjectReference,
    file: File,
    before: Option<VerifiedFileStamp>,
    bytes: Vec<u8>,
    offset: u64,
    bytes_cursor: usize,
    table: Option<TableStream>,
    identity: Option<ObjectReferenceWriter>,
    pending_child: Option<ObjectReference>,
}

impl std::fmt::Debug for MetadataRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetadataRead")
            .field("reference", &self.reference)
            .field("offset", &self.offset)
            .field("buffer_bytes", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct Mark {
    pending: VecDeque<ObjectReference>,
    references: BTreeSet<ObjectReference>,
    metadata: Vec<(ObjectReference, Option<VerifiedFileStamp>)>,
    reading: Option<MetadataRead>,
    complete: bool,
}

impl BlockMarkProgress {
    /// Reclamation is concurrency-controlled, not allocation-admitted. The
    /// invocation context supplies cancellation and is never retained idle.
    pub(crate) fn scoped_work(&mut self, work: CheckpointWorkContext) -> BlockMarkWorkScope<'_> {
        self.work = work;
        BlockMarkWorkScope { progress: self }
    }

    #[cfg(test)]
    pub(crate) fn configure(&mut self, work: CheckpointWorkContext) {
        self.work = work;
    }

    pub(super) fn work(&self) -> &CheckpointWorkContext {
        &self.work
    }

    pub(crate) fn claim_job(&mut self, directory: &Path, id: u64) -> io::Result<bool> {
        if let Some((active, _)) = &self.job {
            return Ok(*active == id);
        }
        match crate::branch_catalog::ReclamationLease::try_acquire(directory) {
            Ok(lease) => {
                self.job = Some((id, lease));
                Ok(true)
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn clear_job(&mut self, id: u64) {
        if self.job.as_ref().is_some_and(|(active, _)| *active == id) {
            self.clear();
            self.job = None;
        }
    }

    pub(crate) fn clear(&mut self) {
        let discarded = DiscardedMarks {
            _marks: std::mem::take(&mut self.marks),
            _sweep: self.sweep.take(),
        };
        if self.job.as_ref().is_some_and(|(id, _)| *id != 0) {
            self.discarded.push(discarded);
        }
    }

    pub(crate) fn take_discarded(&mut self) -> Vec<DiscardedMarks> {
        std::mem::take(&mut self.discarded)
    }

    pub(super) fn reference_after(
        &self,
        root: ObjectReference,
        after: Option<ObjectReference>,
    ) -> Option<ObjectReference> {
        use std::ops::Bound::{Excluded, Unbounded};
        let mark = self.marks.get(&root)?;
        match after {
            Some(after) => mark
                .references
                .range((Excluded(after), Unbounded))
                .next()
                .copied(),
            None => mark.references.first().copied(),
        }
    }

    pub(super) fn metadata_at(
        &self,
        root: ObjectReference,
        index: usize,
    ) -> Option<(ObjectReference, Option<VerifiedFileStamp>)> {
        self.marks.get(&root)?.metadata.get(index).copied()
    }

    pub(super) fn retain_roots(&mut self, live: &BTreeSet<ObjectReference>) {
        self.marks.retain(|root, _| live.contains(root));
    }

    pub(super) fn advance(
        &mut self,
        store: &ImmutableObjectStore,
        root: ObjectReference,
    ) -> Result<Option<&BTreeSet<ObjectReference>>, ImmutableObjectError> {
        if self.marks.get(&root).is_some_and(|mark| {
            mark.metadata.iter().any(|(reference, stamp)| {
                store.check_present(*reference).is_err()
                    || File::open(store.object_path(*reference))
                        .ok()
                        .and_then(|file| VerifiedFileStamp::capture(&file))
                        != *stamp
            })
        }) {
            self.marks.remove(&root);
        }
        while !self.advance_unit(store, root)? {}
        Ok(Some(
            &self
                .marks
                .get(&root)
                .expect("complete root mark")
                .references,
        ))
    }

    pub(super) fn advance_unit(
        &mut self,
        store: &ImmutableObjectStore,
        root: ObjectReference,
    ) -> Result<bool, ImmutableObjectError> {
        let mark = self.marks.entry(root).or_insert_with(|| Mark {
            pending: VecDeque::from([root]),
            references: BTreeSet::from([root]),
            metadata: Vec::new(),
            reading: None,
            complete: false,
        });
        if !mark.complete {
            self.work.checkpoint().map_err(block_work_error)?;
            if mark.reading.is_none() {
                let Some(reference) = mark.pending.front().copied() else {
                    mark.complete = true;
                    return Ok(true);
                };
                let maximum = match reference.kind {
                    ObjectKind::CheckpointBlockManifest => crate::checkpoint_block_manifest::MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES,
                    ObjectKind::CheckpointBlockTable => crate::checkpoint_block_table::MAX_CHECKPOINT_BLOCK_TABLE_BYTES,
                    ObjectKind::CheckpointBlockDescriptor => crate::checkpoint_block_descriptor::MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
                    _ => return Err(invalid("block mark queued an unsupported metadata kind")),
                };
                if reference.format_version != reference.kind.current_format_version()
                    || reference.byte_length == 0
                    || reference.byte_length > maximum.min(store.max_object_bytes)
                {
                    return Err(invalid("block metadata reference exceeds its codec bounds"));
                }
                store.check_present(reference)?;
                let file = map_io(
                    "open block mark metadata",
                    File::open(store.object_path(reference)),
                )?;
                if map_io("stat block mark metadata", file.metadata())?.len()
                    != reference.byte_length
                {
                    return Err(invalid("block mark metadata length changed"));
                }
                mark.reading = Some(MetadataRead {
                    reference,
                    before: VerifiedFileStamp::capture(&file),
                    file,
                    bytes: Vec::new(),
                    offset: 0,
                    bytes_cursor: 0,
                    pending_child: None,
                    table: (reference.kind == ObjectKind::CheckpointBlockTable)
                        .then(|| TableStream::new(reference.byte_length as usize))
                        .transpose()
                        .map_err(|error| invalid_codec("open streamed block table", error))?,
                    identity: (reference.kind == ObjectKind::CheckpointBlockTable)
                        .then(|| {
                            ObjectReferenceWriter::new(
                                reference.kind,
                                reference.format_version,
                                reference.byte_length,
                            )
                        })
                        .transpose()?,
                });
            }
            let reading = mark.reading.as_mut().expect("opened metadata read");
            if let Some(table) = &mut reading.table {
                loop {
                    if let Some(child) = reading.pending_child {
                        mark.references.insert(child);
                        reading.pending_child = None;
                    }
                    if reading.bytes_cursor == reading.bytes.len() {
                        break;
                    }
                    let mut input = &reading.bytes[reading.bytes_cursor..];
                    let entry = table
                        .next(&mut input)
                        .map_err(|error| invalid_codec("decode streamed block table", error))?;
                    reading.bytes_cursor = reading.bytes.len() - input.len();
                    if let Some(entry) = entry {
                        if entry.spill_namespace.is_some() {
                            return Err(invalid(
                                "block mark cannot omit a spill namespace closure",
                            ));
                        }
                        reading.pending_child = Some(entry.block);
                    }
                }
                reading.bytes.clear();
                reading.bytes_cursor = 0;
            }
            let remaining = reading.reference.byte_length - reading.offset;
            if remaining > 0 {
                let count = remaining.min(64 * 1024) as usize;
                if count == 0 {
                    return Ok(false);
                }
                let start = reading.bytes.len();
                map_io(
                    "seek block mark metadata",
                    reading.file.seek(SeekFrom::Start(reading.offset)),
                )?;
                reading.bytes.resize(start + count, 0);
                if let Err(source) = reading.file.read_exact(&mut reading.bytes[start..]) {
                    reading.bytes.truncate(start);
                    return Err(ImmutableObjectError::Io {
                        operation: "read block mark metadata",
                        source,
                    });
                }
                if let Some(identity) = &mut reading.identity {
                    identity
                        .write_all(&reading.bytes[start..])
                        .map_err(|_| ImmutableObjectError::ReferenceMismatch)?;
                }
                reading.offset += count as u64;
                return Ok(false);
            }
            let reading = mark.reading.as_ref().expect("complete metadata read");
            let children = if reading.table.is_some() {
                Vec::new()
            } else {
                children(reading.reference, &reading.bytes)?
            };
            let reading = mark.reading.take().expect("admitted completed metadata");
            if let Some(table) = &reading.table {
                if !table.is_complete() {
                    return Err(invalid("streamed block table is incomplete"));
                }
                if reading.identity.expect("table object identity").finish()? != reading.reference {
                    return Err(ImmutableObjectError::ReferenceMismatch);
                }
            } else {
                validate_reference(reading.reference, &reading.bytes, store.max_object_bytes)?;
            }
            if VerifiedFileStamp::capture(&reading.file) != reading.before {
                return Err(invalid("block mark metadata changed during authentication"));
            }
            store.check_present(reading.reference)?;
            let named = map_io(
                "reopen authenticated block metadata",
                File::open(store.object_path(reading.reference)),
            )?;
            if VerifiedFileStamp::capture(&named) != reading.before {
                return Err(invalid(
                    "block mark metadata namespace changed during authentication",
                ));
            }
            mark.pending.pop_front();
            mark.metadata.push((reading.reference, reading.before));
            for child in children {
                if mark.references.insert(child) && child.kind != ObjectKind::CheckpointBlock {
                    mark.pending.push_back(child);
                }
            }
            return Ok(false);
        }
        Ok(true)
    }
}

fn invalid(message: &'static str) -> ImmutableObjectError {
    ImmutableObjectError::Io {
        operation: "mark checkpoint block closure",
        source: io::Error::new(io::ErrorKind::InvalidData, message),
    }
}

fn children(
    reference: ObjectReference,
    encoded: &[u8],
) -> Result<Vec<ObjectReference>, ImmutableObjectError> {
    let result: Result<_, Box<dyn std::error::Error + Send + Sync>> = (|| match reference.kind {
        ObjectKind::CheckpointBlockManifest => {
            let manifest = crate::checkpoint_block_manifest::decode(encoded)?;
            if !manifest.spill_namespaces().is_empty() {
                return Err("block mark cannot omit a spill namespace closure".into());
            }
            let mut children = vec![manifest.table()];
            children.extend(
                manifest
                    .descriptors()
                    .iter()
                    .map(|descriptor| descriptor.reference()),
            );
            Ok(children)
        }
        ObjectKind::CheckpointBlockDescriptor => Ok(
            crate::checkpoint_block_descriptor::reclamation_children(encoded)?,
        ),
        _ => Err("block mark queued an unsupported metadata kind".into()),
    })();
    result.map_err(|source| ImmutableObjectError::Io {
        operation: "decode block mark metadata",
        source: io::Error::other(source),
    })
}

fn invalid_codec(
    operation: &'static str,
    error: impl std::error::Error + Send + Sync + 'static,
) -> ImmutableObjectError {
    ImmutableObjectError::Io {
        operation,
        source: io::Error::other(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn empty_mark_scope_releases_caller_context_on_return_error_and_unwind() {
        for exit in 0..3 {
            let controller =
                crate::background::checkpoint_charge_tests::BudgetController::new(1024 * 1024);
            let weak = Arc::downgrade(&controller);
            let mut progress = BlockMarkProgress::default();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _scope = progress.scoped_work(controller.work());
                assert!(Arc::strong_count(&controller) > 1);
                match exit {
                    0 => Ok(()),
                    1 => Err(()),
                    _ => panic!("test-only unwind while reclamation owns a task context"),
                }
            }));
            match exit {
                0 => assert!(matches!(result, Ok(Ok(())))),
                1 => assert!(matches!(result, Ok(Err(())))),
                _ => assert!(result.is_err()),
            }
            drop(controller);
            assert!(
                weak.upgrade().is_none(),
                "a caller controller outlived empty reclamation scope {exit}"
            );
        }
    }
}
