// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Resumable metadata-only marking. Progress belongs to the admitted branch
//! runtime, never a pathname cache, and is discarded when that runtime closes.
use super::*;
use crate::background::CheckpointWorkContext;
use crate::checkpoint_block_table::TableStream;
mod memory;
use memory::{Ledger, Owner, BASE_BYTES, REFERENCE_BYTES};
use std::collections::{BTreeMap, VecDeque};
use std::io::{Seek, SeekFrom};
use std::sync::Arc;

#[derive(Debug, Default)]
pub(crate) struct BlockMarkProgress {
    marks: BTreeMap<ObjectReference, Mark>,
    ledger: Arc<Ledger>,
    work: CheckpointWorkContext,
}

#[derive(Debug)]
pub(super) struct RootScanMemory {
    _owner: Owner,
}

/// The caller's task/scheduler context belongs to one reclamation invocation.
/// Cached allocations keep only their actual memory permits, never this scope.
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
    metadata_bound: usize,
    memory: Owner,
}

impl BlockMarkProgress {
    pub(crate) const DEFAULT_MEMORY_BYTES: usize = memory::DEFAULT_LIMIT;

    pub(crate) fn scoped_work(
        &mut self,
        limit: usize,
        work: CheckpointWorkContext,
    ) -> BlockMarkWorkScope<'_> {
        self.configure(limit, work);
        BlockMarkWorkScope { progress: self }
    }

    pub(crate) fn configure(&mut self, limit: usize, work: CheckpointWorkContext) {
        if work.memory_ceiling() == 0
            || (work.has_memory_admission()
                && self.marks.values().any(|mark| mark.memory.is_ungoverned()))
        {
            // A previous plain/manual pass could own ungoverned buffers. Free
            // them before the governed pass allocates; do not silently adopt
            // resident state into a task that never admitted it.
            self.marks.clear();
        }
        self.ledger.set_limit(limit);
        self.work = work;
    }

    #[cfg(test)]
    pub(crate) fn memory_metrics(&self) -> (usize, usize, usize) {
        let (live, peak) = self.ledger.metrics();
        (
            live,
            peak,
            self.marks
                .values()
                .filter_map(|mark| mark.reading.as_ref())
                .map(|read| read.bytes.capacity())
                .max()
                .unwrap_or(0),
        )
    }

    #[cfg(test)]
    pub(crate) fn pending_table_child(
        &self,
        root: ObjectReference,
    ) -> Option<(u64, ObjectReference)> {
        let read = self.marks.get(&root)?.reading.as_ref()?;
        Some((read.offset, read.pending_child?))
    }

    pub(super) fn root_scan_memory(
        &mut self,
        root_count: usize,
    ) -> Result<RootScanMemory, ImmutableObjectError> {
        let bytes = root_count
            .checked_mul(std::mem::size_of::<(usize, ObjectReference)>() * 3)
            .and_then(|bytes| bytes.checked_add(BASE_BYTES))
            .ok_or_else(|| invalid("block root scan memory length overflows"))?;
        if Owner::initial_charge(bytes).is_none_or(|charge| charge > self.ledger.available()) {
            // Cached marks are disposable. Release them before a root-inventory
            // reservation so stale roots cannot prevent their own discovery.
            self.marks.clear();
        }
        let mut owner = Owner::new(&self.ledger);
        owner
            .reserve_to(bytes, &self.work)
            .map_err(block_work_error)?;
        Ok(RootScanMemory { _owner: owner })
    }

    pub(super) fn retain_roots(&mut self, live: &BTreeSet<ObjectReference>) {
        self.marks.retain(|root, _| live.contains(root));
    }

    pub(super) fn advance(
        &mut self,
        store: &ImmutableObjectStore,
        root: ObjectReference,
        budget: &mut u64,
    ) -> Result<Option<&BTreeSet<ObjectReference>>, ImmutableObjectError> {
        if !self.marks.contains_key(&root) {
            let mut memory = Owner::new(&self.ledger);
            memory
                .reserve_to(BASE_BYTES + REFERENCE_BYTES, &self.work)
                .map_err(block_work_error)?;
            self.marks.insert(
                root,
                Mark {
                    pending: VecDeque::from([root]),
                    references: BTreeSet::from([root]),
                    metadata: Vec::new(),
                    reading: None,
                    complete: false,
                    metadata_bound: 0,
                    memory,
                },
            );
        }
        let mark = self.marks.get_mut(&root).expect("admitted root mark");
        // Immutable metadata may be reused only while its native identity and
        // modification stamp remain unchanged. A replaced or damaged file is
        // re-authenticated before this mark can authorize any removal.
        if mark.metadata.iter().any(|(reference, stamp)| {
            if store.check_present(*reference).is_err() {
                return true;
            }
            let file = File::open(store.object_path(*reference));
            match (file, stamp) {
                (Ok(file), Some(stamp)) => VerifiedFileStamp::capture(&file) != Some(*stamp),
                _ => true,
            }
        }) {
            mark.reading = None;
            mark.pending = VecDeque::from([root]);
            mark.references = BTreeSet::from([root]);
            mark.metadata = Vec::new();
            mark.complete = false;
        }
        while !mark.complete {
            if mark.reading.is_none() {
                let Some(reference) = mark.pending.front().copied() else {
                    mark.complete = true;
                    break;
                };
                if *budget == 0 {
                    return Ok(None);
                }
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
                let metadata_bound = if reference.kind == ObjectKind::CheckpointBlockTable {
                    64 * 1024
                } else {
                    reference.byte_length as usize * 8
                };
                let next_bound = mark.metadata_bound.max(metadata_bound);
                reserve_mark(
                    &mut mark.memory,
                    mark.references.len(),
                    next_bound,
                    &self.work,
                )?;
                mark.metadata_bound = next_bound;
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
                        reserve_mark(
                            &mut mark.memory,
                            mark.references.len() + usize::from(!mark.references.contains(&child)),
                            mark.metadata_bound,
                            &self.work,
                        )?;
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
                let count = remaining.min(*budget).min(64 * 1024) as usize;
                if count == 0 {
                    return Ok(None);
                }
                let start = reading.bytes.len();
                *budget -= count as u64;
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
                continue;
            }
            let reading = mark.reading.as_ref().expect("complete metadata read");
            let children = if reading.table.is_some() {
                Vec::new()
            } else {
                children(reading.reference, &reading.bytes)?
            };
            reserve_mark(
                &mut mark.memory,
                mark.references.len() + children.len(),
                mark.metadata_bound,
                &self.work,
            )?;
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
        }
        Ok(Some(&mark.references))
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

fn reserve_mark(
    memory: &mut Owner,
    references: usize,
    metadata_bound: usize,
    work: &CheckpointWorkContext,
) -> Result<(), ImmutableObjectError> {
    let total = references
        .checked_mul(REFERENCE_BYTES)
        .and_then(|bytes| bytes.checked_add(BASE_BYTES))
        .and_then(|bytes| bytes.checked_add(metadata_bound))
        .ok_or_else(|| {
            block_work_error(crate::background::CheckpointWorkError::Memory(
                hawdb_core::RuntimeMemoryError::ReservationExceeded {
                    requested_bytes: u64::MAX,
                    available_bytes: 0,
                },
            ))
        })?;
    memory.reserve_to(total, work).map_err(block_work_error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_mark_scope_releases_caller_context_on_return_error_and_unwind() {
        for exit in 0..3 {
            let controller =
                crate::background::checkpoint_charge_tests::BudgetController::new(1024 * 1024);
            let weak = Arc::downgrade(&controller);
            let mut progress = BlockMarkProgress::default();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let scope = progress
                    .scoped_work(BlockMarkProgress::DEFAULT_MEMORY_BYTES, controller.work());
                assert!(scope.work.has_memory_admission());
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
            assert!(!progress.work.has_memory_admission());
        }
    }
}
