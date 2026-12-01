// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Resumable metadata-only marking. Progress belongs to the admitted branch
//! runtime, never a pathname cache, and is discarded when that runtime closes.
use super::*;
use std::collections::{BTreeMap, VecDeque};
use std::io::{Seek, SeekFrom};

#[derive(Debug, Default)]
pub(crate) struct BlockMarkProgress {
    marks: BTreeMap<ObjectReference, Mark>,
}

#[derive(Debug)]
struct MetadataRead {
    reference: ObjectReference,
    file: File,
    before: Option<VerifiedFileStamp>,
    bytes: Vec<u8>,
}

#[derive(Debug, Default)]
struct Mark {
    pending: VecDeque<ObjectReference>,
    references: BTreeSet<ObjectReference>,
    metadata: Vec<(ObjectReference, Option<VerifiedFileStamp>)>,
    reading: Option<MetadataRead>,
    complete: bool,
}

impl BlockMarkProgress {
    pub(super) fn retain_roots(&mut self, live: &BTreeSet<ObjectReference>) {
        self.marks.retain(|root, _| live.contains(root));
    }

    pub(super) fn advance(
        &mut self,
        store: &ImmutableObjectStore,
        root: ObjectReference,
        budget: &mut u64,
    ) -> Result<Option<&BTreeSet<ObjectReference>>, ImmutableObjectError> {
        let mark = self.marks.entry(root).or_insert_with(|| Mark {
            pending: VecDeque::from([root]),
            references: BTreeSet::from([root]),
            ..Mark::default()
        });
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
            *mark = Mark {
                pending: VecDeque::from([root]),
                references: BTreeSet::from([root]),
                ..Mark::default()
            };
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
                });
            }
            let reading = mark.reading.as_mut().expect("opened metadata read");
            let remaining = reading.reference.byte_length - reading.bytes.len() as u64;
            let count = remaining.min(*budget).min(64 * 1024) as usize;
            if count == 0 {
                return Ok(None);
            }
            let start = reading.bytes.len();
            *budget -= count as u64;
            map_io(
                "seek block mark metadata",
                reading.file.seek(SeekFrom::Start(start as u64)),
            )?;
            reading.bytes.resize(start + count, 0);
            if let Err(source) = reading.file.read_exact(&mut reading.bytes[start..]) {
                reading.bytes.truncate(start);
                return Err(ImmutableObjectError::Io {
                    operation: "read block mark metadata",
                    source,
                });
            }
            if reading.bytes.len() as u64 != reading.reference.byte_length {
                continue;
            }
            let reading = mark.reading.take().expect("complete metadata read");
            validate_reference(reading.reference, &reading.bytes, store.max_object_bytes)?;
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
            let children = children(reading.reference, &reading.bytes)?;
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
        ObjectKind::CheckpointBlockTable => {
            let table = crate::checkpoint_block_table::decode(encoded)?;
            if table
                .entries()
                .iter()
                .any(|entry| entry.spill_namespace.is_some())
            {
                return Err("block mark cannot omit a spill namespace closure".into());
            }
            Ok(table.entries().iter().map(|entry| entry.block).collect())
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
