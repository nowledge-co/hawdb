// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Incremental deterministic descriptor construction and durable publication.

use super::*;
use crate::background::{CheckpointOperationError, CheckpointWorkContext};
use crate::immutable_object::ObjectPublication;

type Result<T> = std::result::Result<T, CheckpointOperationError<CheckpointBlockDescriptorError>>;

/// Opaque proof of the table binding used by this deterministic builder.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DescriptorReceipt {
    table: ObjectReference,
    kind: CheckpointBlockKind,
    root: ObjectReference,
}

impl DescriptorReceipt {
    pub(crate) fn table(self) -> ObjectReference {
        self.table
    }
    pub(crate) fn kind(self) -> CheckpointBlockKind {
        self.kind
    }
    pub(crate) fn root(self) -> ObjectReference {
        self.root
    }
}

enum Level {
    Leaf,
    Directory,
    Root,
}

struct Pending {
    level: Level,
    first: u64,
    last: u64,
    publication: ObjectPublication,
}

pub(crate) struct DescriptorPreparation {
    table: ObjectReference,
    kind: CheckpointBlockKind,
    cursor: usize,
    leaf: Vec<RangeEntry>,
    directory: Vec<RangeEntry>,
    roots: Vec<RangeEntry>,
    pending: Option<Pending>,
    result: Option<DescriptorReceipt>,
}

impl DescriptorPreparation {
    pub(crate) fn new(kind: CheckpointBlockKind, table: ObjectReference) -> Self {
        Self {
            table,
            kind,
            cursor: 0,
            leaf: Vec::new(),
            directory: Vec::new(),
            roots: Vec::new(),
            pending: None,
            result: None,
        }
    }

    /// The owner retains the authenticated table and buffer admission for the
    /// lifetime of this cursor. Each call accepts one entry or one page step.
    pub(crate) fn advance(
        &mut self,
        table: &crate::checkpoint_block_publication::PublishedCheckpointBlockTable,
        store: &mut ImmutableObjectStore,
        work: &CheckpointWorkContext,
    ) -> Result<Option<DescriptorReceipt>> {
        work.checkpoint().map_err(CheckpointOperationError::Work)?;
        if table.reference() != self.table {
            return Err(CheckpointOperationError::Operation(
                CheckpointBlockDescriptorError::Corrupt(
                    "descriptor preparation table identity changed",
                ),
            ));
        }
        if let Some(result) = self.result {
            return Ok(Some(result));
        }
        if let Some(pending) = &mut self.pending {
            let output = pending.publication.advance(store, work).map_err(|error| {
                CheckpointOperationError::Operation(CheckpointBlockDescriptorError::Object(error))
            })?;
            let Some((reference, _)) = output else {
                return Ok(None);
            };
            let pending = self.pending.take().expect("owned page publication");
            let range = RangeEntry {
                first_key: pending.first,
                last_key: pending.last,
                reference,
            };
            match pending.level {
                Level::Leaf => self.directory.push(range),
                Level::Directory => self.roots.push(range),
                Level::Root => {
                    let receipt = DescriptorReceipt {
                        table: self.table,
                        kind: self.kind,
                        root: reference,
                    };
                    self.result = Some(receipt);
                    return Ok(Some(receipt));
                }
            }
            return Ok(None);
        }
        let unit = work.start_unit().map_err(CheckpointOperationError::Work)?;
        if self.directory.len() == MAX_CHECKPOINT_BLOCK_DESCRIPTOR_DIRECTORY_ENTRIES {
            self.prepare_directory()?;
        } else if self.leaf.len() == MAX_CHECKPOINT_BLOCK_DESCRIPTOR_LEAF_ENTRIES {
            self.prepare_leaf()?;
        } else if let Some(entry) = table.table().entries().get(self.cursor) {
            if entry.kind == self.kind {
                self.leaf.push(RangeEntry {
                    first_key: entry.first_key,
                    last_key: entry.last_key,
                    reference: entry.block,
                });
            }
            self.cursor += 1;
        } else if !self.leaf.is_empty() {
            self.prepare_leaf()?;
        } else if !self.directory.is_empty() {
            self.prepare_directory()?;
        } else {
            if self.roots.is_empty()
                || self.roots.len() > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_ROOT_ENTRIES
            {
                return Err(CheckpointOperationError::Operation(
                    CheckpointBlockDescriptorError::TooManyEntries {
                        count: self.roots.len(),
                        max: MAX_CHECKPOINT_BLOCK_DESCRIPTOR_ROOT_ENTRIES,
                    },
                ));
            }
            let page = RootPage {
                kind: self.kind,
                table: self.table,
                directories: std::mem::take(&mut self.roots),
            };
            let encoded =
                encode_page(PageKind::Root, &page).map_err(CheckpointOperationError::Operation)?;
            self.pending = Some(Pending {
                level: Level::Root,
                first: 0,
                last: 0,
                publication: ObjectPublication::new(
                    ObjectKind::CheckpointBlockDescriptor,
                    BLOCK_DESCRIPTOR_FORMAT_VERSION,
                    encoded,
                )
                .map_err(|error| {
                    CheckpointOperationError::Operation(CheckpointBlockDescriptorError::Object(
                        error,
                    ))
                })?,
            });
        }
        unit.finish();
        work.checkpoint().map_err(CheckpointOperationError::Work)?;
        Ok(None)
    }

    fn prepare_leaf(&mut self) -> Result<()> {
        let first = self.leaf.first().expect("nonempty leaf").first_key;
        let last = self.leaf.last().expect("nonempty leaf").last_key;
        let page = LeafPage {
            kind: self.kind,
            blocks: std::mem::take(&mut self.leaf),
        };
        let encoded =
            encode_page(PageKind::Leaf, &page).map_err(CheckpointOperationError::Operation)?;
        self.pending = Some(Pending {
            level: Level::Leaf,
            first,
            last,
            publication: ObjectPublication::new(
                ObjectKind::CheckpointBlockDescriptor,
                BLOCK_DESCRIPTOR_FORMAT_VERSION,
                encoded,
            )
            .map_err(|error| {
                CheckpointOperationError::Operation(CheckpointBlockDescriptorError::Object(error))
            })?,
        });
        Ok(())
    }

    fn prepare_directory(&mut self) -> Result<()> {
        let first = self
            .directory
            .first()
            .expect("nonempty directory")
            .first_key;
        let last = self.directory.last().expect("nonempty directory").last_key;
        let page = DirectoryPage {
            kind: self.kind,
            leaves: std::mem::take(&mut self.directory),
        };
        let encoded =
            encode_page(PageKind::Directory, &page).map_err(CheckpointOperationError::Operation)?;
        self.pending = Some(Pending {
            level: Level::Directory,
            first,
            last,
            publication: ObjectPublication::new(
                ObjectKind::CheckpointBlockDescriptor,
                BLOCK_DESCRIPTOR_FORMAT_VERSION,
                encoded,
            )
            .map_err(|error| {
                CheckpointOperationError::Operation(CheckpointBlockDescriptorError::Object(error))
            })?,
        });
        Ok(())
    }
}
