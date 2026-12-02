// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Incremental deterministic descriptor construction and durable publication.

use super::*;
use crate::background::{CheckpointOperationError, CheckpointWorkContext};
use crate::immutable_object::{ObjectAuthentication, ObjectPublication};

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

#[derive(Clone, Copy)]
enum PageMode {
    Publish,
    Verify,
    VerifyAndCopy,
}

struct PageVerification {
    reference: ObjectReference,
    authentication: Option<ObjectAuthentication>,
    bytes: Option<Vec<u8>>,
}

struct PageOperation {
    publication: Option<ObjectPublication>,
    verification: Option<PageVerification>,
}

impl PageOperation {
    fn new(
        mode: PageMode,
        bytes: Vec<u8>,
    ) -> std::result::Result<Self, CheckpointBlockDescriptorError> {
        if matches!(mode, PageMode::Publish) {
            return Ok(Self {
                publication: Some(ObjectPublication::new(
                    ObjectKind::CheckpointBlockDescriptor,
                    BLOCK_DESCRIPTOR_FORMAT_VERSION,
                    bytes,
                )?),
                verification: None,
            });
        }
        let reference = ObjectReference::for_bytes(
            ObjectKind::CheckpointBlockDescriptor,
            BLOCK_DESCRIPTOR_FORMAT_VERSION,
            &bytes,
        );
        Ok(Self {
            publication: None,
            verification: Some(PageVerification {
                reference,
                authentication: None,
                bytes: matches!(mode, PageMode::VerifyAndCopy).then_some(bytes),
            }),
        })
    }

    fn advance(
        &mut self,
        store: &mut ImmutableObjectStore,
        source: Option<&ImmutableObjectStore>,
        work: &CheckpointWorkContext,
    ) -> Result<Option<ObjectReference>> {
        if let Some(verification) = &mut self.verification {
            let source = source.ok_or(CheckpointOperationError::Operation(
                CheckpointBlockDescriptorError::Corrupt(
                    "descriptor verification has no source namespace",
                ),
            ))?;
            if verification.authentication.is_none() {
                verification.authentication = Some(
                    ObjectAuthentication::open(source, verification.reference, work).map_err(
                        |error| {
                            CheckpointOperationError::Operation(
                                CheckpointBlockDescriptorError::Object(error),
                            )
                        },
                    )?,
                );
                return Ok(None);
            }
            if !verification
                .authentication
                .as_mut()
                .expect("retained descriptor authentication")
                .advance(source, work, |_| Ok(()))
                .map_err(|error| {
                    CheckpointOperationError::Operation(CheckpointBlockDescriptorError::Object(
                        error,
                    ))
                })?
            {
                return Ok(None);
            }
            if let Some(bytes) = verification.bytes.take() {
                self.publication = Some(
                    ObjectPublication::new(
                        ObjectKind::CheckpointBlockDescriptor,
                        BLOCK_DESCRIPTOR_FORMAT_VERSION,
                        bytes,
                    )
                    .map_err(|error| {
                        CheckpointOperationError::Operation(CheckpointBlockDescriptorError::Object(
                            error,
                        ))
                    })?,
                );
            }
            if self.publication.is_none() {
                return Ok(Some(verification.reference));
            }
        }
        let output = self
            .publication
            .as_mut()
            .expect("owned descriptor publication")
            .advance(store, work)
            .map_err(|error| {
                CheckpointOperationError::Operation(CheckpointBlockDescriptorError::Object(error))
            })?;
        let Some((actual, _)) = output else {
            return Ok(None);
        };
        if self
            .verification
            .as_ref()
            .is_some_and(|verification| verification.reference != actual)
        {
            return Err(CheckpointOperationError::Operation(
                CheckpointBlockDescriptorError::Corrupt("copied descriptor identity changed"),
            ));
        }
        Ok(Some(actual))
    }
}

struct Pending {
    level: Level,
    first: u64,
    last: u64,
    operation: PageOperation,
}

pub(crate) struct DescriptorPreparation {
    table: ObjectReference,
    kind: CheckpointBlockKind,
    mode: PageMode,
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
            mode: PageMode::Publish,
            cursor: 0,
            leaf: Vec::new(),
            directory: Vec::new(),
            roots: Vec::new(),
            pending: None,
            result: None,
        }
    }

    pub(crate) fn for_verification(
        kind: CheckpointBlockKind,
        table: ObjectReference,
        copy: bool,
    ) -> Self {
        Self {
            mode: if copy {
                PageMode::VerifyAndCopy
            } else {
                PageMode::Verify
            },
            ..Self::new(kind, table)
        }
    }

    pub(crate) fn advance_verification(
        &mut self,
        table: &crate::checkpoint_block_publication::PublishedCheckpointBlockTable,
        source: &ImmutableObjectStore,
        target: &mut ImmutableObjectStore,
        work: &CheckpointWorkContext,
    ) -> Result<Option<DescriptorReceipt>> {
        if matches!(self.mode, PageMode::Publish) {
            return Err(CheckpointOperationError::Operation(
                CheckpointBlockDescriptorError::Corrupt(
                    "publishing builder cannot authenticate a descriptor",
                ),
            ));
        }
        self.advance_inner(table, target, Some(source), work)
    }

    /// The owner retains the authenticated table and buffer admission for the
    /// lifetime of this cursor. Each call accepts one entry or one page step.
    pub(crate) fn advance(
        &mut self,
        table: &crate::checkpoint_block_publication::PublishedCheckpointBlockTable,
        store: &mut ImmutableObjectStore,
        work: &CheckpointWorkContext,
    ) -> Result<Option<DescriptorReceipt>> {
        self.advance_inner(table, store, None, work)
    }

    fn advance_inner(
        &mut self,
        table: &crate::checkpoint_block_publication::PublishedCheckpointBlockTable,
        store: &mut ImmutableObjectStore,
        source: Option<&ImmutableObjectStore>,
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
            let output = pending.operation.advance(store, source, work)?;
            let Some(reference) = output else {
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
                operation: PageOperation::new(self.mode, encoded)
                    .map_err(CheckpointOperationError::Operation)?,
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
            operation: PageOperation::new(self.mode, encoded)
                .map_err(CheckpointOperationError::Operation)?,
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
            operation: PageOperation::new(self.mode, encoded)
                .map_err(CheckpointOperationError::Operation)?,
        });
        Ok(())
    }
}
