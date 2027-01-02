// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Caller-governed, retained authentication and publication of one inline
//! generation. The owner admits the complete metadata/one-block buffer bound
//! before construction and retains it until this state has been dropped.

use super::*;
use crate::background::{CheckpointOperationError, CheckpointWorkContext, CheckpointWorkError};
use crate::checkpoint_block_descriptor::{DescriptorPreparation, DescriptorReceipt};
use crate::checkpoint_block_table::TablePreparation;
use crate::immutable_object::{ObjectAuthentication, ObjectPublication};
use std::collections::BTreeSet;

/// Only this producer can construct an authenticated, inline-only table.
pub(crate) struct InlineTableReceipt {
    published: PublishedCheckpointBlockTable,
    kinds: BTreeSet<CheckpointBlockKind>,
}

#[cfg(test)]
mod tests;

impl InlineTableReceipt {
    pub(crate) fn reference(&self) -> ObjectReference {
        self.published.reference()
    }
    pub(crate) fn kinds(&self) -> &BTreeSet<CheckpointBlockKind> {
        &self.kinds
    }
}

struct EntryAuthentication {
    entry: CheckpointBlockEntry,
    bytes: Vec<u8>,
    initialized: bool,
    reading: Option<ObjectAuthentication>,
    complete: bool,
}

impl EntryAuthentication {
    fn new(entry: CheckpointBlockEntry) -> Self {
        Self {
            entry,
            bytes: Vec::new(),
            initialized: false,
            reading: None,
            complete: false,
        }
    }

    fn advance(
        &mut self,
        store: &ImmutableObjectStore,
        work: &CheckpointWorkContext,
    ) -> Result<bool, CheckpointBlockPublicationError> {
        if self.complete {
            return Ok(true);
        }
        if !self.initialized {
            let unit = work.start_unit()?;
            let capacity = self.entry.block.byte_length as usize;
            self.bytes.try_reserve_exact(capacity).map_err(|error| {
                CheckpointBlockPublicationError::Work(work.record_failure(
                    CheckpointWorkError::Allocation {
                        bytes: self.entry.block.byte_length,
                        reason: error.to_string(),
                    },
                ))
            })?;
            if self.bytes.capacity() != capacity {
                return Err(CheckpointBlockPublicationError::Work(work.record_failure(
                    CheckpointWorkError::Allocation {
                        bytes: self.entry.block.byte_length,
                        reason: "block authentication exceeds its admitted capacity".into(),
                    },
                )));
            }
            self.initialized = true;
            unit.finish();
            return Ok(false);
        }
        if self.reading.is_none() {
            self.reading = Some(ObjectAuthentication::open(store, self.entry.block, work)?);
            return Ok(false);
        }
        if !self
            .reading
            .as_mut()
            .expect("owned block authentication")
            .advance(store, work, |bytes| {
                self.bytes.extend_from_slice(bytes);
                Ok(())
            })?
        {
            return Ok(false);
        }
        let unit = work.start_unit()?;
        // The pure codec step is bounded by one 16 MiB block, never a dataset.
        // Physical reads and object identity hashing above resume at 64 KiB.
        authenticate_entry_bytes(&self.entry, &self.bytes)?;
        self.complete = true;
        unit.finish();
        Ok(true)
    }
}

pub(crate) struct GenerationPreparation {
    generation: u64,
    source_commit_epoch: u64,
    table_preparation: Option<TablePreparation>,
    table_data: Option<CheckpointBlockTable>,
    table_publication: Option<ObjectPublication>,
    table: Option<InlineTableReceipt>,
    entry: Option<EntryAuthentication>,
    kinds: BTreeSet<CheckpointBlockKind>,
    kind_cursor: usize,
    descriptor: Option<DescriptorPreparation>,
    descriptors: Vec<DescriptorReceipt>,
    manifest_publication: Option<ObjectPublication>,
    result: Option<PublishedCheckpointBlockGeneration>,
}

impl GenerationPreparation {
    pub(crate) fn new(
        generation: u64,
        source_commit_epoch: u64,
        entries: CheckpointBlockEntries,
    ) -> Result<Self, CheckpointBlockPublicationError> {
        Ok(Self {
            generation,
            source_commit_epoch,
            table_preparation: Some(TablePreparation::new(entries.into_entries())?),
            table_data: None,
            table_publication: None,
            table: None,
            entry: None,
            kinds: BTreeSet::new(),
            kind_cursor: 0,
            descriptor: None,
            descriptors: Vec::new(),
            manifest_publication: None,
            result: None,
        })
    }

    pub(crate) fn advance(
        &mut self,
        store: &mut ImmutableObjectStore,
        work: &CheckpointWorkContext,
    ) -> Result<Option<PublishedCheckpointBlockGeneration>, CheckpointBlockPublicationError> {
        match work.classify(|scoped| self.advance_inner(store, scoped)) {
            Ok(output) => Ok(output),
            Err(CheckpointOperationError::Work(error)) => {
                Err(CheckpointBlockPublicationError::Work(error))
            }
            Err(CheckpointOperationError::Operation(error)) => {
                if let Some(resource) = hawdb_core::error::file_descriptor_error(&error) {
                    return Err(work
                        .record_failure(CheckpointWorkError::FileDescriptors(resource))
                        .into());
                }
                Err(error)
            }
        }
    }

    fn advance_inner(
        &mut self,
        store: &mut ImmutableObjectStore,
        work: &CheckpointWorkContext,
    ) -> Result<Option<PublishedCheckpointBlockGeneration>, CheckpointBlockPublicationError> {
        work.checkpoint()?;
        if let Some(result) = &self.result {
            return Ok(Some(result.clone()));
        }
        if let Some(preparation) = &mut self.table_preparation {
            preparation.prepare(work)?;
            if let Some(entry) = preparation.next_entry()? {
                if entry.spill_namespace.is_some() {
                    return Err(CheckpointBlockPublicationError::SpillClosureUnavailable);
                }
                let authentication = self
                    .entry
                    .get_or_insert_with(|| EntryAuthentication::new(entry));
                if !authentication.advance(store, work)? {
                    return Ok(None);
                }
                let unit = work.start_unit()?;
                preparation.accept_entry()?;
                self.kinds.insert(entry.kind);
                self.entry = None;
                unit.finish();
                return Ok(None);
            }
            let unit = work.start_unit()?;
            let (table, encoded) = preparation.finish()?;
            self.table_data = Some(table);
            self.table_publication = Some(ObjectPublication::new(
                ObjectKind::CheckpointBlockTable,
                BLOCK_TABLE_FORMAT_VERSION,
                encoded,
            )?);
            self.table_preparation = None;
            unit.finish();
            return Ok(None);
        }
        if self.table.is_none() {
            let output = self
                .table_publication
                .as_mut()
                .expect("owned table publication")
                .advance(store, work)?;
            let Some((reference, _)) = output else {
                return Ok(None);
            };
            self.table = Some(InlineTableReceipt {
                published: PublishedCheckpointBlockTable {
                    table: self.table_data.take().expect("validated table"),
                    reference,
                },
                kinds: std::mem::take(&mut self.kinds),
            });
            self.table_publication = None;
            block_publication_failpoint(CheckpointBlockPublicationFailpoint::AfterTable)?;
            return Ok(None);
        }
        let table = self.table.as_ref().expect("published inline table");
        if let Some(kind) = table.kinds.iter().nth(self.kind_cursor).copied() {
            let preparation = self
                .descriptor
                .get_or_insert_with(|| DescriptorPreparation::new(kind, table.reference()));
            let result = preparation
                .advance(&table.published, store, work)
                .map_err(|error| match error {
                    CheckpointOperationError::Work(error) => {
                        CheckpointBlockPublicationError::Work(error)
                    }
                    CheckpointOperationError::Operation(error) => error.into(),
                })?;
            let Some(receipt) = result else {
                return Ok(None);
            };
            self.descriptors.push(receipt);
            self.kind_cursor += 1;
            self.descriptor = None;
            block_publication_failpoint(CheckpointBlockPublicationFailpoint::AfterDescriptorPage)?;
            return Ok(None);
        }
        if self.manifest_publication.is_none() {
            let unit = work.start_unit()?;
            let manifest = checkpoint_block_manifest::from_prepared_inline_table(
                self.generation,
                self.source_commit_epoch,
                table,
                &self.descriptors,
            )?;
            let encoded = checkpoint_block_manifest::encode(&manifest)?;
            self.manifest_publication = Some(ObjectPublication::new(
                ObjectKind::CheckpointBlockManifest,
                BLOCK_MANIFEST_FORMAT_VERSION,
                encoded,
            )?);
            unit.finish();
            return Ok(None);
        }
        let output = self
            .manifest_publication
            .as_mut()
            .expect("owned manifest publication")
            .advance(store, work)?;
        let Some((manifest, _)) = output else {
            return Ok(None);
        };
        let result = PublishedCheckpointBlockGeneration {
            generation: self.generation,
            table: table.reference(),
            manifest,
            descriptors: self
                .descriptors
                .iter()
                .map(|receipt| {
                    CheckpointBlockDescriptorReference::new(receipt.kind(), receipt.root())
                })
                .collect(),
        };
        self.result = Some(result.clone());
        self.table = None;
        self.descriptors = Vec::new();
        self.manifest_publication = None;
        block_publication_failpoint(CheckpointBlockPublicationFailpoint::AfterManifest)?;
        Ok(Some(result))
    }
}
