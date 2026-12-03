// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Retained, caller-governed metadata verification for a candidate branch root.
//! A cold project namespace is imported through the same authenticated steps.
//! The caller retains unpublished-root custody until a complete root is pinned.

use super::*;
use crate::background::{
    CheckpointAllocationOwner, CheckpointOperationError, CheckpointWorkContext, CheckpointWorkError,
};
use crate::checkpoint_block_descriptor::{DescriptorPreparation, DescriptorReceipt};
use crate::checkpoint_block_table::{TableDecoder, TablePreparation};
use crate::file_io::SourceDirectory;
use crate::immutable_object::{BlockWork, ObjectAuthentication, ObjectPublication};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

type Result<T> = std::result::Result<T, CheckpointBlockPublicationError>;

fn object_io(operation: &'static str, source: std::io::Error) -> CheckpointBlockPublicationError {
    ImmutableObjectError::Io { operation, source }.into()
}

fn codec_io(error: CheckpointBlockTableError) -> ImmutableObjectError {
    ImmutableObjectError::Io {
        operation: "decode authenticated block table",
        source: std::io::Error::other(error),
    }
}

fn missing(error: &CheckpointBlockPublicationError) -> bool {
    matches!(error, CheckpointBlockPublicationError::Object(ImmutableObjectError::Io { source, .. }) if source.kind() == std::io::ErrorKind::NotFound)
}

struct ObjectBytes {
    reference: ObjectReference,
    bytes: Vec<u8>,
    authentication: Option<ObjectAuthentication>,
    complete: bool,
    // Bytes precede their allocation ownership in destruction order.
    _memory: CheckpointAllocationOwner,
}

impl ObjectBytes {
    fn new(
        reference: ObjectReference,
        factor: usize,
        work: &CheckpointWorkContext,
    ) -> Result<Self> {
        let maximum = match reference.kind {
            ObjectKind::CheckpointBlockManifest => MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES,
            ObjectKind::CheckpointBlock => checkpoint_block::MAX_CHECKPOINT_BLOCK_BYTES,
            _ => {
                return Err(CheckpointBlockPublicationError::Corrupt(
                    "unexpected buffered verification object kind",
                ))
            }
        };
        if reference.byte_length == 0 || reference.byte_length > maximum {
            return Err(CheckpointBlockPublicationError::Corrupt(
                "buffered verification object exceeds its codec bounds",
            ));
        }
        let unit = work.start_unit()?;
        let capacity = reference.byte_length as usize;
        let mut memory = CheckpointAllocationOwner::default();
        memory.reserve(capacity * factor + 4096, work)?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(capacity).map_err(|error| {
            work.record_failure(CheckpointWorkError::Allocation {
                bytes: capacity as u64,
                reason: error.to_string(),
            })
        })?;
        if bytes.capacity() != capacity {
            return Err(work
                .record_failure(CheckpointWorkError::Allocation {
                    bytes: capacity as u64,
                    reason: "verification buffer exceeds its admitted capacity".into(),
                })
                .into());
        }
        unit.finish();
        Ok(Self {
            reference,
            bytes,
            authentication: None,
            complete: false,
            _memory: memory,
        })
    }

    fn advance(
        &mut self,
        source: &ImmutableObjectStore,
        work: &CheckpointWorkContext,
    ) -> Result<bool> {
        if self.complete {
            return Ok(true);
        }
        if self.authentication.is_none() {
            self.authentication = Some(ObjectAuthentication::open(source, self.reference, work)?);
            return Ok(false);
        }
        self.complete = self
            .authentication
            .as_mut()
            .expect("owned verification read")
            .advance(source, work, |bytes| {
                self.bytes.extend_from_slice(bytes);
                Ok(())
            })?;
        Ok(self.complete)
    }
}

struct ObjectCopy {
    publication: Option<ObjectPublication>,
    bytes: ObjectBytes,
}

impl ObjectCopy {
    fn new(reference: ObjectReference, work: &CheckpointWorkContext) -> Result<Self> {
        Ok(Self {
            bytes: ObjectBytes::new(reference, 1, work)?,
            publication: None,
        })
    }

    fn advance(
        &mut self,
        source: &ImmutableObjectStore,
        target: &mut ImmutableObjectStore,
        work: &CheckpointWorkContext,
    ) -> Result<bool> {
        if !self.bytes.advance(source, work)? {
            return Ok(false);
        }
        if self.publication.is_none() {
            let unit = work.start_unit()?;
            self.publication = Some(ObjectPublication::new(
                self.bytes.reference.kind,
                self.bytes.reference.format_version,
                std::mem::take(&mut self.bytes.bytes),
            )?);
            unit.finish();
            return Ok(false);
        }
        let Some((reference, _)) = self
            .publication
            .as_mut()
            .expect("owned object copy")
            .advance(target, work)?
        else {
            return Ok(false);
        };
        if reference != self.bytes.reference {
            return Err(CheckpointBlockPublicationError::Corrupt(
                "copied block identity differs from authenticated source",
            ));
        }
        Ok(true)
    }
}

/// Only complete metadata authentication/import can issue this receipt. It
/// retains the original native target namespace, never a pathname-only cache.
#[derive(Debug)]
pub(crate) struct VerifiedGeneration {
    manifest: ObjectReference,
    namespace: Arc<SourceDirectory>,
    _memory: CheckpointAllocationOwner,
}

impl VerifiedGeneration {
    pub(crate) fn require_target(
        &self,
        store: &ImmutableObjectStore,
        manifest: ObjectReference,
        work: &CheckpointWorkContext,
    ) -> Result<()> {
        if manifest != self.manifest {
            return Err(CheckpointBlockPublicationError::Corrupt(
                "candidate block verification receipt names another manifest",
            ));
        }
        BlockWork(Some(work)).block(CheckpointBlockPublicationError::from, || {
            if !self
                .namespace
                .matches_namespace(&store.root_path().join("objects"))
                .map_err(|error| object_io("revalidate candidate object namespace", error))?
            {
                return Err(CheckpointBlockPublicationError::Corrupt(
                    "candidate object namespace changed after verification",
                ));
            }
            Ok(())
        })
    }
}

#[derive(Clone, Copy)]
enum Phase {
    FixedMemory,
    Namespace,
    Manifest,
    ParseManifest,
    TableInit,
    TableRead,
    TableDone,
    CopyBlocks,
    EncodeTable,
    PublishTable,
    Descriptors,
    Binding,
    PublishManifest,
    NamespaceCheck,
    Ready,
}

pub(crate) struct GenerationVerification {
    target: ImmutableObjectStore,
    source: ImmutableObjectStore,
    fallback: Option<PathBuf>,
    from_fallback: bool,
    namespace: Option<Arc<SourceDirectory>>,
    source_namespace: Option<SourceDirectory>,
    manifest_reference: ObjectReference,
    phase: Phase,
    manifest_bytes: Option<ObjectBytes>,
    manifest: Option<CheckpointBlockManifest>,
    decoder: Option<TableDecoder>,
    table_authentication: Option<ObjectAuthentication>,
    table: Option<PublishedCheckpointBlockTable>,
    table_encoder: Option<TablePreparation>,
    table_publication: Option<ObjectPublication>,
    kinds: BTreeSet<CheckpointBlockKind>,
    copy_cursor: usize,
    copying: Option<ObjectCopy>,
    descriptor: Option<DescriptorPreparation>,
    descriptors: Vec<DescriptorReceipt>,
    manifest_publication: Option<ObjectPublication>,
    namespace_cursor: usize,
    // All associated backing allocations above drop before these leases.
    table_memory: CheckpointAllocationOwner,
    wire_memory: CheckpointAllocationOwner,
    fixed_memory: CheckpointAllocationOwner,
    result: Option<Arc<VerifiedGeneration>>,
}

impl GenerationVerification {
    pub(crate) fn new(target: &Path, fallback: Option<PathBuf>, manifest: ObjectReference) -> Self {
        let maximum = crate::immutable_object::DEFAULT_MAX_OBJECT_BYTES;
        Self {
            target: ImmutableObjectStore::open_existing(target.to_path_buf(), maximum),
            source: ImmutableObjectStore::open_existing(target.to_path_buf(), maximum),
            fallback,
            from_fallback: false,
            namespace: None,
            source_namespace: None,
            manifest_reference: manifest,
            phase: Phase::FixedMemory,
            manifest_bytes: None,
            manifest: None,
            decoder: None,
            table_authentication: None,
            table: None,
            table_encoder: None,
            table_publication: None,
            kinds: BTreeSet::new(),
            copy_cursor: 0,
            copying: None,
            descriptor: None,
            descriptors: Vec::new(),
            manifest_publication: None,
            namespace_cursor: 0,
            table_memory: Default::default(),
            wire_memory: Default::default(),
            fixed_memory: Default::default(),
            result: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn decoded_table_entries_for_test(&self) -> usize {
        self.decoder
            .as_ref()
            .map_or(0, TableDecoder::decoded_entries)
    }

    pub(crate) fn advance(
        &mut self,
        work: &CheckpointWorkContext,
    ) -> Result<Option<Arc<VerifiedGeneration>>> {
        match work.classify(|scoped| self.advance_inner(scoped)) {
            Ok(result) => Ok(result),
            Err(CheckpointOperationError::Work(error)) => Err(error.into()),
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
        work: &CheckpointWorkContext,
    ) -> Result<Option<Arc<VerifiedGeneration>>> {
        work.checkpoint()?;
        match self.phase {
            Phase::FixedMemory => {
                let unit = work.start_unit()?;
                self.fixed_memory.reserve(
                    crate::checkpoint_block_descriptor::MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES
                        as usize
                        * 8
                        + 64 * 1024,
                    work,
                )?;
                self.phase = Phase::Namespace;
                unit.finish();
            }
            Phase::Namespace => {
                let root = self.target.root_path().to_path_buf();
                let (target, namespace) =
                    BlockWork(Some(work)).block(CheckpointBlockPublicationError::from, || {
                        let target = ImmutableObjectStore::open(&root)?;
                        let namespace = SourceDirectory::capture_for_path(&root.join("objects"))
                            .map_err(|error| {
                                object_io("capture candidate object namespace", error)
                            })?;
                        Ok((target, namespace))
                    })?;
                self.target = target;
                self.namespace = Some(Arc::new(namespace));
                self.phase = Phase::Manifest;
            }
            Phase::Manifest => {
                if self.from_fallback && self.source_namespace.is_none() {
                    self.source_namespace = Some(BlockWork(Some(work)).block(
                        CheckpointBlockPublicationError::from,
                        || {
                            SourceDirectory::capture_for_path(
                                &self.source.root_path().join("objects"),
                            )
                            .map_err(|error| object_io("capture source block namespace", error))
                        },
                    )?);
                    return Ok(None);
                }
                if self.manifest_bytes.is_none() {
                    if self.manifest_reference.kind != ObjectKind::CheckpointBlockManifest
                        || self.manifest_reference.format_version != BLOCK_MANIFEST_FORMAT_VERSION
                    {
                        return Err(CheckpointBlockPublicationError::Corrupt(
                            "candidate block manifest reference has the wrong kind or version",
                        ));
                    }
                    self.manifest_bytes = Some(ObjectBytes::new(self.manifest_reference, 8, work)?);
                    return Ok(None);
                }
                match self
                    .manifest_bytes
                    .as_mut()
                    .expect("owned manifest read")
                    .advance(&self.source, work)
                {
                    Ok(true) => self.phase = Phase::ParseManifest,
                    Ok(false) => {}
                    Err(error)
                        if !self.from_fallback && missing(&error) && self.fallback.is_some() =>
                    {
                        self.source = ImmutableObjectStore::open_existing(
                            self.fallback.take().expect("cold project namespace"),
                            crate::immutable_object::DEFAULT_MAX_OBJECT_BYTES,
                        );
                        self.from_fallback = true;
                        self.manifest_bytes = None;
                    }
                    Err(error) => return Err(error),
                }
            }
            Phase::ParseManifest => {
                let unit = work.start_unit()?;
                let manifest = checkpoint_block_manifest::decode(
                    &self
                        .manifest_bytes
                        .as_ref()
                        .expect("authenticated manifest")
                        .bytes,
                )?;
                if !manifest.spill_namespaces().is_empty() {
                    return Err(CheckpointBlockPublicationError::SpillClosureUnavailable);
                }
                self.manifest = Some(manifest);
                self.phase = Phase::TableInit;
                unit.finish();
            }
            Phase::TableInit => {
                let reference = self.manifest.as_ref().expect("decoded manifest").table();
                self.decoder = Some(
                    match TableDecoder::new(reference.byte_length as usize, work) {
                        Ok(decoder) => decoder,
                        Err(CheckpointOperationError::Work(error)) => return Err(error.into()),
                        Err(CheckpointOperationError::Operation(error)) => return Err(error.into()),
                    },
                );
                self.phase = Phase::TableRead;
            }
            Phase::TableRead => {
                if self.table_authentication.is_none() {
                    self.table_authentication = Some(ObjectAuthentication::open(
                        &self.source,
                        self.manifest.as_ref().expect("decoded manifest").table(),
                        work,
                    )?);
                    return Ok(None);
                }
                let decoder = self.decoder.as_mut().expect("admitted table decoder");
                if self
                    .table_authentication
                    .as_mut()
                    .expect("owned table authentication")
                    .advance(&self.source, work, |bytes| {
                        decoder.feed(bytes).map_err(codec_io)
                    })?
                {
                    self.phase = Phase::TableDone;
                }
            }
            Phase::TableDone => {
                let unit = work.start_unit()?;
                let (table, kinds, spills, memory) = self
                    .decoder
                    .take()
                    .expect("complete table decoder")
                    .finish()?;
                if spills {
                    drop(table);
                    drop(kinds);
                    drop(memory);
                    return Err(CheckpointBlockPublicationError::SpillClosureUnavailable);
                }
                self.table_memory = memory;
                self.table = Some(PublishedCheckpointBlockTable {
                    table,
                    reference: self.manifest.as_ref().expect("decoded manifest").table(),
                });
                self.kinds = kinds;
                self.phase = if self.from_fallback {
                    Phase::CopyBlocks
                } else {
                    Phase::Descriptors
                };
                unit.finish();
            }
            Phase::CopyBlocks => {
                let table = self.table.as_ref().expect("authenticated table");
                if let Some(entry) = table.table.entries().get(self.copy_cursor) {
                    if self.copying.is_none() {
                        self.copying = Some(ObjectCopy::new(entry.block, work)?);
                        return Ok(None);
                    }
                    if self.copying.as_mut().expect("owned block copy").advance(
                        &self.source,
                        &mut self.target,
                        work,
                    )? {
                        self.copying = None;
                        self.copy_cursor += 1;
                    }
                } else {
                    let unit = work.start_unit()?;
                    self.wire_memory
                        .reserve(table.reference.byte_length as usize + 4096, work)?;
                    let table = self.table.take().expect("owned validated table");
                    self.table_encoder = Some(TablePreparation::new(table.table.into_entries())?);
                    self.phase = Phase::EncodeTable;
                    unit.finish();
                }
            }
            Phase::EncodeTable => {
                let encoder = self
                    .table_encoder
                    .as_mut()
                    .expect("retained table encoding");
                encoder.prepare(work)?;
                let unit = work.start_unit()?;
                if encoder.next_entry()?.is_some() {
                    encoder.accept_entry()?;
                } else {
                    let (table, bytes) = encoder.finish()?;
                    self.table = Some(PublishedCheckpointBlockTable {
                        table,
                        reference: self.manifest.as_ref().expect("decoded manifest").table(),
                    });
                    self.table_publication = Some(ObjectPublication::new(
                        ObjectKind::CheckpointBlockTable,
                        BLOCK_TABLE_FORMAT_VERSION,
                        bytes,
                    )?);
                    self.table_encoder = None;
                    self.phase = Phase::PublishTable;
                }
                unit.finish();
            }
            Phase::PublishTable => {
                if let Some((reference, _)) = self
                    .table_publication
                    .as_mut()
                    .expect("owned table publication")
                    .advance(&mut self.target, work)?
                {
                    if reference != self.manifest.as_ref().expect("decoded manifest").table() {
                        return Err(CheckpointBlockPublicationError::Corrupt(
                            "copied table identity differs from authenticated source",
                        ));
                    }
                    self.table_publication = None;
                    self.wire_memory = Default::default();
                    self.phase = Phase::Descriptors;
                }
            }
            Phase::Descriptors => {
                let table = self.table.as_ref().expect("authenticated table");
                if let Some(kind) = self.kinds.iter().nth(self.descriptors.len()).copied() {
                    let descriptor = self.descriptor.get_or_insert_with(|| {
                        DescriptorPreparation::for_verification(
                            kind,
                            table.reference,
                            self.from_fallback,
                        )
                    });
                    let receipt = match descriptor.advance_verification(
                        table,
                        &self.source,
                        &mut self.target,
                        work,
                    ) {
                        Ok(result) => result,
                        Err(CheckpointOperationError::Work(error)) => return Err(error.into()),
                        Err(CheckpointOperationError::Operation(error)) => return Err(error.into()),
                    };
                    if let Some(receipt) = receipt {
                        self.descriptors.push(receipt);
                        self.descriptor = None;
                    }
                } else {
                    self.phase = Phase::Binding;
                }
            }
            Phase::Binding => {
                let unit = work.start_unit()?;
                self.manifest
                    .as_ref()
                    .expect("decoded manifest")
                    .verify_descriptor_receipts(
                        self.table.as_ref().expect("authenticated table").reference,
                        &self.kinds,
                        &self.descriptors,
                    )?;
                if self.from_fallback {
                    self.manifest_publication = Some(ObjectPublication::new(
                        ObjectKind::CheckpointBlockManifest,
                        BLOCK_MANIFEST_FORMAT_VERSION,
                        std::mem::take(
                            &mut self
                                .manifest_bytes
                                .as_mut()
                                .expect("owned authenticated manifest")
                                .bytes,
                        ),
                    )?);
                    self.phase = Phase::PublishManifest;
                } else {
                    self.phase = Phase::NamespaceCheck;
                }
                unit.finish();
            }
            Phase::PublishManifest => {
                if let Some((reference, _)) = self
                    .manifest_publication
                    .as_mut()
                    .expect("owned manifest publication")
                    .advance(&mut self.target, work)?
                {
                    if reference != self.manifest_reference {
                        return Err(CheckpointBlockPublicationError::Corrupt(
                            "copied manifest identity differs from authenticated source",
                        ));
                    }
                    self.manifest_publication = None;
                    self.phase = Phase::NamespaceCheck;
                }
            }
            Phase::NamespaceCheck => {
                let (namespace, root) = if self.namespace_cursor == 0 {
                    (
                        self.namespace
                            .as_deref()
                            .expect("original target namespace"),
                        self.target.root_path(),
                    )
                } else if self.namespace_cursor == 1 && self.from_fallback {
                    (
                        self.source_namespace
                            .as_ref()
                            .expect("original source namespace"),
                        self.source.root_path(),
                    )
                } else {
                    self.phase = Phase::Ready;
                    return Ok(None);
                };
                BlockWork(Some(work)).block(CheckpointBlockPublicationError::from, || {
                    if !namespace
                        .matches_namespace(&root.join("objects"))
                        .map_err(|error| {
                            object_io("revalidate block verification namespace", error)
                        })?
                    {
                        return Err(CheckpointBlockPublicationError::Corrupt(
                            "block verification namespace changed during preparation",
                        ));
                    }
                    Ok(())
                })?;
                self.namespace_cursor += 1;
            }
            Phase::Ready => {
                if self.result.is_none() {
                    self.manifest = None;
                    self.manifest_bytes = None;
                    self.table_authentication = None;
                    self.table = None;
                    self.table_memory = Default::default();
                    self.descriptors = Vec::new();
                    self.result = Some(Arc::new(VerifiedGeneration {
                        manifest: self.manifest_reference,
                        namespace: Arc::clone(
                            self.namespace.as_ref().expect("original target namespace"),
                        ),
                        _memory: std::mem::take(&mut self.fixed_memory),
                    }));
                }
                return Ok(self.result.clone());
            }
        }
        work.checkpoint()?;
        Ok(None)
    }
}

#[cfg(all(test, any(unix, windows)))]
mod tests;
