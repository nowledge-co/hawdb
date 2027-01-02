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

//! Publishing planned checkpoint blocks into the immutable object namespace.
//!
//! A caller streams canonical plans through [`publish_checkpoint_block_plan`]
//! into one shared [`CheckpointBlockEntries`] budget. Each block is published
//! and synchronized before its compact entry is retained, and the entry budget
//! refuses the next block before it would exceed the table codec's entry
//! limit. A failed plan rolls its entries back, so only complete plan results
//! can reach table publication. [`publish_checkpoint_block_table`] then
//! authenticates every entry against its stored block header and publishes one
//! ordered [`CheckpointBlockTable`] object.
//! [`publish_checkpoint_block_generation`] composes the complete generation:
//! table, one paged descriptor per block kind and the generation
//! manifest binding them.
//!
//! Encoded block bytes are dropped as soon as their publication returns; only
//! table entries (block identity, range, part, count and spill namespace) are
//! retained. These primitives publish objects without selecting a generation.
//! Opt-in canonical checkpoint preparation binds the completed generation in
//! the durable manifest; retained-root expansion and the block reader follow
//! that binding. Spill-dependent checkpoints retain the monolithic layout.

use crate::checkpoint_block::{self, CheckpointBlockKind};
use crate::checkpoint_block_descriptor::{self, CheckpointBlockDescriptorError};
use crate::checkpoint_block_manifest::{
    self, CheckpointBlockDescriptorReference, CheckpointBlockManifest,
    CheckpointBlockManifestError, BLOCK_MANIFEST_DIGEST_BYTES, BLOCK_MANIFEST_FORMAT_VERSION,
    BLOCK_MANIFEST_HEADER_BYTES, MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES,
};
use crate::checkpoint_block_payload::{self, CheckpointBlockPayloadError, CheckpointBlockRecord};
use crate::checkpoint_block_plan::{CheckpointBlockPlanError, CheckpointBlockPlanner};
use crate::checkpoint_block_table::{
    self, CheckpointBlockEntry, CheckpointBlockTable, CheckpointBlockTableError,
    BLOCK_TABLE_FORMAT_VERSION, MAX_CHECKPOINT_BLOCK_TABLE_ENTRIES,
};
use crate::immutable_object::{
    ImmutableObjectError, ImmutableObjectStore, ObjectKind, ObjectReference, PublishOutcome,
};
use std::fmt::{self, Display, Formatter};

mod verification;
pub(crate) use verification::{GenerationVerification, VerifiedGeneration};

mod preparation;
pub(crate) use preparation::{GenerationPreparation, InlineTableReceipt};

/// Test faults at each block-generation publication boundary. Each fires once.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointBlockPublicationFailpoint {
    AfterBlock,
    AfterTable,
    AfterDescriptorPage,
    AfterManifest,
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static CHECKPOINT_BLOCK_PUBLICATION_FAILPOINT:
        std::cell::Cell<Option<CheckpointBlockPublicationFailpoint>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn set_checkpoint_block_publication_failpoint(
    failpoint: Option<CheckpointBlockPublicationFailpoint>,
) {
    CHECKPOINT_BLOCK_PUBLICATION_FAILPOINT.with(|slot| slot.set(failpoint));
}

fn block_publication_failpoint(
    point: CheckpointBlockPublicationFailpoint,
) -> Result<(), CheckpointBlockPublicationError> {
    #[cfg(any(test, feature = "test-support"))]
    if CHECKPOINT_BLOCK_PUBLICATION_FAILPOINT.with(|slot| {
        let fire = slot.get() == Some(point);
        if fire {
            slot.set(None);
        }
        fire
    }) {
        return Err(CheckpointBlockPublicationError::Corrupt(
            "injected checkpoint block publication failure",
        ));
    }
    let _ = point;
    Ok(())
}

/// Shared, bounded entry list for one generation table. Node and relationship
/// plans append to the same list so the combined limit is enforced before any
/// block beyond it is published.
#[derive(Debug)]
pub struct CheckpointBlockEntries {
    entries: Vec<CheckpointBlockEntry>,
    limit: usize,
}

impl Default for CheckpointBlockEntries {
    fn default() -> Self {
        Self::new()
    }
}

impl CheckpointBlockEntries {
    pub fn new() -> Self {
        Self::with_capacity(Vec::new(), MAX_CHECKPOINT_BLOCK_TABLE_ENTRIES)
            .expect("an empty entry list is within the table limit")
    }

    /// Creates a budget from already-published or carried entries, for example
    /// when a generation reuses blocks from an older table. The table codec
    /// still validates ordering, overlaps and block bounds at publication.
    pub fn from_entries(
        entries: Vec<CheckpointBlockEntry>,
    ) -> Result<Self, CheckpointBlockPublicationError> {
        Self::with_capacity(entries, MAX_CHECKPOINT_BLOCK_TABLE_ENTRIES)
    }

    fn with_capacity(
        entries: Vec<CheckpointBlockEntry>,
        limit: usize,
    ) -> Result<Self, CheckpointBlockPublicationError> {
        if entries.len() > limit {
            return Err(CheckpointBlockPublicationError::EntryLimitExceeded { max: limit });
        }
        Ok(Self { entries, limit })
    }

    #[cfg(test)]
    pub(crate) fn with_limit(limit: usize) -> Self {
        Self {
            entries: Vec::new(),
            limit,
        }
    }

    pub fn entries(&self) -> &[CheckpointBlockEntry] {
        &self.entries
    }

    pub fn into_entries(self) -> Vec<CheckpointBlockEntry> {
        self.entries
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn remaining(&self) -> usize {
        self.limit.saturating_sub(self.entries.len())
    }

    pub(crate) fn reserve_next_with_work(
        &mut self,
        memory: &mut Option<Box<dyn hawdb_core::RuntimeMemoryPermit>>,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<(), crate::background::CheckpointWorkError> {
        if self.entries.len() < self.limit {
            let required = self.entries.len().saturating_add(1);
            crate::background::reserve_checkpoint_vector(
                &mut self.entries,
                required,
                memory,
                work,
            )?;
        }
        Ok(())
    }

    fn ensure_capacity(&self) -> Result<(), CheckpointBlockPublicationError> {
        if self.entries.len() >= self.limit {
            return Err(CheckpointBlockPublicationError::EntryLimitExceeded { max: self.limit });
        }
        Ok(())
    }

    fn push(&mut self, entry: CheckpointBlockEntry) {
        debug_assert!(self.entries.len() < self.limit);
        self.entries.push(entry);
    }

    fn truncate(&mut self, len: usize) {
        debug_assert!(len <= self.entries.len());
        self.entries.truncate(len);
    }
}

/// Compact result of publishing one plan's blocks. It intentionally keeps only
/// counters; entries live in the caller's shared budget.
#[derive(Debug)]
pub struct PublishedCheckpointBlocks {
    kind: CheckpointBlockKind,
    published_blocks: u64,
    reused_blocks: u64,
}

impl PublishedCheckpointBlocks {
    pub fn kind(&self) -> CheckpointBlockKind {
        self.kind
    }

    pub fn published_blocks(&self) -> u64 {
        self.published_blocks
    }

    pub fn reused_blocks(&self) -> u64 {
        self.reused_blocks
    }
}

/// A published block generation: table, per-kind descriptors and generation
/// manifest. The durable checkpoint manifest does not select it yet.
#[derive(Debug, Clone)]
pub struct PublishedCheckpointBlockGeneration {
    generation: u64,
    table: ObjectReference,
    descriptors: Vec<CheckpointBlockDescriptorReference>,
    manifest: ObjectReference,
}

impl PublishedCheckpointBlockGeneration {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn table(&self) -> ObjectReference {
        self.table
    }

    pub fn descriptors(&self) -> &[CheckpointBlockDescriptorReference] {
        &self.descriptors
    }

    pub fn manifest(&self) -> ObjectReference {
        self.manifest
    }
}

/// Metadata-only generation closure. Data blocks are listed but not read;
/// reclamation and backup use this to retain reachability without scanning
/// block payloads.
#[derive(Debug)]
pub struct CheckpointBlockGenerationReferences {
    generation: u64,
    table: ObjectReference,
    descriptors: Vec<CheckpointBlockDescriptorReference>,
    manifest: ObjectReference,
    blocks: Vec<ObjectReference>,
    descriptor_pages: Vec<ObjectReference>,
    block_count: u64,
    table_data: CheckpointBlockTable,
}

impl CheckpointBlockGenerationReferences {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn table(&self) -> ObjectReference {
        self.table
    }

    pub fn descriptors(&self) -> &[CheckpointBlockDescriptorReference] {
        &self.descriptors
    }

    pub fn manifest(&self) -> ObjectReference {
        self.manifest
    }

    pub fn blocks(&self) -> &[ObjectReference] {
        &self.blocks
    }

    pub fn descriptor_pages(&self) -> &[ObjectReference] {
        &self.descriptor_pages
    }

    pub fn block_count(&self) -> u64 {
        self.block_count
    }

    pub fn table_data(&self) -> &CheckpointBlockTable {
        &self.table_data
    }
}

/// A fully enumerated and verified generation closure. Descriptor pages are
/// the extra objects that backup, scrub and reclamation must retain.
#[derive(Debug)]
pub struct VerifiedCheckpointBlockGeneration {
    generation: u64,
    table: ObjectReference,
    descriptors: Vec<CheckpointBlockDescriptorReference>,
    manifest: ObjectReference,
    descriptor_pages: Vec<ObjectReference>,
    blocks: Vec<ObjectReference>,
    block_count: u64,
}

impl VerifiedCheckpointBlockGeneration {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn table(&self) -> ObjectReference {
        self.table
    }

    pub fn descriptors(&self) -> &[CheckpointBlockDescriptorReference] {
        &self.descriptors
    }

    pub fn manifest(&self) -> ObjectReference {
        self.manifest
    }

    pub fn descriptor_pages(&self) -> &[ObjectReference] {
        &self.descriptor_pages
    }

    /// Content-addressed data blocks referenced by the table, deduplicated.
    pub fn blocks(&self) -> &[ObjectReference] {
        &self.blocks
    }

    pub fn block_count(&self) -> u64 {
        self.block_count
    }
}

#[derive(Debug)]
pub struct PublishedCheckpointBlockTable {
    table: CheckpointBlockTable,
    reference: ObjectReference,
}

impl PublishedCheckpointBlockTable {
    pub fn table(&self) -> &CheckpointBlockTable {
        &self.table
    }

    pub fn reference(&self) -> ObjectReference {
        self.reference
    }
}

#[derive(Debug)]
pub enum CheckpointBlockPublicationError {
    Work(crate::background::CheckpointWorkError),
    Plan(CheckpointBlockPlanError),
    Table(CheckpointBlockTableError),
    Block(checkpoint_block::CheckpointBlockError),
    Payload(CheckpointBlockPayloadError),
    Descriptor(CheckpointBlockDescriptorError),
    Manifest(CheckpointBlockManifestError),
    Object(ImmutableObjectError),
    SpillClosureUnavailable,
    Corrupt(&'static str),
    EntryLimitExceeded { max: usize },
    MetadataBudgetExceeded,
}

impl CheckpointBlockPublicationError {
    pub(crate) fn into_checkpoint_read_error(self) -> hawdb_core::HawDBError {
        let error = match self {
            Self::Work(error) => return hawdb_core::HawDBError::from_storage_error(error),
            error => error,
        };
        match hawdb_core::HawDBError::from_storage_error(error) {
            hawdb_core::HawDBError::Storage(message) => {
                hawdb_core::HawDBError::StorageIntegrity(message)
            }
            error => error,
        }
    }
}

impl Display for CheckpointBlockPublicationError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Work(error) => Display::fmt(error, formatter),
            Self::Plan(error) => Display::fmt(error, formatter),
            Self::Table(error) => Display::fmt(error, formatter),
            Self::Block(error) => Display::fmt(error, formatter),
            Self::Payload(error) => Display::fmt(error, formatter),
            Self::Descriptor(error) => Display::fmt(error, formatter),
            Self::Manifest(error) => Display::fmt(error, formatter),
            Self::Object(error) => Display::fmt(error, formatter),
            Self::SpillClosureUnavailable => {
                formatter.write_str("checkpoint block generation has unverified spill namespaces")
            }
            Self::Corrupt(message) => formatter.write_str(message),
            Self::EntryLimitExceeded { max } => write!(
                formatter,
                "checkpoint block table would exceed its {max}-entry limit"
            ),
            Self::MetadataBudgetExceeded => {
                formatter.write_str("checkpoint block generation metadata budget exceeded")
            }
        }
    }
}

impl std::error::Error for CheckpointBlockPublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Work(error) => Some(error),
            Self::Plan(error) => Some(error),
            Self::Table(error) => Some(error),
            Self::Block(error) => Some(error),
            Self::Payload(error) => Some(error),
            Self::Descriptor(error) => Some(error),
            Self::Manifest(error) => Some(error),
            Self::Object(error) => Some(error),
            _ => None,
        }
    }
}

impl From<crate::background::CheckpointWorkError> for CheckpointBlockPublicationError {
    fn from(error: crate::background::CheckpointWorkError) -> Self {
        Self::Work(error)
    }
}

impl From<CheckpointBlockPlanError> for CheckpointBlockPublicationError {
    fn from(error: CheckpointBlockPlanError) -> Self {
        Self::Plan(error)
    }
}

impl From<CheckpointBlockTableError> for CheckpointBlockPublicationError {
    fn from(error: CheckpointBlockTableError) -> Self {
        Self::Table(error)
    }
}

impl From<checkpoint_block::CheckpointBlockError> for CheckpointBlockPublicationError {
    fn from(error: checkpoint_block::CheckpointBlockError) -> Self {
        Self::Block(error)
    }
}

impl From<CheckpointBlockPayloadError> for CheckpointBlockPublicationError {
    fn from(error: CheckpointBlockPayloadError) -> Self {
        Self::Payload(error)
    }
}

impl From<CheckpointBlockDescriptorError> for CheckpointBlockPublicationError {
    fn from(error: CheckpointBlockDescriptorError) -> Self {
        match error {
            CheckpointBlockDescriptorError::MetadataBudgetExceeded => Self::MetadataBudgetExceeded,
            other => Self::Descriptor(other),
        }
    }
}

impl From<CheckpointBlockManifestError> for CheckpointBlockPublicationError {
    fn from(error: CheckpointBlockManifestError) -> Self {
        Self::Manifest(error)
    }
}

impl From<ImmutableObjectError> for CheckpointBlockPublicationError {
    fn from(error: ImmutableObjectError) -> Self {
        Self::Object(error)
    }
}

/// Publishes every block of one plan into the shared entry budget. The next
/// block is refused before publication when the budget is exhausted.
///
/// Plan publication is atomic for the budget: on any error, entries appended
/// by this call are removed, so a failed plan can never leave a partial prefix
/// that a later table publication would accept. Blocks published before the
/// error remain unreferenced and are reused by a deterministic retry.
pub fn publish_checkpoint_block_plan<'a, I>(
    store: &mut ImmutableObjectStore,
    planner: CheckpointBlockPlanner<I>,
    entries: &mut CheckpointBlockEntries,
) -> Result<PublishedCheckpointBlocks, CheckpointBlockPublicationError>
where
    I: Iterator<Item = CheckpointBlockRecord<'a>>,
{
    let start = entries.len();
    let result = publish_checkpoint_block_plan_inner(store, planner, entries);
    if result.is_err() {
        entries.truncate(start);
    }
    result
}

/// Publishes one already-encoded block and retains its compact table entry.
/// The encoded block header must exactly match `entry`; a mismatch is refused
/// before publication so a caller cannot publish an unreachable object.
pub fn publish_checkpoint_block_encoded(
    store: &mut ImmutableObjectStore,
    encoded: &[u8],
    entry: CheckpointBlockEntry,
    entries: &mut CheckpointBlockEntries,
) -> Result<PublishOutcome, CheckpointBlockPublicationError> {
    entries.ensure_capacity()?;
    let block = checkpoint_block::decode(encoded)?;
    let header = block.header();
    if header.kind != entry.kind
        || header.bucket_start != entry.bucket_start
        || header.bucket_end != entry.bucket_end
        || header.part != entry.part
        || header.record_count != entry.record_count
        || header.spill_namespace != entry.spill_namespace
        || block.object_reference() != entry.block
    {
        return Err(CheckpointBlockPublicationError::Corrupt(
            "encoded checkpoint block header does not match its table entry",
        ));
    }
    let outcome = store.publish(entry.block, encoded)?;
    block_publication_failpoint(CheckpointBlockPublicationFailpoint::AfterBlock)?;
    entries.push(entry);
    Ok(outcome)
}

fn publish_checkpoint_block_plan_inner<'a, I>(
    store: &mut ImmutableObjectStore,
    planner: CheckpointBlockPlanner<I>,
    entries: &mut CheckpointBlockEntries,
) -> Result<PublishedCheckpointBlocks, CheckpointBlockPublicationError>
where
    I: Iterator<Item = CheckpointBlockRecord<'a>>,
{
    let kind = planner.kind();
    let mut published_blocks = 0u64;
    let mut reused_blocks = 0u64;
    for block in planner {
        let block = block?;
        entries.ensure_capacity()?;
        match store.publish(block.entry().block, block.encoded())? {
            PublishOutcome::Published => published_blocks += 1,
            PublishOutcome::Reused => reused_blocks += 1,
        }
        entries.push(*block.entry());
    }
    Ok(PublishedCheckpointBlocks {
        kind,
        published_blocks,
        reused_blocks,
    })
}

/// Authenticates every entry against its published block header, then
/// publishes one ordered generation table. The caller must retain custody of
/// the referenced blocks until this returns; the object store performs no
/// concurrent reclamation, and carried blocks from an older generation are
/// authenticated the same way as newly published ones.
/// Publishes one complete block generation: the ordered table, one paged
/// descriptor per block kind, and the generation manifest binding all of them.
/// Blocks must already be published through `publish_checkpoint_block_plan`.
/// The table is published first, then descriptor pages, then the manifest; a
/// failure leaves only unreferenced objects behind.
///
/// Generations whose blocks name an immutable spill namespace are refused
/// until spill-artifact publication and closure verification are available;
/// the manifest binding alone cannot authenticate that dependency.
pub fn publish_checkpoint_block_generation(
    store: &mut ImmutableObjectStore,
    generation: u64,
    source_commit_epoch: u64,
    entries: CheckpointBlockEntries,
) -> Result<PublishedCheckpointBlockGeneration, CheckpointBlockPublicationError> {
    if entries
        .entries()
        .iter()
        .any(|entry| entry.spill_namespace.is_some())
    {
        // Spill namespaces are content-addressed artifacts with their own
        // authenticated closure. Until that closure can be published and
        // retained here, a generation must not claim to be complete.
        return Err(CheckpointBlockPublicationError::SpillClosureUnavailable);
    }
    let published_table = publish_checkpoint_block_table(store, entries)?;
    block_publication_failpoint(CheckpointBlockPublicationFailpoint::AfterTable)?;
    let table_reference = published_table.reference();
    let table = published_table.table();
    let kinds: std::collections::BTreeSet<_> =
        table.entries().iter().map(|entry| entry.kind).collect();
    let mut descriptors = Vec::with_capacity(kinds.len());
    for kind in kinds {
        let built = checkpoint_block_descriptor::build(kind, table)?;
        let published = checkpoint_block_descriptor::publish(store, built)?;
        block_publication_failpoint(CheckpointBlockPublicationFailpoint::AfterDescriptorPage)?;
        descriptors.push(CheckpointBlockDescriptorReference::new(
            kind,
            published.root(),
        ));
    }
    let manifest = checkpoint_block_manifest::from_table_and_descriptors(
        store,
        generation,
        source_commit_epoch,
        table,
        descriptors.clone(),
    )?;
    let encoded = checkpoint_block_manifest::encode(&manifest)?;
    let manifest_reference = ObjectReference::for_bytes(
        ObjectKind::CheckpointBlockManifest,
        BLOCK_MANIFEST_FORMAT_VERSION,
        &encoded,
    );
    store.publish(manifest_reference, &encoded)?;
    block_publication_failpoint(CheckpointBlockPublicationFailpoint::AfterManifest)?;
    Ok(PublishedCheckpointBlockGeneration {
        generation,
        table: table_reference,
        descriptors,
        manifest: manifest_reference,
    })
}

fn charge_metadata(budget: &mut u64, bytes: u64) -> Result<(), CheckpointBlockPublicationError> {
    if *budget < bytes {
        return Err(CheckpointBlockPublicationError::MetadataBudgetExceeded);
    }
    *budget -= bytes;
    Ok(())
}

/// Enumerates a generation closure without reading data blocks. Manifest,
/// table identity, descriptor roots and every descriptor page are verified;
/// the returned block references are the reachability set for reclamation and
/// backup.
pub fn checkpoint_block_generation_references(
    store: &ImmutableObjectStore,
    manifest_reference: ObjectReference,
) -> Result<CheckpointBlockGenerationReferences, CheckpointBlockPublicationError> {
    let mut budget = u64::MAX;
    checkpoint_block_generation_references_with_budget(store, manifest_reference, &mut budget)
}

/// [`checkpoint_block_generation_references`] charging every manifest, table
/// and descriptor-page byte against `budget` before reading it. Exhaustion
/// returns [`CheckpointBlockPublicationError::MetadataBudgetExceeded`] without
/// reading the remaining closure.
pub fn checkpoint_block_generation_references_with_budget(
    store: &ImmutableObjectStore,
    manifest_reference: ObjectReference,
    budget: &mut u64,
) -> Result<CheckpointBlockGenerationReferences, CheckpointBlockPublicationError> {
    let minimum_manifest_bytes = (BLOCK_MANIFEST_HEADER_BYTES + BLOCK_MANIFEST_DIGEST_BYTES) as u64;
    if manifest_reference.kind != ObjectKind::CheckpointBlockManifest
        || manifest_reference.format_version != BLOCK_MANIFEST_FORMAT_VERSION
        || manifest_reference.byte_length < minimum_manifest_bytes
        || manifest_reference.byte_length > MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES
        || manifest_reference.sha256.as_bytes() == &[0; hawdb_integrity::SHA256_BYTES]
    {
        return Err(CheckpointBlockPublicationError::Corrupt(
            "checkpoint block generation manifest reference is outside the manifest bounds",
        ));
    }
    charge_metadata(budget, manifest_reference.byte_length)?;
    let manifest = checkpoint_block_manifest::decode(&store.read(manifest_reference)?)?;
    charge_metadata(budget, manifest.table().byte_length)?;
    let table_bytes = store.read(manifest.table())?;
    let table = checkpoint_block_table::decode(&table_bytes)?;
    checkpoint_block_manifest::verify(&manifest, store, &table)?;
    if !manifest.spill_namespaces().is_empty() {
        return Err(CheckpointBlockPublicationError::SpillClosureUnavailable);
    }
    let mut blocks = std::collections::BTreeSet::new();
    for entry in table.entries() {
        blocks.insert(entry.block);
    }
    let mut descriptor_pages = Vec::new();
    let mut block_count = 0u64;
    for descriptor in manifest.descriptors() {
        let closure = checkpoint_block_descriptor::verify_closure_with_budget(
            store,
            descriptor.reference(),
            manifest.table(),
            descriptor.kind(),
            budget,
        )?;
        descriptor_pages.extend_from_slice(closure.pages());
        block_count = block_count.checked_add(closure.block_count()).ok_or(
            CheckpointBlockPublicationError::Corrupt(
                "checkpoint block generation block count overflows u64",
            ),
        )?;
    }
    if block_count != table.entries().len() as u64 {
        return Err(CheckpointBlockPublicationError::Corrupt(
            "checkpoint block generation descriptors do not cover the complete table",
        ));
    }
    Ok(CheckpointBlockGenerationReferences {
        generation: manifest.generation(),
        table: manifest.table(),
        descriptors: manifest.descriptors().to_vec(),
        manifest: manifest_reference,
        blocks: blocks.into_iter().collect(),
        descriptor_pages,
        block_count,
        table_data: table,
    })
}

/// Reads and verifies a complete generation closure: manifest, table, every
/// referenced data block, descriptor roots and every directory/leaf page.
/// The returned block and page lists are the reclamation and backup closure
/// for the selected generation. Generations that name a spill namespace are
/// refused until the artifact and its complete closure can be verified.
pub fn verify_checkpoint_block_generation(
    store: &ImmutableObjectStore,
    manifest_reference: ObjectReference,
) -> Result<VerifiedCheckpointBlockGeneration, CheckpointBlockPublicationError> {
    let references = checkpoint_block_generation_references(store, manifest_reference)?;
    for entry in references.table_data.entries() {
        authenticate_entry(store, entry)?;
    }
    Ok(VerifiedCheckpointBlockGeneration {
        generation: references.generation,
        table: references.table,
        descriptors: references.descriptors,
        manifest: references.manifest,
        descriptor_pages: references.descriptor_pages,
        blocks: references.blocks,
        block_count: references.block_count,
    })
}

pub fn publish_checkpoint_block_table(
    store: &mut ImmutableObjectStore,
    entries: CheckpointBlockEntries,
) -> Result<PublishedCheckpointBlockTable, CheckpointBlockPublicationError> {
    let table = CheckpointBlockTable::new(entries.into_entries())?;
    for entry in table.entries() {
        authenticate_entry(store, entry)?;
    }
    let encoded = checkpoint_block_table::encode(&table)?;
    let reference = ObjectReference::for_bytes(
        ObjectKind::CheckpointBlockTable,
        BLOCK_TABLE_FORMAT_VERSION,
        &encoded,
    );
    store.publish(reference, &encoded)?;
    Ok(PublishedCheckpointBlockTable { table, reference })
}

fn authenticate_entry(
    store: &ImmutableObjectStore,
    entry: &CheckpointBlockEntry,
) -> Result<(), CheckpointBlockPublicationError> {
    let bytes = store.read(entry.block)?;
    authenticate_entry_bytes(entry, &bytes)
}

fn authenticate_entry_bytes(
    entry: &CheckpointBlockEntry,
    bytes: &[u8],
) -> Result<(), CheckpointBlockPublicationError> {
    let block = checkpoint_block::decode(bytes)?;
    let header = block.header();
    if header.kind != entry.kind
        || header.bucket_start != entry.bucket_start
        || header.bucket_end != entry.bucket_end
        || header.part != entry.part
        || header.record_count != entry.record_count
        || header.spill_namespace != entry.spill_namespace
    {
        return Err(CheckpointBlockPublicationError::Corrupt(
            "published checkpoint block header does not match its table entry",
        ));
    }
    let payload = checkpoint_block_payload::CheckpointBlockPayload::decode(
        block.payload(),
        header.record_count,
    )?;
    let mut records = payload.records();
    let first = records
        .next()
        .ok_or(CheckpointBlockPublicationError::Corrupt(
            "published checkpoint block payload contains no records",
        ))?;
    let mut last = first;
    for record in records {
        last = record;
    }
    if first.key() != entry.first_key || last.key() != entry.last_key {
        return Err(CheckpointBlockPublicationError::Corrupt(
            "published checkpoint block payload key range does not match its table entry",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
