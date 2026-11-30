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
//!
//! Encoded block bytes are dropped as soon as their publication returns; only
//! table entries (block identity, range, part, count and spill namespace) are
//! retained. Nothing here selects a generation or binds the table into a
//! durable manifest. Publication is not wired into checkpoint writing yet;
//! manifest integration remains in #2020.

use crate::checkpoint_block::{self, CheckpointBlockKind};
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
    Plan(CheckpointBlockPlanError),
    Table(CheckpointBlockTableError),
    Block(checkpoint_block::CheckpointBlockError),
    Payload(CheckpointBlockPayloadError),
    Object(ImmutableObjectError),
    Corrupt(&'static str),
    EntryLimitExceeded { max: usize },
}

impl Display for CheckpointBlockPublicationError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plan(error) => Display::fmt(error, formatter),
            Self::Table(error) => Display::fmt(error, formatter),
            Self::Block(error) => Display::fmt(error, formatter),
            Self::Payload(error) => Display::fmt(error, formatter),
            Self::Object(error) => Display::fmt(error, formatter),
            Self::Corrupt(message) => formatter.write_str(message),
            Self::EntryLimitExceeded { max } => write!(
                formatter,
                "checkpoint block table would exceed its {max}-entry limit"
            ),
        }
    }
}

impl std::error::Error for CheckpointBlockPublicationError {}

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
    let block = checkpoint_block::decode(&bytes)?;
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
