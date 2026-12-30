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

//! One generation operation owns these accounts across all of its build stages.

use crate::build_control::checkpoint;
use crate::error::{HawDBError, Result};
use crate::SearchDocument;
use crate::SearchProjectionRow;
use hawdb_core::{RuntimeMemoryPermit, RuntimeTaskContext};
use hawdb_executor::{QueryMemoryAccount, QueryMemoryClass, QueryMemoryLease, QueryMemoryLedger};
use std::borrow::Borrow;
use std::mem::size_of;
use std::num::NonZeroUsize;
use std::ops::Deref;

// Conservative B-tree node/split allowances, not allocator or RSS measurements.
pub(crate) const MAP_ENTRY_BYTES: usize = 2048;
pub(crate) const SET_ENTRY_BYTES: usize = 1024;
// Allowance for the three fixed build accounts and their shared ledger metadata.
// Retained owners must cover it after the operation's working grant is released.
pub(crate) const ACCOUNT_METADATA_BYTES: usize = 4096;
pub(crate) const SPOOL_BUFFER_BYTES: usize = 8192;

// Std B-tree layout: B = 6, so a node holds at most 11 entries and every
// non-root node keeps at least 5 after any insert or removal; an internal node
// adds 12 edge pointers and every non-root internal node has at least 6 edges.
const BTREE_CAPACITY: usize = 11;
const BTREE_MIN_ENTRIES: usize = 5;
const BTREE_MIN_EDGES: usize = 6;

const fn btree_leaf_bytes(key: usize, value: usize) -> usize {
    // Parent pointer, parent index and length fit in 16 bytes; round the
    // arrays up to the node's 8-byte alignment.
    (16 + BTREE_CAPACITY * (key + value)).div_ceil(8) * 8
}

const fn btree_internal_bytes(key: usize, value: usize) -> usize {
    btree_leaf_bytes(key, value) + (BTREE_CAPACITY + 1) * size_of::<usize>()
}

/// Worst-case node bytes one entry of a std `BTreeMap<K, V>` (or
/// `BTreeSet<K>`, with `value == 0`) retains, excluding owned key/value heap
/// payloads such as `String` capacity. Every leaf except the root holds at
/// least 5 entries, and internal nodes number at most one per 30 entries plus
/// the root (one per 25 is charged). With [`btree_root_bytes`] charged once
/// per tree, this bounds the requested node capacity at minimum occupancy;
/// sequentially built trees occupy about 6-11 entries per node, so typical
/// charges are 1-2 times the live node bytes. Derived from the std layout, not
/// measured: `out_of_core::tests::admitted_working` checks it against live
/// allocations. `BTreeMap<String, f64>` charges 93 bytes and
/// `BTreeSet<String>` 72 bytes per entry, against [`MAP_ENTRY_BYTES`] and
/// [`SET_ENTRY_BYTES`] for unrelated build-time owners.
pub(crate) const fn btree_entry_bytes(key: usize, value: usize) -> usize {
    btree_leaf_bytes(key, value).div_ceil(BTREE_MIN_ENTRIES)
        + btree_internal_bytes(key, value).div_ceil(BTREE_MIN_ENTRIES * BTREE_MIN_EDGES - 5)
}

/// One root node, which may hold fewer than the minimum entries (or none after
/// removals). Charged once per tree alongside [`btree_entry_bytes`].
pub(crate) const fn btree_root_bytes(key: usize, value: usize) -> usize {
    btree_internal_bytes(key, value)
}

/// Query score maps (`BTreeMap<String, f64>`): node bytes per entry and root.
pub(crate) const SCORE_MAP_ENTRY_BYTES: usize =
    btree_entry_bytes(size_of::<String>(), size_of::<f64>());
pub(crate) const SCORE_MAP_ROOT_BYTES: usize =
    btree_root_bytes(size_of::<String>(), size_of::<f64>());
/// Query ID sets (`BTreeSet<String>`): node bytes per entry and root.
pub(crate) const ID_SET_ENTRY_BYTES: usize = btree_entry_bytes(size_of::<String>(), 0);
pub(crate) const ID_SET_ROOT_BYTES: usize = btree_root_bytes(size_of::<String>(), 0);
/// Query rankings (`BTreeMap<&str, usize>`): node bytes per entry and root.
pub(crate) const RANK_MAP_ENTRY_BYTES: usize =
    btree_entry_bytes(size_of::<&str>(), size_of::<usize>());
pub(crate) const RANK_MAP_ROOT_BYTES: usize =
    btree_root_bytes(size_of::<&str>(), size_of::<usize>());

pub(crate) mod capacity;
pub(crate) mod compression;
pub(crate) mod decoder;
pub(crate) mod directory;
pub(crate) mod path;
pub(crate) mod read;
pub(crate) mod reserved;
pub(crate) mod shared;

#[derive(Debug)]
pub(crate) enum HostMemoryReservation {
    Retained(hawdb_qos::RuntimeRetainedMemory),
    Incremental(Box<dyn RuntimeMemoryPermit>),
}

impl HostMemoryReservation {
    /// Reserves `bytes` against an incremental maintenance work owner's
    /// up-front floor when present, otherwise directly against the governor.
    pub(crate) fn reserve(
        permit: &hawdb_qos::RuntimePermit,
        bytes: u64,
    ) -> std::result::Result<Self, hawdb_qos::RuntimeAdmissionError> {
        if let Some(incremental) = permit.reserve_incremental_maintenance_memory(bytes)? {
            return Ok(Self::Incremental(incremental));
        }
        permit.reserve_retained_memory(bytes).map(Self::Retained)
    }
}

/// Host runtime permit reference carried by [`BuildMemory`].
///
/// Backed by a single `Arc` so `Option<HostAdmission>` retains the exact pointer
/// size of `Option<Arc<RuntimePermit>>` while supporting both fixed permits and
/// cooperatively yieldable slots (#2494).
#[derive(Debug, Clone)]
pub(crate) struct HostAdmission(std::sync::Arc<HostAdmissionInner>);

#[derive(Debug)]
enum HostAdmissionInner {
    Fixed(std::sync::Arc<hawdb_qos::RuntimePermit>),
    Managed(HostAdmissionSlot),
}

impl HostAdmission {
    pub(crate) fn fixed(permit: std::sync::Arc<hawdb_qos::RuntimePermit>) -> Self {
        Self(std::sync::Arc::new(HostAdmissionInner::Fixed(permit)))
    }

    pub(crate) fn managed(slot: HostAdmissionSlot) -> Self {
        Self(std::sync::Arc::new(HostAdmissionInner::Managed(slot)))
    }

    pub(crate) fn current(&self) -> Option<std::sync::Arc<hawdb_qos::RuntimePermit>> {
        match &*self.0 {
            HostAdmissionInner::Fixed(permit) => Some(std::sync::Arc::clone(permit)),
            HostAdmissionInner::Managed(slot) => slot.current(),
        }
    }
}

impl From<std::sync::Arc<hawdb_qos::RuntimePermit>> for HostAdmission {
    fn from(permit: std::sync::Arc<hawdb_qos::RuntimePermit>) -> Self {
        Self::fixed(permit)
    }
}

/// Shared slot holding the active `RuntimePermit` while a cooperatively
/// yielding operation is running; cleared across `pause()` / `resume_queued()`
/// so no clone prevents the permit from dropping immediately.
#[derive(Debug, Clone, Default)]
pub struct HostAdmissionSlot {
    permit: std::sync::Arc<std::sync::RwLock<Option<std::sync::Arc<hawdb_qos::RuntimePermit>>>>,
}

impl HostAdmissionSlot {
    pub fn new(permit: std::sync::Arc<hawdb_qos::RuntimePermit>) -> Self {
        Self {
            permit: std::sync::Arc::new(std::sync::RwLock::new(Some(permit))),
        }
    }

    pub fn current(&self) -> Option<std::sync::Arc<hawdb_qos::RuntimePermit>> {
        self.permit
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn clear(&self) {
        *self
            .permit
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }

    pub fn set(&self, permit: std::sync::Arc<hawdb_qos::RuntimePermit>) {
        *self
            .permit
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(permit);
    }
}

#[derive(Debug, Clone)]
pub(crate) struct BuildMemory {
    pub(crate) ledger: QueryMemoryLedger,
    pub(crate) input: QueryMemoryAccount,
    pub(crate) spool: QueryMemoryAccount,
    pub(crate) retained: QueryMemoryAccount,
    pub(crate) host_admission: Option<HostAdmission>,
}

impl BuildMemory {
    pub(crate) fn new(task: &RuntimeTaskContext) -> Result<Self> {
        checkpoint(task)?;
        let limit = task
            .memory_reservation()
            .map_or(Ok(usize::MAX), |reservation| {
                usize::try_from(reservation.memory_bytes()).map_err(|_| {
                    HawDBError::Execution(
                        "search build memory reservation does not fit the address space".into(),
                    )
                })
            })?;
        let limit = NonZeroUsize::new(limit).ok_or_else(|| {
            HawDBError::Execution("search build has no admitted working memory".into())
        })?;
        let ledger = QueryMemoryLedger::new(limit);
        // The ledger retains account metadata until operation end. Reuse these
        // accounts for every record and clone them when work crosses stages.
        let input = ledger.account(
            QueryMemoryClass::PipelineBatch,
            "search build documents",
            limit,
        );
        let spool = ledger.account(QueryMemoryClass::SpillStaging, "search build spool", limit);
        let retained = ledger.account(QueryMemoryClass::BlockingState, "search build state", limit);
        Ok(Self {
            ledger,
            input,
            spool,
            retained,
            host_admission: None,
        })
    }

    pub(crate) fn is_host_governed(&self) -> bool {
        self.host_admission.is_some()
    }

    /// Creates a worker-local [`BuildMemory`] backed by either an unbounded
    /// private ledger (when the parent is unbounded) or a single pre-reserved
    /// slice lease from `self.retained` (when the parent has a finite budget).
    ///
    /// Eliminates cross-thread mutex contention on `QueryMemoryLedger` during
    /// parallel partition builds while guaranteeing total active worker memory
    /// stays strictly within the parent ledger's budget (#3079).
    pub(crate) fn fork_worker(
        &self,
        worker_budget: usize,
    ) -> Result<(Self, Option<QueryMemoryLease>)> {
        let snapshot = self.ledger.snapshot();
        if snapshot.budget_bytes == usize::MAX {
            let limit = NonZeroUsize::MAX;
            let ledger = QueryMemoryLedger::new(limit);
            let input = ledger.account(
                QueryMemoryClass::PipelineBatch,
                "search build documents",
                limit,
            );
            let spool = ledger.account(QueryMemoryClass::SpillStaging, "search build spool", limit);
            let retained =
                ledger.account(QueryMemoryClass::BlockingState, "search build state", limit);
            return Ok((
                Self {
                    ledger,
                    input,
                    spool,
                    retained,
                    host_admission: self.host_admission.clone(),
                },
                None,
            ));
        }
        let slice_bytes = worker_budget.max(1);
        let lease = self.retained.reserve(slice_bytes)?;
        let limit = NonZeroUsize::new(slice_bytes).expect("worker memory slice is non-zero");
        let ledger = QueryMemoryLedger::new(limit);
        let input = ledger.account(
            QueryMemoryClass::PipelineBatch,
            "search build documents",
            limit,
        );
        let spool = ledger.account(QueryMemoryClass::SpillStaging, "search build spool", limit);
        let retained = ledger.account(QueryMemoryClass::BlockingState, "search build state", limit);
        Ok((
            Self {
                ledger,
                input,
                spool,
                retained,
                host_admission: self.host_admission.clone(),
            },
            Some(lease),
        ))
    }

    pub(crate) fn current_host_admission(
        &self,
    ) -> Option<std::sync::Arc<hawdb_qos::RuntimePermit>> {
        self.host_admission
            .as_ref()
            .and_then(HostAdmission::current)
    }

    pub(crate) fn admit_header(
        &self,
        header: crate::SearchDocumentHeader,
    ) -> Result<AdmittedHeader> {
        let bytes = checked_add(
            std::mem::size_of::<crate::SearchDocumentHeader>(),
            field_bytes(
                [&header.id, &header.title],
                header.embedding.as_ref().map_or(0, Vec::capacity),
                &header.metadata,
            )?,
        )?;
        let memory = self.input.reserve(bytes)?;
        Ok(AdmittedHeader {
            header,
            _memory: memory,
        })
    }

    pub(crate) fn admit_document(&self, document: SearchDocument) -> Result<AdmittedDocument> {
        let memory = self.input.reserve(document_bytes(&document)?)?;
        Ok(AdmittedDocument {
            document,
            _memory: DocumentMemory::Individual(memory),
        })
    }
}

#[derive(Debug)]
pub(crate) struct AdmittedHeader {
    pub(crate) header: crate::SearchDocumentHeader,
    pub(crate) _memory: QueryMemoryLease,
}

impl Deref for AdmittedHeader {
    type Target = crate::SearchDocumentHeader;
    fn deref(&self) -> &Self::Target {
        &self.header
    }
}

pub(crate) struct AdmittedDocument {
    // Declaration order releases the owned payload before its capacity lease.
    pub(crate) document: SearchDocument,
    _memory: DocumentMemory,
}

enum DocumentMemory {
    Individual(QueryMemoryLease),
    Batch(shared::Shared<QueryMemoryLease>),
}

impl AdmittedDocument {
    pub(crate) fn from_admitted_parts(document: SearchDocument, memory: QueryMemoryLease) -> Self {
        Self {
            document,
            _memory: DocumentMemory::Individual(memory),
        }
    }

    pub(crate) fn from_batch(
        document: SearchDocument,
        memory: shared::Shared<QueryMemoryLease>,
    ) -> Self {
        let admitted = Self {
            document,
            _memory: DocumentMemory::Batch(memory),
        };
        debug_assert!(admitted.retained_bytes() >= document_bytes(&admitted).unwrap());
        admitted
    }

    #[cfg(test)]
    pub(crate) fn into_parts(self) -> (SearchDocument, QueryMemoryLease) {
        match self._memory {
            DocumentMemory::Individual(memory) => (self.document, memory),
            DocumentMemory::Batch(_) => panic!("spool test helper requires an individual owner"),
        }
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        match &self._memory {
            DocumentMemory::Individual(memory) => memory.bytes(),
            DocumentMemory::Batch(memory) => memory.bytes(),
        }
    }
}

impl Borrow<SearchDocument> for AdmittedDocument {
    fn borrow(&self) -> &SearchDocument {
        &self.document
    }
}

impl Deref for AdmittedDocument {
    type Target = SearchDocument;

    fn deref(&self) -> &Self::Target {
        &self.document
    }
}

pub(crate) fn checked_add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(overflow)
}

pub(crate) fn checked_mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(overflow)
}

pub(crate) fn reserve_capacity<T>(
    values: &mut Vec<T>,
    capacity: usize,
    lease: &mut QueryMemoryLease,
) -> Result<()> {
    capacity::reserve(
        values,
        capacity,
        capacity::Memory::Lease(lease),
        "search build capacity",
    )
}

pub(crate) fn grow_slots<T>(values: &mut Vec<T>, lease: &mut QueryMemoryLease) -> Result<()> {
    if values.len() == values.capacity() {
        reserve_capacity(values, checked_mul(values.capacity().max(2), 2)?, lease)?;
    }
    Ok(())
}

fn overflow() -> HawDBError {
    HawDBError::Execution("search build memory accounting overflow".into())
}

pub(crate) fn document_bytes(document: &SearchDocument) -> Result<usize> {
    checked_add(
        size_of::<SearchDocument>(),
        field_bytes(
            [&document.id, &document.title, &document.content],
            document.embedding.as_ref().map_or(0, Vec::capacity),
            &document.metadata,
        )?,
    )
}

pub(crate) fn projection_row_bytes(row: &SearchProjectionRow) -> Result<usize> {
    checked_add(
        checked_add(
            size_of::<SearchProjectionRow>(),
            row.source_id.as_ref().map_or(0, String::capacity),
        )?,
        field_bytes(
            [&row.external_id, &row.title, &row.body],
            row.embedding.as_ref().map_or(0, Vec::capacity),
            &row.metadata,
        )?,
    )
}

fn field_bytes<'a>(
    strings: impl IntoIterator<Item = &'a String>,
    embedding_capacity: usize,
    metadata: &std::collections::BTreeMap<String, String>,
) -> Result<usize> {
    // Removing the final entry may leave an allocated empty leaf root.
    let mut bytes = if metadata.is_empty() {
        MAP_ENTRY_BYTES
    } else {
        0
    };
    for field in strings {
        bytes = checked_add(bytes, field.capacity())?;
    }
    bytes = checked_add(bytes, checked_mul(embedding_capacity, size_of::<f32>())?)?;
    for (key, value) in metadata {
        bytes = checked_add(bytes, MAP_ENTRY_BYTES)?;
        bytes = checked_add(bytes, key.capacity())?;
        bytes = checked_add(bytes, value.capacity())?;
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests;
